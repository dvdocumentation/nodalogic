from __future__ import annotations

import base64
import hashlib
import json
import mimetypes
import os
import re
from html import escape
from urllib.parse import quote
from typing import Any, Callable, Dict, List, Optional, Union

Layout = Union[str, List[List[Dict[str, Any]]]]

# Canonical list of element names understood by the WEB NodaLayout renderer.
#
# Keep this next to the renderer itself: editor/nGenie validators used to keep a
# second hand-written list and eventually rejected perfectly valid layouts such
# as Tabs/Tab and CodeFrame.  Android-only PlugIn elements are intentionally not
# included here; editor_routes adds those separately when validating a complete
# generated configuration.
NODALAYOUT_WEB_ELEMENT_TYPES = frozenset({
    "Text", "Picture", "Files", "Divider", "Separator", "VerticalDivider", "HTML", "Button", "Input", "TextInput", "Switch", "CheckBox",
    "Table", "Parameters", "NodeChildren", "Spinner", "Period", "ToggleButtons",
    "DatasetField", "DatasetInput", "DatasetLink", "DataSetLink",
    "NodeInput", "NodeLink", "ExtensionPicture", "ExtensionGeoTag", "ExtensionMapPoints", "Map", "Reactive",
    "VerticalLayout", "HorizontalLayout", "VerticalScroll", "HorizontalScroll", "Card",
    "Tabs", "Tab", "CodeFrame", "ImageSlider", "PictureGallery",
    "gauge", "pie", "bar", "line", "Gauge", "Pie", "Bar", "Line",
})

_VAR_RE = re.compile(r"@([\w.]+)", re.UNICODE)
_HEX_COLOR_RE = re.compile(r"^#(?:[0-9A-Fa-f]{3}|[0-9A-Fa-f]{4}|[0-9A-Fa-f]{6}|[0-9A-Fa-f]{8})$")


def _needs_tpl(raw: Any) -> bool:
    """Whether the original string should be kept for client-side @/# evaluation."""
    if not isinstance(raw, str):
        return False
    s = raw.strip()
    if not s:
        return False
    if _HEX_COLOR_RE.fullmatch(s):
        return False
    return ("@" in s) or s.startswith("#")


def _tpl_attr(name: str, raw: Any) -> str:
    if not _needs_tpl(raw):
        return ""
    try:
        return f' data-nl-tpl-{escape(str(name))}="{escape(str(raw))}"'
    except Exception:
        return ""

# Добавим в nodalayout.py функции для работы с детьми в новом формате

def _parse_child_uid(child_uid: str):
    """
    Разбирает uid ребенка в формате "config_uid$Class$Id" или "Class$Id"
    Возвращает (config_uid, class_name, node_id)
    """
    if not child_uid:
        return None, None, None
    
    parts = str(child_uid).split("$")
    if len(parts) >= 3:
        # config_uid$Class$Id
        return parts[0], parts[-2], parts[-1]
    elif len(parts) == 2:
        # Class$Id
        return None, parts[0], parts[1]
    else:
        # Только Id
        return None, None, parts[0]

def _get_children_from_data(data: Dict[str, Any]) -> List[Dict[str, str]]:
    """
    Извлекает список детей из данных узла, поддерживая оба формата
    Возвращает список словарей с ключами class и id
    """
    children_data = data.get("_children") or []
    result = []
    
    # Новый формат (dict)
    if isinstance(children_data, dict):
        for key, value in children_data.items():
            # key: "ClassName$nodeId", value: "config_uid$ClassName$nodeId"
            config_uid, class_name, node_id = _parse_child_uid(key)
            if not class_name or not node_id:
                # Если не удалось разобрать ключ, пробуем значение
                config_uid, class_name, node_id = _parse_child_uid(value)
            
            if class_name and node_id:
                result.append({
                    "class": class_name,
                    "id": node_id,
                    "_config_uid": config_uid,
                    "_uid": value if value != key else None
                })
    
    # Старый формат (list)
    elif isinstance(children_data, list):
        for child in children_data:
            if isinstance(child, dict):
                class_name = child.get("class") or child.get("_class")
                node_id = child.get("id") or child.get("_id")
                uid = child.get("uid")
                
                if class_name and node_id:
                    result.append({
                        "class": class_name,
                        "id": node_id,
                        "_uid": uid
                    })
    
    return result





def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on", "y", "да")
    return bool(value)


def _layout_svg_uri(raw: Any) -> str:
    """Render SVG as an IMAGE, never as untrusted inline HTML."""
    svg = str(raw or "").strip()
    if not svg or len(svg) > 120000 or not re.match(r"^(?:<\?xml[^>]*>\s*)?<svg(?:\s|>)", svg, re.I):
        return ""
    return "data:image/svg+xml;base64," + base64.b64encode(svg.encode("utf-8")).decode("ascii")


def _nl_value(el: Dict[str, Any], data: Dict[str, Any]) -> Any:
    raw = el.get("value")
    if isinstance(raw, str) and raw.startswith("@"):
        return data.get(raw[1:])
    if isinstance(raw, str) and raw.lstrip().startswith(("[", "{")):
        try:
            return json.loads(raw)
        except (ValueError, TypeError):
            pass
    return raw


def _nl_files(items: Any) -> List[Dict[str, Any]]:
    if not isinstance(items, list):
        return []
    out = []
    for x in items[:200]:
        if isinstance(x, dict):
            out.append(x)
        elif isinstance(x, str) and x.strip():
            out.append({"url": x, "name": os.path.basename(x.split("?", 1)[0]) or "File"})
    return out


def _nl_file_href(item: Dict[str, Any], ctx: Dict[str, Any]) -> str:
    from urllib.parse import urlsplit
    uri = str(item.get("url") or item.get("uri") or item.get("path") or "").strip()
    if not uri:
        return ""
    parsed = urlsplit(uri)
    if parsed.scheme in ("http", "https"):
        return uri
    if str(item.get("storage") or "").lower() in ("server", "flask"):
        uid = str(ctx.get("config_uid") or "").strip()
        if uid and re.fullmatch(r"[\w.\-]+", uid) and not uri.startswith("/"):
            return f"/api/userfiles/{quote(uid, safe='')}/raw/{quote(uri, safe='')}"
    # Do not expose Android file:// or /storage/... as a clickable browser link.
    if uri.startswith(("/api/", "/client/")):
        return uri
    return ""


# Use the same Material vector paths in the web and Android UI.
_NL_MEDIA_PATHS = {'document': 'M240,80Q207,80 183.5,103.5Q160,127 160,160L160,800Q160,833 183.5,856.5Q207,880 240,880L720,880Q753,880 776.5,856.5Q800,833 800,800L800,320L560,80L240,80ZM520,160L720,360L520,360L520,160ZM240,160L440,160L440,440L720,440L720,800L240,800L240,160ZM320,560L640,560L640,620L320,620L320,560ZM320,680L600,680L600,740L320,740L320,680Z', 'add': 'M440,520L200,520L200,440L440,440L440,200L520,200L520,440L760,440L760,520L520,520L520,760L440,760L440,520Z', 'edit': 'M200,760L257,760L648,369L591,312L200,703L200,760ZM120,840L120,670L648,143Q660,132 674.5,126Q689,120 705,120Q721,120 736,126Q751,132 762,144L817,200Q829,211 834.5,226Q840,241 840,256Q840,272 834.5,286.5Q829,301 817,313L290,840L120,840ZM760,256L760,256L704,200L704,200L760,256ZM619,341L591,312L591,312L648,369L648,369L619,341Z', 'delete': 'M280,840Q247,840 223.5,816.5Q200,793 200,760L200,240L160,240L160,160L360,160L360,120L600,120L600,160L800,160L800,240L760,240L760,760Q760,793 736.5,816.5Q713,840 680,840L280,840ZM680,240L280,240L280,760Q280,760 280,760Q280,760 280,760L680,760Q680,760 680,760Q680,760 680,760L680,240ZM360,680L440,680L440,320L360,320L360,680ZM520,680L600,680L600,320L520,320L520,680ZM280,240L280,240L280,760Q280,760 280,760Q280,760 280,760L280,760Q280,760 280,760Q280,760 280,760L280,240Z', 'offline': 'M280,680L680,680L680,600L280,600L280,680ZM480,560L640,400L584,344L520,406L520,240L440,240L440,406L376,344L320,400L480,560ZM480,880Q397,880 324,848.5Q251,817 197,763Q143,709 111.5,636Q80,563 80,480Q80,397 111.5,324Q143,251 197,197Q251,143 324,111.5Q397,80 480,80Q563,80 636,111.5Q709,143 763,197Q817,251 848.5,324Q880,397 880,480Q880,563 848.5,636Q817,709 763,763Q709,817 636,848.5Q563,880 480,880ZM480,800Q614,800 707,707Q800,614 800,480Q800,346 707,253Q614,160 480,160Q346,160 253,253Q160,346 160,480Q160,614 253,707Q346,800 480,800ZM480,480Q480,480 480,480Q480,480 480,480Q480,480 480,480Q480,480 480,480Q480,480 480,480Q480,480 480,480Q480,480 480,480Q480,480 480,480Z', 'pdf': 'M360-460h40v-80h40q17 0 28.5-11.5T480-580v-40q0-17-11.5-28.5T440-660h-80v200Zm40-120v-40h40v40h-40Zm120 120h80q17 0 28.5-11.5T640-500v-120q0-17-11.5-28.5T600-660h-80v200Zm40-40v-120h40v120h-40Zm120 40h40v-80h40v-40h-40v-40h40v-40h-80v200ZM320-240q-33 0-56.5-23.5T240-320v-480q0-33 23.5-56.5T320-880h480q33 0 56.5 23.5T880-800v480q0 33-23.5 56.5T800-240H320Zm0-80h480v-480H320v480ZM160-80q-33 0-56.5-23.5T80-160v-560h80v560h560v80H160Zm160-720v480-480Z'}


def _nl_media_icon(kind: str, cls: str = "") -> str:
    path = _NL_MEDIA_PATHS.get(kind) or _NL_MEDIA_PATHS["offline"]
    return (f'<svg class="nl-material-icon {escape(cls, quote=True)}" viewBox="0 0 960 960" '
            f'width="20" height="20" fill="currentColor" aria-hidden="true" focusable="false">'
            f'<path d="{escape(path, quote=True)}"/></svg>')


def _nl_file_icon(name: str) -> str:
    ext = str(name).lower().rsplit(".", 1)[-1]
    return {"pdf": "filetype-pdf", "doc": "filetype-doc", "docx": "filetype-docx",
            "xls": "filetype-xls", "xlsx": "filetype-xlsx", "csv": "filetype-csv",
            "zip": "file-zip", "rar": "file-zip", "png": "file-image", "jpg": "file-image",
            "jpeg": "file-image", "webp": "file-image", "mp4": "file-play", "txt": "file-text"}.get(ext, "file-earmark")


def _nl_file_size(n: Any) -> str:
    try:
        size = float(n)
        if size < 0: return ""
        if size < 1024: return f"{int(size)} B"
        if size < 1048576: return f"{size/1024:.0f} KB"
        return f"{size/1048576:.1f} MB"
    except (TypeError, ValueError, OverflowError):
        return ""


def _element_s3_enabled(el: Dict[str, Any], node_data: Dict[str, Any]) -> bool:
    """Element option `s3` enables disk-backed proxy/cache for public S3 URLs."""
    raw = el.get("s3", el.get("S3", False))
    if isinstance(raw, str) and raw.strip().startswith("@"):  # allow s3:"@flag"
        raw = node_data.get(raw.strip()[1:], False)
    return _truthy(raw)


def _s3_cached_picture_src(src: str) -> str:
    raw = str(src or "").strip()
    if raw.startswith("http://") or raw.startswith("https://"):
        return "/client/api/s3/cached-image?url=" + quote(raw, safe="")
    return raw


def _picture_src_for_element(el: Dict[str, Any], raw: str, node_data: Dict[str, Any], assets_base_dir: Optional[str]) -> str:
    src = _picture_src(raw, assets_base_dir)
    if src and _element_s3_enabled(el, node_data):
        return _s3_cached_picture_src(src)
    return src

def _looks_like_node_uid(value: Any, expected_class: str = "") -> bool:
    """True for ``Class$id`` / ``config$Class$id`` link placeholders."""
    text = str(value or "").strip()
    if "$" not in text:
        return False
    parts = text.split("$")
    if len(parts) < 2:
        return False
    cls_name = str(parts[-2] or "").strip()
    internal_id = str(parts[-1] or "").strip()
    if not cls_name or not internal_id:
        return False
    if re.fullmatch(r"[\w.:-]+", cls_name, re.UNICODE) is None or re.search(r"\s", internal_id):
        return False
    expected = str(expected_class or "").strip()
    return not expected or cls_name == expected


def _resolve_link_value(raw_val: Any, node_data: Dict[str, Any]) -> str:
    """Resolve element value or @var into a raw UID/reference string."""
    if isinstance(raw_val, str) and raw_val.startswith("@"):
        v = node_data.get(raw_val[1:], "")
        return "" if v is None else str(v)
    return _resolve_vars(str(raw_val or ""), node_data)


def _resolve_node_link_text(el: Dict[str, Any], node_data: Dict[str, Any], context: Optional[Dict[str, Any]]) -> str:
    raw_ref = _resolve_link_value(el.get("value"), node_data).strip()
    if not raw_ref:
        return ""

    # 1) explicit prefilled view in node_data by element id
    lid = str(el.get("id") or "").strip()
    if lid:
        view_key = f"{lid}_view"
        v = node_data.get(view_key)
        if v not in (None, "") and not _looks_like_node_uid(v, str(el.get("dataset") or "")):
            return str(v)

    # 2) explicit <field>_view for @field values
    raw_val = el.get("value")
    if isinstance(raw_val, str) and raw_val.startswith("@"):
        field_name = raw_val[1:]
        v = node_data.get(f"{field_name}_view")
        if v not in (None, "") and not _looks_like_node_uid(v, str(el.get("dataset") or "")):
            return str(v)

    # 3) resolve on demand via context
    get_node_view_fn = (context or {}).get("get_node_view")
    if callable(get_node_view_fn):
        try:
            resolved = get_node_view_fn(raw_ref)
            if resolved not in (None, ""):
                return str(resolved)
        except Exception:
            pass

    return raw_ref


def _resolve_dataset_link_text(el: Dict[str, Any], node_data: Dict[str, Any], context: Optional[Dict[str, Any]]) -> str:
    raw_ref = _resolve_link_value(el.get("value"), node_data).strip()
    if not raw_ref:
        return ""

    lid = str(el.get("id") or "").strip()
    if lid:
        view_key = f"{lid}_view"
        v = node_data.get(view_key)
        if v not in (None, ""):
            return str(v)

    raw_val = el.get("value")
    if isinstance(raw_val, str) and raw_val.startswith("@"):
        field_name = raw_val[1:]
        v = node_data.get(f"{field_name}_view")
        if v not in (None, ""):
            return str(v)

    ds_name = str(el.get("dataset") or "").strip()
    get_view_fn = (context or {}).get("get_dataset_item_view")
    if callable(get_view_fn):
        try:
            resolved = get_view_fn(ds_name, raw_ref)
            if resolved not in (None, ""):
                return str(resolved)
        except Exception:
            pass

    return raw_ref

def _coerce_layout(layout: Layout) -> List[List[Dict[str, Any]]]:
    """Normalize layout into 2D rows."""
    if layout is None:
        return []
    if isinstance(layout, str):
        try:
            obj = json.loads(layout)
            if isinstance(obj, list):
                layout = obj
            else:
                return []
        except Exception:
            return []
    if not isinstance(layout, list):
        return []
    # if already 2d (list of list)
    if layout and all(isinstance(r, list) for r in layout):
        return layout  # type: ignore[return-value]
    # 1d -> 1 row
    if layout and all(isinstance(e, dict) for e in layout):
        return [layout]  # type: ignore[return-value]
    return []


def _resolve_vars(text: str, data: Dict[str, Any]) -> str:
    """Replace '@key' with data[key] string value.

    Client-extension fields intentionally use the visible field title as their
    id.  Such ids may contain spaces (for example ``Название статьи``).  When
    the whole expression is one variable, resolve the exact key first; the
    legacy regexp remains for ordinary inline ``... @field ...`` templates.
    """
    raw = text or ""
    if isinstance(raw, str) and raw.startswith("@"):
        exact_key = raw[1:]
        if exact_key in data:
            val = data.get(exact_key)
            return "" if val is None else str(val)

    def repl(m: re.Match) -> str:
        k = m.group(1)
        val = data.get(k)
        return "" if val is None else str(val)
    return _VAR_RE.sub(repl, raw)


def _looks_like_data_uri(s: str) -> bool:
    return isinstance(s, str) and s.startswith("data:") and ";base64," in s


def _detect_image_mime(b: bytes) -> Optional[str]:
    if b.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if b.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if b.startswith(b"GIF87a") or b.startswith(b"GIF89a"):
        return "image/gif"
    if b.startswith(b"RIFF") and b[8:12] == b"WEBP":
        return "image/webp"
    return None


def _try_decode_base64(s: str) -> Optional[bytes]:
    ss = (s or "").strip()
    # Some Android/legacy paths use an explicit ``base64:`` marker, while
    # current extension pictures normally arrive as a data URI.
    if ss.lower().startswith("base64:"):
        ss = ss[7:].strip()
    if len(ss) < 16:
        return None
    if not re.fullmatch(r"[A-Za-z0-9+/_=\-\s]+", ss):
        return None
    ss = re.sub(r"\s+", "", ss).replace("-", "+").replace("_", "/")
    # Be tolerant of Base64 encoders which omit trailing padding.
    if len(ss) % 4:
        ss += "=" * (4 - (len(ss) % 4))
    try:
        decoded = base64.b64decode(ss, validate=False)
    except Exception:
        return None
    # Do not treat arbitrary Base64 text as an image.
    return decoded if _detect_image_mime(decoded) else None


def _picture_src(raw: str, assets_base_dir: Optional[str]) -> str:
    """
    picture value can be:
      - http(s) url
      - data uri
      - ``base64:...`` or raw base64 bytes (png/jpg/webp/gif)
      - relative file name (resolved under assets_base_dir)
    """
    if not raw:
        return ""
    raw = str(raw).strip()
    if raw.startswith("http://") or raw.startswith("https://"):
        return raw
    if _looks_like_data_uri(raw):
        return raw

    b = _try_decode_base64(raw)
    if b:
        mime = _detect_image_mime(b) or "application/octet-stream"
        return f"data:{mime};base64,{base64.b64encode(b).decode('ascii')}"

    if assets_base_dir:
        p = os.path.join(assets_base_dir, raw)
        if os.path.isfile(p):
            with open(p, "rb") as f:
                bb = f.read()
            mime = _detect_image_mime(bb) or mimetypes.guess_type(p)[0] or "application/octet-stream"
            return f"data:{mime};base64,{base64.b64encode(bb).decode('ascii')}"
    return ""


def _style_attr(
    el: Dict[str, Any],
    *,
    extra_css: Optional[List[str]] = None,
    default_full_width: bool = False,
    default_full_height: bool = False,
) -> str:
    """Build inline style based on *common* element props from LLM.txt.

    Supported common props:
      - visible: 1 (default) / 0 (hidden but takes space) / -1 (not rendered)
      - width, height: >0 => px; -1 => 100%; -2 => auto (wrap)
      - padding
      - size (font-size)
      - text_color, background (aliases of fg/bg)

    NOTE: "w" (weight) is applied in flex/grid contexts separately.
    """
    css: List[str] = []

    # visibility
    vis = el.get("visible", 1)
    if isinstance(vis, (int, float)):
        if int(vis) == 0:
            css.append("visibility:hidden")
        elif int(vis) < 0:
            css.append("display:none")

    # colors (aliases)
    bg = el.get("background")
    if not (isinstance(bg, str) and bg.strip()):
        bg = el.get("bg")
    tpl_bg_attr = _tpl_attr("style-background", bg) if _needs_tpl(bg) else ""
    if isinstance(bg, str) and bg.strip():
        css.append(f"background:{bg}")

    fg = el.get("text_color")
    if not (isinstance(fg, str) and fg.strip()):
        fg = el.get("fg")
    tpl_fg_attr = _tpl_attr("style-color", fg) if _needs_tpl(fg) else ""
    if isinstance(fg, str) and fg.strip():
        css.append(f"color:{fg}")

    pad = el.get("padding")
    if isinstance(pad, (int, float)):
        css.append(f"padding:{int(pad)}px")
    rad = el.get("radius")
    if isinstance(rad, (int, float)):
        css.append(f"border-radius:{int(rad)}px")
    size = el.get("size")
    if isinstance(size, (int, float)):
        css.append(f"font-size:{int(size)}px")

    if el.get("bold") is True:
        css.append("font-weight:700")

    # Android Text already supports gravity.  Mirror the same small contract on
    # web so layouts produced for both clients render consistently.
    gravity = str(el.get("gravity") or "").strip().lower()
    if gravity:
        css.append("display:flex")
        css.append("align-items:center")
        if gravity in {"right", "end"}:
            css.append("justify-content:flex-end")
            css.append("text-align:right")
        elif gravity in {"left", "start"}:
            css.append("justify-content:flex-start")
            css.append("text-align:left")
        else:
            css.append("justify-content:center")
            css.append("text-align:center")

    # width/height
    wv = el.get("width")
    if wv is None and default_full_width:
        wv = -1
    if isinstance(wv, (int, float)):
        if wv > 0:
            css.append(f"width:{int(wv)}px")
        elif int(wv) == -1:
            css.append("width:100%")
        elif int(wv) == -2:
            css.append("width:auto")

    hv = el.get("height")
    if hv is None and default_full_height:
        hv = -1
    if isinstance(hv, (int, float)):
        if hv > 0:
            css.append(f"height:{int(hv)}px")
        elif int(hv) == -1:
            css.append("height:100%")
        elif int(hv) == -2:
            css.append("height:auto")

    if extra_css:
        css.extend([c for c in extra_css if isinstance(c, str) and c.strip()])

    attrs = tpl_bg_attr + tpl_fg_attr
    if not css:
        return attrs
    return ' style="' + escape(";".join(css)) + '"' + attrs


def _weight_css(el: Dict[str, Any], *, direction: str) -> List[str]:
    """Return extra CSS snippets to apply element weight `w` in flex containers.

    direction: "row" or "column".
    """
    w = el.get("w")
    if not isinstance(w, (int, float)):
        return []
    w = float(w)
    if w <= 0:
        return []

    # If explicit width/height is set (px/100%), we won't override it.
    # Otherwise use flex-grow to distribute remaining space.
    if direction == "row":
        if isinstance(el.get("width"), (int, float)) and float(el.get("width")) > 0:
            return [f"flex-grow:{w}"]
        return [f"flex:{w} 1 0"]
    # column
    if isinstance(el.get("height"), (int, float)) and float(el.get("height")) > 0:
        return [f"flex-grow:{w}"]
    return [f"flex:{w} 1 0"]


def _parse_table_header(cols: Any) -> List[Dict[str, Any]]:
    """
    table_header: ["Title|key|weight", ...]
    returns: [{title,key,weight},...]
    """
    out: List[Dict[str, Any]] = []
    if not isinstance(cols, list):
        return out
    for c in cols:
        if not isinstance(c, str):
            continue
        parts = c.split("|")
        title = (parts[0] if len(parts) > 0 else "").strip()
        key = (parts[1] if len(parts) > 1 else "").strip()
        w = 1.0
        if len(parts) > 2:
            try:
                w = float(parts[2].strip() or "1")
            except Exception:
                w = 1.0
        if not key:
            continue
        out.append({"title": title or key, "key": key, "weight": max(w, 0.1)})
    return out



_CHART_PALETTE = [
    "#55D956", "#FFC107", "#F05252", "#760000",
    "#2F80ED", "#9B51E0", "#2D9CDB", "#F2994A",
]


def _layout_value(raw: Any, data: Dict[str, Any]) -> Any:
    """Resolve a chart/gauge value while preserving arrays and objects."""
    if isinstance(raw, str):
        s = raw.strip()
        if s.startswith("@") and re.fullmatch(r"@[\w.]+", s, re.UNICODE):
            current: Any = data
            for part in s[1:].split("."):
                if isinstance(current, dict):
                    current = current.get(part)
                else:
                    current = None
                    break
            return current
        if s and s[0] in "[{":
            try:
                return json.loads(s)
            except Exception:
                pass
        return _resolve_vars(raw, data)
    return raw


def _as_float(value: Any, default: float = 0.0) -> float:
    try:
        if isinstance(value, bool):
            return 1.0 if value else 0.0
        return float(value)
    except Exception:
        return float(default)


def _fmt_number(value: float, precision: Optional[int] = None) -> str:
    if precision is not None:
        try:
            return f"{value:.{max(0, min(int(precision), 8))}f}"
        except Exception:
            pass
    if abs(value - round(value)) < 1e-9:
        return str(int(round(value)))
    return (f"{value:.3f}").rstrip("0").rstrip(".")


def _safe_color(value: Any, fallback: str) -> str:
    s = str(value or "").strip()
    return s if _HEX_COLOR_RE.fullmatch(s) else fallback


def _svg_arc_path(cx: float, cy: float, radius: float, start_deg: float, end_deg: float) -> str:
    import math
    start = math.radians(start_deg)
    end = math.radians(end_deg)
    x1 = cx + radius * math.cos(start)
    y1 = cy + radius * math.sin(start)
    x2 = cx + radius * math.cos(end)
    y2 = cy + radius * math.sin(end)
    large = 1 if abs(end_deg - start_deg) > 180 else 0
    sweep = 1 if end_deg >= start_deg else 0
    return f"M {x1:.3f} {y1:.3f} A {radius:.3f} {radius:.3f} 0 {large} {sweep} {x2:.3f} {y2:.3f}"


def _chart_point_rows(raw: Any, data: Dict[str, Any]) -> List[Dict[str, Any]]:
    resolved = _layout_value(raw, data)
    if isinstance(resolved, dict):
        resolved = resolved.get("points") or resolved.get("series") or resolved.get("value") or []
    if not isinstance(resolved, list):
        return []

    rows: List[Dict[str, Any]] = []
    for idx, item in enumerate(resolved):
        if isinstance(item, dict) and isinstance(item.get("points"), list):
            series_name = str(item.get("legend") or item.get("series") or item.get("name") or item.get("label") or f"Series {idx + 1}")
            series_color = item.get("color")
            for p_idx, point in enumerate(item.get("points") or []):
                if isinstance(point, dict):
                    row = dict(point)
                elif isinstance(point, (list, tuple)) and len(point) >= 2:
                    row = {"x": point[0], "y": point[1]}
                else:
                    row = {"x": p_idx + 1, "y": point}
                row.setdefault("legend", series_name)
                if series_color and not row.get("color"):
                    row["color"] = series_color
                rows.append(row)
            continue

        if isinstance(item, dict):
            rows.append(dict(item))
        elif isinstance(item, (list, tuple)) and len(item) >= 2:
            rows.append({"x": item[0], "y": item[1]})
        elif isinstance(item, (int, float)):
            rows.append({"x": idx + 1, "y": item})
    return rows


def _render_gauge_svg(el: Dict[str, Any], node_data: Dict[str, Any]) -> str:
    import math

    min_value = _as_float(_layout_value(el.get("min", 0), node_data), 0)
    max_value = _as_float(_layout_value(el.get("max", 100), node_data), 100)
    if max_value <= min_value:
        max_value = min_value + 1
    value = _as_float(_layout_value(el.get("value", min_value), node_data), min_value)
    value_clamped = max(min_value, min(max_value, value))
    precision = el.get("precision")
    precision_value: Optional[int] = None
    try:
        if precision not in (None, ""):
            precision_value = int(float(precision))
    except Exception:
        precision_value = None

    scale_precision = el.get("scale_precision")
    scale_precision_value: Optional[int] = None
    try:
        if scale_precision not in (None, ""):
            scale_precision_value = int(float(scale_precision))
    except Exception:
        scale_precision_value = None

    raw_ranges = _layout_value(el.get("ranges"), node_data)
    ranges: List[Dict[str, Any]] = []
    if isinstance(raw_ranges, list):
        cursor = min_value
        for idx, item in enumerate(raw_ranges):
            if not isinstance(item, dict):
                continue
            range_start = _as_float(item.get("from", item.get("min", cursor)), cursor)
            range_end = _as_float(item.get("to", item.get("max", item.get("value", range_start))), range_start)
            range_start = max(min_value, min(max_value, range_start))
            range_end = max(min_value, min(max_value, range_end))
            if range_end <= range_start:
                continue
            ranges.append({
                "from": range_start,
                "to": range_end,
                "color": _safe_color(_layout_value(item.get("color"), node_data), _CHART_PALETTE[idx % len(_CHART_PALETTE)]),
            })
            cursor = range_end
    if len(ranges) < 2:
        span = max_value - min_value
        ranges = [
            {"from": min_value, "to": min_value + span * .35, "color": _CHART_PALETTE[0]},
            {"from": min_value + span * .35, "to": min_value + span * .60, "color": _CHART_PALETTE[1]},
            {"from": min_value + span * .60, "to": min_value + span * .82, "color": _CHART_PALETTE[2]},
            {"from": min_value + span * .82, "to": max_value, "color": _CHART_PALETTE[3]},
        ]

    start_angle = 140.0
    sweep_angle = 260.0
    # Additional outer space keeps every scale label away from the coloured arc.
    cx, cy, radius = 300.0, 270.0, 178.0
    label_radius = radius + 48.0
    span = max_value - min_value
    parts: List[str] = []
    parts.append(f'<path d="{_svg_arc_path(cx, cy, radius, start_angle, start_angle + sweep_angle)}" fill="none" stroke="#ECECEC" stroke-width="42" stroke-linecap="butt"/>')
    for r in ranges:
        a1 = start_angle + ((r["from"] - min_value) / span) * sweep_angle
        a2 = start_angle + ((r["to"] - min_value) / span) * sweep_angle
        gap = min(1.5, max(0.0, (a2 - a1) * .08))
        parts.append(
            f'<path d="{_svg_arc_path(cx, cy, radius, a1 + gap, a2 - gap)}" fill="none" '
            f'stroke="{escape(r["color"])}" stroke-width="42" stroke-linecap="butt"/>'
        )

    value_angle = start_angle + ((value_clamped - min_value) / span) * sweep_angle
    rad = math.radians(value_angle)
    needle_outer = radius + 10
    needle_inner = radius - 56
    x1 = cx + needle_outer * math.cos(rad)
    y1 = cy + needle_outer * math.sin(rad)
    x2 = cx + needle_inner * math.cos(rad)
    y2 = cy + needle_inner * math.sin(rad)
    parts.append(f'<line x1="{x1:.2f}" y1="{y1:.2f}" x2="{x2:.2f}" y2="{y2:.2f}" stroke="#111" stroke-width="9" stroke-linecap="round"/>')

    caption = str(_layout_value(el.get("caption", ""), node_data) or "")
    main_label = el.get("label")
    if main_label is None:
        main_label = el.get("value_label")
    if main_label is None:
        main_label = _fmt_number(value, precision_value)
    else:
        main_label = str(_layout_value(main_label, node_data) or "")
    sub_label = str(_layout_value(el.get("sub_label", el.get("unit", "")), node_data) or "")
    min_label = str(_layout_value(el.get("min_label", _fmt_number(min_value, scale_precision_value)), node_data) or "")
    max_label = str(_layout_value(el.get("max_label", _fmt_number(max_value, scale_precision_value)), node_data) or "")

    text_color = _safe_color(_layout_value(el.get("text_color"), node_data), "#111111")
    # Scale captions must stay readable even when a theme supplies a muted
    # text color. They are black by default and may be overridden explicitly.
    scale_text_color = _safe_color(_layout_value(el.get("scale_text_color"), node_data), "#000000")
    if caption:
        parts.append(f'<text x="300" y="28" text-anchor="middle" font-size="24" font-weight="700" fill="{text_color}">{escape(caption)}</text>')
    parts.append(f'<text x="300" y="239" text-anchor="middle" font-size="54" font-weight="700" fill="{text_color}">{escape(str(main_label))}</text>')
    if sub_label:
        parts.append(f'<text x="300" y="270" text-anchor="middle" font-size="20" fill="{text_color}">{escape(sub_label)}</text>')

    # Min/max are black (or explicit text_color) and face outward. The left
    # label's right edge ends before the figure; the right label begins after it.
    start_rad = math.radians(start_angle)
    end_rad = math.radians(start_angle + sweep_angle)
    left_x = cx + label_radius * math.cos(start_rad) - 8
    left_y = cy + label_radius * math.sin(start_rad)
    right_x = cx + label_radius * math.cos(end_rad) + 8
    right_y = cy + label_radius * math.sin(end_rad)
    parts.append(
        f'<text x="{left_x:.2f}" y="{left_y:.2f}" text-anchor="end" dominant-baseline="middle" '
        f'font-size="18" font-weight="600" fill="{scale_text_color}">{escape(min_label)}</text>'
    )
    parts.append(
        f'<text x="{right_x:.2f}" y="{right_y:.2f}" text-anchor="start" dominant-baseline="middle" '
        f'font-size="18" font-weight="600" fill="{scale_text_color}">{escape(max_label)}</text>'
    )

    # Unique boundaries between ranges are placed on an outer ring above the arc.
    if _truthy(el.get("show_range_labels", True)):
        ticks: List[float] = []
        for r in ranges:
            for tick in (r["from"], r["to"]):
                if tick <= min_value + 1e-9 or tick >= max_value - 1e-9:
                    continue
                if not any(abs(tick - existing) < 1e-9 for existing in ticks):
                    ticks.append(tick)
        ticks.sort()
        tick_size = 16 if len(ticks) <= 5 else 14
        for tick in ticks:
            angle = start_angle + ((tick - min_value) / span) * sweep_angle
            tick_rad = math.radians(angle)
            cosine = math.cos(tick_rad)
            tx = cx + label_radius * cosine
            # Move the label a little farther above/outside its point on the
            # scale so its baseline cannot touch the coloured stroke.
            ty = cy + label_radius * math.sin(tick_rad) - 6.0
            if cosine < -0.28:
                anchor = "end"
                tx -= 7
            elif cosine > 0.28:
                anchor = "start"
                tx += 7
            else:
                anchor = "middle"
                # A boundary directly above the centre remains below the caption
                # but still outside the coloured figure.
                ty = max(55.0, ty)
            tick_label = _fmt_number(tick, scale_precision_value)
            parts.append(
                f'<text x="{tx:.2f}" y="{ty:.2f}" text-anchor="{anchor}" dominant-baseline="middle" '
                f'font-size="{tick_size}" font-weight="600" fill="{scale_text_color}">{escape(tick_label)}</text>'
            )

    return '<svg class="nl-chart-svg" viewBox="0 0 600 450" role="img" aria-label="gauge">' + "".join(parts) + "</svg>"


def _render_pie_svg(el: Dict[str, Any], node_data: Dict[str, Any]) -> str:
    import math

    rows = _chart_point_rows(el.get("value"), node_data)
    points: List[Dict[str, Any]] = []
    for idx, row in enumerate(rows):
        val = _as_float(row.get("value", row.get("y", 0)), 0)
        if val <= 0:
            continue
        label = str(row.get("label", row.get("x", row.get("name", row.get("legend", f"{idx + 1}")))) or "")
        legend = str(row.get("legend", row.get("series", label)) or label)
        points.append({"value": val, "label": label, "legend": legend, "color": _safe_color(_layout_value(row.get("color"), node_data), _CHART_PALETTE[idx % len(_CHART_PALETTE)])})

    caption = str(_layout_value(el.get("caption", ""), node_data) or "")
    text_color = _safe_color(_layout_value(el.get("text_color"), node_data), "#111111")
    parts: List[str] = []
    if caption:
        parts.append(f'<text x="320" y="28" text-anchor="middle" font-size="22" font-weight="700" fill="{text_color}">{escape(caption)}</text>')
    if not points:
        parts.append('<text x="320" y="190" text-anchor="middle" font-size="18" fill="#888">No data</text>')
        return '<svg class="nl-chart-svg" viewBox="0 0 640 360" role="img" aria-label="pie chart">' + "".join(parts) + "</svg>"

    total = sum(p["value"] for p in points)
    cx, cy, radius = 190.0, 190.0, 122.0
    angle = -90.0
    for p in points:
        sweep = 360.0 * p["value"] / total
        end = angle + sweep
        if sweep >= 359.999:
            parts.append(f'<circle cx="{cx}" cy="{cy}" r="{radius}" fill="{escape(p["color"])}"/>')
        else:
            a1 = math.radians(angle)
            a2 = math.radians(end)
            x1, y1 = cx + radius * math.cos(a1), cy + radius * math.sin(a1)
            x2, y2 = cx + radius * math.cos(a2), cy + radius * math.sin(a2)
            large = 1 if sweep > 180 else 0
            d = f"M {cx} {cy} L {x1:.3f} {y1:.3f} A {radius} {radius} 0 {large} 1 {x2:.3f} {y2:.3f} Z"
            parts.append(f'<path d="{d}" fill="{escape(p["color"])}" stroke="#fff" stroke-width="2"/>')
        angle = end

    show_legend = _truthy(el.get("show_legend", True))
    if show_legend:
        for idx, p in enumerate(points[:10]):
            y = 78 + idx * 26
            parts.append(f'<rect x="360" y="{y - 12}" width="14" height="14" rx="2" fill="{escape(p["color"])}"/>')
            pct = p["value"] * 100.0 / total
            label = f'{p["legend"]}: {_fmt_number(p["value"])} ({pct:.1f}%)'
            parts.append(f'<text x="382" y="{y}" font-size="15" fill="{text_color}">{escape(label)}</text>')

    return '<svg class="nl-chart-svg" viewBox="0 0 640 360" role="img" aria-label="pie chart">' + "".join(parts) + "</svg>"


def _line_bar_model(el: Dict[str, Any], node_data: Dict[str, Any]) -> Dict[str, Any]:
    rows = _chart_point_rows(el.get("value"), node_data)
    categories: List[str] = []
    series: List[str] = []
    values: Dict[tuple, float] = {}
    colors: Dict[str, str] = {}

    for idx, row in enumerate(rows):
        x = str(row.get("x", row.get("label", row.get("category", idx + 1))) or "")
        s = str(row.get("legend", row.get("series", row.get("name", "Value"))) or "Value")
        y = _as_float(row.get("y", row.get("value", 0)), 0)
        if x not in categories:
            categories.append(x)
        if s not in series:
            series.append(s)
        values[(x, s)] = y
        if row.get("color") and s not in colors:
            colors[s] = _safe_color(_layout_value(row.get("color"), node_data), _CHART_PALETTE[len(series) % len(_CHART_PALETTE)])

    for idx, s in enumerate(series):
        colors.setdefault(s, _CHART_PALETTE[idx % len(_CHART_PALETTE)])
    return {"categories": categories, "series": series, "values": values, "colors": colors}


def _render_xy_svg(kind: str, el: Dict[str, Any], node_data: Dict[str, Any]) -> str:
    model = _line_bar_model(el, node_data)
    categories: List[str] = model["categories"]
    series: List[str] = model["series"]
    values: Dict[tuple, float] = model["values"]
    colors: Dict[str, str] = model["colors"]
    caption = str(_layout_value(el.get("caption", ""), node_data) or "")
    text_color = _safe_color(_layout_value(el.get("text_color"), node_data), "#111111")
    parts: List[str] = []
    if caption:
        parts.append(f'<text x="350" y="27" text-anchor="middle" font-size="22" font-weight="700" fill="{text_color}">{escape(caption)}</text>')
    if not categories or not series:
        parts.append('<text x="350" y="190" text-anchor="middle" font-size="18" fill="#888">No data</text>')
        return f'<svg class="nl-chart-svg" viewBox="0 0 700 380" role="img" aria-label="{escape(kind)} chart">' + "".join(parts) + "</svg>"

    all_values = [values.get((x, s), 0.0) for x in categories for s in series]
    raw_min = min(all_values)
    raw_max = max(all_values)
    if kind == "bar":
        # A positive-only bar chart must start exactly at zero.  Padding below
        # zero creates a misleading negative baseline and differs from the
        # Android chart, so pad only the side(s) that contain data.
        y_min = min(raw_min, 0.0)
        y_max = max(raw_max, 0.0)
        if y_max <= y_min:
            y_max = y_min + 1.0
        pad = (y_max - y_min) * .08
        if raw_min < 0:
            y_min -= pad
        if raw_max > 0:
            y_max += pad
        if raw_min >= 0:
            y_min = 0.0
        if raw_max <= 0:
            y_max = 0.0
        if y_max <= y_min:
            y_max = y_min + 1.0
    else:
        y_min = raw_min
        y_max = max(raw_max, 0.0)
        if y_max <= y_min:
            y_max = y_min + 1.0
        pad = (y_max - y_min) * .08
        y_min -= pad
        y_max += pad

    left, top, right, bottom = 68.0, 50.0, 675.0, 292.0
    plot_w, plot_h = right - left, bottom - top

    def y_coord(v: float) -> float:
        return bottom - ((v - y_min) / (y_max - y_min)) * plot_h

    for i in range(6):
        v = y_min + (y_max - y_min) * i / 5.0
        y = y_coord(v)
        parts.append(f'<line x1="{left}" y1="{y:.2f}" x2="{right}" y2="{y:.2f}" stroke="#E3E3E3" stroke-width="1"/>')
        parts.append(f'<text x="{left - 8}" y="{y + 5:.2f}" text-anchor="end" font-size="12" fill="#777">{escape(_fmt_number(v))}</text>')
    parts.append(f'<line x1="{left}" y1="{top}" x2="{left}" y2="{bottom}" stroke="#777" stroke-width="1"/>')
    parts.append(f'<line x1="{left}" y1="{bottom}" x2="{right}" y2="{bottom}" stroke="#777" stroke-width="1"/>')

    n = len(categories)
    step = plot_w / max(n, 1)
    label_stride = max(1, (n + 7) // 8)
    for i, category in enumerate(categories):
        if i % label_stride == 0 or i == n - 1:
            x = left + step * (i + .5)
            shown = category if len(category) <= 14 else category[:13] + "…"
            parts.append(f'<text x="{x:.2f}" y="312" text-anchor="middle" font-size="12" fill="#666">{escape(shown)}</text>')

    if kind == "bar":
        group_width = step * .72
        bar_width = max(2.0, group_width / max(len(series), 1))
        zero_y = y_coord(0.0)
        for i, category in enumerate(categories):
            group_left = left + step * i + (step - group_width) / 2.0
            for s_idx, s in enumerate(series):
                v = values.get((category, s), 0.0)
                y = y_coord(v)
                rect_y = min(y, zero_y)
                rect_h = max(1.0, abs(zero_y - y))
                x = group_left + s_idx * bar_width
                parts.append(f'<rect x="{x:.2f}" y="{rect_y:.2f}" width="{max(1.0, bar_width - 2):.2f}" height="{rect_h:.2f}" rx="2" fill="{escape(colors[s])}"/>')
    else:
        smooth = _truthy(el.get("smooth", True))
        for s in series:
            pts = []
            for i, category in enumerate(categories):
                if (category, s) not in values:
                    continue
                x = left + step * (i + .5)
                pts.append((x, y_coord(values[(category, s)])))
            if not pts:
                continue
            if len(pts) == 1:
                path = f"M {pts[0][0]:.2f} {pts[0][1]:.2f}"
            elif not smooth:
                path = "M " + " L ".join(f"{x:.2f} {y:.2f}" for x, y in pts)
            else:
                path = f"M {pts[0][0]:.2f} {pts[0][1]:.2f}"
                for i in range(len(pts) - 1):
                    p0 = pts[i - 1] if i > 0 else pts[i]
                    p1 = pts[i]
                    p2 = pts[i + 1]
                    p3 = pts[i + 2] if i + 2 < len(pts) else p2
                    c1x = p1[0] + (p2[0] - p0[0]) / 6.0
                    c1y = p1[1] + (p2[1] - p0[1]) / 6.0
                    c2x = p2[0] - (p3[0] - p1[0]) / 6.0
                    c2y = p2[1] - (p3[1] - p1[1]) / 6.0
                    path += f" C {c1x:.2f} {c1y:.2f}, {c2x:.2f} {c2y:.2f}, {p2[0]:.2f} {p2[1]:.2f}"
            parts.append(f'<path d="{path}" fill="none" stroke="{escape(colors[s])}" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"/>')
            for x, y in pts:
                parts.append(f'<circle cx="{x:.2f}" cy="{y:.2f}" r="4" fill="{escape(colors[s])}" stroke="#fff" stroke-width="1.5"/>')

    if _truthy(el.get("show_legend", True)):
        x = left
        y = 350.0
        for s in series:
            parts.append(f'<rect x="{x:.2f}" y="{y - 11:.2f}" width="13" height="13" rx="2" fill="{escape(colors[s])}"/>')
            parts.append(f'<text x="{x + 19:.2f}" y="{y:.2f}" font-size="13" fill="{text_color}">{escape(s)}</text>')
            x += min(180.0, 34.0 + len(s) * 8.0)
            if x > 590:
                x = left
                y += 20

    return f'<svg class="nl-chart-svg" viewBox="0 0 700 380" role="img" aria-label="{escape(kind)} chart">' + "".join(parts) + "</svg>"


def _render_sparkline_svg(el: Dict[str, Any], node_data: Dict[str, Any]) -> str:
    """Compact data-driven line chart; native SVG on the web, Canvas on Android."""
    rows = _chart_point_rows(el.get("value"), node_data)
    if rows:
        first_series = str(rows[0].get("legend", rows[0].get("series", "Value")))
        rows = [r for r in rows if str(r.get("legend", r.get("series", "Value"))) == first_series]
    values = [_as_float(r.get("y", r.get("value", 0)), 0) for r in rows]
    if not values:
        return '<svg class="nl-chart-svg" viewBox="0 0 320 48" aria-label="empty sparkline"></svg>'
    lo, hi = min(values), max(values)
    span = hi - lo
    if span < 1e-9:
        span = max(1, abs(hi) * .1)
    pad = span * .18
    lo -= pad
    hi += pad
    points = [(3 + i * 314 / max(1, len(values) - 1), 44 - (value - lo) * 40 / (hi - lo)) for i, value in enumerate(values)]
    smooth = _truthy(el.get("smooth", True))
    path = f"M {points[0][0]:.2f} {points[0][1]:.2f}"
    for i in range(len(points) - 1):
        x1, y1 = points[i]
        x2, y2 = points[i + 1]
        if smooth and len(points) > 2:
            p0x, p0y = points[max(0, i - 1)]
            p3x, p3y = points[min(len(points) - 1, i + 2)]
            path += (f" C {x1 + (x2 - p0x) / 6:.2f} {y1 + (y2 - p0y) / 6:.2f},"
                     f" {x2 - (p3x - x1) / 6:.2f} {y2 - (p3y - y1) / 6:.2f},"
                     f" {x2:.2f} {y2:.2f}")
        else:
            path += f" L {x2:.2f} {y2:.2f}"
    color = _safe_color(_layout_value(el.get("color"), node_data), "#479f97")
    return (f'<svg class="nl-chart-svg" viewBox="0 0 320 48" preserveAspectRatio="none" '
            f'role="img" aria-label="sparkline">'
            f'<path d="{escape(path)}" fill="none" stroke="{escape(color)}" '
            'stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>'
            '</svg>')


def _render_indicator_chart_html(kind: str, el: Dict[str, Any], node_data: Dict[str, Any], style_attr: str) -> str:
    kind = kind.lower()
    if kind == "line" and _truthy(el.get("sparkline", False)):
        return f'<div class="nl-chart nl-chart-sparkline"{style_attr}>{_render_sparkline_svg(el, node_data)}</div>'
    if kind == "gauge":
        svg = _render_gauge_svg(el, node_data)
    elif kind == "pie":
        svg = _render_pie_svg(el, node_data)
    else:
        svg = _render_xy_svg(kind, el, node_data)
    height_class = " nl-chart-fixed-height" if isinstance(el.get("height"), (int, float)) and el["height"] > 0 else ""
    return f'<div class="nl-chart nl-chart-{escape(kind)}{height_class}"{style_attr}>{svg}</div>' 


def render_nodalayout_html(
    layout: Layout,
    node_data: Dict[str, Any],
    *,
    assets_base_dir: Optional[str] = None,
    context: Optional[Dict[str, Any]] = None,
) -> str:
    """
    Server-side renderer for the web client.

    context may include:
      - target: {"repo_id": int, "class_name": str, "node_id": str, "config_uid": str}
      - node_url: Callable[[str,str], str]
      - node_cover: Callable[[str,str], str]  (returns HTML)
      - node_children_tree: Callable[[str,str], List[Dict]] (recursive tree)
    """
    # Platform labels follow the active client locale, not the configuration's data.
    ui_lang = (context or {}).get("ui_lang")
    if not ui_lang:
        try:
            from flask_babel import get_locale
            ui_lang = get_locale()
        except Exception:
            ui_lang = "en"
    is_ru = str(ui_lang or "en").lower().startswith("ru")

    def ui(ru: str, en: str) -> str:
        return escape(ru if is_ru else en)

    rows = _coerce_layout(layout)
    ctx_target = (context or {}).get("target") or {}

    def ctx_attr() -> str:
        attrs = []
        if "repo_id" in ctx_target:
            attrs.append(f'data-nl-repo="{escape(str(ctx_target.get("repo_id")))}"')
        if "class_name" in ctx_target:
            attrs.append(f'data-nl-class="{escape(str(ctx_target.get("class_name")))}"')
        if "node_id" in ctx_target:
            attrs.append(f'data-nl-node="{escape(str(ctx_target.get("node_id")))}"')
        return " " + " ".join(attrs) if attrs else ""

    out: List[str] = []
    out.append(f'<div class="nl-screen"{ctx_attr()}>')

    def render_inline(el: Any, *, parent_direction: Optional[str] = None) -> str:
        """Render one element into HTML.

        el may be:
          - dict (standard element)
          - str (shorthand text / title-value)
        """
        if isinstance(el, str):
            s = _resolve_vars(el, node_data)
            # "Title|Value" => horizontal row (value bold)
            if "|" in s:
                left, right = s.split("|", 1)
                return (
                    '<div class="nl-title-value">'
                    f'<span class="nl-tv-title">{escape(left.strip())}</span>'
                    f'<span class="nl-tv-value">{escape(right.strip())}</span>'
                    '</div>'
                )
            return f'<div class="nl-text">{escape(s)}</div>'

        if not isinstance(el, dict):
            return ""

        t = str(el.get("type") or "")
        extra_css = _weight_css(el, direction=parent_direction) if parent_direction in ("row", "column") else None
        style_attr = _style_attr(el, extra_css=extra_css)

        # Dependency-free indicators/charts shared with Android.  The canonical
        # JSON types are lower-case, but title-case aliases are accepted for
        # compatibility with the existing NodaLayout naming style.
        chart_type = t.lower()
        if chart_type in ("gauge", "pie", "bar", "line"):
            return _render_indicator_chart_html(chart_type, el, node_data, style_attr)

        # Container-based layout elements
        if t in ("HorizontalLayout", "VerticalLayout"):
            direction = "row" if t == "HorizontalLayout" else "column"
            children = el.get("value") or []
            if not isinstance(children, list):
                children = []
            items = "".join(render_inline(ch, parent_direction=direction) for ch in children if isinstance(ch, (dict, str)))
            return f'<div class="nl-container nl-{direction}"{style_attr}>{items}</div>'

        if t in ("HorizontalScroll", "VerticalScroll"):
            axis = "x" if t == "HorizontalScroll" else "y"
            children = el.get("value") or []
            if not isinstance(children, list):
                children = []
            items = "".join(render_inline(ch) for ch in children if isinstance(ch, (dict, str)))
            return f'<div class="nl-scroll nl-scroll-{axis}"{style_attr}>{items}</div>'

        if t == "Card":
            # Card.value may be row-based (2D) or a list of dicts (1D)
            cv = el.get("value") or []
            card_inner = ""
            if isinstance(cv, list) and cv and all(isinstance(r, list) for r in cv):
                card_inner = render_nodalayout_html(cv, node_data, assets_base_dir=assets_base_dir, context=context)
            elif isinstance(cv, list):
                card_inner = "".join(render_inline(ch) for ch in cv if isinstance(ch, (dict, str)))
            elif isinstance(cv, dict):
                card_inner = render_inline(cv)
            svg_uri = _layout_svg_uri(el.get("svg"))
            if svg_uri:
                position = str(el.get("image_position") or "left").lower()
                if position not in ("left", "right", "top", "bottom"):
                    position = "left"
                try:
                    svg_size = max(12, min(256, int(el.get("svg_size") or 36)))
                except (ValueError, TypeError):
                    svg_size = 36
                image = (f'<img class="nl-card-svg" width="{svg_size}" height="{svg_size}" '
                         f'src="{escape(svg_uri)}" alt="" aria-hidden="true" />')
                inner = f'<div class="nl-card-content">{card_inner}</div>'
                card_inner = (image + inner if position in ("left", "top") else inner + image)
                return (f'<div class="nl-card nl-card-icon nl-card-icon-{position}"{style_attr}>'
                        f'{card_inner}</div>')
            return f'<div class="nl-card"{style_attr}>{card_inner}</div>'

        # Tabs / Tab
        # Schema (as in TT):
        # {"type":"Tabs","value":[{"type":"Tab","id":"my_tab_1","caption":"My tab 1","layout": ...}]}.
        # Note: some configs may contain a typo "layput" instead of "layout".
        if t == "Tabs":
            # Tabs should behave like a full-size container by default (match_parent).
            # IMPORTANT: when Tabs are placed inside flex-containers (HorizontalLayout/VerticalLayout),
            # plain width:100% is not always enough because the flex item may shrink to content.
            # Force a "take the whole line" flex-basis when parent is row/column.
            tabs_extra_css: List[str] = []
            if parent_direction in ("row", "column"):
                tabs_extra_css.extend(["flex:1 1 100%", "min-width:0"])
            merged_extra = []
            if isinstance(extra_css, list):
                merged_extra.extend(extra_css)
            merged_extra.extend(tabs_extra_css)
            style_attr = _style_attr(el, extra_css=merged_extra or None, default_full_width=True, default_full_height=True)
            tabs_any = el.get("value") or []
            if not isinstance(tabs_any, list):
                tabs_any = []

            # Build a stable (but unique enough) prefix for nested tabs.
            tabs_id = str(el.get("id") or "tabs")
            # Python hash() is salted per worker. Use a deterministic digest so
            # the active tab survives a refresh handled by another worker.
            tab_key = json.dumps([tabs_id, str(ctx_target.get("node_id") or "")], ensure_ascii=False)
            digest = hashlib.sha256(tab_key.encode("utf-8")).hexdigest()[:10]
            prefix = f"nl-tabs-{tabs_id}-{digest}"

            # Determine active tab
            active_id = str(el.get("active") or "").strip()
            if not active_id and tabs_any:
                for tt in tabs_any:
                    if isinstance(tt, dict) and (tt.get("id") or ""):
                        active_id = str(tt.get("id"))
                        break

            nav_parts: List[str] = []
            pane_parts: List[str] = []

            for idx, tab in enumerate(tabs_any):
                if not isinstance(tab, dict):
                    continue
                if str(tab.get("type") or "") not in ("Tab", "", None):
                    # Allow "Tab" but don't hard-fail for missing type.
                    pass
                tid = str(tab.get("id") or f"tab_{idx}")
                caption = _resolve_vars(str(tab.get("caption") or tid), node_data)
                pane_id = f"{prefix}-{escape(tid)}"
                is_active = (tid == active_id) or (idx == 0 and not active_id)
                btn_cls = "nav-link" + (" active" if is_active else "")
                pane_cls = "tab-pane fade" + (" show active" if is_active else "")

                nav_parts.append(
                    f'<li class="nav-item" role="presentation">'
                    f'<button class="{btn_cls}" data-bs-toggle="tab" data-bs-target="#{pane_id}" '
                    f'type="button" role="tab" aria-controls="{pane_id}" aria-selected="{"true" if is_active else "false"}">'
                    f'{escape(caption)}'
                    f'</button></li>'
                )

                tab_layout = tab.get("layout")
                if tab_layout is None:
                    tab_layout = tab.get("layput")
                inner = ""
                if tab_layout is not None:
                    try:
                        inner = render_nodalayout_html(tab_layout, node_data, assets_base_dir=assets_base_dir, context=context)
                    except Exception:
                        inner = '<div class="nl-text text-muted">layout error</div>'
                pane_parts.append(f'<div class="{pane_cls}" id="{pane_id}" role="tabpanel">{inner}</div>')

            nav_html = '<ul class="nav nav-tabs" role="tablist">' + "".join(nav_parts) + "</ul>"
            panes_html = '<div class="tab-content nl-tabs-content">' + "".join(pane_parts) + "</div>"
            return f'<div class="nl-tabs"{style_attr}>{nav_html}{panes_html}</div>'

        if t == "Text":
            raw_tpl = el.get("value")
            txt = _resolve_vars(str(raw_tpl or ""), node_data)
            #allow_html = bool(el.get("html") or el.get("allow_html"))
            allow_html =True
            tpl = _tpl_attr("text", raw_tpl)
            html_flag = ' data-nl-allow-html="1"' if allow_html else ""
            return f'<div class="nl-text"{style_attr}{tpl}{html_flag}>{txt if allow_html else escape(txt)}</div>'

        if t == "NodeLink":
            raw_tpl = el.get("value")
            txt = _resolve_node_link_text(el, node_data, context)
            tpl = _tpl_attr("text", raw_tpl)
            link_resolver = (context or {}).get("get_system_user_link")
            href = link_resolver(_resolve_link_value(raw_tpl, node_data)) if link_resolver else ""
            if href:
                return f'<a class="nl-text nl-node-link"{style_attr}{tpl} href="{escape(href, quote=True)}">{escape(txt)}</a>'
            return f'<div class="nl-text nl-node-link"{style_attr}{tpl}>{escape(txt)}</div>'

        if t == "DataSetLink" or t == "DatasetLink":
            raw_tpl = el.get("value")
            txt = _resolve_dataset_link_text(el, node_data, context)
            tpl = _tpl_attr("text", raw_tpl)
            return f'<div class="nl-text nl-dataset-link"{style_attr}{tpl}>{escape(txt)}</div>'

        if t == "HTML":
            raw_tpl = el.get("value")
            html = _resolve_vars(str(raw_tpl or ""), node_data)
            tpl = _tpl_attr("html", raw_tpl)
            return f'<div class="nl-html"{style_attr}{tpl} data-nl-allow-html="1">{html}</div>'

        if t == "CodeFrame":
            # Web-client only: editable Python handler/function body.
            # Server endpoints additionally enforce admin + local-repo access.
            if not bool((context or {}).get("is_admin")):
                return ''
            ref = str(el.get("value") or el.get("method") or "").strip()
            if not ref:
                return '<div class="alert alert-warning small mb-0">CodeFrame: value is empty</div>'
            caption = str(el.get("caption") or ref)
            try:
                ref_b64 = base64.urlsafe_b64encode(ref.encode("utf-8")).decode("ascii")
            except Exception:
                ref_b64 = ""
            rows = int(el.get("rows") or 8) if str(el.get("rows") or "").strip().isdigit() else 8
            # Code editor should normally occupy the whole available row.
            style_attr = _style_attr(el, extra_css=extra_css, default_full_width=True)
            min_height = max(160, min(max(6, min(rows, 32)) * 22, 720))
            return (
                f'<div class="nl-codeframe"{style_attr} data-nl-codeframe="1" data-code-ref-b64="{escape(ref_b64)}">'
                f'<div class="nl-codeframe-head">'
                f'<div><div class="fw-semibold">{escape(caption)}</div>'
                f'<div class="text-muted small">Python handler: {escape(ref)}</div></div>'
                f'<div class="d-flex gap-2"><button type="button" class="btn btn-sm btn-outline-secondary" data-codeframe-action="load">Load</button>'
                f'<button type="button" class="btn btn-sm btn-primary" data-codeframe-action="save">Save</button></div>'
                f'</div>'
                f'<div class="nl-codeframe-editor-wrap" data-codeframe-min-height="{min_height}">'
                f'<pre class="nl-codeframe-highlight language-python" aria-hidden="true"><code class="language-python"></code></pre>'
                f'<textarea class="nl-codeframe-editor" spellcheck="false" autocomplete="off" autocorrect="off" autocapitalize="off"></textarea>'
                f'</div>'
                f'<div class="text-muted small mt-1" data-codeframe-status></div>'
                f'</div>'
            )

        if t in ("Divider", "Separator"):
            return f'<hr class="nl-divider"{style_attr} aria-hidden="true" />'

        if t == "VerticalDivider":
            # A vertical rule stretches beside other elements in a horizontal
            # row; when used alone it has a small intrinsic height.  Unlike
            # Divider it must never claim the full row width.
            return f'<div class="nl-vertical-divider"{style_attr} aria-hidden="true"></div>'

        if t == "Picture":
            raw_tpl = el.get("value")
            svg_src = _layout_svg_uri(el.get("svg"))
            editable = _truthy(el.get("editable")) and not svg_src
            key = str(raw_tpl)[1:] if isinstance(raw_tpl, str) and raw_tpl.startswith("@") else str(el.get("id") or "")
            editable = editable and bool(key)
            raw = str(node_data[key] or "") if editable and key in node_data else _resolve_vars(str(raw_tpl or ""), node_data)
            src = svg_src or _picture_src_for_element(el, raw, node_data, assets_base_dir)
            alt = escape(str(el.get("caption") or ""))
            cover = _truthy(el.get("cover"))
            fit = str(el.get("fit") or "").lower()
            fit_mode = fit if fit in ("contain", "cover") else ("cover" if cover else "contain")
            width = el.get("width")
            height = el.get("height")
            wstyle = f'width:{int(width)}px;' if isinstance(width, (float, int)) and width > 0 else ''
            hstyle = f'height:{int(height)}px;' if isinstance(height, (float, int)) and height > 0 else ''
            # Width/height belong to the rounded Picture viewport, not the img.
            # Otherwise a 250x170 image overflows the same-sized editable frame
            # by its border and reveals squared-off image corners.
            pic_extra_css = ["display:block", f"object-fit:{fit_mode}", "object-position:center", "border-radius:inherit", "padding:0", "margin:0"]
            pic_style = _style_attr({k:v for k,v in el.items() if k not in ("width", "height")}, extra_css=pic_extra_css)
            tpl = _tpl_attr("src", raw_tpl) if not svg_src else ""
            image = (f'<img class="nl-picture"{pic_style}{tpl} src="{escape(src, quote=True)}" alt="{alt}" loading="lazy"/>'
                     if src else '<span class="nl-picture-placeholder"><i class="bi bi-image"></i></span>')
            # An actual photo opens at its native resolution. Edit controls stay outside the link.
            if src and not svg_src and not str(src).startswith('data:'):
                image = (f'<a class="nl-picture-open" href="{escape(src, quote=True)}" '
                         f'target="_blank" rel="noopener noreferrer" title="Open original image">{image}</a>')
            frame_class = 'nl-layout-picture has-dimensions' if (wstyle or hstyle) else 'nl-layout-picture'
            if editable:
                buttons = (f'<span class="nl-picture-actions">'
                           f'<button type="button" data-nl-picture-change="1" title="Replace image" aria-label="Replace image">{_nl_media_icon("edit")}</button>'
                           f'<button type="button" data-nl-picture-delete="1" title="Delete image" aria-label="Delete image">{_nl_media_icon("delete")}</button>'
                           '</span>')
                picture_sync = "s3" if _element_s3_enabled(el, node_data) else "server"
                return (f'<div class="{frame_class} is-editable" data-nl-picture-field="{escape(key)}" '
                        f'data-nl-picture-sync="{picture_sync}" '
                        f'style="{wstyle}{hstyle}">{image}{buttons}' 
                        '<input type="file" accept="image/*" data-nl-picture-input hidden /></div>')
            return f'<div class="{frame_class}" style="{wstyle}{hstyle}">{image}</div>'

        if t == "Files":
            raw_field = el.get("value")
            field = raw_field[1:] if isinstance(raw_field, str) and raw_field.startswith("@") else str(el.get("id") or "")
            editable = _truthy(el.get("editable")) and bool(field)
            items = _nl_files(node_data[field] if editable and field in node_data else _nl_value(el, node_data))
            cls = ' nl-files-editable' if editable else ''
            controls = (f'<button type="button" class="nl-files-add" data-nl-files-add="1" title="Add file" aria-label="Add file">{_nl_media_icon("add")}</button>' if editable else '')
            initial = escape(json.dumps(items, ensure_ascii=False), quote=True)
            parts = [f'<div class="nl-files{cls}" data-nl-files-field="{escape(field)}" '
                     f'data-nl-files-initial="{initial}" data-nl-files-sync="{escape(str(el.get("sync") or "server"))}"{style_attr}>',
                     f'<div class="nl-files-head"><span>{escape(str(el.get("caption") or ""))}</span>{controls}</div>']
            for i, item in enumerate(items):
                name = str(item.get("name") or item.get("filename") or "")
                ref = str(item.get("url") or item.get("uri") or item.get("path") or "")
                name = name or os.path.basename(ref.split("?", 1)[0]) or "File"
                descr = str(item.get("description") or "")
                href = _nl_file_href(item, ctx_target)
                icon = _nl_file_icon(name)
                state = str(item.get("sync_status") or item.get("sync") or "").lower()
                if state not in ("pending", "uploading", "error", "synced", "local", "cached"):
                    state = "synced" if str(item.get("storage") or "").lower() in ("server", "flask", "s3") or href else "local"
                # "synced" means uploaded, NOT available offline. The browser
                # cannot infer Android pinned-cache state from a public URL.
                offline = _truthy(item.get("offline_available")) or state == "cached"
                indicator_title = "Available offline" if offline else (
                    "Upload failed" if state == "error" else "Not cached offline")
                indicator_cls = "is-offline" if offline else ("is-error" if state == "error" else "")
                status_icon = _nl_media_icon("offline", "nl-file-offline " + indicator_cls)
                size_label = _nl_file_size(item.get("size"))
                name_text = f'<span class="nl-file-name">{escape(name)}</span>'
                if href:
                    name_text = (f'<a class="nl-file-open" href="{escape(href, quote=True)}" '
                                 f'target="_blank" rel="noopener noreferrer">{name_text}</a>')
                inline_status = (f'<span class="nl-file-status" title="{escape(indicator_title)}" '
                                 f'aria-label="{escape(indicator_title)}">{status_icon}</span>')
                buttons = (f'<button type="button" class="nl-files-delete" data-nl-files-delete="{i}" '
                           f'title="Remove attachment" aria-label="Remove attachment">{_nl_media_icon("delete")}</button>'
                           if editable else '')
                file_ext = name.lower().rsplit(".", 1)[-1]
                file_kind = "pdf" if file_ext == "pdf" else "document"
                file_color_class = ("nl-file-pdf" if file_ext == "pdf" else
                                    "nl-file-sheet" if file_ext in ("xls", "xlsx", "csv") else
                                    "nl-file-doc" if file_ext in ("doc", "docx", "rtf") else "nl-file-generic")
                left_icon = _nl_media_icon(file_kind, "nl-file-type-icon " + file_color_class)
                parts.append(f'<div class="nl-file-row">{left_icon}'
                             f'<div class="nl-file-body"><div class="nl-file-title">{name_text}{inline_status}</div>'
                             f'<span class="nl-file-description">{escape(descr or size_label)}</span></div>'
                             f'{buttons}</div>')
            if not items:
                parts.append('<div class="nl-files-empty">No files</div>')
            parts.append('<input type="file" multiple data-nl-files-input hidden /></div>')
            return "".join(parts)

        if t in ("Map", "ExtensionMapPoints"):
            fid = str(el.get("id") or "").strip()
            points = _nl_value(el, node_data)
            if points is None and fid:
                points = node_data.get(fid)
            if isinstance(points, str):
                try:
                    points = json.loads(points)
                except (ValueError, TypeError):
                    points = []
            if not isinstance(points, list):
                points = []
            try:
                height = max(120, min(1200, int(el.get("height") or 300)))
            except (TypeError, ValueError):
                height = 300
            config = {'points': points, 'center': el.get('center'), 'zoom': el.get('zoom', 10)}
            serialized = escape(json.dumps(config, ensure_ascii=False), quote=True)
            edit = '1' if t == 'ExtensionMapPoints' else '0'
            raw_value = el.get('value')
            path = raw_value[1:] if isinstance(raw_value, str) and raw_value.startswith('@') else fid
            return (f'<div class="nl-map" data-nl-map="1" data-nl-map-id="{escape(fid, quote=True)}" '
                    f'data-nl-map-path="{escape(path, quote=True)}" '
                    f'data-nl-map-edit="{edit}" data-nl-map-config="{serialized}" '
                    f'style="width:100%;height:{height}px" aria-label="Map"></div>')

        if t == "ExtensionTags":
            # One shared node-level _tags array; field id is layout-only.
            raw_tags = node_data.get("_tags") if isinstance(node_data, dict) else []
            pills = []
            for tag in raw_tags if isinstance(raw_tags, list) else []:
                name = str(tag.get("id") or tag.get("name") or "") if isinstance(tag, dict) else str(tag)
                if name.strip():
                    pills.append(f'<span class="nl-ext-tag-pill" data-nl-ext-tag="{escape(name.strip())}" '
                                 f'title="Long press / right-click to remove">{escape(name.strip())}</span>')
            return ('<div class="nl-ext-tags" data-nl-extension-tags="1">'
                    + '<div class="nl-ext-tags-list">' + ''.join(pills) + '</div>'
                    + '<button class="nl-ext-tag-add" type="button" aria-label="Add tag" title="Add tag">'
                    + '<i class="bi bi-tag-fill"></i><span class="nl-ext-tag-plus">+</span></button></div>')

        if t == "ExtensionGeoTag":
            # Match the Android ExtensionGeoTag representation: one string in
            # node._data[field_id], formatted as "lat, lon" (7 decimal places).
            # This is a plain coordinate field: no map or browser geolocation.
            fid = str(el.get("id") or "").strip()
            value = str(node_data.get(fid) or "").strip() if fid else ""
            caption = str(el.get("caption") or "").strip()
            label = (f'<div class="nl-label">{escape(caption)}</div>'
                     if el.get("extension_show_caption") and caption else "")
            display = "◉  " + value if value else "◉  lat: —   lon: —"
            return (
                f'<div class="nl-extension-geotag" data-nl-extension-geotag="1" '
                f'data-nl-geotag-id="{escape(fid)}"{style_attr}>'
                f'{label}<button class="nl-extension-geotag-value" type="button" '
                f'aria-label="Edit coordinates" title="Edit coordinates">'
                f'{escape(display)}</button></div>'
            )

        if t == "ExtensionPicture":
            # Editable picture used by client-created extension fields.  The
            # browser-side editor binds the file input and stores the selected
            # image in the same data field as Android.
            fid = str(el.get("id") or "").strip()
            raw = node_data.get(fid, "") if fid else ""
            src = ""
            if raw not in (None, ""):
                src = _picture_src_for_element(el, str(raw), node_data, assets_base_dir)
            h = el.get("height") or 180
            try:
                h = max(72, int(h))
            except Exception:
                h = 180
            cap = str(el.get("caption") or fid or "Image")
            img = (
                f'<img class="nl-extension-picture-img" src="{escape(src)}" alt="{escape(cap)}" '
                f'style="display:{"block" if src else "none"};max-width:100%;max-height:{h}px;object-fit:{"cover" if _truthy(el.get("cover")) else "contain"}"/>'
            )
            empty = f'<span class="nl-extension-picture-empty" style="display:{"none" if src else "inline-flex"}">＋</span>'
            return (
                f'<div class="nl-extension-picture" data-nl-extension-picture="1" data-path="{escape(fid)}" '
                f'data-id="{escape(fid)}"{style_attr}>'
                f'{img}{empty}'
                f'<input class="nl-extension-picture-file" type="file" accept="image/*" data-path="{escape(fid)}" hidden/>'
                f'</div>'
            )

        if t == "ImageSlider":
            # value:
            # - ["file1.png", "file2.png"]
            # - "@pic_files" -> node_data["pic_files"] as list
            raw_val = el.get("value")
            files_any: Any = raw_val
            if isinstance(raw_val, str):
                s = raw_val.strip()
                if s.startswith("@"):  # @var
                    files_any = node_data.get(s[1:])
                elif s.startswith("["):
                    try:
                        files_any = json.loads(s)
                    except Exception:
                        files_any = []

            files: List[str] = []
            if isinstance(files_any, list):
                for x in files_any:
                    if x is None:
                        continue
                    files.append(str(x))
            elif isinstance(files_any, str) and files_any.strip():
                # allow single file string
                files = [files_any.strip()]

            # captions: optional list, can be resolved via @
            caps_any: Any = el.get("captions")
            if isinstance(caps_any, str) and caps_any.strip().startswith("@"):  # @var
                caps_any = node_data.get(caps_any.strip()[1:])
            captions: List[str] = []
            if isinstance(caps_any, list):
                captions = ["" if c is None else str(c) for c in caps_any]

            cover = bool(el.get("cover"))
            fit_mode = "cover" if cover else "contain"

            wv = el.get("width")
            hv = el.get("height")
            constrained = isinstance(wv, (int, float)) and wv > 0 and isinstance(hv, (int, float)) and hv > 0

            slider_extra_css: List[str] = []
            if constrained or cover:
                slider_extra_css.append("overflow:hidden")
                # help flex layouts: don't overflow due to carousel internals
                slider_extra_css.append("min-width:0")

            style_attr = _style_attr(el, extra_css=slider_extra_css)

            # build carousel
            sid_base = str(el.get("id") or "imgslider")
            sid = f"nl_imgslider_{re.sub(r'[^A-Za-z0-9_-]', '_', sid_base)}_{abs(hash('|'.join(files))) % 100000}"

            slides: List[str] = []
            indicators: List[str] = []
            slide_idx = 0

            # If constrained, force carousel internals to fill wrapper.
            inner_style = ' style="height:100%"' if constrained or cover else ""
            item_style = ' style="height:100%"' if constrained or cover else ""
            img_style = f' style="display:block;width:100%;height:100%;object-fit:{fit_mode}"' if constrained or cover else ""

            for i, f in enumerate(files):
                src = _picture_src_for_element(el, _resolve_vars(str(f or ""), node_data), node_data, assets_base_dir)
                if not src:
                    continue
                is_active = (len(slides) == 0)
                act_cls = " active" if is_active else ""

                cap = captions[i] if i < len(captions) else ""
                cap_html = f'<div class="carousel-caption d-none d-md-block"><div class="nl-imageslider-cap">{escape(cap)}</div></div>' if cap else ""

                indicators.append(
                    f'<button type="button" data-bs-target="#{escape(sid)}" data-bs-slide-to="{slide_idx}"'
                    + (" class=\"active\" aria-current=\"true\"" if is_active else "")
                    + f' aria-label="Slide {i+1}"></button>'
                )
                slides.append(
                    f'<div class="carousel-item{act_cls}"{item_style}>'
                    f'<img class="d-block w-100 nl-imageslider-img" src="{escape(src)}" alt="{escape(cap) if cap else ""}"{img_style}>' 
                    f'{cap_html}'
                    f'</div>'
                )
                slide_idx += 1

            if not slides:
                return f'<div class="nl-imageslider nl-empty"{style_attr}></div>'

            return (
                f'<div id="{escape(sid)}" class="carousel slide nl-imageslider" data-bs-ride="carousel"{style_attr}>'
                f'<div class="carousel-indicators">' + "".join(indicators) + '</div>'
                f'<div class="carousel-inner"{inner_style}>' + "".join(slides) + '</div>'
                f'<button class="carousel-control-prev" type="button" data-bs-target="#{escape(sid)}" data-bs-slide="prev">'
                f'<span class="carousel-control-prev-icon" aria-hidden="true"></span>'
                f'<span class="visually-hidden">Previous</span>'
                f'</button>'
                f'<button class="carousel-control-next" type="button" data-bs-target="#{escape(sid)}" data-bs-slide="next">'
                f'<span class="carousel-control-next-icon" aria-hidden="true"></span>'
                f'<span class="visually-hidden">Next</span>'
                f'</button>'
                f'</div>'
            )

        if t == "PictureGallery":
            raw_val = el.get("value")
            files_any: Any = raw_val
            if isinstance(raw_val, str):
                s = raw_val.strip()
                if s.startswith("@"):  # @var
                    files_any = node_data.get(s[1:])
                elif s.startswith("["):
                    try:
                        files_any = json.loads(s)
                    except Exception:
                        files_any = []

            files: List[str] = []
            if isinstance(files_any, list):
                files = [str(x) for x in files_any if x not in (None, "")]
            elif isinstance(files_any, str) and files_any.strip():
                files = [files_any.strip()]

            cols = int(el.get("columns") or el.get("cols") or 3)
            cols = max(1, min(cols, 12))
            gap = int(el.get("gap") or 8)
            cover = bool(el.get("cover", True))
            fit_mode = "cover" if cover else "contain"
            gallery_css = [
                "display:grid",
                f"grid-template-columns:repeat({cols},minmax(0,1fr))",
                f"gap:{gap}px",
                "min-width:0",
            ]
            style_attr = _style_attr(el, extra_css=gallery_css)
            img_h = el.get("itemHeight") or el.get("item_height") or 140

            items: List[str] = []
            for f in files:
                src = _picture_src_for_element(el, _resolve_vars(str(f or ""), node_data), node_data, assets_base_dir)
                if not src:
                    continue
                items.append(
                    f'<a class="nl-picturegallery-item" href="{escape(src)}" target="_blank" '
                    f'style="display:block;position:relative;overflow:hidden;border-radius:6px;min-width:0">'
                    f'<span class="spinner-border spinner-border-sm text-secondary" role="status" style="position:absolute;left:50%;top:50%;z-index:1"></span>'
                    f'<img src="{escape(src)}" loading="lazy" onload="this.previousElementSibling.style.display=\'none\'" onerror="this.previousElementSibling.style.display=\'none\'" '
                    f'style="display:block;width:100%;height:{int(img_h)}px;object-fit:{fit_mode}" alt=""/>'
                    f'</a>'
                )
            if not items:
                return f'<div class="nl-picturegallery nl-empty"{style_attr}></div>'
            return f'<div class="nl-picturegallery"{style_attr}>' + "".join(items) + '</div>'

        # Reactive: one logical calculated field.  The formula lives in the
        # server-side Reactive sidecar, while node_data[id] is the cached value.
        # Editing is handled by the node form JS so the element remains useful in
        # ordinary/static NodaLayout JSON without special handlers.
        if t == "Reactive":
            fid = str(el.get("id") or "").strip() or "reactive"
            caption_raw = _resolve_vars(str(el.get("caption") or fid), node_data)
            value = node_data.get(fid)
            if value is None:
                display = ""
            elif isinstance(value, (dict, list)):
                try:
                    display = json.dumps(value, ensure_ascii=False)
                except Exception:
                    display = str(value)
            else:
                display = str(value)
            default_formula = el.get("default_formula", el.get("formula", ""))
            default_formula = "" if default_formula is None else str(default_formula)
            async_mode = _truthy(el.get("async", el.get("async_mode", False)))
            readonly_when = el.get("readonly_when")
            if isinstance(readonly_when, str) and readonly_when.startswith("@"):
                readonly_when = node_data.get(readonly_when[1:])
            editable = not (_truthy(el.get("readonly", False)) or _truthy(readonly_when))
            inline_editable = _truthy(el.get("inline_editable", False)) and editable
            formula_editable_when = el.get("formula_editable_when")
            if isinstance(formula_editable_when, str) and formula_editable_when.startswith("@"):
                formula_editable_when = node_data.get(formula_editable_when[1:])
            formula_editable = editable or _truthy(formula_editable_when)
            inline_value_style = (
                ' style="text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums;"'
                if (context or {}).get("inline_node_row") and not inline_editable else ""
            )
            reactive_states = (context or {}).get("reactive_states") or {}
            reactive_state = reactive_states.get(fid, {}) if isinstance(reactive_states, dict) else {}
            reactive_status = str((reactive_state or {}).get("status") or "").strip()
            reactive_error = str((reactive_state or {}).get("error") or "")
            label_html = (f'<div class="nl-label">{escape(caption_raw)}</div>'
                          if caption_raw and _truthy(el.get("show_caption", True)) else "")
            edit_html = (
                '<button type="button" class="nl-reactive-edit" data-nl-reactive-edit="1" '
                'title="Edit formula" aria-label="Edit formula" '
                'style="border:0!important;background:transparent!important;box-shadow:none!important;padding:2px;width:28px;height:28px;">'
                '<svg viewBox="0 0 24 24" width="18" height="18" aria-hidden="true" focusable="false" '
                'style="display:block;margin:auto;fill:none;stroke:currentColor;stroke-width:2;stroke-linecap:round;stroke-linejoin:round">'
                '<path d="M12 20h9"/><path d="M16.5 3.5a2.12 2.12 0 0 1 3 3L7 19l-4 1 1-4Z"/>'
                '</svg></button>'
                if formula_editable else ""
            )
            edit_slot_html = edit_html or (
                '<span class="nl-reactive-edit-slot" aria-hidden="true"></span>'
                if (context or {}).get("inline_node_row") else ""
            )
            reactive_ctx = []
            if ctx_target.get("repo_id") is not None:
                reactive_ctx.append(f'data-nl-reactive-repo="{escape(str(ctx_target.get("repo_id")))}"')
            if ctx_target.get("class_name") is not None:
                reactive_ctx.append(f'data-nl-reactive-class="{escape(str(ctx_target.get("class_name")))}"')
            if ctx_target.get("node_id") is not None:
                reactive_ctx.append(f'data-nl-reactive-node="{escape(str(ctx_target.get("node_id")))}"')
            reactive_ctx_attr = (" " + " ".join(reactive_ctx)) if reactive_ctx else ""
            state_attr = f' data-reactive-status="{escape(reactive_status)}"' if reactive_status else ""
            error_html = (f'<div class="nl-reactive-error" data-nl-reactive-inline-error="1">{escape(reactive_error)}</div>'
                          if reactive_status == "error" and reactive_error else
                          '<div class="nl-reactive-error" data-nl-reactive-inline-error="1" hidden></div>')
            return (
                f'<div class="nl-field nl-reactive" data-nl-reactive="1" '
                f'data-nl-reactive-field="{escape(fid)}" '
                f'data-nl-reactive-default="{escape(default_formula)}" '
                f'data-nl-reactive-async="{1 if async_mode else 0}"{reactive_ctx_attr}{state_attr}{style_attr}>'
                f'{label_html}'
                f'<div class="nl-reactive-line">'
                +(f'<input class="nl-reactive-value nl-reactive-value-input" type="number" step="any" '
                   f'data-nl-reactive-value="1" data-nl-reactive-value-input="1" value="{escape(display)}" aria-label="{escape(caption_raw or fid)}"/>'
                   if inline_editable else
                   f'<div class="nl-reactive-value" data-nl-reactive-value="1"{inline_value_style}>{escape(display)}</div>')+
                f'<span class="nl-reactive-status" data-nl-reactive-status="1"></span>'
                f'{edit_slot_html}'
                f'</div>'
                f'{error_html}'
                f'<div class="nl-reactive-editor" data-nl-reactive-editor="1" hidden></div>'
                f'</div>'
            )

                # NodeInput (readonly input + pick button, value is "Class$Id")
        if t == "NodeInput":
            nid = str(el.get("id") or "").strip() or "node_input"
            iid = escape(nid)
            path = escape(nid)

            caption_raw = _resolve_vars(str(el.get("caption") or ""), node_data)
            # Client-extension fields are intentionally "document-like": the
            # caption is hidden by default and is shown only when the user
            # explicitly enables the T option, matching Android.
            if el.get("extension_field"):
                show_label = bool(el.get("extension_show_caption") and caption_raw.strip())
            else:
                show_label = bool(caption_raw.strip())
            label_html = f'<div class="nl-label">{escape(caption_raw)}</div>' if show_label else ""

            # what to show in the readonly field: prefer <id>_view, else value
            view_key = f"{nid}_view"
            display = node_data.get(view_key)
            display_value = el.get("display_value")
            if isinstance(display_value, str) and display_value.startswith("@"):
                display_value = node_data.get(display_value[1:])
            if display_value not in (None, ""):
                display = display_value
            raw_val = el.get("value")
            raw_ref = _resolve_link_value(raw_val, node_data).strip()
            # A legacy companion view may itself contain Class$id while the
            # value contains config$Class$id. Treat both as unresolved.
            if display is None or _looks_like_node_uid(display, str(el.get("dataset") or "")):
                display = None
                if raw_ref:
                    get_node_view_fn = (context or {}).get("get_node_view")
                    if callable(get_node_view_fn):
                        try:
                            resolved = get_node_view_fn(raw_ref)
                            if resolved not in (None, "") and not _looks_like_node_uid(resolved, str(el.get("dataset") or "")):
                                display = resolved
                        except Exception:
                            display = None
                if display is None:
                    if isinstance(raw_val, str) and raw_val.startswith("@"):
                        display = node_data.get(raw_val[1:], "")
                    else:
                        display = _resolve_vars(str(raw_val or ""), node_data)
            display = "" if display is None else str(display)

            # dataset can be:
            # - string: class name
            # - list: uid list like Table nodes_source (["Class$Id", ...] or [{"_class":..,"_id":..}])
            ds = el.get("dataset")
            ds_kind = "none"
            ds_payload = ""
            if isinstance(ds, str) and ds.strip():
                ds_kind = "class"
                ds_payload = escape(ds.strip())
            elif isinstance(ds, list):
                ds_kind = "uids"
                try:
                    ds_payload = escape(json.dumps(ds, ensure_ascii=False))
                except Exception:
                    ds_payload = "[]"

            style_attr_input = _style_attr(el, extra_css=extra_css, default_full_width=True)
            inline_attr = ' data-nl-inline-node-picker="1"' if (context or {}).get("inline_node_row") else ""
            # button is wrap_content
            btn_style = _style_attr({"width": -2, "height": -2}, extra_css=None)

            return (
                f'<div class="nl-field nl-field-row">'
                f'{label_html}'
                f'<div class="nl-nodeinput" style="display:flex;gap:8px;align-items:center;flex:1 1 auto;min-width:0">'
                f'<input class="nl-input nl-nodeinput-text"{style_attr_input} '
                f'data-path="{path}" data-id="{iid}" data-nl-nodeinput="1" '
                f'readonly value="{escape(display)}" '
                f'placeholder="{escape(caption_raw) if el.get("extension_field") and not el.get("extension_show_caption") else ""}"/>'
                f'<button class="nl-button nl-nodeinput-btn"{btn_style} type="button" '
                f'data-nl-nodepick="1" data-nl-listener="{iid}"{inline_attr} '
                f'data-nl-ds-kind="{ds_kind}" data-nl-ds="{ds_payload}" '
                f'data-nl-index-name="{escape(str(el.get("index_name") or ""))}" '
                f'data-nl-index-value="{escape(str(el.get("index_value") or ""))}" '
                f'data-nl-groups-only="{1 if _truthy(el.get("groups_only", False)) else 0}">…</button>'
                f'<button class="nl-button nl-nodeinput-clear"{btn_style} type="button" '
                f'data-nl-clear="1" data-nl-clear-target="{iid}"{inline_attr}>×</button>'
                f'</div>'
                f'</div>'
            )

                # DatasetInput (readonly input + pick + clear, value is "dataset$Id")
        
        if t in ("DatasetInput", "DatasetField"):
            fid = str(el.get("id") or "").strip() or "dataset_field"
            iid = escape(fid)
            path = escape(fid)
            
            caption_raw = _resolve_vars(str(el.get("caption") or ""), node_data)
            show_label = bool(caption_raw.strip())
            label_html = f'<div class="nl-label">{escape(caption_raw)}</div>' if show_label else ""
            
            # Получаем значение для отображения
            display = ""
            raw_val = el.get("value")
            
            # 1. Пробуем получить view из node_data (<id>_view)
            view_key = f"{fid}_view"
            display = node_data.get(view_key)
            
            # 2. Если нет view, обрабатываем raw value
            if display is None:
                if isinstance(raw_val, str) and raw_val.startswith("@"):
                    # Переменная
                    var_name = raw_val[1:]
                    raw_val = node_data.get(var_name, "")
                
                raw_val_str = str(raw_val or "")
                
                # Если это UID формата "dataset$item_id", dataset уже есть в самом value.
                # Поэтому НЕ требуем el["dataset"] для отображения: иначе DatasetInput
                # в node_form показывает сырой "Catalog1$3".
                if raw_val_str:
                    ds_name = str(el.get("dataset") or "").strip()

                    # Если dataset в layout не задан, но value = "Dataset$Id",
                    # вытащим имя dataset прямо из значения. Это также помогает
                    # кнопке выбора/очистки сохранять корректный контекст.
                    if not ds_name and "$" in raw_val_str:
                        ds_name = raw_val_str.split("$", 1)[0].strip()

                    get_view_fn = (context or {}).get("get_dataset_item_view")
                    if callable(get_view_fn):
                        try:
                            display = get_view_fn(ds_name, raw_val_str)
                        except Exception:
                            display = raw_val_str
                    else:
                        display = raw_val_str
                else:
                    display = _resolve_vars(raw_val_str, node_data)
            
            display = "" if display is None else str(display)
            
            ds_name = str(el.get("dataset") or "").strip()
            if not ds_name:
                try:
                    cur_uid = str(node_data.get(fid) or "").strip()
                    if "$" in cur_uid:
                        ds_name = cur_uid.split("$", 1)[0].strip()
                except Exception:
                    pass
            
            style_attr_input = _style_attr(el, extra_css=extra_css, default_full_width=True)
            btn_style = _style_attr({"width": -2, "height": -2}, extra_css=None)
            
            # Всегда рендерим с кнопками для обоих типов
            return (
                f'<div class="nl-field nl-field-row">'
                f'{label_html}'
                f'<div class="nl-nodeinput" style="display:flex;gap:8px;align-items:center;flex:1 1 auto;min-width:0">'
                f'<input class="nl-input nl-datasetinput-text"{style_attr_input} '
                f'data-path="{path}" data-id="{iid}" data-nl-datasetinput="1" '
                f'readonly value="{escape(display)}"/>'
                f'<button class="nl-button nl-datasetinput-btn"{btn_style} type="button" '
                f'data-nl-datasetpick="1" data-nl-listener="{iid}" '
                f'data-nl-dataset-name="{escape(ds_name)}">…</button>'
                f'<button class="nl-button nl-datasetinput-clear"{btn_style} type="button" '
                f'data-nl-clear="1" data-nl-clear-target="{iid}">×</button>'
                f'</div>'
                f'</div>'
            )


        # A period binds two independent date fields, just like ordinary DATE inputs.
        if t == "Period":
            start = str(el.get("from_id") or "date_from").strip()
            end = str(el.get("to_id") or "date_to").strip()
            caption = _resolve_vars(str(el.get("caption") or ("Период" if is_ru else "Period")), node_data)
            def period_input(field, label):
                value = _resolve_vars(str(el.get("from_value" if field == start else "to_value") or ("@" + field)), node_data)
                attrs = ' data-nl-inline-node-field="1"' if (context or {}).get("inline_node_row") else ""
                return (f'<input class="nl-input nl-period-date" type="date" aria-label="{escape(label)}" '
                        f'data-path="{escape(field)}" data-id="{escape(field)}" data-nl-date="1"{attrs} '
                        f'value="{escape(value[:10])}"/>')
            options = [("", "Выбрать период", "Choose period"), ("all", "За всё время", "All time"),
                       ("today", "Сегодня", "Today"), ("week", "Эта неделя", "This week"),
                       ("month", "Этот месяц", "This month"), ("quarter", "Этот квартал", "This quarter"),
                       ("year", "Этот год", "This year")]
            opts = "".join(f'<option value="{key}">{ui(ru, en)}</option>' for key, ru, en in options)
            return (f'<div class="nl-period"{style_attr}><span class="nl-period-caption">{escape(caption)}</span>'
                    f'<div class="nl-period-controls">{period_input(start, "С" if is_ru else "From")}'
                    f'<span class="nl-period-separator">{ui("по", "to")}</span>'
                    f'{period_input(end, "По" if is_ru else "To")}'
                    f'<select class="nl-period-preset" aria-label="{ui("Выбрать период", "Choose period")}" title="{ui("Выбрать период", "Choose period")}">{opts}</select></div></div>')

        if t == "ToggleButtons":
            sid = str(el.get("id") or "toggle").strip()
            raw = el.get("value")
            current = _resolve_vars(str(raw if raw is not None else "@" + sid), node_data)
            ds = _layout_value(el.get("dataset") or [], node_data)
            ds = ds if isinstance(ds, list) else []
            caption = _resolve_vars(str(el.get("caption") or ""), node_data)
            options, buttons = [], []
            for item in ds:
                if not isinstance(item, dict) or item.get("_id") is None:
                    continue
                key = str(item["_id"]); label = str(item.get("_view", key))
                selected = key == current
                options.append(f'<option value="{escape(key)}"{" selected" if selected else ""}>{escape(label)}</option>')
                buttons.append(f'<button type="button" class="nl-toggle-button" data-nl-toggle-value="{escape(key)}" aria-pressed="{str(selected).lower()}">{escape(label)}</button>')
            if not any(isinstance(item, dict) and str(item.get("_id")) == current for item in ds):
                options.insert(0, '<option value="" selected hidden></option>')
            ds_json = escape(json.dumps(ds, ensure_ascii=False))
            attrs = ' data-nl-inline-node-field="1"' if (context or {}).get("inline_node_row") else ""
            caption_html = f'<span class="nl-label">{escape(caption)}</span>' if caption else ""
            group_class = "nl-toggle-group nl-toggle-separated" if el.get("separated") is True else "nl-toggle-group"
            return (f'<div class="nl-toggle-field"{style_attr}>'
                    f'{caption_html}'
                    f'<div class="{group_class}" role="group" aria-label="{escape(caption or sid)}">'
                    f'<select hidden data-id="{escape(sid)}" data-path="{escape(sid)}" data-nl-spinner="1" data-nl-dataset="{ds_json}"{attrs}>{"".join(options)}</select>'
                    f'{"".join(buttons)}</div></div>')

        # Inputs
        if t in ("Input", "TextInput"):
            path = escape(str(el.get("id") or ""))
            v = _resolve_vars(str(el.get("value") or ""), node_data)
            caption_raw = _resolve_vars(str(el.get("caption") or ""), node_data)
            ph = escape(caption_raw)
            iid = escape(str(el.get("id") or path))
            itype = str(el.get("input_type") or "").upper().strip()
            if itype == "DATE":
                # Android stores the ISO companion as <field>_d, including
                # when the display field itself is empty or localized.
                for candidate in (v, node_data.get(str(el.get("id") or "") + "_d"), node_data.get("_d" + str(el.get("id") or ""))):
                    match = re.match(r'^\s*(\d{4}-\d{2}-\d{2})', str(candidate or ''))
                    if match:
                        v = match.group(1)
                        break
                else:
                    v = ''
            events_attr = ' data-nl-events="1"' if el.get("events") else ""
            inline_field_attr = ' data-nl-inline-node-field="1"' if (context or {}).get("inline_node_row") else ""

            # Inputs default to full width in row-based string layouts (Android-like MATCH_PARENT)
            input_extra_css = list(extra_css or []) if isinstance(extra_css, list) else ([] if extra_css is None else [str(extra_css)])
            if el.get("extension_field") and not itype:
                if el.get("extension_bold"):
                    input_extra_css.append("font-weight:700")
                if el.get("extension_italic"):
                    input_extra_css.append("font-style:italic")
            style_attr_input = _style_attr(el, extra_css=input_extra_css or None, default_full_width=False)

            # Extension fields follow Android: their title is hidden until the
            # user enables the T option; caption still serves as placeholder.
            if el.get("extension_field"):
                show_label = bool(el.get("extension_show_caption") and caption_raw.strip())
            else:
                show_label = bool(caption_raw.strip())
            label_html = f'<div class="nl-label">{escape(caption_raw)}</div>' if show_label else ""

            if itype == "MULTILINE":
                textarea_cls = "nl-input nl-input-multiline"
                field_cls = "nl-field nl-field-col"
                # help height:100% work inside flex containers
                if isinstance(el.get("height"), (int, float)) and int(el.get("height")) == -1:
                    textarea_cls += " nl-input-fill"
                    field_cls += " nl-field-fill"
                return (
                    f'<div class="{field_cls}">'
                    f'{label_html}'
                    f'<textarea class="{textarea_cls}"{style_attr_input}{_tpl_attr("value", el.get("value"))}{_tpl_attr("placeholder", el.get("caption"))} '
                    f'data-path="{path}" data-id="{iid}"{events_attr}{inline_field_attr} '
                    f'placeholder="{ph}">{escape(v)}</textarea>'
                    f'</div>'
                )

            html_type = "text"
            if itype == "NUMBER":
                html_type = "number"
            elif itype == "PASSWORD":
                html_type = "password"
            elif itype == "DATE":
                html_type = "date"

            date_attr = ' data-nl-date="1"' if itype == "DATE" else ""
            return (
                f'<div class="nl-field nl-field-row">'
                f'{label_html}'
                f'<input class="nl-input"{style_attr_input}{_tpl_attr("value", el.get("value"))}{_tpl_attr("placeholder", el.get("caption"))} data-path="{path}" data-id="{iid}" '
                f'type="{html_type}"{events_attr}{date_attr}{inline_field_attr} '
                f'value="{escape(v)}" placeholder="{ph}"/>'
                f'</div>'
            )

        if t == "CheckBox":
            iid = escape(str(el.get("id") or "cb"))
            cap = _resolve_vars(str(el.get("caption") or ""), node_data)
            val = el.get("value")
            path = str(el.get("id") or "")
            if isinstance(val, str) and val.startswith("@"):
                val = node_data.get(val[1:])
                if not path:
                    path = val[1:] if isinstance(val, str) else str(el.get("id") or "")
            checked = " checked" if str(val).lower() in ("1", "true", "yes", "on") else ""
            events_attr = ' data-nl-events="1"' if el.get("events") else ""
            inline_field_attr = ' data-nl-inline-node-field="1"' if (context or {}).get("inline_node_row") else ""
            # data-path enables automatic _data sync; data-id is used as listener
            return (
                f'<label class="nl-check"{style_attr}>'
                f'<input type="checkbox" data-id="{iid}" data-path="{escape(path or str(el.get("id") or ""))}"{events_attr}{inline_field_attr}{checked}/> {escape(cap)}'
                f"</label>"
            )
                
        # Spinner (dropdown)
        if t == "Spinner":
            sid = str(el.get("id") or "").strip()
            if not sid:
                sid = "spinner"
            iid = escape(sid)

            # path is where selected _id is stored
            path = escape(sid)

            # caption (label)
            caption_raw = _resolve_vars(str(el.get("caption") or ""), node_data)
            # Client-extension fields are intentionally "document-like": the
            # caption is hidden by default and is shown only when the user
            # explicitly enables the T option, matching Android.
            if el.get("extension_field"):
                show_label = bool(el.get("extension_show_caption") and caption_raw.strip())
            else:
                show_label = bool(caption_raw.strip())
            label_html = f'<div class="nl-label">{escape(caption_raw)}</div>' if show_label else ""

            # dataset
            ds = el.get("dataset") or []
            if not isinstance(ds, list):
                ds = []

            # current value
            raw_val = el.get("value")
            cur = ""
            if isinstance(raw_val, str) and raw_val.startswith("@"):
                cur = str(node_data.get(raw_val[1:], "") or "")
            else:
                cur = _resolve_vars(str(raw_val or ""), node_data)

            # options
            opt_parts: List[str] = []
            for item in ds:
                if not isinstance(item, dict):
                    continue
                oid = str(item.get("_id") or "").strip()
                if not oid:
                    continue
                view = str(item.get("_view") or oid)
                sel = " selected" if oid == cur else ""
                opt_parts.append(
                    f'<option value="{escape(oid)}"{sel}>{escape(view)}</option>'
                )

            # store dataset on element for JS
            try:
                ds_json = escape(json.dumps(ds, ensure_ascii=False))
            except Exception:
                ds_json = "[]"

            events_attr = ' data-nl-events="1"' if el.get("events") else ""
            inline_field_attr = ' data-nl-inline-node-field="1"' if (context or {}).get("inline_node_row") else ""

            # Spinner sizing: same rules as Input
            style_attr_input = _style_attr(el, extra_css=extra_css, default_full_width=True)

            return (
                f'<div class="nl-field nl-field-row">'
                f'{label_html}'
                f'<select class="nl-input nl-spinner"{style_attr_input} '
                f'data-path="{path}" data-id="{iid}" '
                f'data-nl-spinner="1" data-nl-dataset="{ds_json}"{events_attr}{inline_field_attr}>'
                + "".join(opt_parts) +
                '</select>'
                '</div>'
            )

        if t == "Switch":
            iid = escape(str(el.get("id") or "sw"))
            raw_cap = el.get("caption")
            cap = _resolve_vars(str(raw_cap or ""), node_data)
            val = el.get("value")
            path = str(el.get("id") or "")
            if isinstance(val, str) and val.startswith("@"):
                val = node_data.get(val[1:])
            events_attr = ' data-nl-events="1"' if el.get("events") else ""
            checked = " checked" if str(val).lower() in ("1", "true", "yes", "on") else ""
            tpl = _tpl_attr("text", raw_cap)
            return (
                f'<label class="nl-switch"{style_attr}>'
                f'<span class="nl-switch-caption"{tpl}>{escape(cap)}</span>'
                f'<span class="nl-switch-control">'
                f'<input type="checkbox" data-id="{iid}" data-path="{escape(path or str(el.get("id") or ""))}"{events_attr}{checked}/>'
                f'<span class="nl-switch-slider"></span>'
                f'</span>'
                f'</label>'
            )

        # Active elements
        if t == "Button":
            raw_tpl = el.get("caption", el.get("value", "Button"))
            caption = _resolve_vars(str(raw_tpl), node_data)
            bid = escape(str(el.get("id") or "btn"))
            primary_class = " nl-button-primary" if el.get("primary") is True else ""
            # no match_parent in web: use wrap_content by default
            tpl = _tpl_attr("text", raw_tpl)
            return (
                f'<button class="nl-button{primary_class}"{style_attr} data-nl-click="1" data-nl-listener="{bid}" '
                f'type="button"{tpl}>{escape(caption)}</button>'
            )

        if t == "Table":
            return render_table(el, context)

        if t == "NodeChildren":
            return render_node_children(el)

        if t == "NodeRepeater":
            source = el.get("value") or []
            if isinstance(source, str) and source.startswith("@"):
                source = node_data.get(source[1:], []) if isinstance(node_data, dict) else []
            source = source if isinstance(source, list) else []
            row_layout = el.get("layout") or []
            group_field = str(el.get("group_field") or "").strip()
            fetch_data = (context or {}).get("node_data")
            target_base = dict((context or {}).get("target") or {})
            parts: List[str] = []
            last_group = None
            for ref in source:
                if not isinstance(ref, dict):
                    continue
                child_class = str(ref.get("class") or ref.get("_class") or "").strip()
                child_id = str(ref.get("id") or ref.get("_id") or "").strip()
                if not child_class or not child_id:
                    continue
                embedded_data = ref.get("data")
                child_data = dict(embedded_data) if isinstance(embedded_data, dict) else {}
                if not child_data and callable(fetch_data):
                    try:
                        child_data = fetch_data(child_class, child_id) or {}
                    except Exception:
                        child_data = {}
                child_data = dict(child_data) if isinstance(child_data, dict) else {}
                group_name = str(ref.get(group_field) or "").strip() if group_field else ""
                if group_name and group_name != last_group:
                    parts.append(f'<div class="nl-node-repeater-group">{escape(group_name)}</div>')
                    last_group = group_name
                row_context = dict(context or {})
                row_target = dict(target_base)
                row_target.update({"class_name": child_class, "node_id": child_id})
                row_context["target"] = row_target
                row_context["inline_node_row"] = True
                try:
                    row_data_attr = escape(json.dumps(child_data, ensure_ascii=False, separators=(",", ":")))
                except Exception:
                    row_data_attr = "{}"
                try:
                    inner = render_nodalayout_html(row_layout, child_data,
                                                   assets_base_dir=assets_base_dir, context=row_context)
                except Exception:
                    inner = f'<div class="text-danger small">{ui("Не удалось отобразить строку.", "Could not display the row.")}</div>'
                parts.append(
                    f'<div class="nl-node-repeater-item" data-nl-inline-node-row="1" '
                    f'data-nl-inline-node-class="{escape(child_class)}" '
                    f'data-nl-inline-node-id="{escape(child_id)}" '
                    f'data-nl-inline-node-data="{row_data_attr}">'
                    f'{inner}<div class="nl-node-repeater-error" data-nl-inline-node-error="1" hidden></div></div>'
                )
            empty = f'<div class="text-muted small py-3">{ui("Пока нет строк. Нажмите «Добавить».", "No rows yet. Click Add.")}</div>' if not parts else ""
            return (f'<div class="nl-node-repeater" data-nl-node-repeater="{escape(str(el.get("id") or ""))}"{style_attr}>'
                    + empty + "".join(parts) + "</div>")

        # Unknown
        return f'<pre class="nl-unknown"{style_attr}>{escape(json.dumps(el, ensure_ascii=False, indent=2))}</pre>'

    def render_table(el: Dict[str, Any], context: Optional[Dict[str, Any]] = None) -> str:
        """
        Table renderer.

        Если nodes_source=True:
        value may be:
            - [{"class": "...", "id": "..."}] или [{"_class": "...", "_id": "..."}]
            - ["Class$Id", "Class$Id", ...]  <-- new UID format
            - ["Id", "Id", ...]             <-- old format
        """
        tid = escape(str(el.get("id") or "tbl"))
        nodes_source = bool(el.get("nodes_source"))
        as_table = bool(el.get("table"))
        virtual_node = el.get("virtual_node") if isinstance(el.get("virtual_node"), dict) else None
        # Ensure tables never overflow the available content width.
        # (Bootstrap tables can become wider than the container if long content appears.)
        style_attr = _style_attr(
            el,
            extra_css=["max-width:100%", "overflow-x:auto"],
            default_full_width=True,
        )

        # Special case: virtual_node rows are stored directly inside current node._data[table_id].
        # Layout + cover are declared inline in the element itself.
        if virtual_node and not nodes_source:
            vt_layout = virtual_node.get("layout")
            vt_cover = virtual_node.get("cover")
            vt_header = _parse_table_header(el.get("table_header")) if as_table else []
            add_btn = (
            f'<button type="button" class="nl-btn-add" data-nl-vt-add="1">'
            f'+'
            f'</button>'
            )

            toolbar = f'<div class="nl-vt-toolbar">{add_btn}</div>'
            body_cls = "nl-vt-body nl-vt-table-body" if as_table else "nl-vt-body nl-vt-grid-body"
            return (
                f'<div class="nl-virtual-table-host" data-nl-virtual-table="1" data-nl-table-id="{tid}" '
                f'data-nl-as-table="{"1" if as_table else "0"}" '
                f'data-nl-vt-layout="{escape(json.dumps(vt_layout, ensure_ascii=False))}" '
                f'data-nl-vt-cover="{escape(json.dumps(vt_cover, ensure_ascii=False))}" '
                f'data-nl-vt-header="{escape(json.dumps(vt_header, ensure_ascii=False))}"{style_attr}>'
                f'{toolbar}'
                f'<div class="{body_cls}"></div>'
                f'</div>'
            )

        # value may be:
        #   - list of rows
        #   - string dataset name
        #   - string reference into current node_data: "@lines" -> node_data["lines"]
        value = el.get("value") or []
        if isinstance(value, str):
            vstr = value.strip()
            if vstr.startswith("@"):
                ref_key = vstr[1:].strip()
                ref_val = node_data.get(ref_key) if isinstance(node_data, dict) else None
                # allow list of objects/rows as an inline source
                if isinstance(ref_val, list):
                    value = ref_val
        rows_data: List[Any] = value if isinstance(value, list) else []

        # ------- helpers -------
        def _parse_uid(uid):
            if uid is None:
                return None, None
            parts = str(uid).split("$")
            if len(parts) >= 3:
                # cfg$Class$Id
                return parts[-2], parts[-1]
            if len(parts) == 2:
                # Class$Id
                return parts[0], parts[1]
            return None, parts[0]

        if not nodes_source:
            
            return old_render_table(el)

        # ------- nodes_source=True -------
        rows_nodes: List[Dict[str, Any]] = []

        for r in rows_data:
            if isinstance(r, dict):
                cid = str(r.get("id") or r.get("_id") or "").strip()
                ccl = str(r.get("class") or r.get("_class") or "").strip()
                if cid and ccl:
                    rows_nodes.append({**r, "class": ccl, "id": cid})
                else:
                    # if dict contain uid as string
                    u = str(r.get("uid") or "").strip()
                    if u:
                        c2, i2 = _parse_uid(u)
                        rows_nodes.append({**r, "class": c2, "id": i2})

            elif isinstance(r, str):
                c2, i2 = _parse_uid(r)
                rows_nodes.append({"class": c2, "id": i2})

        if as_table:
            cover_fn: Optional[Callable[[str, str], str]] = (context or {}).get("node_cover_table") or (context or {}).get("node_cover")
        else:
            cover_fn = (context or {}).get("node_cover") or (context or {}).get("node_cover_table")
        url_fn: Optional[Callable[[str, str], str]] = (context or {}).get("node_url")
        res_fn: Optional[Callable[[str], Any]] = (context or {}).get("uid_resolve")  # for old format

        items_html: List[str] = []

        for rn in rows_nodes:
            node_id = (rn.get("id") or "").strip()
            node_class = (rn.get("class") or "").strip()

            
            if (not node_class) and node_id and callable(res_fn):
                try:
                    c3, i3 = res_fn(node_id)
                    if c3 and i3:
                        node_class, node_id = str(c3), str(i3)
                except Exception:
                    pass

            cover_html = ""
            if callable(cover_fn) and node_class and node_id:
                try:
                    cover_html = str(cover_fn(node_class, node_id) or "")
                except Exception:
                    cover_html = ""
            if not cover_html:
                # fallback
                label = f"{node_class}/" if node_class else ""
                cover_html = f'<div class="nl-text">{escape(label)}{escape(node_id)}</div>'

            open_url = ""
            if callable(url_fn) and node_class and node_id:
                try:
                    open_url = str(url_fn(node_class, node_id) or "")
                except Exception:
                    open_url = ""

            
            open_attr = f' data-nl-open="1" data-nl-open-url="{escape(open_url)}"' if open_url else ""
            target_attr = f' data-nl-target-class="{escape(node_class)}" data-nl-target-node="{escape(node_id)}"'
            items_html.append(
                f'<div class="nl-node-row nl-clickable"{open_attr}{target_attr}>{cover_html}</div>'
            )

        # table-like container
        if as_table:
            cols = _parse_table_header(el.get("table_header"))
            if cols:
                # Header columns
                thead = "".join(f'<th scope="col">{escape(str(c["title"]))}</th>' for c in cols)

                # Column weights (3rd part of table_header):
                #   "Title|key|5" -> weight=5
                #   "Title|key"   -> weight defaults to 1
                total_w = 0.0
                for c in cols:
                    try:
                        total_w += float(c.get("weight") or 1)
                    except Exception:
                        total_w += 1.0
                if total_w <= 0:
                    total_w = 1.0
                colgroup = "".join(
                    f'<col style="width:{(float(c.get("weight") or 1)/total_w)*100:.6f}%">'
                    for c in cols
                )

                # For nodes_source=True we want real column cells (not a single colspan cell)
                # so that `table_header` behaves the same as for plain `value=[{...}]`.
                node_data_fn: Optional[Callable[[str, str], Any]] = (context or {}).get("node_data")

                def _get_by_path(obj: Any, path: str) -> Any:
                    if not path:
                        return None
                    cur = obj
                    for part in str(path).split("."):
                        if cur is None:
                            return None
                        if isinstance(cur, dict):
                            cur = cur.get(part)
                        else:
                            cur = getattr(cur, part, None)
                    return cur

                body_rows: List[str] = []
                row_layout = el.get("row_layout") if isinstance(el.get("row_layout"), list) else []
                hierarchy_field = str(el.get("hierarchy_field") or "").strip()
                hierarchy = bool(hierarchy_field)
                order_field = str(el.get("order_field") or "").strip()
                add_listener = str(el.get("add_listener") or "").strip()
                add_parent_path = str(el.get("add_parent_path") or "_parent_ref").strip()
                move_listener = str(el.get("move_listener") or "").strip()
                move_node_path = str(el.get("move_node_path") or "_move_node_ref").strip()
                move_direction_path = str(el.get("move_direction_path") or "_move_direction").strip()
                table_target = dict((context or {}).get("target") or {})
                event_target_attr = ""
                if table_target.get("class_name") and table_target.get("node_id"):
                    event_target_attr = (f' data-nl-event-target-class="{escape(str(table_target.get("class_name")))}"'
                                         f' data-nl-event-target-node="{escape(str(table_target.get("node_id")))}"')
                rows_by_id = {str(r.get("id") or ""): r for r in rows_nodes}
                source_position = {str(r.get("id") or ""): index for index, r in enumerate(rows_nodes)}

                def _row_sort_key(candidate: Dict[str, Any]) -> tuple[Any, ...]:
                    if not order_field:
                        return (0, source_position.get(str(candidate.get("id") or ""), 0))
                    row_data = candidate.get("data") if isinstance(candidate.get("data"), dict) else {}
                    raw_order = row_data.get(order_field)
                    if raw_order in (None, ""):
                        raw_order = source_position.get(str(candidate.get("id") or ""), 0)
                    try:
                        return (0, 0, float(raw_order), str(candidate.get("id") or ""))
                    except (TypeError, ValueError):
                        return (0, 1, str(raw_order).casefold(), str(candidate.get("id") or ""))

                # A hierarchical Table is rendered as a tree in the same table.
                # Parent references may be full config/class/id UIDs or just IDs.
                ordered_rows: List[tuple[Dict[str, Any], int]] = []
                if hierarchy:
                    children: Dict[str, List[Dict[str, Any]]] = {}
                    roots: List[Dict[str, Any]] = []
                    for candidate in rows_nodes:
                        candidate_data = candidate.get("data") if isinstance(candidate.get("data"), dict) else {}
                        raw_parent = str(candidate_data.get(hierarchy_field) or "").strip()
                        parent_id = raw_parent.split("$")[-1] if raw_parent else ""
                        if parent_id and parent_id in rows_by_id and parent_id != str(candidate.get("id")):
                            children.setdefault(parent_id, []).append(candidate)
                        else:
                            roots.append(candidate)
                    visited: set[str] = set()
                    def append_tree(candidate: Dict[str, Any], depth: int) -> None:
                        candidate_id = str(candidate.get("id") or "")
                        if candidate_id in visited:
                            return
                        visited.add(candidate_id)
                        ordered_rows.append((candidate, depth))
                        for child in sorted(children.get(candidate_id, []), key=_row_sort_key):
                            append_tree(child, depth + 1)
                    for candidate in sorted(roots, key=_row_sort_key):
                        append_tree(candidate, 0)
                    for candidate in rows_nodes:
                        append_tree(candidate, 0)
                else:
                    ordered_rows = [(rn, 0) for rn in rows_nodes]

                for rn, depth in ordered_rows:
                    node_id = (rn.get("id") or "").strip()
                    node_class = (rn.get("class") or "").strip()

                    # fetch node data once per row (best-effort)
                    nd: Any = {}
                    if isinstance(rn.get("data"), dict):
                        nd = dict(rn.get("data") or {})
                    elif callable(node_data_fn) and node_class and node_id:
                        try:
                            nd = node_data_fn(node_class, node_id) or {}
                        except Exception:
                            nd = {}

                    # build cell values
                    tds: List[str] = []
                    for column_index, c in enumerate(cols):
                        if column_index < len(row_layout) and isinstance(row_layout[column_index], dict):
                            cell_layout = dict(row_layout[column_index])
                            cell_context = dict(context or {})
                            cell_target = dict(cell_context.get("target") or {})
                            cell_target.update({"class_name": node_class, "node_id": node_id})
                            cell_context.update({"target": cell_target, "inline_node_row": True})
                            try:
                                cell_html = render_nodalayout_html([[cell_layout]], nd,
                                    assets_base_dir=assets_base_dir, context=cell_context)
                            except Exception:
                                cell_html = ""
                            pad_attr = (f' style="padding-left:{min(depth, 12) * 18 + 8}px;--nl-tree-action-indent:{min(depth, 12) * 18}px;"'
                                        if hierarchy and column_index == 0 else "")
                            tree_toggle = ""
                            if hierarchy and column_index == 0:
                                has_children = bool(children.get(node_id)) if hierarchy else False
                                tree_toggle = (f'<button type="button" class="nl-tree-toggle" data-nl-tree-toggle="1" '
                                               f'aria-expanded="true" title="{ui("Свернуть", "Collapse")}" '
                                               f'data-nl-collapse-title="{ui("Свернуть", "Collapse")}" data-nl-expand-title="{ui("Развернуть", "Expand")}">▾</button>' if has_children else
                                               '<span class="nl-tree-toggle-placeholder"></span>')
                            if row_layout and column_index == 0:
                                cell_html += '<div class="nl-inline-node-error" data-nl-inline-node-error="1" hidden></div>'
                            if tree_toggle:
                                cell_html = f'<div class="nl-tree-cell-content">{tree_toggle}{cell_html}</div>'
                            tds.append(f'<td class="nl-table-inline-cell"{pad_attr}>{cell_html}</td>')
                            continue
                        # For Table header we use the 2nd part as a key in node._data
                        key = str(c.get("key") or "").strip()
                        v: Any = ""
                        if key:
                            v = _get_by_path(nd, key)

                        # If a table asks for sku_view/product_view/etc. but the
                        # programmatically created row only has sku=<Node UID>,
                        # resolve the view lazily. This keeps parent tables correct
                        # even before a user opens+saves the child row.
                        if (v is None or str(v or "") == "") and key.endswith("_view"):
                            base_key = key[:-5]
                            raw_ref = _get_by_path(nd, base_key)
                            if raw_ref:
                                get_node_view_fn = (context or {}).get("get_node_view")
                                if callable(get_node_view_fn):
                                    try:
                                        resolved = get_node_view_fn(str(raw_ref))
                                        if resolved:
                                            v = resolved
                                    except Exception:
                                        pass

                        if isinstance(v, (dict, list)):
                            try:
                                v = json.dumps(v, ensure_ascii=False)
                            except Exception:
                                v = str(v)
                        if v is None:
                            v = ""
                        tds.append(
                            f'<td style="overflow:hidden;text-overflow:ellipsis;">{escape(str(v))}</td>'
                        )

                    # make the whole row clickable (open node form)
                    open_url = ""
                    if callable(url_fn) and node_class and node_id:
                        try:
                            open_url = str(url_fn(node_class, node_id) or "")
                        except Exception:
                            open_url = ""
                    open_attr = (f' data-nl-open="1" data-nl-open-url="{escape(open_url)}"'
                                 if open_url and not row_layout else "")
                    target_attr = f' data-nl-target-class="{escape(node_class)}" data-nl-target-node="{escape(node_id)}"'
                    row_payload = nd if isinstance(nd, dict) else {}
                    try:
                        row_data_attr = escape(json.dumps(row_payload, ensure_ascii=False, separators=(",", ":")))
                    except Exception:
                        row_data_attr = "{}"
                    parent_raw = str(row_payload.get(hierarchy_field) or "") if hierarchy_field else ""
                    parent_id = parent_raw.split("$")[-1] if parent_raw else ""
                    if row_layout:
                        target_attr += (f' data-nl-inline-node-row="1" data-nl-inline-node-class="{escape(node_class)}"'
                                        f' data-nl-inline-node-id="{escape(node_id)}" data-nl-inline-node-data="{row_data_attr}"')
                    tree_attr = (f' data-nl-row-id="{escape(node_id)}" data-nl-row-parent="{escape(parent_id)}" '
                                 f'data-nl-row-depth="{depth}"') if hierarchy else ""
                    row_css = " nl-inline-node-row" if row_layout else ""
                    if hierarchy and (add_listener or move_listener):
                        action_buttons = []
                        if add_listener:
                            action_buttons.append(f'<button type="button" class="nl-table-add-child" data-nl-click="1" '
                                f'data-nl-listener="{escape(add_listener)}" data-nl-extra-path="{escape(add_parent_path)}" '
                                f'data-nl-extra-value="{escape(node_class)}${escape(node_id)}"{event_target_attr} title="{ui("Добавить подчинённую строку", "Add child row")}" '
                                f'aria-label="{ui("Добавить подчинённую строку", "Add child row")}">＋</button>')
                        if move_listener:
                            for direction, glyph, title in (("up", "↑", ui("Переместить выше", "Move up")), ("down", "↓", ui("Переместить ниже", "Move down"))):
                                action_buttons.append(f'<button type="button" class="nl-table-move-row" data-nl-click="1" '
                                    f'data-nl-listener="{escape(move_listener)}" data-nl-extra-path="{escape(move_node_path)}" '
                                    f'data-nl-extra-value="{escape(node_class)}${escape(node_id)}" '
                                    f'data-nl-extra-path-2="{escape(move_direction_path)}" data-nl-extra-value-2="{direction}" '
                                    f'{event_target_attr} title="{title}" aria-label="{title}">{glyph}</button>')
                        if tds:
                            tds[0] = tds[0].replace('</td>', '<span class="nl-tree-actions">' + "".join(action_buttons) + '</span></td>')
                    body_rows.append(
                        f'<tr class="nl-tr{row_css}"{open_attr}{target_attr}{tree_attr}>' + "".join(tds) +
                        "</tr>"
                    )

                root_add = ""
                if hierarchy and add_listener:
                    listener = escape(add_listener)
                    root_add = (f'<tfoot><tr><td colspan="{len(cols)}"><button type="button" class="nl-table-add-root" '
                                f'data-nl-click="1" data-nl-listener="{listener}" data-nl-extra-path="{escape(add_parent_path)}" '
                                f'data-nl-extra-value=""{event_target_attr} title="{ui("Добавить строку в корень", "Add top-level row")}">＋ {ui("Добавить строку", "Add row")}</button></td></tr></tfoot>')
                enhanced_class = " nl-inline-enhanced-table" if (hierarchy or row_layout or add_listener or move_listener) else ""
                enhanced_wrap_class = " nl-inline-enhanced-table-wrap" if enhanced_class else ""
                body = "".join(body_rows)
                return (
                    f'<div class="nl-table-wrap{enhanced_wrap_class}" data-nl-table="{tid}"{style_attr}>'
                    f'<table class="nl-table-el nl-inline-tree-table{enhanced_class}" style="width:100%;max-width:100%;table-layout:fixed;">'
                    f'<colgroup>{colgroup}</colgroup>'
                    f'<thead><tr>{thead}</tr></thead>'
                    f'<tbody>{body}</tbody>{root_add}</table></div>'
                )

        # table-like list container (default)
        return f'<div class="nl-table nl-nodes" id="{tid}"{style_attr}>' + "".join(items_html) + "</div>"

    def old_render_table(el: Dict[str, Any]) -> str:
        """
        Default behavior:
          - grid cards if "table" is not true
          - real table if "table": true

        Additionally:
          - nodes_source: true => rows are nodes, use node cover for each row.
        """
        tid = escape(str(el.get("id") or "tbl"))
        style_attr = _style_attr(el, default_full_width=True)
        nodes_source = bool(el.get("nodes_source"))
        as_table = bool(el.get("table"))

        table_layout = el.get("layout")
        if not isinstance(table_layout, list):
            table_layout = None

        value = el.get("value") or []
        # Normalize rows
        rows_data: List[Any] = []
        if isinstance(value, list):
            rows_data = value
        elif isinstance(value, str):
            ds_name = value.strip()
            # If string starts with '@' treat it as a reference into current node_data.
            # Example: value="@lines" and node_data["lines"] is a list of objects.
            if ds_name.startswith("@"):
                ref_key = ds_name[1:].strip()
                ref_val = node_data.get(ref_key) if isinstance(node_data, dict) else None
                if isinstance(ref_val, list):
                    rows_data = ref_val

            # Fallback to dataset-table behavior when rows are not provided inline.
            if not rows_data:
                as_table = bool(el.get("table"))
                return (
                    f'<div class="nl-dataset-table" data-nl-dataset-table="1" '
                    f'data-nl-table-id="{tid}" data-nl-dataset-name="{escape(ds_name)}" '
                    f'data-nl-as-table="{"1" if as_table else "0"}"{style_attr}>'
                    f'<input class="form-control form-control-sm" '
                    f'data-nl-dataset-search="1" placeholder="{ui("Поиск...", "Search...")}"/>'
                    f'<div class="mt-2" data-nl-dataset-body="1"></div>'
                    f'</div>'
                )

        if nodes_source:
            # Try to interpret each row as {"class":..,"id":..} or {"_class":..,"_id":..}
            rows_nodes: List[Dict[str, str]] = []
            for r in rows_data:
                if isinstance(r, dict):
                    cid = str(r.get("id") or r.get("_id") or "")
                    ccl = str(r.get("class") or r.get("_class") or "")
                    if cid and ccl:
                        rows_nodes.append({"class": ccl, "id": cid})
                elif isinstance(r, str):
                    # if only id is given, we can't reliably infer class; fallback to showing id.
                    rows_nodes.append({"class": "", "id": r})
            # Render as table-like list
            items_html: List[str] = []
            for rn in rows_nodes:
                node_id = rn.get("id", "")
                node_class = rn.get("class", "")

                if (not node_class) and node_id:
                    res_fn = (context or {}).get("uid_resolve")
                    if callable(res_fn):
                        try:
                            c2, i2 = res_fn(node_id)
                            if c2 and i2:
                                node_class, node_id = str(c2), str(i2)
                        except Exception:
                            pass

                cover_fn: Optional[Callable[[str, str], str]] = (context or {}).get("node_cover_table") or (context or {}).get("node_cover")
                url_fn: Optional[Callable[[str, str], str]] = (context or {}).get("node_url")
                cover_html = ""
                if callable(cover_fn) and node_class and node_id:
                    cover_html = str(cover_fn(node_class, node_id))
                else:
                    cover_html = f'<div class="nl-text">{escape(node_class + "/" if node_class else "")}{escape(node_id)}</div>'
                open_url = ""
                if callable(url_fn) and node_class and node_id:
                    open_url = str(url_fn(node_class, node_id))

                items_html.append(
                    f'<div class="nl-node-row nl-clickable" '
                    f'data-nl-open="1" data-nl-open-url="{escape(open_url)}" '
                    f'data-nl-target-class="{escape(node_class)}" data-nl-target-node="{escape(node_id)}">'
                    f'{cover_html}</div>'
                )

            if as_table:
                cols = _parse_table_header(el.get("table_header"))
                if cols:
                    thead = "".join(f'<th scope="col">{escape(str(c["title"]))}</th>' for c in cols)
                    
                    body = "".join(
                        f'<tr class="nl-tr"><td colspan="{len(cols)}">{h}</td></tr>'
                        for h in items_html
                    )
                    return (
                        f'<div class="nl-table-wrap" data-nl-table="{tid}"{style_attr}>'
                        f'<table class="nl-table-el">'
                        f'<thead><tr>{thead}</tr></thead>'
                        f'<tbody>{body}</tbody></table></div>'
                    )
            # nodes_source + grid:
            return f'<div class="nl-table nl-nodes" data-nl-table="{tid}"{style_attr}>' + "".join(items_html) + "</div>"

        # Non-nodes rows (plain dict rows)
        row_dicts: List[Dict[str, Any]] = [r for r in rows_data if isinstance(r, dict)]

        if not as_table:
            # Grid of cards
            cards: List[str] = []
            for i, r in enumerate(row_dicts):
                key = escape(str(r.get("key") or r.get("_id") or i))

                # per-row overrides
                row_bg = r.get("_background")
                row_style = f' style="background:{escape(str(row_bg))}"' if isinstance(row_bg, str) and row_bg.strip() else ""

                row_layout = r.get("_layout")
                if not isinstance(row_layout, (list, dict)):
                    row_layout = table_layout

                if isinstance(row_layout, (list, dict)):
                    # special layout for this row (context is the row itself)
                    try:
                        inner = render_nodalayout_html(row_layout, r, assets_base_dir=assets_base_dir, context=context)
                    except Exception:
                        inner = '<div class="nl-text text-muted">layout error</div>'
                else:
                    # Card default: show key/value lines (values may include inline UI elements)
                    parts = []
                    for k, v in r.items():
                        if str(k).startswith("_"):
                            continue
                        if isinstance(v, (dict, str)):
                            vv = render_inline(v)
                        else:
                            vv = escape("" if v is None else str(v))
                        parts.append(f'<div class="nl-kv"><span class="nl-k">{escape(str(k))}</span><span class="nl-v">{vv}</span></div>')
                    inner = "".join(parts) or '<div class="nl-text text-muted">empty</div>'

                try:
                    row_data_attr = escape(json.dumps(r, ensure_ascii=False, separators=(",", ":")))
                except Exception:
                    row_data_attr = "{}"

                cards.append(
                    f'<div class="nl-grid-card nl-clickable" data-nl-click="1" data-nl-listener="{tid}" '
                    f'data-nl-table="{tid}" data-nl-row="{key}" data-nl-row-index="{i}" '
                    f'data-nl-row-data="{row_data_attr}"{row_style}>{inner}</div>'
                )
            return f'<div class="nl-grid" data-nl-table="{tid}"{style_attr}>' + "".join(cards) + "</div>"

        # Real table
        cols = _parse_table_header(el.get("table_header"))
        if not cols and row_dicts:
            # default headers from first row keys (skip internal _keys)
            cols = [{"title": k, "key": k, "weight": 1.0} for k in row_dicts[0].keys() if not str(k).startswith("_")]

        total_w = sum(float(c.get("weight") or 1.0) for c in cols) or 1.0
        col_perc = [100.0 * float(c.get("weight") or 1.0) / total_w for c in cols]

        thead = "".join(f'<th scope="col">{escape(str(c["title"]))}</th>' for c in cols)
        rows_html: List[str] = []
        for i, r in enumerate(row_dicts):
            key = escape(str(r.get("key") or r.get("_id") or i))

            row_bg = r.get("_background")
            row_style = f' style="background:{escape(str(row_bg))}"' if isinstance(row_bg, str) and row_bg.strip() else ""

            # per-row custom layout inside table (spans all columns)
            row_layout = r.get("_layout")
            if not isinstance(row_layout, (list, dict)):
                row_layout = table_layout

            if isinstance(row_layout, (list, dict)):
                try:
                    inner = render_nodalayout_html(row_layout, r, assets_base_dir=assets_base_dir, context=context)
                except Exception:
                    inner = '<div class="nl-text text-muted">layout error</div>'
                tds_html = f'<td colspan="{len(cols)}">{inner}</td>'
            else:
                tds = []
                for c in cols:
                    v = r.get(c["key"])
                    if isinstance(v, (dict, str)):
                        cell = render_inline(v)
                    else:
                        cell = escape("" if v is None else str(v))
                    tds.append(f"<td>{cell}</td>")
                tds_html = "".join(tds)

            try:
                row_data_attr = escape(json.dumps(r, ensure_ascii=False, separators=(",", ":")))
            except Exception:
                row_data_attr = "{}"

            rows_html.append(
                f'<tr class="nl-tr nl-clickable" data-nl-click="1" data-nl-listener="{tid}" data-nl-table="{tid}" '
                f'data-nl-row="{key}" data-nl-row-index="{i}" data-nl-row-data="{row_data_attr}"{row_style}>' + tds_html + "</tr>"
            )

        colgroup = "<colgroup>" + "".join(f'<col style="width:{p:.4f}%"/>' for p in col_perc) + "</colgroup>"
        return (
            f'<div class="nl-table-wrap" data-nl-table="{tid}"{style_attr}>'
            f'<table class="nl-table-el">'
            f"{colgroup}<thead><tr>{thead}</tr></thead>"
            f"<tbody>{''.join(rows_html)}</tbody></table></div>"
        )

    def render_node_children(el: Dict[str, Any]) -> str:
        """Recursive child cards with indentation, using node_children_tree() context if available."""
        nid = escape(str(el.get("id") or "children"))
        style_attr = _style_attr(el, default_full_width=True)
        tree_fn: Optional[Callable[[str, str], List[Dict[str, Any]]]] = (context or {}).get("node_children_tree")
        if not callable(tree_fn):
            return f'<div class="nl-stub" data-type="NodeChildren">NodeChildren (no provider)</div>'
        
        class_name = str(ctx_target.get("class_name") or "")
        node_id = str(ctx_target.get("node_id") or "")
        tree = tree_fn(class_name, node_id) or []
        
        def render_tree(nodes: List[Dict[str, Any]], depth: int) -> str:
            if not nodes:
                return ""
            parts: List[str] = []
            for n in nodes:
                c = str(n.get("class") or "")
                i = str(n.get("id") or "")
                cover = str(n.get("cover_html") or n.get("cover") or "")
                url = str(n.get("open_url") or "")
                
                if (not url) and c and i:
                    url_fn = (context or {}).get("node_url")
                    if callable(url_fn):
                        try:
                            url = str(url_fn(c, i))
                        except Exception:
                            url = ""
                
                children = n.get("children") or []
                indent_px = depth * 18
                
                if depth > 0:
                    parts.append(f'<div class="nl-child-item" style="margin-left:{indent_px}px">'
                                f'<div class="nl-child-line" style="left:{indent_px - 10}px"></div>')
                else:
                    parts.append(f'<div class="nl-child-item" style="margin-left:{indent_px}px">')
                
                parts.append(
                    f'<div class="nl-child-card nl-clickable" data-nl-open="1" '
                    f'data-nl-open-url="{escape(url)}" data-nl-target-class="{escape(c)}" data-nl-target-node="{escape(i)}">'
                    f'{cover}</div>'
                )
                
                if children:
                    parts.append(render_tree(children, depth + 1))
                parts.append("</div>")
            return "".join(parts)
    
        return f'<div class="nl-node-children" data-nl-id="{nid}"{style_attr}>' + render_tree(tree, 0) + "</div>"


    # Render row-based root layout
    for r_i, row in enumerate(rows):
        # "Parameters" is a special pseudo-element that applies layout params to the *row itself*
        # (similar to Android LayoutParams for a LinearLayout child).
        row_params: Optional[Dict[str, Any]] = None
        if isinstance(row, list) and row:
            first = row[0]
            if isinstance(first, dict) and str(first.get("type") or "") == "Parameters":
                row_params = first
                row = row[1:]

        row_extra_css: List[str] = []
        if isinstance(row_params, dict):
            # rows are stacked vertically => "column" direction
            row_extra_css.extend(_weight_css(row_params, direction="column"))
            # allow min-height:0 so nested 100% heights can work
            row_extra_css.append("min-height:0")

        row_style_attr = _style_attr(row_params or {}, extra_css=row_extra_css) if row_params else ' style="min-height:0"'
        def _is_full_width_cell(e: Any) -> bool:
            
            if not isinstance(e, dict):
                return False
            if e.get("type") in ("Table", "NodeChildren", "Tabs", "CodeFrame"):
                return True
            if isinstance(e.get("width"), (int, float)) and int(e.get("width")) == -1:
                return True
            return False

        renderable = [e for e in row if isinstance(e, (dict, str))]
        full_flags = [(_is_full_width_cell(e) if isinstance(e, dict) else False) for e in renderable]
        normal_count = sum(1 for f in full_flags if not f)

        # default rule:
        # - 1 normal element => half width centered => cols=2 + center flag
        # - N normal elements => cols=N
        row_cols = 1
        row_center_half = False
        if normal_count == 1:
            row_cols = 2
            row_center_half = True
        elif normal_count > 1:
            row_cols = normal_count

        extension_row_id = ""
        if isinstance(row, list):
            for _ext_item in row:
                if isinstance(_ext_item, dict) and _ext_item.get("extension_field"):
                    extension_row_id = str(_ext_item.get("extension_row_id") or "").strip()
                    if extension_row_id:
                        break
        row_cls = "nl-row" + (" nl-extension-row" if extension_row_id else "")
        row_ext_attr = f' data-nl-extension-row="{escape(extension_row_id)}"' if extension_row_id else ""
        

        # add css var --nl-cols to existing style attr
        if row_style_attr.startswith(' style="'):
            row_style_attr = row_style_attr[:-1] + f";--nl-cols:{row_cols}" + '"'
        elif row_style_attr:
            # unexpected, but keep safe
            row_style_attr = row_style_attr + f' style="--nl-cols:{row_cols}"'
        else:
            row_style_attr = f' style="--nl-cols:{row_cols}"'

        out.append(f'<div class="{row_cls}"{row_ext_attr}{row_style_attr}>')
        #out.append(f'<div class="nl-row"{row_style_attr}>')

        for c_i, el in enumerate(row):
            if not isinstance(el, (dict, str)):
                continue
            cell_cls = "nl-cell"
            # Full-width elements (match_parent) should occupy the whole row.
            is_field = False
            if isinstance(el, dict):
                t = el.get("type")
   
                if t in ("Input", "TextInput", "Spinner", "Period", "ToggleButtons",  "Date", "DateInput",   "NodeInput", "DatasetField", "DatasetInput"):
                    is_field = True
                # Some elements are containers and should take full row width by default.
                # Tabs in particular looked "shrunken" because their wrapper cell is a flex item
                # with auto width; mark them as full-width like Table/NodeChildren.
                if el.get("type") in ("Table", "NodeChildren", "NodeRepeater", "Tabs", "CodeFrame", "Divider", "Separator", "Files", "Period", "ToggleButtons"):
                    cell_cls += " nl-cell-full"
                elif el.get("type") == "VerticalDivider":
                    cell_cls += " nl-cell-vertical-divider"
                elif isinstance(el.get("width"), (int, float)) and int(el.get("width")) == -1:
                    cell_cls += " nl-cell-full"
                #elif el.get("type") in ("Input", "TextInput") and el.get("width") is None:
                #    # Inputs default to full width (match_parent) in string layouts
                #    cell_cls += " nl-cell-full"

            if is_field and "nl-cell-full" not in cell_cls:
                cell_cls += " nl-cell-field"

            ext_cell_attr = ""
            ext_cell_style = ""
            if isinstance(el, dict) and el.get("extension_field"):
                field_id = str(el.get("id") or "").strip()
                field_type = str(el.get("type") or "").strip()
                cell_cls += " nl-extension-cell"
                ext_cell_attr = (
                    f' data-nl-extension-field="{escape(field_id)}"'
                    f' data-nl-extension-type="{escape(field_type)}"'
                )
                try:
                    weight = max(1, int(el.get("w") or 1))
                except Exception:
                    weight = 1
                ext_cell_style = f' style="--nl-extension-weight:{weight}"'
            # Android width=0 + w means distribute the available row width.
            # The flex item is the wrapper cell, not the chart/card inside it.
            if isinstance(el, dict) and not el.get("extension_field") and el.get("width") == 0:
                weight = el.get("w")
                if isinstance(weight, (int, float)) and not isinstance(weight, bool) and weight > 0:
                    cell_cls += " nl-cell-weighted"
                    ext_cell_style = f' style="--nl-cell-weight:{float(weight)}"'
            out.append(f'<div class="{cell_cls}" data-col="{c_i}"{ext_cell_attr}{ext_cell_style}>')
            out.append(render_inline(el))
            out.append("</div>")

        out.append("</div>")

    out.append("</div>")
    return "\n".join(out)


DEFAULT_NL_CSS = """
/* NodaLayout (web) */
.nl-screen{display:flex;flex-direction:column;gap:10px;max-width:100%;height:100%;min-height:0}
.nl-row{
  display:flex;
  flex-direction:row;
  gap:10px;
  align-items:stretch;
  flex-wrap:wrap;
  width:100%;
  max-width:100%;
  min-height:0;
  --nl-cols: 1;
}


.nl-row > .nl-cell{
  flex: 0 1 auto;
  max-width: 100%;
  min-width: 0;
  min-height: 0;
}


.nl-row > .nl-cell.nl-cell-field{
  flex: 0 0 calc(100% / var(--nl-cols));
  max-width: calc(100% / var(--nl-cols));
}


.nl-row > .nl-cell.nl-cell-weighted{flex:var(--nl-cell-weight,1) 1 0;max-width:none;min-width:0}
.nl-row > .nl-cell.nl-cell-weighted > .nl-chart{width:100%;min-width:0}
.nl-cell-full{flex:1 1 100%; width:100%; min-width:0; max-width:100%}



.nl-cell-full{flex:1 1 100%; width:100%; min-width:0}

.nl-node-repeater{width:100%;max-width:100%;min-width:0}
.nl-node-repeater-group{padding:7px 10px;margin-top:10px;background:#eef3f8;border-left:3px solid #4779a8;font-weight:650;color:#34465a}
.nl-node-repeater-item{padding:5px 8px;border-bottom:1px solid rgba(108,122,137,.20);min-width:0;background:#fff}
.nl-node-repeater-item:nth-child(even){background:#fafbfd}
.nl-node-repeater-item .nl-screen{width:100%;min-width:0}
.nl-node-repeater-item .nl-container.nl-row{flex-wrap:nowrap;gap:8px;width:100%;align-items:center}
.nl-node-repeater-item .nl-container.nl-row>*{min-width:0}
.nl-node-repeater-item .nl-field-row,.nl-node-repeater-item .nl-nodeinput{min-width:0;width:100%;gap:4px}
.nl-node-repeater-item .nl-label{font-size:.76rem;opacity:.68;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.nl-node-repeater-item .nl-reactive{padding:0 5px;width:auto;flex:1 1 0}
.nl-node-repeater-item .nl-reactive-line{min-height:38px;border:0}
.nl-node-repeater-item .nl-reactive-value{padding:.35rem .25rem;text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums}
.nl-node-repeater-item .nl-input[type=number]{text-align:right;font-variant-numeric:tabular-nums}
.nl-node-repeater-item .nl-input{min-width:90px}
.nl-node-repeater-item [data-nl-inline-node-picker="1"]{flex:0 0 30px;padding-left:4px;padding-right:4px}
.nl-node-repeater-item .nl-nodeinput-clear{flex:0 0 30px;padding-left:4px;padding-right:4px}
.nl-node-repeater [data-nl-node-repeater="budget_lines"]{border-top:2px solid #9daebd}
.nl-node-repeater-group{position:sticky;left:0;z-index:1}
.nl-node-repeater-error{margin-top:5px;padding:6px 9px;border-radius:6px;background:#ffe0e7;color:#8c2436;font-size:.82rem;white-space:pre-wrap}

.nl-text,.nl-html,.nl-stub{line-height:1.25}
.nl-title-value{display:flex;gap:8px;align-items:baseline}
.nl-tv-title{opacity:.8}
.nl-tv-value{font-weight:700}

/* Lightweight business UI elements, shared with mobile NodaLayout. */
.nl-card-icon{display:flex!important;gap:12px;align-items:center;min-width:0}
.nl-card-icon-top{flex-direction:column;align-items:stretch}
.nl-card-icon-bottom{flex-direction:column;align-items:stretch}
.nl-card-icon-top > .nl-card-svg,.nl-card-icon-bottom > .nl-card-svg{align-self:center;max-width:100%}
.nl-card-icon-right{flex-direction:row}
.nl-card-icon .nl-card-svg{flex:0 0 auto;object-fit:contain;max-width:35%}
.nl-card-icon .nl-card-content{flex:1 1 auto;min-width:0}
.nl-divider{display:block;width:100%;min-width:100%;box-sizing:border-box;border:0;border-top:1px solid rgba(127,137,148,.28);margin:12px 0;opacity:1}
/* Vertical rules live in horizontal rows or HorizontalLayout; stretch only
   along the cross-axis, never consume available horizontal space. */
.nl-vertical-divider{display:block;box-sizing:border-box;flex:0 0 1px;align-self:stretch;width:1px;min-width:1px;min-height:24px;background:rgba(127,137,148,.28);margin:2px 8px}
.nl-row > .nl-cell.nl-cell-vertical-divider{display:flex;align-items:stretch;align-self:stretch;flex:0 0 auto;padding:0;min-width:0;max-width:none}
.nl-row > .nl-cell.nl-cell-vertical-divider > .nl-vertical-divider{flex:0 0 1px;height:auto;min-height:24px}
.nl-column > .nl-vertical-divider{align-self:center;height:32px}

.nl-layout-picture{display:inline-flex;box-sizing:border-box;max-width:100%;position:relative;min-width:44px;min-height:40px;vertical-align:top;align-items:center;justify-content:center;border-radius:12px;overflow:hidden;isolation:isolate}
.nl-layout-picture .nl-picture{display:block;box-sizing:border-box;max-width:100%;max-height:100%;border-radius:inherit}
.nl-layout-picture.has-dimensions .nl-picture,.nl-layout-picture.has-dimensions .nl-picture-open{width:100%!important;height:100%!important;min-width:0;min-height:0}
.nl-layout-picture.has-dimensions .nl-picture{object-position:center}
.nl-picture-open{display:flex;align-items:center;justify-content:center;min-width:0;min-height:0;max-width:100%;max-height:100%;cursor:zoom-in;overflow:hidden;border-radius:inherit}
.nl-picture-open .nl-picture{width:100%;height:100%;border-radius:inherit}
.nl-layout-picture.is-editable .nl-picture-actions{z-index:2}
.nl-picture-placeholder{color:#9ba4b0;font-size:28px;min-width:96px;padding:16px;text-align:center}
.nl-layout-picture.is-editable{border:1px dashed rgba(127,137,148,.45)}
/* REV5: Picture occupies the entire rounded viewport. Editable outline is
   painted inside (not a border consuming layout width); image and clickable
   anchor both fill exactly 100% of the viewport. */
.nl-layout-picture.has-dimensions{align-items:stretch;justify-content:stretch;padding:0!important}
.nl-layout-picture.has-dimensions .nl-picture-open{display:block;flex:1 1 auto;align-self:stretch;width:100%;height:100%;padding:0;margin:0}
.nl-layout-picture.has-dimensions .nl-picture{display:block;width:100%!important;height:100%!important;max-width:none;max-height:none;padding:0!important;margin:0!important}
.nl-layout-picture.is-editable{border:0!important;outline:1px solid rgba(127,137,148,.45);outline-offset:-1px}
.nl-picture-actions{position:absolute;right:6px;top:6px;display:flex;gap:4px;opacity:0;transition:opacity .14s}
.nl-layout-picture.is-editable:hover .nl-picture-actions,.nl-layout-picture.is-editable:focus-within .nl-picture-actions{opacity:1}
.nl-picture-actions button,.nl-files-add,.nl-files-delete{border:0;border-radius:7px;background:rgba(255,255,255,.9);color:#52616e;display:inline-flex;justify-content:center;align-items:center;width:32px;height:32px;padding:5px;cursor:pointer}
.nl-material-icon{flex:0 0 auto;display:inline-block;vertical-align:middle;width:20px;height:20px}
.nl-picture-actions button:hover,.nl-files-add:hover,.nl-files-delete:hover{background:#edf1f4}
.nl-files{display:flex;flex-direction:column;gap:1px;min-width:0}
.nl-files-head{display:flex;justify-content:space-between;align-items:center;min-height:30px;font-weight:600;font-size:14px}
.nl-files-head:empty{display:none}
/* Align delete with the 32px type-icon box, not with the row's total text height. */
.nl-file-row{display:flex;align-items:flex-start;gap:11px;min-height:46px;padding:6px 0}
.nl-file-row > .nl-file-type-icon,.nl-file-row > .nl-file-icon,.nl-file-row > .nl-file-pdf{box-sizing:border-box;display:flex;align-items:center;justify-content:center;flex:0 0 32px;width:32px;height:32px;padding:3px}
.nl-file-row > .nl-files-delete{align-self:flex-start;flex:0 0 32px;width:32px;height:32px;margin:0}
.nl-file-type-icon{width:25px;height:25px;flex-shrink:0;color:#687885}
.nl-file-type-icon.nl-file-pdf{color:#aa5656}
.nl-file-type-icon.nl-file-sheet{color:#438369}
.nl-file-type-icon.nl-file-doc{color:#547caa}
.nl-file-title{display:flex;gap:5px;align-items:flex-start;min-width:0}
.nl-file-title .nl-file-open,.nl-file-title .nl-file-name{min-width:0;overflow-wrap:anywhere}
.nl-file-status{display:inline-flex;flex:0 0 auto;margin-top:2px;color:#96a1ab}
.nl-file-offline{width:15px;height:15px}
.nl-file-offline.is-offline{color:#2e8b57}
.nl-file-offline.is-error{color:#c24b48}
.nl-file-icon{font-size:22px;opacity:.72;min-width:25px}
.nl-file-body{display:flex;flex:1;min-width:0;flex-direction:column;gap:1px}
.nl-file-name{display:block;font-size:14px;font-weight:500;overflow-wrap:anywhere}
.nl-file-open{text-decoration:none;color:inherit}
.nl-file-open:hover{text-decoration:underline}
.nl-file-description{font-size:12px;color:#818b96}
.nl-file-sync{font-size:15px;color:#8098a0}
.nl-files-empty{font-size:13px;color:#9ba4b0;padding:8px 0}
.nl-files-delete{opacity:0}.nl-file-row:hover .nl-files-delete,.nl-files-delete:focus{opacity:1}
.nl-picture{max-width:100%;height:auto}
.nl-imageslider{max-width:100%}
.nl-imageslider-img{max-width:100%;height:auto;object-fit:contain}
.nl-imageslider-cap{padding:.15rem .35rem;border-radius:.5rem;background:rgba(0,0,0,.35);display:inline-block}
.nl-unknown{white-space:pre-wrap;background:#f6f6f6;padding:8px;border-radius:8px}

.nl-container{display:flex;gap:10px;flex-wrap:wrap;max-width:100%}
.nl-row{max-width:100%}
.nl-column{flex-direction:column;align-items:stretch}
.nl-row.nl-container{flex-direction:row}

.nl-scroll{max-width:100%}
.nl-scroll-x{overflow-x:auto;overflow-y:hidden}
.nl-scroll-y{overflow-y:auto;overflow-x:hidden;max-height:60vh}

.nl-card{border:1px solid rgba(114,128,142,.18);border-radius:10px;padding:12px;box-shadow:none;background:var(--bs-body-bg,#fff);max-width:100%}

/* Input fields with labels */
.nl-field{display:flex;gap:10px;max-width:100%;min-width:0; width:100%}
.nl-field-row{flex-direction:row;align-items:center}
.nl-period{display:flex;flex-wrap:wrap;align-items:center;gap:4px 8px;max-width:100%;min-width:0}
.nl-period-caption{max-width:100%;overflow-wrap:anywhere}
.nl-period-controls{display:grid;grid-template-columns:minmax(0,105px) auto minmax(0,105px) 30px;align-items:center;gap:3px;max-width:100%;min-width:0}
.nl-period .nl-period-date{box-sizing:border-box;width:100%;min-width:0;padding:0.48rem 3px;font-size:12px}
.nl-period-separator{color:#596579}
.nl-period-preset{flex:none;width:30px;min-width:30px;height:36px;border:1px solid #cbd5e1;border-radius:4px;background:#fff url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24'%3E%3Cpath fill='%2324559a' d='M12 15.4l-6-6L7.4 8 12 12.6 16.6 8 18 9.4l-6 6Z'/%3E%3C/svg%3E") center / 18px 18px no-repeat;appearance:none;color:#24559a;cursor:pointer;font-size:0}
.nl-period-preset option{font-size:14px;color:#17233a}
.nl-toggle-field{display:flex;align-items:center;gap:8px;min-width:0}.nl-toggle-group{display:inline-flex;overflow-x:auto;max-width:100%}
.nl-toggle-button{border:1px solid #9aacc6;background:white;color:#244b85;padding:7px 12px;white-space:nowrap;cursor:pointer}
.nl-toggle-button+ .nl-toggle-button{border-left:0}.nl-toggle-button:first-of-type{border-radius:5px 0 0 5px}.nl-toggle-button:last-child{border-radius:0 5px 5px 0}
.nl-toggle-separated{display:flex;flex:1;gap:6px;width:100%}.nl-toggle-separated .nl-toggle-button{flex:1 1 0;min-width:0;border:1px solid #9aacc6!important;border-radius:4px!important}
.nl-toggle-button[aria-pressed="true"]{background:#244b85;color:white}.nl-toggle-button:focus-visible,.nl-period-preset:focus-visible{outline:2px solid #3b82f6;outline-offset:2px}

.nl-field-col{flex-direction:column;align-items:stretch;min-height:0}
.nl-label{flex:0 0 33.333%;max-width:33.333%;opacity:.85}

.nl-field-col .nl-label{flex:0 0 auto;max-width:100%}

.nl-input{max-width:100%;min-width:140px;flex:1 1 auto;border-radius:8px;border:1px solid rgba(114,128,142,.3);padding:.48rem .65rem;box-shadow:none;transition:border-color .13s ease}.nl-input:focus{outline:0;border-color:#7899cc;box-shadow:0 0 0 2px rgba(35,78,150,.12)}
.nl-input-fill{flex:1 1 auto;min-height:0}

.nl-field-fill{height:100%;min-height:0;flex:1 1 auto}

.nl-button{
  display:inline-flex;
  align-items:center;
  gap:.35rem;
  width:auto;
  font-size: inherit;
  line-height: 1;
  padding: .38rem .65rem;
  border-radius:5px;
  border:1px solid #b9c9e0;
  color:#214b91;
  background:#fff;
  font-weight:600;
  cursor:pointer;
  user-select:none;
}
.nl-button:hover{background:#edf3fc}
.nl-button-primary{background:#234e96;border-color:#234e96;color:#fff}
.nl-button-primary:hover{background:#183b79}
.nl-button:disabled{opacity:.55;cursor:not-allowed}
.nl-button:focus-visible{outline:2px solid #507bc4;outline-offset:2px}
.nl-check{cursor:pointer;user-select:none}

/* Switch */
.nl-switch{display:inline-flex;align-items:center;gap:10px;cursor:pointer;user-select:none}
.nl-switch-caption{opacity:.9}
.nl-switch-control{position:relative;display:inline-flex;align-items:center}
.nl-switch-control input{opacity:0;width:0;height:0}
.nl-switch-slider{position:relative;display:inline-block;width:42px;height:24px;border-radius:999px;border:1px solid rgba(0,0,0,.25);background:#fff;transition:all .15s ease}
.nl-switch-slider:before{content:"";position:absolute;left:2px;top:2px;width:18px;height:18px;border-radius:999px;background:rgba(0,0,0,.35);transition:all .15s ease}
.nl-switch-control input:checked + .nl-switch-slider{background:rgba(0,0,0,.1)}
.nl-switch-control input:checked + .nl-switch-slider:before{transform:translateX(18px);background:rgba(0,0,0,.55)}

/* Tabs */
.nl-tabs .nav-tabs{gap:6px}
.nl-tabs-content{padding-top:10px}

.nl-clickable{cursor:pointer}
.nl-clickable:hover{box-shadow:0 0.5rem 1rem rgba(0,0,0,.12)}
/* table */
.nl-table-wrap{max-width:100%;overflow-x:auto}
.nl-table-el{width:100%;border-collapse:collapse;table-layout:fixed}
/*
  IMPORTANT (flex layouts): a <table> containing long unbreakable strings (like UUIDs)
  can increase the "min-content" width of the surrounding flex item, causing the
  whole left pane to expand under the right-side panel.

  To keep the layout stable, we allow breaking inside cells (including inside UUIDs),
  while keeping a fixed table layout.
*/
.nl-table-el th,.nl-table-el td{
  border:1px solid rgba(0,0,0,.12);
  padding:.35rem .5rem;
  vertical-align:middle;
  overflow:hidden;
  overflow-wrap:anywhere;
  word-break:break-word;
}

.nl-table-el{
  width: 100%;
  max-width: 100%;
  border-collapse: collapse;   
  border-spacing: 0;           
  table-layout: fixed;         
  box-sizing: border-box;
}
.nl-table-wrap{
  width: 100%;
  max-width: 100%;
  overflow-x: auto;
  box-sizing: border-box;
}
.nl-table-el th,
.nl-table-el td{
  box-sizing: border-box;
}


.tab-pane { min-width: 0; }



.nl-cell, .nl-cell-full { min-width: 0; }


.nl-tr:hover{background:rgba(0,0,0,.03)}
.nl-inline-tree-table .nl-table-inline-cell{padding:.25rem .4rem}
.nl-inline-enhanced-table-wrap{display:block;width:100%;max-width:100%;min-width:0;overflow-x:auto;overscroll-behavior-x:contain;box-sizing:border-box}
.nl-inline-enhanced-table-wrap>.nl-inline-enhanced-table{display:table;width:100%!important;min-width:0;max-width:100%;table-layout:fixed;box-sizing:border-box}
.nl-inline-enhanced-table-wrap>.nl-inline-enhanced-table th,
.nl-inline-enhanced-table-wrap>.nl-inline-enhanced-table td{min-width:0;max-width:0;overflow:hidden}
.nl-inline-enhanced-table-wrap>.nl-inline-enhanced-table th{overflow-wrap:anywhere}
/* In an enhanced table cell, force the one-field NodaLayout wrapper to occupy
   the entire cell. Flex items sized from their min-content width otherwise
   leave large empty strips beside Spinner/Input controls. */
.nl-inline-enhanced-table .nl-table-inline-cell>.nl-screen{display:block!important;width:100%!important;min-width:0;max-width:100%}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-row{display:block!important;width:100%;min-width:0;margin:0}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-cell.nl-cell-field{display:block;width:100%;min-width:0;max-width:100%}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-field{margin:0;min-width:0;width:100%;gap:.25rem}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-screen{min-width:0;max-width:100%;width:100%}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-label{display:none}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-field-row,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-field-col,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-card,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-codeframe,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-nodeinput,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-switch,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-check{min-width:0;max-width:100%;margin:0;padding:0;border:0!important;border-radius:0!important;background:transparent!important;box-shadow:none!important}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-input:not([type="checkbox"]):not([type="radio"]),
.nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive-value-input,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-nodeinput-text,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-datasetinput-text{width:100%!important;min-width:0;min-height:2.35rem;height:auto;flex:1 1 0%;padding:.3rem .45rem;border:0!important;border-radius:0!important;background:transparent!important;box-shadow:none!important;box-sizing:border-box}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-field-row>.nl-input:not([type="checkbox"]):not([type="radio"]){display:block;flex:1 1 0%;align-self:stretch}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-nodeinput,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-datasetinput{display:flex;width:100%;min-width:0}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-nodeinput-text,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-datasetinput-text{width:0!important;flex:1 1 0%}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-input:focus,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive-value-input:focus{outline:2px solid rgba(35,126,86,.28);outline-offset:-2px}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-button,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-nodeinput-btn,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-nodeinput-clear,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-datasetinput-btn,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-datasetinput-clear{min-width:1.8rem;min-height:1.8rem;padding:.15rem .35rem;border:0!important;border-radius:0!important;background:transparent!important;box-shadow:none!important}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-button:hover,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-nodeinput-btn:hover,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-nodeinput-clear:hover,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-datasetinput-btn:hover,
.nl-inline-enhanced-table .nl-table-inline-cell .nl-datasetinput-clear:hover{background:rgba(15,23,42,.07)!important}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive{display:block;margin:0;min-width:0;width:100%}
#webRoot .nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive-line{display:grid!important;grid-template-columns:minmax(0,1fr) 1rem 1.75rem;align-items:center;gap:0;min-height:2.35rem;width:100%;border:0!important;border-bottom:0!important;box-sizing:border-box}
#webRoot .nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive-value{flex:none;min-width:0;text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums}
#webRoot .nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive-value,#webRoot .nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive-value-input{width:100%;min-width:0;box-sizing:border-box;text-align:right!important;padding:.3rem .45rem!important}
#webRoot .nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive-value-input{-moz-appearance:textfield;appearance:textfield}
#webRoot .nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive-value-input::-webkit-inner-spin-button,#webRoot .nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive-value-input::-webkit-outer-spin-button{-webkit-appearance:none;margin:0}
#webRoot .nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive-status{flex:none;width:1rem;min-width:1rem;max-width:1rem;text-align:center}
#webRoot .nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive-edit{flex:none!important;width:1.75rem!important;min-width:1.75rem!important;max-width:1.75rem!important}
#webRoot .nl-inline-enhanced-table .nl-table-inline-cell .nl-reactive-edit-slot{display:block;flex:none;width:1.75rem;height:28px}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-nodeinput{gap:2px!important}
.nl-inline-enhanced-table .nl-table-inline-cell .nl-nodeinput-btn,.nl-inline-enhanced-table .nl-table-inline-cell .nl-nodeinput-clear{flex:0 0 1.8rem!important;width:1.8rem!important;height:1.8rem!important;padding:0!important;border-radius:50%!important;opacity:.55}
.nl-inline-enhanced-table tr:hover .nl-nodeinput-btn,.nl-inline-enhanced-table tr:focus-within .nl-nodeinput-btn,.nl-inline-enhanced-table tr:hover .nl-nodeinput-clear,.nl-inline-enhanced-table tr:focus-within .nl-nodeinput-clear{opacity:.9}
.nl-inline-tree-table .nl-tree-cell-content{display:flex;align-items:center;gap:.18rem;width:100%;min-width:0}
.nl-inline-tree-table .nl-tree-cell-content>.nl-screen{flex:1 1 auto;width:0;min-width:0}
.nl-inline-tree-table .nl-table-row-actions{white-space:nowrap;text-align:center;padding:.2rem}
.nl-inline-tree-table .nl-table-row-actions button,.nl-inline-tree-table .nl-tree-toggle{
  border:1px solid rgba(0,0,0,.15);border-radius:5px;background:#fff;color:inherit;
  min-width:1.6rem;height:1.7rem;line-height:1;padding:0 .2rem;margin:0 .04rem;cursor:pointer
}
.nl-inline-tree-table td:first-child{position:relative;overflow:visible;padding-right:.35rem}
.nl-inline-tree-table .nl-tree-actions{position:absolute;left:calc(1.15rem + var(--nl-tree-action-indent,0px));right:auto;top:auto;bottom:0;transform:translateY(50%);display:flex;align-items:center;gap:.08rem;opacity:0;pointer-events:none;transition:opacity .12s ease;z-index:4}
.nl-inline-tree-table tr:hover .nl-tree-actions,.nl-inline-tree-table tr:focus-within .nl-tree-actions{opacity:1;pointer-events:auto}
.nl-inline-tree-table .nl-tree-actions button{display:inline-flex;align-items:center;justify-content:center;width:1.65rem;height:1.65rem;min-width:1.65rem;padding:0;border:1px solid rgba(100,116,139,.22);border-radius:50%;background:rgba(255,255,255,.96);color:#475569;box-shadow:0 1px 4px rgba(15,23,42,.12);font-size:.85rem}
.nl-inline-tree-table .nl-tree-actions button:hover{border-color:rgba(15,23,42,.32);background:#fff;color:#0f172a}
.nl-inline-tree-table .nl-tree-toggle{display:inline-flex;flex:0 0 1.45rem;align-items:center;justify-content:center;width:1.45rem;min-width:1.45rem;height:1.8rem;padding:0;border:0!important;border-radius:50%;background:transparent!important;color:#64748b;font-size:1.1rem;line-height:1;box-shadow:none!important}
.nl-inline-tree-table .nl-tree-toggle:hover{background:rgba(15,23,42,.07)!important;color:#0f172a}
.nl-inline-tree-table .nl-tree-toggle-placeholder{display:inline-block;flex:0 0 1.45rem;width:1.45rem}
.nl-inline-tree-table .nl-inline-node-error{color:#b42318;background:#fff0f1;border:1px solid #f3b4ba;border-radius:5px;padding:.2rem .4rem;margin-top:.2rem;font-size:.875rem}
.nl-inline-tree-table .nl-table-add-root{border:0;background:transparent;color:#234e96;font-weight:600;padding:.35rem .25rem;cursor:pointer}

.nl-grid{
  display:grid;
  grid-template-columns:repeat(auto-fill,minmax(220px,1fr));
  gap:12px;
  max-width:100%;
  align-items:start;   
}
.nl-grid-card{
  border:1px solid rgba(0,0,0,.125);
  border-radius:12px;
  padding:10px;
  background:#fff;
  height:fit-content;   
  align-self:start;
}
.nl-grid-card:hover{background:rgba(0,0,0,.02)}
.nl-kv{display:flex;justify-content:space-between;gap:10px}
.nl-k{font-weight:600;opacity:.75}
.nl-v{overflow:hidden;text-overflow:ellipsis}

/* nodes list (nodes_source) */
.nl-table.nl-nodes{display:flex;flex-direction:column;gap:8px}
.nl-node-row{border:1px solid rgba(0,0,0,.125);border-radius:12px;padding:8px;background:#fff}
.nl-node-row:hover{background:rgba(0,0,0,.02)}

/* virtual table */
.nl-virtual-table-host{display:flex;flex-direction:column;gap:8px}
.nl-vt-toolbar {
  display: flex;
  align-items: center;
  justify-content: flex-start;
  margin-bottom: 8px;
}

.nl-virtual-table tbody tr + tr td {
  padding-top: 6px;
}

.nl-virtual-table tbody tr + tr td {
  padding-top: 6px;
}
.nl-vt-add-btn{width:32px;height:32px;padding:0;border:none;border-radius:8px;background:#234e96;color:#fff;font-size:22px;line-height:1;font-weight:700;display:inline-flex;align-items:center;justify-content:center;box-shadow:0 1px 2px rgba(0,0,0,.08);vertical-align:middle}.nl-vt-add-btn>span{display:block;line-height:1;transform:translateY(-1px)}
.nl-vt-add-btn:hover{filter:brightness(.96)}
.nl-vt-empty{border:1px dashed rgba(0,0,0,.2);border-radius:12px;padding:14px;color:rgba(0,0,0,.55);background:rgba(0,0,0,.01)}
.nl-vt-row-cover{display:block;width:100%}

/* NodeChildren */
.nl-child-line{position:absolute;top:18px;width:14px;height:2px;background:rgba(0,0,0,.25)}
.nl-node-children{display:flex;flex-direction:column;gap:10px}
.nl-child-item{position:relative}
.nl-child-card{border:1px solid rgba(0,0,0,.125);border-radius:12px;padding:8px;background:#fff}
.nl-child-card:hover{background:rgba(0,0,0,.02)}
.nl-container.nl-row { align-items: center; }
.nl-picture,
.nl-imageslider {
  box-sizing: border-box;
}

/* сам <img> */
.nl-picture img,
.nl-imageslider img {
  display: block;        /* убирает baseline-gap */
  width: 100%;
  height: 100%;
  object-fit: contain;   /* или cover, если нужно обрезать */
}

/* если это bootstrap carousel */
.nl-imageslider .carousel,
.nl-imageslider .carousel-inner,
.nl-imageslider .carousel-item {
  height: 100%;
}

.nl-btn-add {
  background: #234e96;      /* platform primary */
  color: #fff;
  border: none;
  border-radius: 8px;
  padding: 6px 12px;
  font-size: 14px;
  line-height: 1.2;
  cursor: pointer;
}

.nl-btn-add:hover {
  background: #183b79;      /* темнее при наведении */
}

.nl-btn-add:active {
  background: #146c43;      /* ещё темнее при нажатии */
}

.nl-btn-add:focus {
  outline: none;
  box-shadow: 0 0 0 2px rgba(25,135,84,.25);
}


/* Dependency-free gauges and charts */
.nl-chart{box-sizing:border-box;width:100%;min-width:0;min-height:220px;display:flex;align-items:stretch;justify-content:center;overflow:hidden}
.nl-chart-svg{display:block;width:100%;height:100%;max-width:100%;min-height:inherit;font-family:system-ui,-apple-system,"Segoe UI",Roboto,Arial,sans-serif}
.nl-chart-gauge{min-height:250px}
.nl-chart-fixed-height,.nl-chart-fixed-height .nl-chart-svg{min-height:0}
.nl-chart-sparkline{min-height:0;height:38px;display:block}
.nl-chart-sparkline .nl-chart-svg{min-height:0;height:100%;width:100%;display:block}
"""
