from flask import Flask, url_for, request, jsonify, abort, after_this_request, send_from_directory, g, current_app, render_template, redirect, flash, has_request_context
from flask_login import login_required, current_user

from werkzeug.utils import secure_filename

from werkzeug.security import generate_password_hash, check_password_hash
import uuid
from sqlalchemy import select, text
import sqlalchemy as sa
import base64
import requests
import urllib.request
import urllib.error
from urllib.parse import urlparse, unquote
from datetime import datetime, timezone
import json
from flask_sockets import Sockets
from geventwebsocket.handler import WebSocketHandler
from geventwebsocket import WebSocketError
from gevent.pywsgi import WSGIServer
from gevent.lock import Semaphore
from gevent import Timeout
remote_ui = None  # Remote UI is not part of the public distribution.
from sqlitedict import SqliteDict
from collections import defaultdict
from server_settings import startup_settings, number_setting, s3_credentials, s3_public_url
startup_settings()
import background_jobs as _background_jobs
import pytz
import ast
import inspect
from pathlib import Path
import secrets
from server_settings import client_extensions_enabled, extension_data, extension_metadata, extension_metadata_changed
import socket
import threading
import hashlib
import gzip
import boto3
from botocore.client import Config
from compute_engines import normalize_settings as _normalize_compute_engines
from class_hierarchy import sync_hierarchy_class_ui

print("APP LOAD:", __name__, __file__, id(object()))


def _is_probably_print_template_base64(value) -> bool:
    s = str(value or '').strip()
    if not s or len(s) % 4:
        return False
    try:
        raw = base64.b64decode(s.encode('ascii'), validate=True)
        text = raw.decode('utf-8')
    except Exception:
        return False
    return '\x00' not in text


def _decode_print_html_template(value) -> str:
    s = str(value or '')
    if _is_probably_print_template_base64(s):
        try:
            return base64.b64decode(s.strip().encode('ascii'), validate=True).decode('utf-8')
        except Exception:
            return s
    return s


def _encode_print_html_template(value) -> str:
    s = str(value or '')
    if not s:
        return ''
    if _is_probably_print_template_base64(s):
        return s.strip()
    return base64.b64encode(s.encode('utf-8')).decode('ascii')

try:
    import firebase_admin
    from firebase_admin import credentials as firebase_credentials, messaging as firebase_messaging
except Exception:
    firebase_admin = None
    firebase_credentials = None
    firebase_messaging = None

# ==================================================================
# Handlers loading (server): file-first, DB blob fallback
# Used to replace direct base64+exec blocks without changing endpoint logic.
# ==================================================================
def _handlers_file_path(config_uid: str) -> str:
    root_dir = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(root_dir, "Handlers", str(config_uid), "handlers.py")


def _load_server_handlers_ns(config_uid, config):
    """Return an isolated namespace with server node handlers.

    Priority:
      1) Handlers/<config_uid>/handlers.py (same as client approach)
      2) config.nodes_server_handlers (base64 blob) as fallback
    Returns an empty dict if nothing is available.
    """
    from system_user_directory import projection_classes
    isolated_globals = {}

    # Make server messaging helpers available even in older handler files that
    # do not import them explicitly from nodes.py.  The actual implementation
    # stays in nodes.py and calls back into this app through bridge helpers.
    try:
        mod = globals().get('_nodes_mod')
        for _helper_name in (
            'CallSwarm',
            'sendTextMessage',
            'sendImageMessage',
            'sendTextToNodeDiscussion',
            'sendImageToNodeDiscussion',
            'downloadJsonCached',
            'downloadNodeCached',
            'dispatch_json_node_event',
            'dispatch_downloaded_node_event',
            'node_view',
            'ngenie_nodes',
            'ngenie_data',
            'ngenie_rows',
            'ngenie_ref_view',
            'current_config_user_data',
        ):
            _helper = getattr(mod, _helper_name, None) if mod is not None else None
            if callable(_helper):
                isolated_globals[_helper_name] = _helper
    except Exception:
        pass

    try:
        mod = globals().get('_nodes_mod')
        if mod is not None:
            isolated_globals['_system_user'] = mod.system_user_node()
            isolated_globals['SystemUser'] = mod.system_user_node
    except Exception:
        pass

    fp = _handlers_file_path(config_uid)
    try:
        if os.path.isfile(fp):
            with open(fp, "r", encoding="utf-8") as f:
                code = f.read()
            compiled = compile(code, fp, "exec")
            exec(compiled, isolated_globals)
            return projection_classes(isolated_globals, config)
    except Exception:
        # Keep old behavior: endpoints will fall back to DB blob (or 404)
        pass

    try:
        if getattr(config, "nodes_server_handlers", None):
            code = base64.b64decode(config.nodes_server_handlers).decode("utf-8")
            compiled = compile(code, f"<db_handlers:{config_uid}>", "exec")
            exec(compiled, isolated_globals)
            return projection_classes(isolated_globals, config)
    except Exception:
        # Keep old behavior: endpoints will handle errors as they did before
        pass

    return projection_classes(isolated_globals, config)

import base64
import sqlite3
import pickle
from flask.json.provider import DefaultJSONProvider
import os
import time
import traceback
from functools import wraps
from urllib.parse import parse_qs
import logging
import re
from nodes import extract_internal_id 
import nodes as _nodes_mod

from extensions import db, login_manager
from models import (
    RawNode,
    ClientExtensionState,
    NodeDiscussionMessage,
    Dataset,
    DatasetItem,
    Room,
    RoomDevice,
    RoomAlias,
    User,
    UserConfigAccess,
    UserDevice,
    UserProfile,
    UserProfileRole,
    UserProfileClassAccess,
    NGenieCodeFeatureRequest,
    NGenieCodeChatMessage,
    ConfigEvent,
    ConfigEventAction,
    ConfigTimer,
    ConfigTimerAction,
    Configuration,
    ConfigSection,
    ConfigClass,
    ClassMethod,
    ClassEvent,
    EventAction,
    Contract,
    ContractObject,
    ContractAck,
    RoomObjects,
    OutgoingMessageLog,
    OutgoingMessageDeviceAck,
    MessageGroup,
    MessageGroupMember,
    Server,
    ApiToken,
    MCPAccessLink,
    MCPAuditLog,
    ensure_node_discussion_message_table_runtime,
    ensure_user_profile_tables_runtime,
)


logging.getLogger("geventwebsocket.handler").setLevel(logging.ERROR)
import ast
import inspect

#******************************************************************
#CHANGE IT WITH YOUR VALUES
DEEPSEEK_API_KEY = os.environ.get("DEEPSEEK_API_KEY", "")
# Maximum number of technical candidates passed back to nGenie for one
# semantic resolve step. Subject-specific rules stay in class ngenie_prompt.
NGENIE_RESOLVE_CANDIDATE_LIMIT = 10
SELF_HOSTED = os.environ.get("NODA_SELF_HOSTED") == "1"
ADMIN_LOGIN = os.environ.get("NODA_ADMIN_EMAIL", "")
S3_ENDPOINT = os.environ.get("NODA_S3_ENDPOINT", "").rstrip("/")
S3_BUCKET = os.environ.get("NODA_S3_BUCKET", "")

s3 = None
if S3_ENDPOINT and S3_BUCKET:
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        config=Config(signature_version="s3v4", s3={"addressing_style": os.environ.get("NODA_S3_ADDRESSING_STYLE", "auto")}),
        region_name=os.environ.get("AWS_REGION", "ru1"),
        **s3_credentials(),
    )

SCRIPT_TEXT_METHODS = {"NodaScript", "PythonScript"}
HTTP_REQUEST_METHOD = "HTTPRequest"
HTTP_REQUEST_METHOD_ALIASES = {HTTP_REQUEST_METHOD, "HTTP Request"}

def _normalize_special_method_name(value):
    value = str(value or "").strip()
    return HTTP_REQUEST_METHOD if value in HTTP_REQUEST_METHOD_ALIASES else value

def _is_script_text_method(value):
    return str(value or "").strip() in SCRIPT_TEXT_METHODS

def _is_http_request_method(value):
    return str(value or "").strip() in HTTP_REQUEST_METHOD_ALIASES

def _s3_key_from_public_url(file_url: str):
    file_url = (file_url or "").strip()
    if not file_url:
        return ""
    parsed = urlparse(file_url)
    if not parsed.scheme and not parsed.netloc:
        return file_url.lstrip("/")
    endpoint = urlparse(S3_ENDPOINT)
    path = unquote(parsed.path or "")
    prefix = endpoint.path.rstrip('/') + '/'
    if not path.startswith(prefix):
        return ""
    path = path[len(prefix):]
    if parsed.netloc == S3_BUCKET + '.' + endpoint.netloc:
        return path
    bucket_prefix = S3_BUCKET.strip("/") + "/"
    if parsed.netloc == endpoint.netloc and path.startswith(bucket_prefix):
        return path[len(bucket_prefix):]
    return ""


# ------------------------------------------------------------------
# Runtime download cache for PythonScript source and JSON nodes/classes.
#
# PythonScript actions store an S3/public URL in methodText/postExecuteText.
# Raw JSON nodes also arrive by download_url.  Both are immutable enough in
# this flow (new uploads normally get a new URL), so we deliberately cache by
# URL and do not re-download unless force_refresh=True is passed explicitly.
# The cache is process-local + disk-backed to survive worker reloads.
# ------------------------------------------------------------------
_RUNTIME_DOWNLOAD_CACHE: dict[str, bytes] = {}
_RUNTIME_DOWNLOAD_CACHE_LOCK = threading.RLock()
_RUNTIME_DOWNLOAD_CACHE_DIR = os.environ.get(
    "NODA_RUNTIME_DOWNLOAD_CACHE_DIR",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "runtime_cache", "downloads"),
)


def _runtime_cache_key(value: str) -> str:
    return hashlib.sha256(str(value or "").encode("utf-8")).hexdigest()


def _runtime_cache_path(value: str, suffix: str = ".bin") -> str:
    safe_suffix = suffix if str(suffix or "").startswith(".") else ".bin"
    return os.path.join(_RUNTIME_DOWNLOAD_CACHE_DIR, _runtime_cache_key(value) + safe_suffix)


def _runtime_cache_invalidate(value: str) -> None:
    """Drop one cached runtime-download entry from memory and disk."""
    value = str(value or "").strip()
    if not value:
        return
    cache_path = _runtime_cache_path(value)
    with _RUNTIME_DOWNLOAD_CACHE_LOCK:
        _RUNTIME_DOWNLOAD_CACHE.pop(value, None)
        for path in (cache_path, cache_path + ".tmp"):
            try:
                if os.path.exists(path):
                    os.remove(path)
            except Exception:
                pass


def _runtime_download_bytes_cached(url: str, *, timeout: int = 20, force_refresh: bool = False) -> bytes:
    """Download URL/S3 object once and then serve bytes from memory/disk cache."""
    url = str(url or "").strip()
    if not url:
        raise ValueError("download url is empty")

    cache_path = _runtime_cache_path(url)
    with _RUNTIME_DOWNLOAD_CACHE_LOCK:
        if not force_refresh and url in _RUNTIME_DOWNLOAD_CACHE:
            return _RUNTIME_DOWNLOAD_CACHE[url]
        if not force_refresh and os.path.isfile(cache_path):
            with open(cache_path, "rb") as f:
                data = f.read()
            _RUNTIME_DOWNLOAD_CACHE[url] = data
            return data

    key = _s3_key_from_public_url(url)
    if key:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=key)
        data = obj["Body"].read()
    else:
        resp = requests.get(url, timeout=timeout)
        resp.raise_for_status()
        data = resp.content

    with _RUNTIME_DOWNLOAD_CACHE_LOCK:
        os.makedirs(_RUNTIME_DOWNLOAD_CACHE_DIR, exist_ok=True)
        tmp_path = cache_path + ".tmp"
        with open(tmp_path, "wb") as f:
            f.write(data)
        os.replace(tmp_path, cache_path)
        _RUNTIME_DOWNLOAD_CACHE[url] = data
    return data


def _runtime_download_text_cached(url: str, *, timeout: int = 20, force_refresh: bool = False, encoding: str = "utf-8") -> str:
    return _runtime_download_bytes_cached(url, timeout=timeout, force_refresh=force_refresh).decode(encoding)


def _runtime_download_json_cached(url: str, *, timeout: int = 20, force_refresh: bool = False):
    return json.loads(_runtime_download_text_cached(url, timeout=timeout, force_refresh=force_refresh))


def _noda_load_python_script_code(script_ref: str, *, force_refresh: bool = False) -> str:
    """Bridge used by nodes.py: PythonScript ref may be URL/S3 URL or inline code."""
    ref = str(script_ref or "").strip()
    if not ref:
        return ""
    parsed = urlparse(ref)
    # Only explicit remote refs are downloaded. Do NOT call
    # _s3_key_from_public_url(ref) for arbitrary inline code because that helper
    # intentionally treats scheme-less strings as raw keys.
    if parsed.scheme in ("http", "https") or ref.startswith("uploads/python_scripts/"):
        return _runtime_download_text_cached(ref, force_refresh=force_refresh)
    return ref


def _raw_node_id_from_download_url(download_url: str) -> str:
    """Extract local raw-node id from absolute or relative /api/raw-node/<id> URL."""
    raw = str(download_url or "").strip()
    if not raw:
        return ""
    try:
        parsed = urlparse(raw)
        path = parsed.path or raw
    except Exception:
        path = raw
    for marker in ("/api/raw-node/", "api/raw-node/", "/raw-node/", "raw-node/"):
        if marker in path:
            return unquote(path.split(marker, 1)[-1].split("?", 1)[0].split("#", 1)[0]).strip()
    return ""


def _raw_node_payload_from_local_db(download_url: str):
    """Load local raw-node payload directly from DB instead of HTTP-calling this Flask app."""
    node_id = _raw_node_id_from_download_url(download_url)
    if not node_id:
        return None, False
    try:
        model = globals().get("RawNode")
        if model is None:
            return None, False
        obj = db.session.execute(select(model).where(model.node_id == str(node_id))).scalar_one_or_none()
        if obj is None:
            return None, True
        return (obj.payload_json or {}), True
    except Exception:
        return None, False


def _noda_download_json_cached(download_url: str, *, force_refresh: bool = False):
    """Bridge used by nodes.py for JSON nodes/classes loaded by download_url.

    Local raw-node URLs are read directly from RawNode, not through requests.get().
    This avoids auth/self-request issues and always sees the current DB payload
    after /api/raw-node/<id> POST or _save_raw_node_local().
    """
    url = str(download_url or "").strip()
    if force_refresh:
        _runtime_cache_invalidate(url)

    payload, handled = _raw_node_payload_from_local_db(url)
    if handled:
        if payload is None:
            raise FileNotFoundError(f"raw node not found: {_raw_node_id_from_download_url(url)}")
        return payload

    return _runtime_download_json_cached(url, force_refresh=force_refresh)

#******************************************************************




NL_FORMAT = "1.1"

NMAKER_SERVER_URL = os.environ.get("NODA_MESSENGER_GATEWAY", "" if SELF_HOSTED else "https://nmaker.pw")
PUSH_GATEWAY_URL = os.environ.get("PUSH_GATEWAY_URL", "").rstrip("/")
PUSH_GATEWAY_TOKEN = os.environ.get("PUSH_GATEWAY_TOKEN", "")
PUBLIC_API_BASE_URL = os.environ.get("NODA_PUBLIC_URL", "" if SELF_HOSTED else "https://nmaker.pw").rstrip("/")





pending_responses = {}

pending_remote_requests = defaultdict(dict)


def api_auth_required(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        auth = request.authorization
        user = None
        if auth:
            user = check_api_auth(auth.username, auth.password)
        if not user:
            return jsonify({'error': 'Unauthorized'}), 401

        if not bool(getattr(user, 'can_api', False)):
            return jsonify({'error': 'Forbidden'}), 403

        effective_user = _effective_request_user(user)
        if effective_user is None:
            if request.path.startswith('/api/system/'):
                effective_user = user
            else:
                return jsonify({'error': 'Invalid system user'}), 403

        cfg_uid = kwargs.get('config_uid') or kwargs.get('uid')
        if cfg_uid and not user_can_access_config(effective_user, str(cfg_uid)):
            return jsonify({'error': 'Forbidden'}), 403

        g.auth_user = user
        g.api_user = effective_user
        try:
            request.auth_user = user
            request.api_user = effective_user
        except Exception:
            pass
        return f(*args, **kwargs)
    return decorated_function

def check_api_auth(username, password):

    user = db.session.execute(
        select(User).where(User.email == username)
    ).scalar_one_or_none()
    
    if user and check_password_hash(user.password, password):
        return user
    return None


def _acl_request_cache() -> dict:
    """Small per-request ACL cache. Outside a Flask request it safely degrades to no cache."""
    try:
        cache = getattr(g, '_nodalogic_acl_cache', None)
        if cache is None:
            cache = {}
            g._nodalogic_acl_cache = cache
        return cache
    except Exception:
        return {}


def _cached_config_by_uid(config_uid: str):
    uid = str(config_uid or '').strip()
    if not uid:
        return None
    cache = _acl_request_cache()
    key = ('config', uid)
    if key in cache:
        return cache[key]
    cfg = db.session.execute(
        select(Configuration).where(Configuration.uid == uid)
    ).scalar_one_or_none()
    cache[key] = cfg
    return cfg


def _user_is_config_scope_owner(user, cfg) -> bool:
    """Main/owner account has full access, with no profile/RLS work on the hot path."""
    if not user or not cfg:
        return False
    user_id = getattr(user, 'id', None)
    cfg_id = getattr(cfg, 'id', None)
    cache = _acl_request_cache()
    key = ('scope_owner', user_id, cfg_id)
    if key in cache:
        return bool(cache[key])

    try:
        if int(getattr(cfg, 'user_id', 0) or 0) == int(user_id or 0):
            cache[key] = True
            return True
    except Exception:
        if getattr(cfg, 'user_id', None) == user_id:
            cache[key] = True
            return True

    result = False
    try:
        cfg_owner_id = int(getattr(cfg, 'user_id', 0) or 0)
        owner_cache_key = ('sql_user', cfg_owner_id)
        cfg_owner = cache.get(owner_cache_key)
        if owner_cache_key not in cache:
            cfg_owner = db.session.get(User, cfg_owner_id)
            cache[owner_cache_key] = cfg_owner
        result = bool(
            cfg_owner
            and getattr(cfg_owner, 'parent_user_id', None) is not None
            and int(cfg_owner.parent_user_id) == int(user_id)
        )
    except Exception:
        try:
            cfg_owner = getattr(cfg, 'user', None)
            result = bool(cfg_owner and getattr(cfg_owner, 'parent_user_id', None) == user_id)
        except Exception:
            result = False
    cache[key] = result
    return result


def user_can_access_config(user: 'User', config_uid: str) -> bool:
    """Config access with a request-local cache; owners return before role queries."""
    if not user or not config_uid:
        return False
    uid = str(config_uid)
    user_id = getattr(user, 'id', None)
    cache = _acl_request_cache()
    key = ('config_access', user_id, uid)
    if key in cache:
        return bool(cache[key])

    cfg = _cached_config_by_uid(uid)
    if not cfg:
        cache[key] = False
        return False
    if bool(getattr(cfg, 'is_system', False)):
        owner_id = _system_owner_id_for_user(user)
        try:
            result = int(cfg.user_id) == int(owner_id)
        except Exception:
            result = cfg.user_id == owner_id
        cache[key] = result
        return result
    if _user_is_config_scope_owner(user, cfg):
        cache[key] = True
        return True

    access_key = ('config_access_row', user_id, getattr(cfg, 'id', None))
    if access_key not in cache:
        cache[access_key] = bool(
            db.session.execute(
                select(UserConfigAccess.id).where(
                    UserConfigAccess.user_id == user.id,
                    UserConfigAccess.config_id == cfg.id,
                )
            ).scalar_one_or_none()
        )
    result = bool(cache[access_key])
    cache[key] = result
    return result


RESERVED_USER_CLASS_NAME = "_User"
SYSTEM_CONFIG_NAME = "_System"
SYSTEM_CONFIG_SERVER_NAME = "system"
SYSTEM_CONFIG_VENDOR = "NodaLogic"
RLS_FORBIDDEN_TEXT = "Forbidden"


def _system_owner_id_for_user(user):
    """Business users live in the owner/admin system scope, not in any business config."""
    if not user:
        return None
    try:
        return int(getattr(user, 'parent_user_id', None) or getattr(user, 'id', None))
    except Exception:
        return getattr(user, 'parent_user_id', None) or getattr(user, 'id', None)


def _system_config_uid_for_owner(owner_id) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"nodalogic:system-config:{owner_id}"))


def _system_user_local_id(user_or_login) -> str:
    """Stable hidden ``_User`` node id based on the user's login.

    SQL ``User.id`` is an implementation detail and is not stable between
    installations.  New system-user references therefore use the normalized
    login itself, for example ``...$_User$dv1555@hotmail.com``.  Legacy
    ``user_N`` values are still accepted by readers for backward compatibility.
    """
    if hasattr(user_or_login, 'email'):
        canonical = str(getattr(user_or_login, 'system_node_id', '') or '').strip()
        if canonical:
            return canonical
        login = str(getattr(user_or_login, 'email', '') or '').strip()
        if login:
            return login.casefold()
        raw_id = getattr(user_or_login, 'id', '')
        return f"user_{raw_id}" if raw_id not in (None, '') else ''

    raw = str(user_or_login or '').strip()
    if '$' in raw:
        raw = raw.split('$')[-1].strip()
    if not raw:
        return ''
    if raw.startswith('user_'):
        return raw
    if raw.isdigit():
        return f"user_{raw}"
    return raw.casefold()


def _system_user_full_id(system_config_uid: str, user_or_login) -> str:
    return f"{system_config_uid}${RESERVED_USER_CLASS_NAME}${_system_user_local_id(user_or_login)}"


def _ensure_system_user_identity(user_obj):
    """Keep the canonical system ID stable across email edits and account reuse."""
    from models import SystemUserIdentityReservation
    if user_obj.system_identity_uid and user_obj.system_node_id:
        return
    if not user_obj.system_identity_uid:
        user_obj.system_identity_uid = str(uuid.uuid4())
    owner_id = _system_owner_id_for_user(user_obj)
    base = _system_user_local_id(user_obj)
    candidate = base
    existing = db.session.execute(select(SystemUserIdentityReservation).where(
        SystemUserIdentityReservation.owner_user_id == owner_id,
        SystemUserIdentityReservation.local_id == candidate,
    )).scalar_one_or_none()
    if existing is not None and existing.identity_uid != user_obj.system_identity_uid:
        candidate = f"{base}~{user_obj.system_identity_uid}"
        existing = None
    user_obj.system_node_id = candidate
    if existing is None:
        db.session.add(SystemUserIdentityReservation(
            owner_user_id=owner_id, local_id=candidate, identity_uid=user_obj.system_identity_uid,
        ))


def _system_user_sql_by_identifier(owner_id, identifier, *, allow_login=True):
    raw = str(identifier or '').strip()
    if not raw:
        return None
    parts = raw.split('$')
    if len(parts) == 3:
        if parts[0] != _system_config_uid_for_owner(owner_id) or parts[1] != RESERVED_USER_CLASS_NAME:
            return None
        raw = parts[2]
        allow_login = False
    elif len(parts) != 1:
        return None
    query = _owner_scope_users_query(owner_id)
    actor = db.session.execute(query.where(User.system_node_id == raw)).scalar_one_or_none()
    if actor is not None:
        return actor
    if raw.startswith('user_') and raw[5:].isdigit():
        return db.session.execute(query.where(User.id == int(raw[5:]))).scalar_one_or_none()
    if raw.isdigit():
        return db.session.execute(query.where(User.id == int(raw))).scalar_one_or_none()
    if not allow_login:
        query = query.where(sa.or_(User.system_node_id == '', User.system_node_id.is_(None)))
    return db.session.execute(query.where(sa.func.lower(User.email) == raw.casefold())).scalar_one_or_none()



def _system_user_data_structure() -> str:
    # Wizard/DataStructure semantics: caption|id: type, plain text not JSON fields list.
    return "\n".join([
        "Name|name: string",
        "Login|login: string",
        "Password|password: string",
        "Authorization on Android|android_authorization: boolean",
        "Suggest PIN|offer_pin: boolean",
    ])


def _system_user_layout_json() -> str:
    # JSON-in-string layout fields, same convention as normal generated NodaLogic classes.
    return json.dumps([
        [{"type": "Input", "id": "name", "caption": "Name", "value": "@name"}],
        [{"type": "Input", "id": "login", "caption": "Login", "value": "@login"}],
        [{"type": "Input", "id": "password", "caption": "Password", "input_type": "PASSWORD", "value": "@password"}],
        [{"type": "CheckBox", "id": "android_authorization", "caption": "Authorization on Android", "value": "@android_authorization"}],
        [{"type": "CheckBox", "id": "offer_pin", "caption": "Suggest PIN", "value": "@offer_pin"}],
    ], ensure_ascii=False)


def _system_user_cover_json() -> str:
    return json.dumps([[
        {"type": "Text", "value": "@login"},
        {"type": "Text", "value": "@name"},
    ]], ensure_ascii=False)


def _system_user_handlers_blob() -> str:
    code = "from nodes import Node\n\n\nclass _User(Node):\n    pass\n"
    return base64.b64encode(code.encode('utf-8')).decode('ascii')


def _ensure_system_user_class(system_config: Configuration):
    if not system_config:
        return None
    existing = None
    for c in (system_config.classes or []):
        if str(c.name or '') == RESERVED_USER_CLASS_NAME:
            existing = c
            break
    if not existing:
        existing = ConfigClass(
            name=RESERVED_USER_CLASS_NAME,
            config_id=system_config.id,
            has_storage=True,
            class_type="data_node",
            display_name="System users",
            record_view="{login}",
            cover_image=_system_user_cover_json(),
            section="System",
            section_code="system",
            data_structure=_system_user_data_structure(),
            init_screen_layout=_system_user_layout_json(),
            init_screen_layout_web=_system_user_layout_json(),
            indexes_json=[{"name": "login", "kind": "hash_index", "keys": "login", "type": "hash_index", "field": "login"}],
            hidden=False,
            use_standard_commands=True,
        )
        db.session.add(existing)
        db.session.flush()
    else:
        existing.has_storage = True
        existing.class_type = "data_node"
        existing.display_name = existing.display_name or "System users"
        existing.record_view = "{login}"
        existing.cover_image = _system_user_cover_json()
        existing.section = "System"
        existing.section_code = "system"
        existing.data_structure = _system_user_data_structure()
        existing.init_screen_layout = _system_user_layout_json()
        existing.init_screen_layout_web = _system_user_layout_json()
        existing.use_standard_commands = True
        existing.indexes_json = [{"name": "login", "kind": "hash_index", "keys": "login", "type": "hash_index", "field": "login"}]
    system_config.nodes_handlers = system_config.nodes_handlers or _system_user_handlers_blob()
    system_config.nodes_server_handlers = system_config.nodes_server_handlers or _system_user_handlers_blob()
    return existing


def _user_in_owner_scope(user_obj, owner_id) -> bool:
    if not user_obj or owner_id is None:
        return False
    try:
        return int(user_obj.id) == int(owner_id) or int(getattr(user_obj, 'parent_user_id', 0) or 0) == int(owner_id)
    except Exception:
        return user_obj.id == owner_id or getattr(user_obj, 'parent_user_id', None) == owner_id


def _owner_scope_users_query(owner_id):
    """SQL users that belong to one cloud tenant: owner/main user + direct child users."""
    return select(User).where(
        sa.or_(User.id == int(owner_id), User.parent_user_id == int(owner_id))
    )


def _android_auth_required_for_owner(owner_id) -> bool:
    """Android business login is enabled when any user in the owner scope has the checkbox enabled."""
    if not owner_id:
        return False
    try:
        return bool(db.session.execute(
            select(User.id).where(
                sa.or_(User.id == int(owner_id), User.parent_user_id == int(owner_id)),
                User.android_authorization == True,
            ).limit(1)
        ).scalar_one_or_none())
    except Exception:
        return False


def _android_login_enabled_for_user(user_obj, owner_id, android_auth_required=None) -> bool:
    """Users shown on Android login. Child users need their checkbox; owner is shown whenever auth mode is enabled."""
    if not user_obj:
        return False
    raw_flag = bool(getattr(user_obj, 'android_authorization', False))
    try:
        is_owner = int(getattr(user_obj, 'id', 0) or 0) == int(owner_id or 0)
    except Exception:
        is_owner = getattr(user_obj, 'id', None) == owner_id
    if android_auth_required is None:
        android_auth_required = _android_auth_required_for_owner(owner_id)
    return bool(raw_flag or (is_owner and android_auth_required))


def _ensure_system_config_for_owner(owner_or_user, *, sync_users=True):
    """Create/update the hidden system configuration that stores global _User nodes.

    This is deliberately outside business configurations: ordinary configs should
    never receive the reserved _User class.
    """
    owner_id = _system_owner_id_for_user(owner_or_user) if hasattr(owner_or_user, 'id') else owner_or_user
    if not owner_id:
        return None
    owner = db.session.get(User, int(owner_id)) if str(owner_id).isdigit() else None
    if not owner:
        return None
    uid = _system_config_uid_for_owner(owner.id)
    cfg = db.session.execute(select(Configuration).where(Configuration.uid == uid)).scalar_one_or_none()
    if not cfg:
        cfg = db.session.execute(
            select(Configuration).where(Configuration.user_id == owner.id, Configuration.is_system == True)
        ).scalar_one_or_none()
    if not cfg:
        cfg = Configuration(
            uid=uid,
            content_uid=str(uuid.uuid4()),
            name=SYSTEM_CONFIG_NAME,
            vendor=SYSTEM_CONFIG_VENDOR,
            user_id=owner.id,
            version="00.00.01",
            server_name=SYSTEM_CONFIG_SERVER_NAME,
            is_system=True,
            nodes_handlers=_system_user_handlers_blob(),
            nodes_server_handlers=_system_user_handlers_blob(),
        )
        db.session.add(cfg)
        db.session.flush()
    else:
        cfg.uid = uid
        cfg.name = SYSTEM_CONFIG_NAME
        cfg.vendor = cfg.vendor or SYSTEM_CONFIG_VENDOR
        cfg.server_name = SYSTEM_CONFIG_SERVER_NAME
        cfg.is_system = True
        cfg.nodes_handlers = cfg.nodes_handlers or _system_user_handlers_blob()
        cfg.nodes_server_handlers = cfg.nodes_server_handlers or _system_user_handlers_blob()
    _ensure_system_user_class(cfg)
    db.session.commit()
    if sync_users:
        _sync_system_users_for_owner(owner.id, cfg)
    return cfg


def _cleanup_reserved_user_classes_from_business_configs(owner_id=None):
    """Remove _User classes accidentally added to ordinary configs by older patches."""
    try:
        q = select(ConfigClass).join(Configuration, ConfigClass.config_id == Configuration.id).where(
            ConfigClass.name == RESERVED_USER_CLASS_NAME,
            ConfigClass.system_user_source.is_not(True),
            sa.or_(Configuration.is_system == False, Configuration.is_system.is_(None)),
        )
        if owner_id is not None:
            q = q.where(Configuration.user_id == int(owner_id))
        rows = db.session.execute(q).scalars().all()
        for cls in rows:
            db.session.delete(cls)
        if rows:
            db.session.commit()
        return len(rows)
    except Exception as e:
        try:
            db.session.rollback()
        except Exception:
            pass
        print('Could not cleanup reserved _User classes:', e)
        return 0


def _system_user_node_payload_from_user(user_obj, system_config_uid: str, owner_id=None) -> dict:
    login = str(getattr(user_obj, 'email', '') or '')
    name = str(getattr(user_obj, 'config_display_name', '') or '').strip() or login
    local_id = _system_user_local_id(user_obj)
    full_id = _system_user_full_id(system_config_uid, user_obj)
    try:
        is_owner = int(getattr(user_obj, 'id', 0) or 0) == int(owner_id or 0)
    except Exception:
        is_owner = False
    data = {
        '_id': full_id,
        '_class': RESERVED_USER_CLASS_NAME,
        'name': name,
        'login': login,
        'email': login,
        'user_id': int(getattr(user_obj, 'id', 0) or 0),
        'android_authorization': bool(getattr(user_obj, 'android_authorization', False)),
        'offer_pin': bool(getattr(user_obj, 'offer_pin', False)),
        'is_system_owner': bool(is_owner),
        'full_access': bool(is_owner),
        'full_data_access': bool(getattr(user_obj, 'full_data_access', False)),
        # Offline Android login needs a local verifier. This field is intentionally
        # inside hidden _System/_User nodes and is not rendered as a normal password field.
        'password_hash': str(getattr(user_obj, 'password', '') or ''),
        'android_password_sha256': str(getattr(user_obj, 'android_password_sha256', '') or ''),
        'access_policy': _android_access_policy_for_user(user_obj, owner_id=owner_id),
    }
    data['password'] = ''
    return {
        '_id': local_id,
        '_class': RESERVED_USER_CLASS_NAME,
        '_config_uid': system_config_uid,
        '_data': data,
        '_updated_at': datetime.now(timezone.utc).isoformat(),
    }


def _sync_system_users_for_owner(owner_id, system_config=None):
    system_config = system_config or _ensure_system_config_for_owner(owner_id, sync_users=False)
    if not system_config:
        return 0
    try:
        os.makedirs('node_storage', exist_ok=True)
        db_path = os.path.join('node_storage', f"{RESERVED_USER_CLASS_NAME}_{system_config.uid}.sqlite")
        users = db.session.execute(_owner_scope_users_query(owner_id).order_by(User.email)).scalars().all()
        missing_identity = [u for u in users if not u.system_identity_uid or not u.system_node_id]
        for u in missing_identity:
            _ensure_system_user_identity(u)
        if missing_identity:
            db.session.commit()
        android_required = _android_auth_required_for_owner(owner_id)
        wanted = set()
        with SqliteDict(db_path, autocommit=True) as st:
            for u in users:
                local_id = _system_user_local_id(u)
                wanted.add(local_id)
                payload = _system_user_node_payload_from_user(u, system_config.uid, owner_id=owner_id)
                data = payload.get('_data') if isinstance(payload, dict) else {}
                if isinstance(data, dict):
                    raw_flag = bool(getattr(u, 'android_authorization', False))
                    login_enabled = _android_login_enabled_for_user(u, owner_id, android_required)
                    data['android_authorization_configured'] = raw_flag
                    data['android_login_enabled'] = login_enabled
                    data['android_auth_required'] = bool(android_required)
                st[local_id] = payload
            # Do not physically delete old local _User nodes here. Mark legacy
            # user_N keys and previous-login keys inactive so cached devices can
            # stop offering them while old references remain readable.
            for key in list(st.keys()):
                if str(key) not in wanted:
                    old_payload = st.get(key) or {}
                    old_data = old_payload.get('_data') if isinstance(old_payload, dict) else None
                    if not isinstance(old_data, dict):
                        old_data = old_payload if isinstance(old_payload, dict) else {}
                        old_payload = {'_id': str(key), '_class': RESERVED_USER_CLASS_NAME, '_config_uid': system_config.uid, '_data': old_data}
                    old_data['android_authorization'] = False
                    old_data['android_authorization_configured'] = False
                    old_data['android_login_enabled'] = False
                    old_data['_remote_missing'] = True
                    old_payload['_updated_at'] = datetime.now(timezone.utc).isoformat()
                    st[key] = old_payload
        return len(wanted)
    except Exception as e:
        print('Could not sync system _User nodes:', e)
        return 0


def _read_system_user_node(owner_id, user_or_local_id):
    """Read a system user by current login id or legacy ``user_N`` id."""
    cfg = _ensure_system_config_for_owner(owner_id, sync_users=True)
    if not cfg:
        return None

    raw = str(user_or_local_id or '').strip()
    if '$' in raw:
        raw = raw.split('$')[-1].strip()
    if not raw:
        return None

    candidates = []

    def add_candidate(value):
        value = str(value or '').strip()
        if value and value not in candidates:
            candidates.append(value)

    # Exact value first, then normalized current login id.
    add_candidate(raw)
    add_candidate(_system_user_local_id(raw))

    # Backward compatibility: resolve old user_N/numeric identifiers through
    # the SQL user once, then read the new login-keyed hidden node.
    legacy_num = ''
    if raw.startswith('user_') and raw[5:].isdigit():
        legacy_num = raw[5:]
    elif raw.isdigit():
        legacy_num = raw
    if legacy_num:
        try:
            sql_user = db.session.get(User, int(legacy_num))
        except Exception:
            sql_user = None
        if sql_user and _user_in_owner_scope(sql_user, owner_id):
            add_candidate(_system_user_local_id(sql_user))
            add_candidate(f"user_{legacy_num}")
    else:
        # Login lookup also canonicalizes case and supports a renamed/case-varied
        # value sent by an older client.
        try:
            sql_user = db.session.execute(
                _owner_scope_users_query(owner_id).where(
                    sa.func.lower(User.email) == raw.casefold()
                )
            ).scalar_one_or_none()
        except Exception:
            sql_user = None
        if sql_user:
            add_candidate(_system_user_local_id(sql_user))
            add_candidate(f"user_{getattr(sql_user, 'id', '')}")

    db_path = os.path.join('node_storage', f"{RESERVED_USER_CLASS_NAME}_{cfg.uid}.sqlite")
    try:
        with SqliteDict(db_path, autocommit=False) as st:
            for key in candidates:
                payload = st.get(key)
                if isinstance(payload, dict):
                    return payload.get('_data') if isinstance(payload.get('_data'), dict) else payload
    except Exception:
        pass
    return None



def _system_user_header_values():
    if not has_request_context():
        return '', ''
    return (
        (request.headers.get('X-System-User-Id') or request.headers.get('X-Noda-System-User')
         or request.headers.get('X-Noda-System-User-Id') or '').strip(),
        (request.headers.get('X-System-User-Login') or '').strip(),
    )


def _system_session_claims(transport, actor):
    return {
        'transport': transport.id,
        'actor': actor.id,
        'identity': actor.system_identity_uid,
        'password_version': hashlib.sha256(str(actor.password or '').encode()).hexdigest(),
    }


def _system_session_serializer():
    from itsdangerous import URLSafeTimedSerializer
    return URLSafeTimedSerializer(current_app.secret_key, salt='nodalogic-android-system-user')


def _valid_system_session(transport, actor):
    token = request.headers.get('X-System-User-Session', '')
    if not token:
        return False
    try:
        return (_system_session_serializer().loads(token, max_age=30 * 24 * 3600)
                == _system_session_claims(transport, actor)
                and _android_login_enabled_for_user(actor, _system_owner_id_for_user(transport)))
    except Exception:
        return False


def _system_user_sql_from_header(auth_user=None):
    """Resolve the actual business user without treating an invalid ID as the owner."""
    auth_user = auth_user or getattr(g, 'auth_user', None) or getattr(g, 'api_user', None)
    if not auth_user:
        return None
    header_value, login_value = _system_user_header_values()
    owner_id = _system_owner_id_for_user(auth_user)
    selected = None
    if header_value:
        selected = _system_user_sql_by_identifier(owner_id, header_value)
        # Cross-installation references may be resolved by explicitly supplied login.
        parts = header_value.split('$')
        if selected is None and len(parts) == 3 and parts[0] != _system_config_uid_for_owner(owner_id) and login_value:
            selected = _system_user_sql_by_identifier(owner_id, login_value)
    elif login_value:
        selected = _system_user_sql_by_identifier(owner_id, login_value)
    if selected and (auth_user.parent_user_id is None or selected.id == auth_user.id or _valid_system_session(auth_user, selected)):
        return selected
    return None


def _effective_request_user(auth_user=None):
    """The selected business account supplies data permissions; the transport authenticates."""
    auth_user = auth_user or getattr(g, 'auth_user', None) or getattr(g, 'api_user', None)
    if any(_system_user_header_values()):
        return _system_user_sql_from_header(auth_user)
    return auth_user


def _resolve_request_system_user_payload(auth_user=None):
    """Return the hidden ``_System/_User`` node of the actual business user.

    An explicitly supplied ``auth_user`` is already the resolved interactive
    actor and must never be replaced from request headers.  This is important
    for the web client: Flask-Login's ``current_user`` is the source of truth,
    while repository/basic-auth credentials are only transport credentials.

    When no actor is supplied, ``_resolve_request_user_optional`` performs the
    normal API/header resolution once and returns the effective SQL user.
    """
    actor = auth_user if auth_user is not None else _resolve_request_user_optional()
    if not actor:
        return {"_id": "", "_class": RESERVED_USER_CLASS_NAME, "_data": {}}

    owner_id = _system_owner_id_for_user(actor)
    if not actor.system_identity_uid or not actor.system_node_id:
        _ensure_system_user_identity(actor)
        db.session.commit()
    data = _system_user_node_payload_from_user(actor, _system_config_uid_for_owner(owner_id), owner_id)['_data']
    return {"_id": data['_id'], "_class": RESERVED_USER_CLASS_NAME, "_data": data, **data}


def _resolve_request_user_optional():
    """Best-effort auth identity resolver for endpoints where auth is optional."""
    user = getattr(g, "api_user", None)
    if user:
        return user
    try:
        bearer = request.headers.get("Authorization", "")
        x_token = request.headers.get("X-API-Token", "")
        token = None
        if bearer.lower().startswith("bearer "):
            token = bearer.split(" ", 1)[1].strip()
        elif x_token:
            token = x_token.strip()
        if token:
            user = check_api_token(token)
            if user:
                g.auth_user = user
                effective_user = _effective_request_user(user)
                g.api_user = effective_user
                return effective_user
    except Exception:
        pass
    try:
        auth = request.authorization
        if auth:
            user = check_api_auth(auth.username, auth.password)
            if user:
                g.auth_user = user
                effective_user = _effective_request_user(user)
                g.api_user = effective_user
                return effective_user
    except Exception:
        pass
    try:
        if getattr(current_user, 'is_authenticated', False):
            return current_user
    except Exception:
        pass
    return None


def _system_user_payload(user=None):
    """Current business user as a _User node from the hidden system config."""
    return _resolve_request_system_user_payload(user or _resolve_request_user_optional())


def current_system_user_payload_global():
    """Bridge used by nodes.py when no explicit runtime context was passed."""
    if has_request_context():
        cached = getattr(g, "_nl_current_system_user_payload", None)
        if cached is not None:
            return cached
    payload = _system_user_payload(_resolve_request_user_optional())
    if has_request_context():
        g._nl_current_system_user_payload = payload
    return payload


def resolve_system_user_view_global(value, default=""):
    """Resolve a hidden ``_System$_User`` UID to its normal display name.

    Hidden system configurations intentionally have a different configuration
    UID from business nodes.  This bridge lets generic NodeLink/NodeInput code
    resolve those cross-configuration references without exposing _System as a
    normal repository to the user.
    """
    raw = str(value or '').strip()
    if not raw:
        return str(default or '')

    cfg_uid = ''
    class_name = ''
    internal_id = raw
    try:
        cfg_uid, class_name, internal_id = _nodes_mod.parse_uid_any(raw)
        cfg_uid = str(cfg_uid or '').strip()
        class_name = str(class_name or '').strip()
        internal_id = str(internal_id or '').strip()
    except Exception:
        parts = raw.split('$')
        if len(parts) >= 3:
            cfg_uid, class_name, internal_id = parts[0], parts[1], parts[-1]

    if class_name and class_name != RESERVED_USER_CLASS_NAME:
        return str(default or '')

    actor = _resolve_request_user_optional()
    actor_owner_id = _system_owner_id_for_user(actor) if actor is not None else None

    owner_id = None
    if cfg_uid:
        try:
            system_cfg = db.session.execute(
                select(Configuration).where(
                    Configuration.uid == cfg_uid,
                    Configuration.is_system == True,
                )
            ).scalar_one_or_none()
            owner_id = getattr(system_cfg, 'user_id', None) if system_cfg else None
            if actor_owner_id and owner_id and int(owner_id) != int(actor_owner_id):
                return str(default or '')
        except Exception:
            owner_id = None

    if not owner_id and actor_owner_id:
        owner_id = actor_owner_id

    data = _read_system_user_node(owner_id, internal_id) if owner_id else None
    if isinstance(data, dict):
        for key in ('login', 'email', 'name', 'config_display_name'):
            text = str(data.get(key) or '').strip()
            if text:
                return text
    return str(default or '')


def _runtime_system_user_payload_for_request():
    """Current effective business user for Node audit and handler runtime."""
    try:
        actor = getattr(g, 'api_user', None) or _resolve_request_user_optional()
        return _system_user_payload(actor)
    except Exception:
        return {"_id": "", "_class": RESERVED_USER_CLASS_NAME, "_data": {}}


def _reserved_user_fields():
    return [
        {"name": "name", "caption": "Name", "type": "string"},
        {"name": "login", "caption": "Login", "type": "string"},
        {"name": "password", "caption": "Password", "type": "password"},
        {"name": "android_authorization", "caption": "Authorization on Android", "type": "boolean"},
        {"name": "offer_pin", "caption": "Suggest PIN", "type": "boolean"},
    ]


def _reserved_user_class_data_structure() -> str:
    return json.dumps({"fields": _reserved_user_fields()}, ensure_ascii=False)


def _merge_reserved_user_data_structure(existing_value) -> str:
    """Keep existing _User fields but guarantee Android authorization checkboxes exist."""
    required = _reserved_user_fields()
    try:
        parsed = json.loads(existing_value) if isinstance(existing_value, str) and existing_value.strip() else {}
    except Exception:
        parsed = {}

    if isinstance(parsed, list):
        parsed = {"fields": parsed}
    if not isinstance(parsed, dict):
        parsed = {}

    fields = parsed.get("fields")
    if not isinstance(fields, list):
        fields = []

    by_name = {}
    normalized = []
    for f in fields:
        if not isinstance(f, dict):
            continue
        name = str(f.get("name") or f.get("id") or "").strip()
        if not name:
            continue
        f = dict(f)
        f["name"] = name
        by_name[name] = f
        normalized.append(f)

    for req in required:
        name = req["name"]
        if name not in by_name:
            normalized.append(dict(req))
        else:
            # Do not overwrite custom captions, but make bool fields reliably render as checkboxes.
            if name in {"android_authorization", "offer_pin"}:
                by_name[name]["type"] = "boolean"
                by_name[name].setdefault("caption", req["caption"])
            elif name == "password":
                by_name[name].setdefault("type", "password")
                by_name[name].setdefault("caption", req["caption"])

    parsed["fields"] = normalized
    return json.dumps(parsed, ensure_ascii=False)


def _merge_reserved_user_layout(existing_value) -> str:
    required_names = [f["name"] for f in _reserved_user_fields()]
    try:
        parsed = json.loads(existing_value) if isinstance(existing_value, str) and existing_value.strip() else {}
    except Exception:
        parsed = {}
    if not isinstance(parsed, dict):
        parsed = {}
    parsed.setdefault("type", "form")
    parsed.setdefault("title", "User")
    fields = parsed.get("fields")
    if not isinstance(fields, list):
        fields = []
    existing = {str(x) for x in fields}
    for name in required_names:
        if name not in existing:
            fields.append(name)
    parsed["fields"] = fields
    return json.dumps(parsed, ensure_ascii=False)


def _merge_reserved_user_indexes(existing_value):
    required = {"name": "login", "type": "hash_index", "field": "login"}
    indexes = existing_value
    if isinstance(indexes, str):
        try:
            indexes = json.loads(indexes) if indexes.strip() else []
        except Exception:
            indexes = []
    if not isinstance(indexes, list):
        indexes = []
    has_login = False
    for idx in indexes:
        if not isinstance(idx, dict):
            continue
        if str(idx.get("name") or idx.get("field") or "").strip() == "login":
            has_login = True
            idx.setdefault("type", "hash_index")
            idx.setdefault("field", "login")
    if not has_login:
        indexes.append(required)
    return indexes


def _ensure_reserved_user_class(config: Configuration):
    """Compatibility wrapper.

    Older intermediate patches called this for every business configuration.
    From now on _User belongs only to the hidden system configuration.
    """
    if not config:
        return None
    if bool(getattr(config, 'is_system', False)):
        return _ensure_system_user_class(config)
    return None

def _class_payload_for_config(c):
    return {
        'name': c.name,
        'section': c.section,
        'section_code': c.section_code,
        'has_storage': c.has_storage,
        'display_name': c.display_name,
        'record_view': getattr(c, 'record_view', '') or '',
        'cover_image': c.cover_image,
        'display_image_web': getattr(c, 'display_image_web', '') or '',
        'display_image_table': getattr(c, 'display_image_table', '') or '',
        'init_screen_layout': getattr(c, 'init_screen_layout', '') or '',
        'init_screen_layout_web': getattr(c, 'init_screen_layout_web', '') or '',
        'data_structure': getattr(c, 'data_structure', '') or '',
        'ngenie_role': getattr(c, 'ngenie_role', '') or '',
        'ngenie_prompt': getattr(c, 'ngenie_prompt', '') or '',
        'ngenie_description': getattr(c, 'ngenie_description', '') or '',
        'show_tag_cloud': bool(getattr(c, 'show_tag_cloud', False)),
        'mobile_print_enabled': bool(getattr(c, 'mobile_print_enabled', False)),
        'plug_in': getattr(c, 'plug_in', '') or '',
        'plug_in_web': getattr(c, 'plug_in_web', '') or '',
        'commands': getattr(c, 'commands', '') or '',
        'use_standard_commands': bool(getattr(c, 'use_standard_commands', True)),
        'svg_commands': getattr(c, 'svg_commands', '') or '',
        'migration_register_command': bool(getattr(c, 'migration_register_command', False)),
        'migration_register_on_save': bool(getattr(c, 'migration_register_on_save', False)),
        'migration_send_via_queue': bool(getattr(c, 'migration_send_via_queue', False)),
        'migration_show_contract_nodes_in_section': bool(getattr(c, 'migration_show_contract_nodes_in_section', False)),
        'migration_default_room_uid': getattr(c, 'migration_default_room_uid', '') or '',
        'migration_default_room_alias': getattr(c, 'migration_default_room_alias', '') or '',
        'link_share_mode': getattr(c, 'link_share_mode', '') or '',
        'include_in_contract': bool(getattr(c, 'include_in_contract', False)),
        'indexes': getattr(c, 'indexes_json', None) or [],
        'class_type': c.class_type,
        "system_user_source": bool(getattr(c, "system_user_source", False)),
        'projection_type': getattr(c, 'projection_type', '') or '',
        'projection_kanban_columns': getattr(c, 'projection_kanban_columns', '') or '',
        'print_template_type': getattr(c, 'print_template_type', '') or 'html_jinja',
        'print_target_classes': getattr(c, 'print_target_classes', None) or [],
        'print_html_template': _encode_print_html_template(getattr(c, 'print_html_template', '') or ''),
        'hidden': c.hidden,
                'hide_mobile_client': bool(getattr(c, 'hide_mobile_client', False)),
                'hide_web_client': bool(getattr(c, 'hide_web_client', False)),
                'allow_client_extensions': getattr(c, 'allow_client_extensions', True) is not False,
                'hierarchy_enabled': bool(getattr(c, 'hierarchy_enabled', False)),
        'methods': [{
            'name': m.name,
            'source': m.source,
            'engine': m.engine,
            'code': m.code
        } for m in (getattr(c, 'methods', None) or [])],
        'events': [
            {
                'event': e.event,
                'listener': e.listener,
                'actions': [
                    {
                        'action': a.action,
                        'source': a.source,
                        'server': a.server,
                        'method': _normalize_special_method_name(a.method),
                        'postExecuteMethod': _normalize_special_method_name(a.post_execute_method),
                        **({"methodText": a.method_text} if _is_script_text_method(a.method) else {}),
                        **({"postExecuteMethodText": a.post_execute_text} if _is_script_text_method(a.post_execute_method) else {}),
                        **({"httpFunctionName": a.http_function_name} if _is_http_request_method(a.method) else {}),
                        **({"postHttpFunctionName": a.post_http_function_name} if _is_http_request_method(a.post_execute_method) else {}),
                    }
                    for a in (getattr(e, 'actions', None) or [])
                ]
            }
            for e in (getattr(c, 'event_objs', None) or [])
        ]
    }




def _android_access_policy_for_user(user_obj, owner_id=None):
    """Offline Android policy and tenant-scoped configs available to this user."""
    empty = {
        'full_access': False,
        'full_data_access': False,
        'allowed_configs': [],
        'available_configs': [],
        'has_profiles': False,
        'allowed_classes': [],
        'rls': [],
    }
    if not user_obj:
        return empty

    try:
        user_id = int(getattr(user_obj, 'id', 0) or 0)
        owner_id = int(owner_id or _system_owner_id_for_user(user_obj) or 0)
        is_owner = user_id == owner_id
    except Exception:
        user_id = getattr(user_obj, 'id', None)
        owner_id = owner_id or _system_owner_id_for_user(user_obj)
        is_owner = user_id == owner_id

    configs_by_id = {}
    descriptor_fields = sa.orm.load_only(Configuration.id, Configuration.uid, Configuration.name,
                                         Configuration.version, Configuration.vendor, Configuration.is_system)
    try:
        if is_owner:
            scope_user_ids = select(User.id).where(
                sa.or_(User.id == int(owner_id), User.parent_user_id == int(owner_id))
            )
            rows = db.session.execute(
                select(Configuration).options(descriptor_fields).where(
                    Configuration.user_id.in_(scope_user_ids),
                    sa.or_(Configuration.is_system == False, Configuration.is_system.is_(None)),
                )
            ).scalars().all()
        else:
            rows = db.session.execute(
                select(Configuration).options(descriptor_fields).where(
                    Configuration.user_id == int(user_id),
                    sa.or_(Configuration.is_system == False, Configuration.is_system.is_(None)),
                )
            ).scalars().all()
            rows += db.session.execute(
                select(Configuration).options(descriptor_fields).join(
                    UserConfigAccess, UserConfigAccess.config_id == Configuration.id
                ).where(
                    UserConfigAccess.user_id == int(user_id),
                    sa.or_(Configuration.is_system == False, Configuration.is_system.is_(None)),
                )
            ).scalars().all()
        for cfg in rows:
            if cfg is not None and getattr(cfg, 'uid', None):
                configs_by_id[int(cfg.id)] = cfg
    except Exception:
        pass

    full_data_access = bool(getattr(user_obj, 'full_data_access', False))
    profile_rows = [] if is_owner or full_data_access else _assigned_profile_rows(user_obj, None, None)
    try:
        for row in profile_rows:
            cfg = getattr(row, 'config', None) or db.session.get(Configuration, int(getattr(row, 'config_id', 0) or 0))
            if cfg is not None and getattr(cfg, 'uid', None) and not bool(getattr(cfg, 'is_system', False)):
                configs_by_id[int(cfg.id)] = cfg
    except Exception:
        pass

    def _descriptor(cfg):
        try:
            cfg_url = _api_external_url('get_config', uid=str(cfg.uid))
        except Exception:
            base = str(PUBLIC_API_BASE_URL or '').rstrip('/')
            cfg_url = f"{base}/api/config/{cfg.uid}" if base else ''
        return {
            'uid': str(cfg.uid),
            'name': str(getattr(cfg, 'name', '') or ''),
            'url': cfg_url,
            'version': str(getattr(cfg, 'version', '') or ''),
            'provider': str(getattr(cfg, 'vendor', '') or ''),
        }

    ordered_configs = sorted(
        configs_by_id.values(),
        key=lambda x: (str(getattr(x, 'name', '') or '').lower(), str(getattr(x, 'uid', '') or '')),
    )
    available_configs = [_descriptor(c) for c in ordered_configs]
    allowed_configs = [str(c.uid) for c in ordered_configs]

    if is_owner:
        return {
            'full_access': True,
            'full_data_access': full_data_access,
            'allowed_configs': ['*'],
            'available_configs': available_configs,
            'has_profiles': False,
            'allowed_classes': ['*'],
            'rls': [],
        }

    if full_data_access:
        return {
            'full_access': False,
            'full_data_access': True,
            'allowed_configs': sorted(set(allowed_configs)),
            'available_configs': available_configs,
            'has_profiles': False,
            'allowed_classes': ['*'],
            'rls': [],
        }

    has_profiles = bool(profile_rows)
    allowed_classes = []
    rls_rows = []
    if has_profiles:
        for row in profile_rows:
            if not bool(getattr(row, 'visible', False)):
                continue
            cfg = getattr(row, 'config', None)
            if cfg is None:
                try:
                    cfg = db.session.get(Configuration, int(getattr(row, 'config_id', 0) or 0))
                except Exception:
                    cfg = None
            if cfg is None or not getattr(cfg, 'uid', None):
                continue
            cfg_uid = str(cfg.uid)
            class_name = str(getattr(row, 'class_name', '') or '')
            if not class_name:
                continue
            class_id = f"{cfg_uid}${class_name}"
            allowed_classes.append(class_id)
            if bool(getattr(row, 'rls_enabled', False)):
                rls_rows.append({
                    'profile_uid': getattr(getattr(row, 'profile', None), 'uid', '') or str(getattr(row, 'profile_id', '') or ''),
                    'config_uid': cfg_uid,
                    'class_name': class_name,
                    'class_id': class_id,
                    'mode': str(getattr(row, 'rls_mode', '') or 'allow'),
                    'rules': getattr(row, 'rls_rules_json', None) or [],
                    'has_handler': bool(str(getattr(row, 'rls_handler_code', '') or '').strip()),
                    'handler_revision': hashlib.sha256(str(getattr(row, 'rls_handler_code', '') or '').encode('utf-8')).hexdigest(),
                })

    return {
        'full_access': False,
        'full_data_access': False,
        'allowed_configs': sorted(set(allowed_configs)),
        'available_configs': available_configs,
        'has_profiles': has_profiles,
        'allowed_classes': sorted(set(allowed_classes)),
        'rls': sorted(rls_rows, key=lambda row: (row['class_id'], row['profile_uid'])),
    }


def _assigned_profile_rows(user, config_id=None, class_name=None):
    if not user:
        return []
    user_id = int(getattr(user, 'id', 0) or 0)
    cache = _acl_request_cache()
    all_key = ('profile_rows_all', user_id)
    if all_key not in cache:
        q = (
            select(UserProfileClassAccess)
            .join(UserProfile, UserProfileClassAccess.profile_id == UserProfile.id)
            .join(UserProfileRole, UserProfileRole.profile_id == UserProfile.id)
            .where(UserProfileRole.user_id == user_id)
        )
        try:
            cache[all_key] = db.session.execute(q).scalars().all()
        except Exception:
            cache[all_key] = []
    rows = cache.get(all_key) or []
    if config_id is not None:
        rows = [r for r in rows if int(getattr(r, 'config_id', 0) or 0) == int(config_id)]
    if class_name is not None:
        rows = [r for r in rows if str(getattr(r, 'class_name', '') or '') == str(class_name)]
    return rows


def user_can_access_class(user, config_uid: str, class_name: str) -> bool:
    if not user or not config_uid or not class_name:
        return False
    uid = str(config_uid)
    class_name = str(class_name)
    user_id = getattr(user, 'id', None)
    cache = _acl_request_cache()
    key = ('class_access', user_id, uid, class_name)
    if key in cache:
        return bool(cache[key])

    cfg = _cached_config_by_uid(uid)
    if not cfg:
        cache[key] = False
        return False
    if bool(getattr(cfg, 'is_system', False)):
        result = class_name == RESERVED_USER_CLASS_NAME and user_can_access_config(user, uid)
        cache[key] = result
        return result
    if _user_is_config_scope_owner(user, cfg):
        cache[key] = True
        return True
    if not user_can_access_config(user, uid):
        cache[key] = False
        return False
    if bool(getattr(user, 'full_data_access', False)):
        cache[key] = True
        return True

    all_profile_rows = _assigned_profile_rows(user, None, None)
    if not all_profile_rows:
        cache[key] = True
        return True

    result = any(
        int(getattr(r, 'config_id', 0) or 0) == int(cfg.id)
        and str(getattr(r, 'class_name', '') or '') == class_name
        and bool(getattr(r, 'visible', False))
        for r in all_profile_rows
    )
    cache[key] = result
    return result


def _normalize_list(value):
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        return [str(x).strip() for x in value if str(x).strip()]
    text_value = str(value).replace('\n', ',').replace(';', ',')
    return [x.strip() for x in text_value.split(',') if x.strip()]


def _rls_get(source, path):
    """Read a nested value from a node data dict by a field path like 'department' or 'owner.department'."""
    cur = source or {}
    for part in str(path or '').split('.'):
        if not part:
            continue
        if isinstance(cur, dict):
            cur = cur.get(part)
        else:
            return None
    return cur


def _rls_list(value):
    """Return value as a list for RLS comparisons."""
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        return list(value)
    return [value]


def _data_values_for_field(data: dict, field_name: str):
    return _rls_list(_rls_get(data, field_name))


def _rls_normalize_scalar(value, value_type='string'):
    value_type = str(value_type or 'string').strip().lower()
    if isinstance(value, dict):
        value = value.get('_id') or value.get('id') or value.get('uid') or value.get('value') or ''
    if value_type in ('node', 'nodelink', 'nodeinput', 'class'):
        text = str(value or '').strip()
        # NodeInput values may be stored either as full uid
        #   config_uid$class_name$node_id
        # or as the plain node id.  RLS picker stores full uid, while many
        # generated forms store only the local id, so compare by node id.
        if '$' in text:
            text = text.split('$')[-1].strip()
        return text
    if value_type in ('number', 'numeric', 'float', 'integer', 'int'):
        try:
            return str(float(str(value).replace(',', '.')))
        except Exception:
            return str(value or '').strip()
    if value_type in ('boolean', 'bool'):
        return 'true' if str(value).strip().lower() in ('1', 'true', 'yes', 'y', 'РґР°', 'РёСЃС‚РёРЅР°', 'on') else 'false'
    if value_type in ('date', 'datetime'):
        return str(value or '').strip()[:10]
    return str(value or '').strip()


def _eval_rls_rules(data: dict, rules) -> bool:
    """Table semantics: every row must match. Row format supports field/op/type/values aliases."""
    if not rules:
        return True
    if isinstance(rules, str):
        try:
            rules = json.loads(rules)
        except Exception:
            rules = []
    for row in (rules or []):
        if not isinstance(row, dict):
            continue
        field = row.get('field') or row.get('field_name') or row.get('name')
        op = str(row.get('op') or row.get('operator') or row.get('mode') or 'in').strip().lower()
        value_type = str(row.get('value_type') or row.get('type') or 'string').strip().lower()
        values = [_rls_normalize_scalar(x, value_type) for x in _normalize_list(row.get('values', row.get('value', row.get('list', []))))]
        actual_values = [_rls_normalize_scalar(x, value_type) for x in _rls_list(_rls_get(data, field))]
        actual = actual_values[0] if actual_values else ''
        expected = values[0] if values else ''
        if op in ('=', 'eq', 'equal', 'equals'):
            match = (actual == expected)
        elif op in ('!=', '<>', 'ne', 'neq', 'not_equal', 'not equal'):
            match = (actual != expected)
        elif op in ('not', 'not in', 'not_in', 'РЅРµ', 'РЅРµ РІ СЃРїРёСЃРєРµ', 'exclude'):
            match = not any(x in values for x in actual_values)
        else:
            match = any(x in values for x in actual_values) if values else bool(actual_values)
        if not match:
            return False
    return True


def _eval_rls_handler(row: UserProfileClassAccess, config_uid: str, class_name: str, node_id: str, data: dict) -> bool | None:
    code = str(getattr(row, 'rls_handler_code', '') or '').strip()
    if not code:
        return None
    local_ns = {
        'data': dict(data or {}),
        '_data': dict(data or {}),
        'node_id': node_id,
        '_id': node_id,
        'config_uid': config_uid,
        'class_name': class_name,
        'profile': getattr(row.profile, 'uid', ''),
        'result': None,
        'allow': None,
        'deny': None,
        '_system_user': _system_user_payload(_resolve_request_user_optional()),
    }
    safe_globals = {
        '__builtins__': {'str': str, 'int': int, 'float': float, 'bool': bool, 'len': len, 'any': any, 'all': all, 'min': min, 'max': max, 'sum': sum},
        '_rls_get': _rls_get,
        '_rls_list': _rls_list,
        '_rls_norm': _rls_normalize_scalar,
    }
    exec(compile(code, f"<rls:{config_uid}:{class_name}:{getattr(row.profile, 'uid', '')}>", 'exec'), safe_globals, local_ns)
    if local_ns.get('deny') is True:
        return False
    if local_ns.get('allow') is True:
        return True
    res = local_ns.get('result')
    if res is None:
        return None
    return bool(res)


def update_nodes_rls_index_bulk_global(config_uid, class_name, items=None):
    """Bulk RLS bridge: load profile rules once for the whole chunk."""
    cfg = db.session.execute(
        select(Configuration).where(Configuration.uid == str(config_uid))
    ).scalar_one_or_none()
    if not cfg:
        return {"ok": False, "error": "config not found"}
    rows = db.session.execute(
        select(UserProfileClassAccess).where(
            UserProfileClassAccess.config_id == cfg.id,
            UserProfileClassAccess.class_name == str(class_name),
            UserProfileClassAccess.rls_enabled == True,
        )
    ).scalars().all()
    if not rows:
        return {"ok": True, "count": 0, "profiles": 0}
    import nodes as _nodes_mod_local
    count = 0
    for item in list(items or []):
        if not isinstance(item, dict):
            continue
        node_id = str(item.get("node_id") or item.get("_id") or "").strip()
        data = item.get("data") if isinstance(item.get("data"), dict) else {}
        if not node_id:
            continue
        for row in rows:
            profile_uid = getattr(row.profile, "uid", "") or str(row.profile_id)
            try:
                handler_decision = _eval_rls_handler(
                    row, str(config_uid), str(class_name), node_id, data
                )
            except Exception as exc:
                handler_decision = False
                print("RLS handler error:", exc)
            listed = (
                handler_decision
                if handler_decision is not None
                else _eval_rls_rules(data, getattr(row, "rls_rules_json", None) or [])
            )
            mode = str(getattr(row, "rls_mode", "") or "allow").lower()
            allowed = (not listed) if mode in ("deny", "forbid", "exclude") else bool(listed)
            try:
                _nodes_mod_local.set_rls_decision(
                    str(config_uid), str(class_name), node_id, profile_uid, bool(allowed)
                )
                count += 1
            except Exception as exc:
                print("RLS index write error:", exc)
    return {"ok": True, "count": count, "profiles": len(rows)}


def update_node_rls_index_global(config_uid, class_name, node_id, data=None):
    """Bridge from nodes.py: recompute profile decisions for a saved node."""
    cfg = db.session.execute(select(Configuration).where(Configuration.uid == str(config_uid))).scalar_one_or_none()
    if not cfg:
        return {'ok': False, 'error': 'config not found'}
    rows = db.session.execute(
        select(UserProfileClassAccess).where(
            UserProfileClassAccess.config_id == cfg.id,
            UserProfileClassAccess.class_name == str(class_name),
            UserProfileClassAccess.rls_enabled == True,
        )
    ).scalars().all()
    import nodes as _nodes_mod_local
    count = 0
    for row in rows:
        profile_uid = getattr(row.profile, 'uid', '') or str(row.profile_id)
        try:
            handler_decision = _eval_rls_handler(row, str(config_uid), str(class_name), str(node_id), data or {})
        except Exception as e:
            handler_decision = False
            print('RLS handler error:', e)
        listed = handler_decision if handler_decision is not None else _eval_rls_rules(data or {}, getattr(row, 'rls_rules_json', None) or [])
        mode = str(getattr(row, 'rls_mode', '') or 'allow').lower()
        allowed = (not listed) if mode in ('deny', 'forbid', 'exclude') else bool(listed)
        try:
            _nodes_mod_local.set_rls_decision(str(config_uid), str(class_name), str(node_id), profile_uid, bool(allowed))
            count += 1
        except Exception as e:
            print('RLS index write error:', e)
    return {'ok': True, 'count': count}


def user_can_access_node(user, config_uid: str, class_name: str, node_id: str, data=None) -> bool:
    if not user_can_access_class(user, config_uid, class_name):
        return False
    uid = str(config_uid)
    class_name = str(class_name)
    node_id = str(node_id or '')
    user_id = getattr(user, 'id', None)
    cache = _acl_request_cache()

    cfg = _cached_config_by_uid(uid)
    if not cfg or _user_is_config_scope_owner(user, cfg) or (not bool(getattr(cfg, "is_system", False)) and bool(getattr(user, 'full_data_access', False))):
        return True

    rows_key = ('visible_rls_rows', user_id, getattr(cfg, 'id', None), class_name)
    if rows_key not in cache:
        rows = [r for r in _assigned_profile_rows(user, cfg.id, class_name) if bool(getattr(r, 'visible', False))]
        cache[rows_key] = [r for r in rows if bool(getattr(r, 'rls_enabled', False))]
    rls_rows = cache.get(rows_key) or []
    if not rls_rows:
        return True

    # The same node may be checked several times while one request is rendered/opened.
    # Data is stable during that request, so cache the final decision by node id.
    decision_key = ('node_access', user_id, uid, class_name, node_id)
    if decision_key in cache:
        return bool(cache[decision_key])

    node_data = data or {}
    any_allowed = False
    for row in rls_rows:
        try:
            handler_decision = _eval_rls_handler(row, uid, class_name, node_id, node_data)
        except Exception as e:
            handler_decision = False
            print('RLS handler error:', e)
        listed = handler_decision if handler_decision is not None else _eval_rls_rules(node_data, getattr(row, 'rls_rules_json', None) or [])
        mode = str(getattr(row, 'rls_mode', '') or 'allow').lower()
        allowed = (not listed) if mode in ('deny', 'forbid', 'exclude') else bool(listed)
        if mode in ('deny', 'forbid', 'exclude') and not allowed:
            cache[decision_key] = False
            return False
        if allowed:
            any_allowed = True
    cache[decision_key] = any_allowed
    return any_allowed


def filter_nodes_for_authorized_user(user, config_uid: str, class_name: str, result: dict) -> dict:
    if not result:
        return {}
    if not user or not user_can_access_class(user, config_uid, class_name):
        return {}
    cfg = _cached_config_by_uid(str(config_uid))
    if cfg and (_user_is_config_scope_owner(user, cfg) or (not bool(getattr(cfg, "is_system", False)) and bool(getattr(user, 'full_data_access', False)))):
        return result

    # No RLS rows means the whole result can be returned without a per-node loop.
    rows = [r for r in _assigned_profile_rows(user, getattr(cfg, 'id', None), class_name) if bool(getattr(r, 'visible', False))] if cfg else []
    if not any(bool(getattr(r, 'rls_enabled', False)) for r in rows):
        return result

    filtered = {}
    for node_id, payload in (result or {}).items():
        data = (payload or {}).get('_data', {}) if isinstance(payload, dict) else {}
        if user_can_access_node(user, config_uid, class_name, node_id, data):
            filtered[node_id] = payload
    return filtered


def _forbidden_response():
    return jsonify({'error': RLS_FORBIDDEN_TEXT}), 403


#Server functions
from sqlitedict import SqliteDict

STORAGE_BASE_PATH = 'node_storage'


os.makedirs(STORAGE_BASE_PATH, exist_ok=True)



app = Flask(__name__)


@app.template_global()
def asset_url(url):
    if SELF_HOSTED:
        return url_for("static", filename="vendor/" + url.split("://", 1)[1])
    return url


def _accept_rejected_response(exc):
    payload = getattr(exc, "payload", None) or {}
    error_code = str(getattr(exc, "error_code", None) or "ACCEPT_REJECTED")
    try:
        status_code = int(getattr(exc, "status_code", 200) or 200)
    except Exception:
        status_code = 200
    if status_code < 100 or status_code > 599:
        status_code = 200
    return jsonify({
        "status": False,
        "error": error_code,
        "data": payload,
    }), status_code
print("FLASK APP ID:", id(app))
print("DB ID:", id(db))
from editor_routes import (init_editor_ui, get_default_server_handlers, _contract_value_page,
                           _build_rls_handler_from_rules, _parse_class_fields_meta_for_profile_editor)
babel = init_editor_ui(app)


sockets = Sockets(app)













class CustomJSONProvider(DefaultJSONProvider):
    def dumps(self, obj, **kwargs):
        kwargs.setdefault('ensure_ascii', False)
        kwargs.setdefault('indent', 4)
        return json.dumps(obj, **kwargs)

    def default(self, o):
        if isinstance(o, uuid.UUID):
            return str(o)
        return super().default(o)
app.json = CustomJSONProvider(app)

active_connections = defaultdict(dict)

# ------------------------------------------------------------------
# WebSocket I/O guard
# ------------------------------------------------------------------
# gevent does not allow two greenlets to wait/write on the same socket at
# the same time.  A slow/disconnected client can therefore turn concurrent
# ws.send()/ws.close() calls into ConcurrentObjectUseError and, in the worst
# case, a libev assertion which aborts the whole process.
#
# All writes and closes go through the helpers below.  Writes are serialized
# per WebSocket.  If another write is stuck for too long, the new frame is
# deliberately dropped: losing one real-time notification is preferable to
# taking down the server.  The client can recover state through the normal
# HTTP/pull paths.
_WS_SEND_LOCK_TIMEOUT = 0.25
_WS_SEND_IO_TIMEOUT = 2.0
_WS_CLOSE_LOCK_TIMEOUT = 2.5
_WS_CLOSE_IO_TIMEOUT = 0.5
_ws_state_fallback = {}
_ws_state_fallback_guard = threading.Lock()


def _ws_io_state(ws):
    """Return per-WebSocket state without requiring changes to connection maps."""
    try:
        state = getattr(ws, '_noda_ws_io_state', None)
        if state is None:
            state = {'lock': Semaphore(1), 'closing': False, 'failed': False}
            setattr(ws, '_noda_ws_io_state', state)
        return state
    except Exception:
        # Very defensive fallback for WebSocket implementations which forbid
        # custom attributes.  gevent-websocket normally allows them.
        key = id(ws)
        with _ws_state_fallback_guard:
            state = _ws_state_fallback.get(key)
            if state is None:
                state = {'lock': Semaphore(1), 'closing': False, 'failed': False}
                _ws_state_fallback[key] = state
            return state


def _ws_is_closed(ws):
    if ws is None:
        return True
    try:
        return bool(ws.closed)
    except Exception:
        return True


def _ws_is_usable(ws):
    if ws is None or _ws_is_closed(ws):
        return False
    try:
        state = _ws_io_state(ws)
        return not state.get('closing') and not state.get('failed')
    except Exception:
        return False


def _safe_ws_send(ws, payload, *, context='', fail_if_busy=False):
    """Best-effort WebSocket send which never propagates socket exceptions."""
    if ws is None:
        return False

    state = _ws_io_state(ws)
    if state.get('closing') or state.get('failed') or _ws_is_closed(ws):
        return False

    lock = state['lock']
    acquired = False
    try:
        acquired = lock.acquire(timeout=_WS_SEND_LOCK_TIMEOUT)
        if not acquired:
            # Another greenlet is already writing (possibly waiting for a
            # blocked TCP socket). Do not create a second gevent socket waiter.
            if context:
                print(f"WebSocket frame dropped ({context}): writer is busy")
            # This is a non-fatal backpressure drop. Keep the connection alive
            # unless the caller explicitly needs guaranteed delivery.
            return not fail_if_busy

        # close() may have marked the connection while we were waiting.
        if state.get('closing') or state.get('failed') or _ws_is_closed(ws):
            return False

        with Timeout(_WS_SEND_IO_TIMEOUT):
            ws.send(payload)
        return True
    except Timeout as exc:
        state['failed'] = True
        state['closing'] = True
        try:
            print(f"WebSocket send timeout{f' ({context})' if context else ''} after {_WS_SEND_IO_TIMEOUT}s")
        except Exception:
            pass
        return False
    except Exception as exc:
        # Catch gevent ConcurrentObjectUseError as well as WebSocketError,
        # BlockingIOError/OSError and any implementation-specific send error.
        # Do not let a broken realtime channel escape into the WSGI server.
        state['failed'] = True
        state['closing'] = True
        try:
            print(f"WebSocket send suppressed{f' ({context})' if context else ''}: {type(exc).__name__}: {exc}")
        except Exception:
            pass
        return False
    finally:
        if acquired:
            try:
                lock.release()
            except Exception:
                pass


def _safe_ws_close(ws, code=None, *, context=''):
    """Best-effort close which never races an in-progress WebSocket write."""
    if ws is None:
        return True

    state = _ws_io_state(ws)
    # Mark first so any new send is rejected before it can wait on the socket.
    state['closing'] = True
    lock = state['lock']
    acquired = False
    try:
        acquired = lock.acquire(timeout=_WS_CLOSE_LOCK_TIMEOUT)
        if not acquired:
            # Most important safety rule: do NOT call ws.close() while another
            # greenlet owns the writer.  Returning from the handler is safer;
            # the transport can be cleaned up by gevent once the writer exits.
            if context:
                print(f"WebSocket close skipped ({context}): writer is busy")
            return False

        if _ws_is_closed(ws):
            return True

        with Timeout(_WS_CLOSE_IO_TIMEOUT):
            if code is None:
                ws.close()
            else:
                ws.close(code=code)
        return True
    except Timeout:
        state['failed'] = True
        try:
            print(f"WebSocket close timeout{f' ({context})' if context else ''} after {_WS_CLOSE_IO_TIMEOUT}s")
        except Exception:
            pass
        return False
    except Exception as exc:
        # Closing a dead socket is non-critical.  Suppress every exception so
        # a client disconnect can never terminate the process.
        state['failed'] = True
        try:
            print(f"WebSocket close suppressed{f' ({context})' if context else ''}: {type(exc).__name__}: {exc}")
        except Exception:
            pass
        return False
    finally:
        if acquired:
            try:
                lock.release()
            except Exception:
                pass


#Node client

# Node browser WebSocket connections (separate channel from Rooms)
# Each item: {"ws": ws, "config_uid": str, "classes": set[str] | None}
node_ws_connections = []

def _cleanup_node_ws():
    """Remove closed/broken node WS connections."""
    global node_ws_connections
    alive = []
    for c in node_ws_connections:
        ws = c.get("ws")
        try:
            if _ws_is_usable(ws):
                alive.append(c)
        except Exception:
            pass
    node_ws_connections = alive

def broadcast_node_change(config_uid: str, class_name: str, node_id: str | None = None, event: str = "changed"):
    """Broadcast a lightweight invalidation event to all subscribed node browser clients."""
    _cleanup_node_ws()
    payload = {
        "type": f"node.{event}",   # node.created / node.updated / node.deleted
        "config_uid": config_uid,
        "class": class_name,
        "id": node_id,
        "ts": datetime.now(timezone.utc).isoformat(),
    }

    dead = []
    for c in node_ws_connections:
        ws = c.get("ws")
        if ws is None:
            dead.append(c)
            continue

        # subscription filter
        sub_cfg = c.get("config_uid")
        sub_classes = c.get("classes")  # None -> all
        if sub_cfg and sub_cfg != config_uid:
            continue
        if sub_classes is not None and class_name not in sub_classes:
            continue

        if not _safe_ws_send(ws, json.dumps(payload), context='node broadcast'):
            dead.append(c)

    if dead:
        node_ws_connections[:] = [c for c in node_ws_connections if c not in dead]

def handle_nodes_websocket(ws):
    """
    WebSocket channel for node browser.
    Client sends:
      {"type":"subscribe","config_uid":"...","classes":["A","B"]}  (classes optional)
    Server sends:
      {"type":"node.updated|node.created|node.deleted", ...}
    """
    subscription = {"ws": ws, "config_uid": None, "classes": None}
    node_ws_connections.append(subscription)

    while _ws_is_usable(ws):
        try:
            msg = ws.receive()
            if msg is None:
                break
            data = json.loads(msg) if isinstance(msg, str) else msg
            mtype = data.get("type")

            if mtype == "subscribe":
                subscription["config_uid"] = data.get("config_uid")
                classes = data.get("classes")
                if classes is None:
                    subscription["classes"] = None
                else:
                    subscription["classes"] = set(classes)

                if not _safe_ws_send(ws, json.dumps({
                    "type": "subscribed",
                    "config_uid": subscription["config_uid"],
                    "classes": list(subscription["classes"]) if subscription["classes"] is not None else None
                }), context='node subscribe ack'):
                    break

            elif mtype == "ping":
                if not _safe_ws_send(ws, json.dumps({"type": "pong"}), context='node pong'):
                    break
        except Exception:
            break

    _cleanup_node_ws()

# Node discussion WebSocket connections (used by the web client Chat tab).
# Each item: {"ws": ws, "node_ids": set[str] | None}
discussion_ws_connections = []

def _cleanup_discussion_ws():
    """Remove closed/broken node-discussion WS connections."""
    global discussion_ws_connections
    alive = []
    for c in discussion_ws_connections:
        ws = c.get("ws")
        try:
            if _ws_is_usable(ws):
                alive.append(c)
        except Exception:
            pass
    discussion_ws_connections = alive

def broadcast_node_discussion_change(node_id: str, message=None, event: str = "message"):
    """Broadcast a lightweight node-discussion event to subscribed browser clients."""
    node_id = str(node_id or '').strip()
    if not node_id:
        return

    _cleanup_discussion_ws()
    # Do not push message contents over this unauthenticated lightweight WS.
    # Browsers receive only a change signal and then reload through the
    # session-protected /client/api/node-discussion endpoint, where messages
    # are filtered by current_user.
    payload = {
        "type": "node_discussion.changed",
        "node_id": node_id,
        "message": None,
        "ts": datetime.now(timezone.utc).isoformat(),
    }

    dead = []
    for c in discussion_ws_connections:
        ws = c.get("ws")
        if ws is None:
            dead.append(c)
            continue

        sub_node_ids = c.get("node_ids")
        if sub_node_ids is not None and node_id not in sub_node_ids:
            continue

        if not _safe_ws_send(ws, json.dumps(payload, ensure_ascii=False), context='discussion broadcast'):
            dead.append(c)

    if dead:
        discussion_ws_connections[:] = [c for c in discussion_ws_connections if c not in dead]

def handle_discussion_websocket(ws):
    """
    WebSocket channel for node discussions.
    Client sends:
      {"type":"subscribe","node_id":"..."}
      {"type":"subscribe","node_ids":["...", "..."]}
    Server sends:
      {"type":"node_discussion.message", "node_id":"...", "message": {...}}
    """
    subscription = {"ws": ws, "node_ids": None}
    discussion_ws_connections.append(subscription)

    while _ws_is_usable(ws):
        try:
            msg = ws.receive()
            if msg is None:
                break
            data = json.loads(msg) if isinstance(msg, str) else msg
            if not isinstance(data, dict):
                continue
            mtype = data.get("type")

            if mtype == "subscribe":
                raw_ids = data.get("node_ids")
                if raw_ids is None and data.get("node_id") is not None:
                    raw_ids = [data.get("node_id")]
                if raw_ids is None:
                    subscription["node_ids"] = None
                else:
                    node_ids = set()
                    for value in raw_ids:
                        value = str(value or '').strip()
                        if value:
                            node_ids.add(value)
                    subscription["node_ids"] = node_ids

                if not _safe_ws_send(ws, json.dumps({
                    "type": "subscribed",
                    "channel": "discussion",
                    "node_ids": list(subscription["node_ids"]) if subscription["node_ids"] is not None else None
                }, ensure_ascii=False), context='discussion subscribe ack'):
                    break

            elif mtype == "ping":
                if not _safe_ws_send(ws, json.dumps({"type": "pong"}), context='discussion pong'):
                    break
        except Exception:
            break

    _cleanup_discussion_ws()


app.config['SECRET_KEY'] = os.environ.get('NODA_FLASK_SECRET') or secrets.token_urlsafe(48)
app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite:///db.sqlite'

app.config['SQLALCHEMY_BINDS'] = {
    # stored near db.sqlite by default
    'client': 'sqlite:///client.sqlite',
}

app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False
app.config['MAX_CONTENT_LENGTH'] = 2 * 1024 * 1024


def _api_node_is_empty_placeholder(node):
    """True for the minimal row Node.__init__ creates before first accepted data."""
    try:
        data = dict(getattr(node, "_data", {}) or {})
    except Exception:
        return False
    system_only = {
        "_id", "_class",
        "_created_user", "_created_date",
        "_last_change_user", "_last_change_date",
    }
    return not any(key not in system_only for key in data.keys())


def _read_json_request_payload():
    """Read ordinary JSON or Android's gzip-compressed JSON body.

    Do not rewrite ``request.environ``/Werkzeug's input stream.  Once
    ``request.get_data()`` has consumed that stream, replacing only WSGI keys can
    leave ``request.get_json()`` looking at an exhausted cached stream and produce
    an otherwise mysterious HTTP 400.  For gzip uploads we decode and parse the
    JSON directly and hand the resulting Python object to the node route.
    """
    encoding = str(request.headers.get("Content-Encoding") or "").lower().strip()
    if encoding != "gzip":
        return request.get_json(), None

    try:
        raw = request.get_data(cache=False)
        decoded = gzip.decompress(raw)

        # The proxy and Flask MAX_CONTENT_LENGTH apply to the compressed wire body.
        # Put a separate cap on the expanded JSON.
        max_decoded = 32 * 1024 * 1024
        if len(decoded) > max_decoded:
            return None, (jsonify({
                "status": False,
                "error": "GZIP_BODY_TOO_LARGE",
                "data": {"message": "Decompressed request body exceeds 32 MB"},
            }), 413)

        return json.loads(decoded.decode("utf-8")), None
    except Exception as exc:
        return None, (jsonify({
            "status": False,
            "error": "INVALID_GZIP_JSON",
            "data": {"message": str(exc)},
        }), 400)

app.config['USER_TIMEZONE'] = 'Europe/Moscow'
app.config['JSON_AS_ASCII'] = False  


TASKS_DB_PATH = 'tasks.db'

db.init_app(app)
login_manager.init_app(app)
login_manager.login_view = 'index'

try:
    with app.app_context():
        ensure_node_discussion_message_table_runtime()
        ensure_user_profile_tables_runtime()
except Exception as _e:
    print('Node discussion runtime schema ensure skipped:', _e)


# ---------------------------------------------------------------
# Lightweight SQLite schema migration
#
# The project doesn't use Alembic. When we add new SQLAlchemy columns,
# existing sqlite DB files won't have them and the app can crash even on
# simple SELECTs (because SQLAlchemy selects all mapped columns).
#
# To keep upgrades zero-touch, we add missing columns with ALTER TABLE
# at startup, before any queries happen.

def _ensure_sqlite_schema():
    """
    Lightweight SQLite schema migration without Alembic.

    IMPORTANT:
    - db.create_all() does NOT add missing columns on SQLite.
    - SQLAlchemy selects all mapped columns; if a column is missing -> crash on SELECT.
    - This function must run BEFORE any queries.
    

    """

    def _table_exists(name: str) -> bool:
        try:
            return name in sa.inspect(db.engine).get_table_names()
        except Exception:
            return False

    def _get_cols(table: str) -> set[str]:
        try:
            return {c["name"] for c in sa.inspect(db.engine).get_columns(table)}
        except Exception:
            return set()

    try:
        if not _table_exists('raw_node'):
            with db.engine.begin() as conn:
                conn.execute(text("""
                    CREATE TABLE raw_node (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        node_id VARCHAR(255) NOT NULL UNIQUE,
                        payload_json JSON NOT NULL,
                        content_type VARCHAR(64) NOT NULL DEFAULT 'node',
                        owner_user_id INTEGER NULL,
                        created_at DATETIME NULL,
                        updated_at DATETIME NULL
                    )
                """))
                conn.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS ix_raw_node_node_id ON raw_node(node_id)"))
                conn.execute(text("CREATE INDEX IF NOT EXISTS ix_raw_node_owner_user_id ON raw_node(owner_user_id)"))
    except Exception as e:
        print("Could not ensure raw_node table:", e)

    try:
        inspector = sa.inspect(db.engine)
    except Exception as e:
        print("Could not create inspector:", e)
        return

    # 1) Ensure base tables exist (creates missing tables only)
    try:
        db.create_all()
    except Exception as e:
        print("Could not create_all:", e)

    # Client bind tables (optional)
    try:
        db.create_all(bind_key="client")
    except Exception:
        pass

    def _add_col(table: str, col_sql: str, col_name: str):
        # refresh cols lazily
        cols = _get_cols(table)
        if col_name in cols:
            return
        try:
            with db.engine.begin() as conn:
                conn.execute(sa.text(f"ALTER TABLE {table} ADD COLUMN {col_sql}"))
            print(f"Migration: {table} add column {col_name}")
        except Exception as e:
            print(f"Could not add column {table}.{col_name}:", e)

    def _create_index(sql: str, label: str):
        try:
            with db.engine.begin() as conn:
                conn.execute(sa.text(sql))
            print(f"Migration: {label}")
        except Exception as e:
            # indexes may already exist; keep silent-ish
            print(f"Could not create index ({label}):", e)

    # ------------------------------------------------------------
    # config_timer migrations
    # ------------------------------------------------------------
    try:
        if not _table_exists("config_timer") or not _table_exists("config_timer_action"):
            db.create_all()
            print("Created config_timer/config_timer_action tables")
        if _table_exists("config_timer"):
            _add_col("config_timer", "worker BOOLEAN DEFAULT 0", "worker")
            _add_col("config_timer", "runtime VARCHAR(20) DEFAULT 'server'", "runtime")
            try:
                with db.engine.begin() as conn:
                    conn.execute(sa.text("UPDATE config_timer SET period_seconds = 900 WHERE period_seconds IS NULL OR (period_seconds < 900 AND (runtime IS NULL OR runtime = '' OR runtime = 'server' OR worker = 1))"))
                    conn.execute(sa.text("UPDATE config_timer SET runtime = 'server' WHERE runtime IS NULL OR runtime = ''"))
            except Exception as e:
                print("Could not normalize config_timer rows:", e)
    except Exception as e:
        print("Could not ensure timer tables:", e)


    # ------------------------------------------------------------
    # node_discussion_message migrations
    # Permanent history for node-discussion messages only.
    # ------------------------------------------------------------
    try:
        if not _table_exists('node_discussion_message'):
            with db.engine.begin() as conn:
                conn.execute(text("""
                    CREATE TABLE node_discussion_message (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        node_id VARCHAR(255) NOT NULL,
                        client_message_id VARCHAR(128) NOT NULL UNIQUE,
                        sender_user VARCHAR(255),
                        sender_display_name VARCHAR(255) DEFAULT '',
                        target_type VARCHAR(32) NOT NULL DEFAULT 'user',
                        target_id VARCHAR(255) NOT NULL,
                        text TEXT DEFAULT '',
                        image TEXT,
                        image_url TEXT,
                        payload_json JSON,
                        delivery_status VARCHAR(32) DEFAULT 'accepted',
                        created_at DATETIME
                    )
                """))
                conn.execute(text("CREATE INDEX IF NOT EXISTS ix_node_discussion_message_node_id ON node_discussion_message(node_id)"))
                conn.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS ux_node_discussion_message_client_message_id ON node_discussion_message(client_message_id)"))
                conn.execute(text("CREATE INDEX IF NOT EXISTS ix_node_discussion_message_created_at ON node_discussion_message(created_at)"))
                conn.execute(text("CREATE INDEX IF NOT EXISTS ix_node_discussion_message_target ON node_discussion_message(target_type, target_id)"))
    except Exception as e:
        print("Could not ensure node_discussion_message table:", e)

    # ------------------------------------------------------------
    # configuration / class publishing migrations
    # ------------------------------------------------------------
    if _table_exists("configuration"):
        cfg_cols = _get_cols("configuration")
        if "demo_product" not in cfg_cols:
            _add_col("configuration", "demo_product BOOLEAN DEFAULT FALSE", "demo_product")
        if "demo_source_revision" not in cfg_cols:
            _add_col("configuration", "demo_source_revision VARCHAR(64) DEFAULT ''", "demo_source_revision")
        if "demo_language" not in cfg_cols:
            _add_col("configuration", "demo_language VARCHAR(2) DEFAULT ''", "demo_language")
        if "demo_install_allowed" not in cfg_cols:
            _add_col("configuration", "demo_install_allowed BOOLEAN DEFAULT FALSE", "demo_install_allowed")
        if "description" not in cfg_cols:
            _add_col("configuration", 'description TEXT DEFAULT ""', "description")
        if "mcp_oauth_enabled" not in cfg_cols:
            _add_col("configuration", "mcp_oauth_enabled BOOLEAN NOT NULL DEFAULT TRUE", "mcp_oauth_enabled")
        if "designer_hidden" not in cfg_cols:
            _add_col("configuration", "designer_hidden BOOLEAN DEFAULT FALSE", "designer_hidden")
        if "demo_source_uid" not in cfg_cols:
            _add_col("configuration", 'demo_source_uid VARCHAR(36) DEFAULT ""', "demo_source_uid")
        _create_index(
            "CREATE INDEX IF NOT EXISTS ix_configuration_demo_product ON configuration (demo_product)",
            "configuration.demo_product",
        )
        _create_index(
            "CREATE INDEX IF NOT EXISTS ix_configuration_demo_install_allowed ON configuration (demo_install_allowed)",
            "configuration.demo_install_allowed",
        )
        _create_index(
            "CREATE INDEX IF NOT EXISTS ix_configuration_designer_hidden ON configuration (designer_hidden)",
            "configuration.designer_hidden",
        )
        _create_index(
            "CREATE INDEX IF NOT EXISTS ix_configuration_demo_source_uid ON configuration (demo_source_uid)",
            "configuration.demo_source_uid",
        )
    if _table_exists("config_class"):
        class_cols = _get_cols("config_class")
        if "migration_show_contract_nodes_in_section" not in class_cols:
            _add_col("config_class", "migration_show_contract_nodes_in_section BOOLEAN DEFAULT FALSE", "migration_show_contract_nodes_in_section")
        if "include_in_contract" not in class_cols:
            _add_col("config_class", "include_in_contract BOOLEAN DEFAULT FALSE", "include_in_contract")
        _create_index(
            "CREATE INDEX IF NOT EXISTS ix_config_class_include_in_contract ON config_class (include_in_contract)",
            "config_class.include_in_contract",
        )

    # ------------------------------------------------------------
    # contract migrations
    # ------------------------------------------------------------
    if _table_exists("contract"):
        ccols = _get_cols("contract")
        if "source_classes_json" not in ccols:
            _add_col("contract", "source_classes_json JSON", "source_classes_json")

    # ------------------------------------------------------------
    # user table migrations
    # ------------------------------------------------------------
    if _table_exists("user"):
        ucols = _get_cols("user")
        if "config_display_name" not in ucols:
            _add_col("user", 'config_display_name VARCHAR(100) DEFAULT ""', "config_display_name")

        # Backward compatible defaults: existing users keep access
        if "can_designer" not in ucols:
            _add_col("user", "can_designer BOOLEAN DEFAULT TRUE", "can_designer")
        if "can_client" not in ucols:
            _add_col("user", "can_client BOOLEAN DEFAULT TRUE", "can_client")
        if "can_api" not in ucols:
            _add_col("user", "can_api BOOLEAN DEFAULT TRUE", "can_api")
        if "can_manage_users" not in ucols:
            _add_col("user", "can_manage_users BOOLEAN DEFAULT FALSE", "can_manage_users")
        if "can_manage_rooms" not in ucols:
            _add_col("user", "can_manage_rooms BOOLEAN DEFAULT FALSE", "can_manage_rooms")
        if "can_manage_servers" not in ucols:
            _add_col("user", "can_manage_servers BOOLEAN DEFAULT FALSE", "can_manage_servers")
        if "parent_user_id" not in ucols:
            _add_col("user", "parent_user_id INTEGER", "parent_user_id")

    # ------------------------------------------------------------
    # nGenie Code feature request migrations
    # ------------------------------------------------------------
    try:
        with db.engine.begin() as conn:
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS ngenie_code_feature_request (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at DATETIME,
                    user_id INTEGER,
                    config_id INTEGER,
                    config_uid VARCHAR(100) DEFAULT '',
                    config_name VARCHAR(200) DEFAULT '',
                    prompt TEXT DEFAULT '',
                    requested_feature TEXT DEFAULT '',
                    reason TEXT DEFAULT '',
                    llm_response TEXT DEFAULT '',
                    status VARCHAR(32) DEFAULT 'new'
                )
            """))
            conn.execute(text("CREATE INDEX IF NOT EXISTS ix_ngenie_code_feature_request_created_at ON ngenie_code_feature_request(created_at)"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS ix_ngenie_code_feature_request_user_id ON ngenie_code_feature_request(user_id)"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS ix_ngenie_code_feature_request_config_id ON ngenie_code_feature_request(config_id)"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS ix_ngenie_code_feature_request_status ON ngenie_code_feature_request(status)"))
    except Exception as e:
        print('Could not ensure ngenie_code_feature_request table:', e)

    # ------------------------------------------------------------
    # config_section migrations
    # ------------------------------------------------------------
    if _table_exists("config_section"):
        scols = _get_cols("config_section")
        if "commands" not in scols:
            _add_col("config_section", "commands TEXT", "commands")
        if "hide_mobile_client" not in scols:
            _add_col("config_section", "hide_mobile_client BOOLEAN DEFAULT FALSE", "hide_mobile_client")
        if "hide_web_client" not in scols:
            _add_col("config_section", "hide_web_client BOOLEAN DEFAULT FALSE", "hide_web_client")
        if "allow_client_extensions" not in scols:
            _add_col("config_section", "allow_client_extensions BOOLEAN DEFAULT TRUE", "allow_client_extensions")
        if "hierarchy_enabled" not in scols:
            _add_col("config_section", "hierarchy_enabled BOOLEAN DEFAULT FALSE", "hierarchy_enabled")
        if "parent_code" not in scols:
            _add_col("config_section", "parent_code VARCHAR(100) DEFAULT ''", "parent_code")
        if "mobile_form_node" not in scols:
            _add_col("config_section", "mobile_form_node VARCHAR(300) DEFAULT ''", "mobile_form_node")
        if "web_form_node" not in scols:
            _add_col("config_section", "web_form_node VARCHAR(300) DEFAULT ''", "web_form_node")
        if "web_list_view" not in scols:
            _add_col("config_section", "web_list_view VARCHAR(10) DEFAULT 'grid'", "web_list_view")

    # ------------------------------------------------------------
    # dataset migrations
    # ------------------------------------------------------------
    if _table_exists("dataset"):
        dcols = _get_cols("dataset")
        if "view_template" not in dcols:
            _add_col("dataset", "view_template TEXT", "view_template")
        if "autoload" not in dcols:
            _add_col("dataset", "autoload BOOLEAN DEFAULT FALSE", "autoload")

    # ------------------------------------------------------------
    # configuration migrations
    # ------------------------------------------------------------
    if _table_exists("configuration"):
        ccols = _get_cols("configuration")

        if "content_uid" not in ccols:
            _add_col("configuration", "content_uid VARCHAR(100)", "content_uid")
        if "vendor" not in ccols:
            _add_col("configuration", "vendor TEXT", "vendor")

        # common_layouts JSON
        if "common_layouts" not in ccols:
            _add_col("configuration", "common_layouts JSON", "common_layouts")
        if "ngenie_prompt" not in ccols:
            _add_col("configuration", 'ngenie_prompt TEXT DEFAULT ""', "ngenie_prompt")
        if "compute_engines" not in ccols:
            _add_col("configuration", "compute_engines JSON DEFAULT '{}'", "compute_engines")
        if "ngenie_code_locked" not in ccols:
            _add_col("configuration", "ngenie_code_locked BOOLEAN DEFAULT 0", "ngenie_code_locked")
        if "ngenie_code_instruction" not in ccols:
            _add_col("configuration", 'ngenie_code_instruction TEXT DEFAULT ""', "ngenie_code_instruction")
        if "ngenie_code_example" not in ccols:
            _add_col("configuration", 'ngenie_code_example TEXT DEFAULT ""', "ngenie_code_example")
        if "demo_product" not in ccols:
            _add_col("configuration", "demo_product BOOLEAN DEFAULT FALSE", "demo_product")
        if "demo_source_revision" not in ccols:
            _add_col("configuration", "demo_source_revision VARCHAR(64) DEFAULT ''", "demo_source_revision")
        if "demo_language" not in ccols:
            _add_col("configuration", "demo_language VARCHAR(2) DEFAULT ''", "demo_language")
        if "demo_install_allowed" not in ccols:
            _add_col("configuration", "demo_install_allowed BOOLEAN DEFAULT FALSE", "demo_install_allowed")
        if "description" not in ccols:
            _add_col("configuration", 'description TEXT DEFAULT ""', "description")
        if "designer_hidden" not in ccols:
            _add_col("configuration", "designer_hidden BOOLEAN DEFAULT FALSE", "designer_hidden")
        if "demo_source_uid" not in ccols:
            _add_col("configuration", 'demo_source_uid VARCHAR(36) DEFAULT ""', "demo_source_uid")

        if "user_id" not in ccols:
            _add_col("configuration", "user_id INTEGER", "user_id")
            # best-effort fill for old rows
            try:
                first_user = db.session.execute(select(User)).scalar()
                if first_user:
                    with db.engine.begin() as conn:
                        conn.execute(
                            sa.text("UPDATE configuration SET user_id = :uid WHERE user_id IS NULL"),
                            {"uid": first_user.id},
                        )
                _create_index(
                    "CREATE INDEX IF NOT EXISTS ix_configuration_user_id ON configuration (user_id)",
                    "configuration.user_id index",
                )
            except Exception as e:
                print("Could not backfill configuration.user_id:", e)

        if "server_name" not in ccols:
            _add_col("configuration", 'server_name VARCHAR(100) DEFAULT ""', "server_name")

        if "nodes_handlers" not in ccols:
            _add_col("configuration", "nodes_handlers TEXT", "nodes_handlers")
        if "nodes_handlers_meta" not in ccols:
            _add_col("configuration", "nodes_handlers_meta JSON", "nodes_handlers_meta")

        if "nodes_server_handlers" not in ccols:
            _add_col("configuration", "nodes_server_handlers TEXT", "nodes_server_handlers")
        if "nodes_server_handlers_meta" not in ccols:
            _add_col("configuration", "nodes_server_handlers_meta JSON", "nodes_server_handlers_meta")

        if "version" not in ccols:
            _add_col("configuration", 'version VARCHAR(20) DEFAULT "00.00.01"', "version")

        if "last_modified" not in ccols:
            _add_col("configuration", "last_modified DATETIME", "last_modified")
            # fill nulls
            try:
                with db.engine.begin() as conn:
                    conn.execute(sa.text(
                        "UPDATE configuration SET last_modified = CURRENT_TIMESTAMP "
                        "WHERE last_modified IS NULL"
                    ))
            except Exception as e:
                print("Could not backfill configuration.last_modified:", e)

        # best-effort normalize existing rows (content_uid/vendor)
        try:
            for cfg in Configuration.query.all():
                if not getattr(cfg, "content_uid", None):
                    cfg.content_uid = str(uuid.uuid4())
                if not getattr(cfg, "vendor", None):
                    # keep existing behavior
                    cfg.vendor = (cfg.user.config_display_name or cfg.user.email) if cfg.user else ""
            db.session.commit()
        except Exception as e:
            print("Could not normalize configuration rows:", e)
            db.session.rollback()

    # ------------------------------------------------------------
    # config_class migrations (this is where your crash came from)
    # ------------------------------------------------------------
    if _table_exists("config_class"):
        cols = _get_cols("config_class")

        # legacy / structural fields
        if "has_storage" not in cols:
            _add_col("config_class", "has_storage BOOLEAN DEFAULT FALSE", "has_storage")
        if "class_type" not in cols:
            _add_col("config_class", "class_type VARCHAR(50)", "class_type")
        if "projection_type" not in cols:
            _add_col("config_class", 'projection_type VARCHAR(50) DEFAULT ""', "projection_type")
        if "projection_kanban_columns" not in cols:
            _add_col("config_class", 'projection_kanban_columns TEXT DEFAULT ""', "projection_kanban_columns")
        if "print_template_type" not in cols:
            _add_col("config_class", 'print_template_type VARCHAR(50) DEFAULT "html_jinja"', "print_template_type")
        if "print_target_classes" not in cols:
            _add_col("config_class", 'print_target_classes JSON', "print_target_classes")
        if "print_html_template" not in cols:
            _add_col("config_class", 'print_html_template TEXT DEFAULT ""', "print_html_template")
        if "hidden" not in cols:
            _add_col("config_class", "hidden BOOLEAN DEFAULT FALSE", "hidden")

        if "section" not in cols:
            _add_col("config_class", "section VARCHAR(100)", "section")
        if "section_code" not in cols:
            _add_col("config_class", "section_code VARCHAR(100)", "section_code")

        if "display_name" not in cols:
            _add_col("config_class", "display_name VARCHAR(100)", "display_name")
        if "record_view" not in cols:
            _add_col("config_class", 'record_view TEXT DEFAULT ""', "record_view")
        if "cover_image" not in cols:
            _add_col("config_class", "cover_image TEXT", "cover_image")

        # JSON/events column
        if "events" not in cols:
            _add_col("config_class", "events TEXT", "events")

        # display/layout fields
        if "display_image_web" not in cols:
            _add_col("config_class", 'display_image_web TEXT DEFAULT ""', "display_image_web")
        if "display_image_table" not in cols:
            _add_col("config_class", 'display_image_table TEXT DEFAULT ""', "display_image_table")
        if "init_screen_layout" not in cols:
            _add_col("config_class", 'init_screen_layout TEXT DEFAULT ""', "init_screen_layout")
        if "init_screen_layout_web" not in cols:
            _add_col("config_class", 'init_screen_layout_web TEXT DEFAULT ""', "init_screen_layout_web")
        if "data_structure" not in cols:
            _add_col("config_class", 'data_structure TEXT DEFAULT ""', "data_structure")
        if "ngenie_role" not in cols:
            _add_col("config_class", 'ngenie_role VARCHAR(30) DEFAULT ""', "ngenie_role")
        if "ngenie_prompt" not in cols:
            _add_col("config_class", 'ngenie_prompt TEXT DEFAULT ""', "ngenie_prompt")
        if "ngenie_description" not in cols:
            _add_col("config_class", 'ngenie_description TEXT DEFAULT ""', "ngenie_description")
        if "show_tag_cloud" not in cols:
            _add_col("config_class", "show_tag_cloud BOOLEAN DEFAULT FALSE", "show_tag_cloud")
        if "mobile_print_enabled" not in cols:
            _add_col("config_class", "mobile_print_enabled BOOLEAN DEFAULT FALSE", "mobile_print_enabled")

        if "hide_mobile_client" not in cols:
            _add_col("config_class", "hide_mobile_client BOOLEAN DEFAULT FALSE", "hide_mobile_client")
        if "hide_web_client" not in cols:
            _add_col("config_class", "hide_web_client BOOLEAN DEFAULT FALSE", "hide_web_client")
        if "allow_client_extensions" not in cols:
            _add_col("config_class", "allow_client_extensions BOOLEAN DEFAULT TRUE", "allow_client_extensions")
        if "hierarchy_enabled" not in cols:
            _add_col("config_class", "hierarchy_enabled BOOLEAN DEFAULT FALSE", "hierarchy_enabled")
        if "dashboard_enabled" not in cols:
            _add_col("config_class", "dashboard_enabled BOOLEAN DEFAULT FALSE", "dashboard_enabled")
        if "dashboard_width" not in cols:
            _add_col("config_class", 'dashboard_width VARCHAR(10) DEFAULT "100"', "dashboard_width")
        if "dashboard_top" not in cols:
            _add_col("config_class", "dashboard_top BOOLEAN DEFAULT FALSE", "dashboard_top")
        if "plug_in" not in cols:
            _add_col("config_class", 'plug_in TEXT DEFAULT ""', "plug_in")
        if "plug_in_web" not in cols:
            _add_col("config_class", 'plug_in_web TEXT DEFAULT ""', "plug_in_web")

        # commands UI fields
        if "commands" not in cols:
            _add_col("config_class", 'commands TEXT DEFAULT ""', "commands")
        if "use_standard_commands" not in cols:
            _add_col("config_class", "use_standard_commands BOOLEAN DEFAULT TRUE", "use_standard_commands")
        if "svg_commands" not in cols:
            _add_col("config_class", 'svg_commands TEXT DEFAULT ""', "svg_commands")

        # Migration tab fields
        if "migration_register_command" not in cols:
            _add_col("config_class", "migration_register_command BOOLEAN DEFAULT 0", "migration_register_command")
        if "migration_register_on_save" not in cols:
            _add_col("config_class", "migration_register_on_save BOOLEAN DEFAULT 0", "migration_register_on_save")
        if "migration_send_via_queue" not in cols:
            _add_col("config_class", "migration_send_via_queue BOOLEAN DEFAULT 0", "migration_send_via_queue")
        if "migration_show_contract_nodes_in_section" not in cols:
            _add_col("config_class", "migration_show_contract_nodes_in_section BOOLEAN DEFAULT 0", "migration_show_contract_nodes_in_section")
        if "migration_default_room_uid" not in cols:
            _add_col("config_class", 'migration_default_room_uid VARCHAR(36) DEFAULT ""', "migration_default_room_uid")
        if "migration_default_room_alias" not in cols:
            _add_col("config_class", 'migration_default_room_alias VARCHAR(100) DEFAULT ""', "migration_default_room_alias")
        if "link_share_mode" not in cols:
            _add_col("config_class", 'link_share_mode VARCHAR(30) DEFAULT ""', "link_share_mode")
        if "include_in_contract" not in cols:
            _add_col("config_class", "include_in_contract BOOLEAN DEFAULT FALSE", "include_in_contract")
        if "indexes_json" not in cols:
            _add_col("config_class", 'indexes_json JSON', "indexes_json")

    # ------------------------------------------------------------
    # class_method migrations
    # ------------------------------------------------------------
    if _table_exists("class_method"):
        mcols = _get_cols("class_method")
        if "source" not in mcols:
            _add_col("class_method", 'source VARCHAR(100) DEFAULT "internal"', "source")
        if "server" not in mcols:
            _add_col("class_method", 'server VARCHAR(255) DEFAULT "internal"', "server")

    # ------------------------------------------------------------
    # room_objects migrations
    # ------------------------------------------------------------
    if _table_exists("room"):
        room_cols = _get_cols("room")
        if "transport" not in room_cols:
            _add_col("room", 'transport VARCHAR(30) DEFAULT "websocket"', "transport")

    try:
        if not _table_exists("room_device"):
            db.create_all()
    except Exception as e:
        print("Could not ensure room_device table:", e)

    if _table_exists("user_device"):
        udcols = _get_cols("user_device")
        if "device_uid" not in udcols:
            _add_col("user_device", 'device_uid VARCHAR(120) DEFAULT ""', "device_uid")
        if "extra_json" not in udcols:
            _add_col("user_device", 'extra_json JSON', "extra_json")
    else:
        try:
            db.create_all()
        except Exception as e:
            print("Could not ensure user_device table:", e)

    if _table_exists("room_objects"):
        rocols = _get_cols("room_objects")
        if "acknowledged_by" not in rocols:
            _add_col("room_objects", 'acknowledged_by JSON DEFAULT "[]"', "acknowledged_by")

    # ------------------------------------------------------------
    # config_event / config_event_action migrations (tables might be missing on old DB)
    # ------------------------------------------------------------
    # ensure tables exist
    try:
        if not _table_exists("config_event") or not _table_exists("config_event_action"):
            db.create_all()
    except Exception as e:
        print("Could not ensure config_event tables:", e)

    if _table_exists("config_event"):
        ecol = _get_cols("config_event")
        if "config_id" not in ecol:
            _add_col("config_event", "config_id INTEGER", "config_id")
            _create_index(
                "CREATE INDEX IF NOT EXISTS ix_config_event_config_id ON config_event (config_id)",
                "config_event.config_id index",
            )

    if _table_exists("config_event_action"):
        eacols = _get_cols("config_event_action")
        if "event_id" not in eacols:
            _add_col("config_event_action", "event_id INTEGER", "event_id")
            _create_index(
                "CREATE INDEX IF NOT EXISTS ix_config_event_action_event_id ON config_event_action (event_id)",
                "config_event_action.event_id index",
            )

        # NodaScript support
        if "method_text" not in eacols:
            _add_col("config_event_action", 'method_text TEXT DEFAULT ""', "method_text")
        if "post_execute_text" not in eacols:
            _add_col("config_event_action", 'post_execute_text TEXT DEFAULT ""', "post_execute_text")
        if "http_function_name" not in eacols:
            _add_col("config_event_action", 'http_function_name VARCHAR(255) DEFAULT ""', "http_function_name")
        if "post_http_function_name" not in eacols:
            _add_col("config_event_action", 'post_http_function_name VARCHAR(255) DEFAULT ""', "post_http_function_name")

    # ------------------------------------------------------------
    # class_method MCP/nGenie semantic description
    # ------------------------------------------------------------
    if _table_exists("class_method"):
        cmcols = _get_cols("class_method")
        if "ngenie_description" not in cmcols:
            _add_col("class_method", 'ngenie_description TEXT DEFAULT ""', "ngenie_description")

    # ------------------------------------------------------------
    # outgoing_message_log migrations
    # ------------------------------------------------------------
    if _table_exists("outgoing_message_log"):
        mcols = _get_cols("outgoing_message_log")
        if "client_message_id" not in mcols:
            _add_col("outgoing_message_log", 'client_message_id VARCHAR(128)', "client_message_id")
        if "sender_user" not in mcols:
            _add_col("outgoing_message_log", 'sender_user VARCHAR(255)', "sender_user")
        if "target_type" not in mcols:
            _add_col("outgoing_message_log", 'target_type VARCHAR(32) DEFAULT "user"', "target_type")
        if "target_id" not in mcols:
            _add_col("outgoing_message_log", 'target_id VARCHAR(255)', "target_id")
        if "title" not in mcols:
            _add_col("outgoing_message_log", 'title VARCHAR(255)', "title")
        if "body" not in mcols:
            _add_col("outgoing_message_log", 'body TEXT', "body")
        if "payload_json" not in mcols:
            _add_col("outgoing_message_log", 'payload_json JSON', "payload_json")
        if "status" not in mcols:
            _add_col("outgoing_message_log", 'status VARCHAR(32) DEFAULT "queued"', "status")
        if "created_at" not in mcols:
            _add_col("outgoing_message_log", 'created_at DATETIME', "created_at")
        if "accepted_at" not in mcols:
            _add_col("outgoing_message_log", 'accepted_at DATETIME', "accepted_at")
        if "pushed_at" not in mcols:
            _add_col("outgoing_message_log", 'pushed_at DATETIME', "pushed_at")
        if "ack_at" not in mcols:
            _add_col("outgoing_message_log", 'ack_at DATETIME', "ack_at")
        if "ack_by" not in mcols:
            _add_col("outgoing_message_log", 'ack_by VARCHAR(255)', "ack_by")
        if "ack_payload" not in mcols:
            _add_col("outgoing_message_log", 'ack_payload JSON', "ack_payload")
        if "last_error" not in mcols:
            _add_col("outgoing_message_log", 'last_error TEXT', "last_error")

        _create_index('CREATE UNIQUE INDEX IF NOT EXISTS ux_outgoing_message_client_message_id ON outgoing_message_log (client_message_id)', 'ux_outgoing_message_client_message_id')
        _create_index('CREATE INDEX IF NOT EXISTS ix_outgoing_message_target ON outgoing_message_log (target_type, target_id)', 'ix_outgoing_message_target')
        _create_index('CREATE INDEX IF NOT EXISTS ix_outgoing_message_status ON outgoing_message_log (status)', 'ix_outgoing_message_status')


    # ------------------------------------------------------------
    # outgoing_message_device_ack migrations
    # ------------------------------------------------------------
    try:
        if not _table_exists('outgoing_message_device_ack'):
            with db.engine.begin() as conn:
                conn.execute(text("""
                    CREATE TABLE outgoing_message_device_ack (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        message_id INTEGER NOT NULL,
                        client_message_id VARCHAR(128),
                        user_key VARCHAR(255),
                        device_uid VARCHAR(120) NOT NULL,
                        ack_at DATETIME,
                        ack_by VARCHAR(255),
                        ack_payload JSON,
                        created_at DATETIME,
                        updated_at DATETIME
                    )
                """))
        if _table_exists('outgoing_message_device_ack'):
            dacols = _get_cols('outgoing_message_device_ack')
            if 'message_id' not in dacols:
                _add_col('outgoing_message_device_ack', 'message_id INTEGER', 'message_id')
            if 'client_message_id' not in dacols:
                _add_col('outgoing_message_device_ack', 'client_message_id VARCHAR(128)', 'client_message_id')
            if 'user_key' not in dacols:
                _add_col('outgoing_message_device_ack', 'user_key VARCHAR(255)', 'user_key')
            if 'device_uid' not in dacols:
                _add_col('outgoing_message_device_ack', 'device_uid VARCHAR(120)', 'device_uid')
            if 'ack_at' not in dacols:
                _add_col('outgoing_message_device_ack', 'ack_at DATETIME', 'ack_at')
            if 'ack_by' not in dacols:
                _add_col('outgoing_message_device_ack', 'ack_by VARCHAR(255)', 'ack_by')
            if 'ack_payload' not in dacols:
                _add_col('outgoing_message_device_ack', 'ack_payload JSON', 'ack_payload')
            if 'created_at' not in dacols:
                _add_col('outgoing_message_device_ack', 'created_at DATETIME', 'created_at')
            if 'updated_at' not in dacols:
                _add_col('outgoing_message_device_ack', 'updated_at DATETIME', 'updated_at')
            _create_index('CREATE UNIQUE INDEX IF NOT EXISTS ux_outgoing_message_device_ack_msg_device ON outgoing_message_device_ack (message_id, device_uid)', 'ux_outgoing_message_device_ack_msg_device')
            _create_index('CREATE INDEX IF NOT EXISTS ix_outgoing_message_device_ack_user_device ON outgoing_message_device_ack (user_key, device_uid)', 'ix_outgoing_message_device_ack_user_device')
            _create_index('CREATE INDEX IF NOT EXISTS ix_outgoing_message_device_ack_client_message_id ON outgoing_message_device_ack (client_message_id)', 'ix_outgoing_message_device_ack_client_message_id')
    except Exception as e:
        print('Could not ensure outgoing_message_device_ack table:', e)

    # ------------------------------------------------------------
    # message_group / message_group_member migrations
    # ------------------------------------------------------------
    try:
        if not _table_exists('message_group'):
            with db.engine.begin() as conn:
                conn.execute(text("""
                    CREATE TABLE message_group (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        group_id VARCHAR(64) NOT NULL UNIQUE,
                        title VARCHAR(255) NOT NULL,
                        created_by VARCHAR(255),
                        created_at DATETIME,
                        updated_at DATETIME
                    )
                """))
            _create_index('CREATE UNIQUE INDEX IF NOT EXISTS ux_message_group_group_id ON message_group (group_id)', 'ux_message_group_group_id')
            _create_index('CREATE INDEX IF NOT EXISTS ix_message_group_created_by ON message_group (created_by)', 'ix_message_group_created_by')
        if _table_exists('message_group'):
            gcols = _get_cols('message_group')
            if 'group_id' not in gcols:
                _add_col('message_group', 'group_id VARCHAR(64)', 'group_id')
            if 'title' not in gcols:
                _add_col('message_group', 'title VARCHAR(255)', 'title')
            if 'created_by' not in gcols:
                _add_col('message_group', 'created_by VARCHAR(255)', 'created_by')
            if 'created_at' not in gcols:
                _add_col('message_group', 'created_at DATETIME', 'created_at')
            if 'updated_at' not in gcols:
                _add_col('message_group', 'updated_at DATETIME', 'updated_at')
            _create_index('CREATE UNIQUE INDEX IF NOT EXISTS ux_message_group_group_id ON message_group (group_id)', 'ux_message_group_group_id')
            _create_index('CREATE INDEX IF NOT EXISTS ix_message_group_created_by ON message_group (created_by)', 'ix_message_group_created_by')
    except Exception as e:
        print('Could not ensure message_group table:', e)

    try:
        if not _table_exists('message_group_member'):
            with db.engine.begin() as conn:
                conn.execute(text("""
                    CREATE TABLE message_group_member (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        group_id VARCHAR(64) NOT NULL,
                        user_key VARCHAR(255) NOT NULL,
                        created_at DATETIME
                    )
                """))
            _create_index('CREATE UNIQUE INDEX IF NOT EXISTS uq_message_group_member_group_user ON message_group_member (group_id, user_key)', 'uq_message_group_member_group_user')
            _create_index('CREATE INDEX IF NOT EXISTS ix_message_group_member_user_group ON message_group_member (user_key, group_id)', 'ix_message_group_member_user_group')
        if _table_exists('message_group_member'):
            gmcols = _get_cols('message_group_member')
            if 'group_id' not in gmcols:
                _add_col('message_group_member', 'group_id VARCHAR(64)', 'group_id')
            if 'user_key' not in gmcols:
                _add_col('message_group_member', 'user_key VARCHAR(255)', 'user_key')
            if 'created_at' not in gmcols:
                _add_col('message_group_member', 'created_at DATETIME', 'created_at')
            _create_index('CREATE UNIQUE INDEX IF NOT EXISTS uq_message_group_member_group_user ON message_group_member (group_id, user_key)', 'uq_message_group_member_group_user')
            _create_index('CREATE INDEX IF NOT EXISTS ix_message_group_member_user_group ON message_group_member (user_key, group_id)', 'ix_message_group_member_user_group')
    except Exception as e:
        print('Could not ensure message_group_member table:', e)

    # ------------------------------------------------------------
    # event_action migrations (ClassEvent actions)
    # ------------------------------------------------------------
    if _table_exists("event_action"):
        acols = _get_cols("event_action")
        # NodaScript support
        if "method_text" not in acols:
            _add_col("event_action", 'method_text TEXT DEFAULT ""', "method_text")
        if "post_execute_text" not in acols:
            _add_col("event_action", 'post_execute_text TEXT DEFAULT ""', "post_execute_text")
        if "http_function_name" not in acols:
            _add_col("event_action", 'http_function_name VARCHAR(255) DEFAULT ""', "http_function_name")
        if "post_http_function_name" not in acols:
            _add_col("event_action", 'post_http_function_name VARCHAR(255) DEFAULT ""', "post_http_function_name")

def _ensure_optional_quant_ledger_schema():
    """Load the optional quant_ledger package only when its folder is present."""
    module_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "quant_ledger")
    module_file = os.path.join(module_dir, "__init__.py")
    if not os.path.isfile(module_file):
        return False
    try:
        import quant_ledger
        quant_ledger.ensure_schema()
        return True
    except Exception as e:
        print("Could not ensure optional quant_ledger schema:", e)
        return False


# Run schema check immediately on import (works for `flask run` too)
try:
    with app.app_context():
        _ensure_sqlite_schema()
        _ensure_optional_quant_ledger_schema()
except Exception as _e:
    print('SQLite schema ensure skipped:', _e)

try:
    from client_app import routes as client_routes
    client_bp = client_routes.client_bp
    app.register_blueprint(client_bp)
    try:
        if not SELF_HOSTED:
            client_routes.start_server_timer_scheduler(app)
    except Exception as _timer_e:
        print('Server timer scheduler not started:', _timer_e)
except Exception as _e:
    print('Client blueprint not loaded:', _e)

from ai_engine.routes import register as register_ai_engine
register_ai_engine(app, ADMIN_LOGIN)

# Mobile Android uses the same API base URL as /api/config/... .  Keep
# root /api/ngenie/mobile/* aliases in addition to the /client/* routes,
# so the client can build the path from API Url without knowing about the
# web client blueprint prefix.
if 'client_routes' in globals():
    @app.route('/api/ngenie/mobile/plan', methods=['POST'])
    def api_ngenie_mobile_plan_root():
        return client_routes.api_ngenie_mobile_plan()

    @app.route('/api/ngenie/mobile/finalize', methods=['POST'])
    def api_ngenie_mobile_finalize_root():
        return client_routes.api_ngenie_mobile_finalize()


# NOTE: Models are defined throughout this large single-file app.
# Run schema ensure once more near the end of the module so newly added
# columns are present before any runtime SELECTs on updated models.
try:
    with app.app_context():
        _ensure_sqlite_schema()
        _ensure_optional_quant_ledger_schema()
except Exception as _e:
    print('SQLite schema ensure (late) skipped:', _e)




















    

    























      

# Authorization
@login_manager.user_loader
def load_user(user_id):
    return db.session.get(User, int(user_id))

@app.route('/api/get-token', methods=['GET'])
@login_required
def get_token_by_android_id():
    android_id = request.args.get('android_id')
    if not android_id:
        return jsonify({'error': 'android_id is required'}), 400

    device = UserDevice.query.filter_by(user_id=current_user.id, android_id=android_id).first()
    if not device:
        return jsonify({'error': 'device not found'}), 404

    return jsonify({'token': device.token or ''})





def issue_api_token(user) -> str:
    # РґРѕСЃС‚Р°С‚РѕС‡РЅРѕ РґР»РёРЅРЅС‹Р№, URL-safe
    token = secrets.token_urlsafe(48)
    db.session.add(ApiToken(user_id=user.id, token=token))
    db.session.commit()
    return token


def check_api_token(token: str):
    if not token:
        return None
    tok = ApiToken.query.filter_by(token=token, revoked_at=None).first()
    return tok.user if tok else None

@app.route("/api/auth/register", methods=["POST"])
def api_auth_register():
    if SELF_HOSTED:
        return jsonify(error='Registration is disabled'), 403
    data = request.get_json(silent=True) or {}
    email = (data.get("email") or "").strip().lower()
    password = data.get("password") or ""
    name = (data.get("name") or email).strip().lower()

    if not email or not password:
        return jsonify({"error": "email and password are required"}), 400

    existing = User.query.filter_by(email=email).first()
    if existing:
        return jsonify({"error": "user already exists"}), 409

    user = User(
        email=email,
        password=generate_password_hash(password),
        android_password_sha256=hashlib.sha256(password.encode('utf-8')).hexdigest(),
        config_display_name=name,
        can_api=True,
    )
    db.session.add(user)
    db.session.flush()

    device_uid = (data.get('device_uid') or data.get('uid') or data.get('android_id') or '').strip()
    android_id = (data.get('android_id') or device_uid).strip()
    device_model = (data.get('device_model') or '').strip()
    fcm_token = (data.get('fcm_token') or data.get('token') or '').strip()

    device_info = None
    if device_uid or android_id or fcm_token:
        effective_device_uid = device_uid or android_id
        if not effective_device_uid:
            db.session.rollback()
            return jsonify({'error': 'device_uid or android_id is required when registering a device'}), 400

        user_device = UserDevice.query.filter_by(user_id=user.id, android_id=android_id or effective_device_uid).first()
        if not user_device:
            user_device = UserDevice(
                user_id=user.id,
                device_uid=effective_device_uid,
                android_id=android_id or effective_device_uid,
            )
            db.session.add(user_device)

        user_device.device_uid = effective_device_uid
        user_device.android_id = android_id or effective_device_uid
        user_device.device_model = device_model
        user_device.token = fcm_token
        user_device.extra_json = data
        user_device.last_connected = datetime.now(timezone.utc)

        device_info = {
            'device_uid': user_device.device_uid,
            'android_id': user_device.android_id,
        }

    db.session.commit()

    token_value = issue_api_token(user)

    response = {
        'user': {'id': user.id, 'email': user.email,'name':user.config_display_name},
        'access_token': token_value,
    }
    if device_info:
        response['device'] = device_info
    return jsonify(response), 201    

@app.route("/api/auth/login", methods=["POST"])
def api_auth_login():
    data = request.get_json(silent=True) or {}
    email = (data.get("email") or "").strip().lower()
    password = data.get("password") or ""

    if not email or not password:
        return jsonify({"error": "email and password are required"}), 400

    user = User.query.filter_by(email=email).first()

    # Сѓ РІР°СЃ РїР°СЂРѕР»СЊ С…СЂР°РЅРёС‚СЃСЏ РІ user.password (hash)
    if not user or not check_password_hash(user.password, password):
        return jsonify({"error": "Invalid credentials"}), 401

    if not bool(getattr(user, "can_api", False)):
        return jsonify({"error": "Forbidden"}), 403

    # reuse РїРѕСЃР»РµРґРЅРёР№ Р°РєС‚РёРІРЅС‹Р№ С‚РѕРєРµРЅ, С‡С‚РѕР±С‹ РЅРµ РїР»РѕРґРёС‚СЊ
    tok = ApiToken.query.filter_by(user_id=user.id, revoked_at=None).order_by(ApiToken.id.desc()).first()
    token_value = tok.token if tok else issue_api_token(user)

    return jsonify({
        "user": {"id": user.id, "email": user.email, "name":user.config_display_name},
        "access_token": token_value
    }), 200

@app.route('/api/auth/me', methods=['GET'])
def api_auth_required(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        transport_user = None

        bearer = request.headers.get("Authorization", "")
        x_token = request.headers.get("X-API-Token", "")
        token = None
        if bearer.lower().startswith("bearer "):
            token = bearer.split(" ", 1)[1].strip()
        elif x_token:
            token = x_token.strip()
        if token:
            transport_user = check_api_token(token)
            if not transport_user:
                return jsonify({"error": "Unauthorized"}), 401

        if not transport_user:
            auth = request.authorization
            if auth:
                transport_user = check_api_auth(auth.username, auth.password)

        if not transport_user and getattr(current_user, 'is_authenticated', False):
            transport_user = current_user

        if not transport_user:
            return jsonify({"error": "Unauthorized"}), 401
        if not bool(getattr(transport_user, "can_api", False)):
            return jsonify({"error": "Forbidden"}), 403

        # Transport account authenticates the request; the selected _System/_User
        # controls business permissions, but only inside that account's tenant.
        effective_user = _effective_request_user(transport_user)
        if effective_user is None:
            if request.path.startswith('/api/system/'):
                effective_user = transport_user
            else:
                return jsonify({'error': 'Invalid system user'}), 403
        cfg_uid = kwargs.get("config_uid") or kwargs.get("uid")
        if cfg_uid and not user_can_access_config(effective_user, str(cfg_uid)):
            return jsonify({"error": "Forbidden"}), 403

        g.auth_user = transport_user
        g.api_user = effective_user
        try:
            request.auth_user = transport_user
            request.api_user = effective_user
        except Exception:
            pass
        return f(*args, **kwargs)

    return decorated_function


@app.route("/api/s3/upload-url", methods=["POST"])
def get_upload_url():
    # Web client uses Flask-Login cookies; mobile/API clients may use the
    # existing API token/basic auth. Do not issue public upload URLs to
    # anonymous callers.
    upload_user = None
    try:
        if getattr(current_user, 'is_authenticated', False):
            upload_user = current_user
    except Exception:
        upload_user = None

    if upload_user is None:
        bearer = request.headers.get("Authorization", "")
        x_token = request.headers.get("X-API-Token", "")
        token = None
        if bearer.lower().startswith("bearer "):
            token = bearer.split(" ", 1)[1].strip()
        elif x_token:
            token = x_token.strip()
        if token:
            upload_user = check_api_token(token)
        if upload_user is None and request.authorization:
            upload_user = check_api_auth(request.authorization.username, request.authorization.password)
        if upload_user is None:
            return jsonify({"ok": False, "error": "Unauthorized"}), 401
        if not bool(getattr(upload_user, "can_api", False)):
            return jsonify({"ok": False, "error": "Forbidden"}), 403
        g.api_user = upload_user

    data = request.get_json(silent=True) or {}

    original_name = data.get("filename", "file.bin")
    content_type = data.get("content_type", "application/octet-stream")

    ext = ""
    if "." in original_name:
        ext = "." + original_name.rsplit(".", 1)[1].lower()

    upload_user_id = str(getattr(upload_user, 'id', '') or 'user').strip() or 'user'
    object_key = f"uploads/chat/{upload_user_id}/{uuid.uuid4().hex}{ext}"

    if s3 is None:
        return jsonify(ok=False, error="S3 storage is not configured"), 503
    url = s3.generate_presigned_url(
        ClientMethod="put_object",
        Params={
            "Bucket": S3_BUCKET,
            "Key": object_key,
            "ContentType": content_type,
        },
        ExpiresIn=600,  # 10 РјРёРЅСѓС‚
    )

    public_url = s3_public_url(S3_ENDPOINT, S3_BUCKET, object_key)

    return jsonify({
        "upload_url": url,
        "object_key": object_key,
        "method": "PUT",
        "expires_in": 600,
        "headers": {
            "Content-Type": content_type
        },
        "file_url": public_url
    })


#Row nodes
@app.route('/api/raw-node/<node_id>', methods=['POST'])
@api_auth_required
def api_raw_node_post(node_id):
    data = request.get_json(silent=True) or {}

    payload = data.get('payload', data)
    content_type = str(data.get('content_type') or 'node').strip() or 'node'

    obj = db.session.execute(
        select(RawNode).where(RawNode.node_id == str(node_id))
    ).scalar_one_or_none()

    if not client_extensions_enabled():
        old_payload = obj.payload_json if obj is not None else {}
        if (extension_data(payload).get('_extension_managed') in (True, 1, '1', 'true', 'True')
                or extension_data(old_payload).get('_extension_managed') in (True, 1, '1', 'true', 'True')
                or extension_metadata_changed(payload, old_payload)):
            return jsonify({'error': 'Client extensions are disabled on this server'}), 403

    now = datetime.now(timezone.utc)
    api_user = getattr(g, 'api_user', None)

    if obj is None:
        obj = RawNode(
            node_id=str(node_id),
            payload_json=payload,
            content_type=content_type,
            owner_user_id=getattr(api_user, 'id', None),
            created_at=now,
            updated_at=now,
        )
        db.session.add(obj)
    else:
        obj.payload_json = payload
        obj.content_type = content_type
        obj.updated_at = now
        # Preserve existing owner, but bind previously anonymous raw-node rows
        # to the authenticated uploader.  This is only metadata for web-client
        # Received Nodes; GET /api/raw-node/<id> remains link-addressable after
        # Basic/API auth.
        if getattr(obj, 'owner_user_id', None) is None and getattr(api_user, 'id', None) is not None:
            obj.owner_user_id = getattr(api_user, 'id', None)

    db.session.commit()

    # Raw-node URLs may be reused for updated JSON payloads; drop any old
    # cached variants so event dispatch sees fresh class/events data.
    try:
        for _u in (
            f"{request.url_root.rstrip('/')}/api/raw-node/{obj.node_id}",
            f"/api/raw-node/{obj.node_id}",
            f"raw-node/{obj.node_id}",
        ):
            _runtime_cache_invalidate(_u)
    except Exception:
        pass

    return jsonify({
        'ok': True,
        'node_id': obj.node_id,
        'content_type': obj.content_type,
        'created_at': obj.created_at.isoformat() if obj.created_at else None,
        'updated_at': obj.updated_at.isoformat() if obj.updated_at else None,
        'url': f"{request.url_root.rstrip('/')}/api/raw-node/{obj.node_id}"
    })


@app.route('/api/client-extensions/sync', methods=['GET', 'POST'])
@api_auth_required
def api_client_extensions_sync():
    """Account-scoped two-way sync for client-created sections/classes/documents.

    ``ClientExtensionState`` stores only the small schema/section metadata while
    the documents themselves remain canonical ``RawNode`` rows.  POST accepts
    both pieces in one request so Android doesn't have to race a metadata upload
    against a separate fire-and-forget raw-node upload.
    """
    # Extension sync is account-scoped, not RLS-profile-scoped: the API login
    # is the same account which owns the web client data.  A selected _System
    # user may still affect normal business-node permissions, but must not split
    # one account's personal extension workspace into separate islands.
    if not client_extensions_enabled():
        return jsonify({'ok': False, 'error': 'Client extensions are disabled on this server'}), 403
    api_user = getattr(g, 'auth_user', None) or getattr(g, 'api_user', None)
    user_id = int(getattr(api_user, 'id', 0) or 0)
    if not user_id:
        return jsonify({'ok': False, 'error': 'unauthorized'}), 401

    row = db.session.execute(
        select(ClientExtensionState).where(ClientExtensionState.user_id == user_id)
    ).scalar_one_or_none()

    if request.method == 'POST':
        body = request.get_json(silent=True) or {}
        incoming = body.get('state') if isinstance(body.get('state'), dict) else {}
        current = dict(getattr(row, 'state_json', None) or {}) if row is not None else {}
        seed_only = bool(body.get('seed_only'))

        def _technical_extension_name(value, rid):
            value = str(value or '').strip()
            rid = str(rid or '').strip()
            if not value or (rid and value == rid):
                return True
            return bool(re.match(r'^ext_(?:section|class)_[0-9A-Za-z_-]+$', value, re.I))

        def _merge_rows(key, id_keys):
            merged = {}
            order = []
            collections = (incoming.get(key) or [], current.get(key) or []) if seed_only else (current.get(key) or [], incoming.get(key) or [])
            for collection in collections:
                if not isinstance(collection, list):
                    continue
                for source in collection:
                    if not isinstance(source, dict):
                        continue
                    rid = ''
                    for k in id_keys:
                        rid = str(source.get(k) or '').strip()
                        if rid:
                            break
                    if not rid:
                        continue
                    if rid not in merged:
                        order.append(rid)
                        merged[rid] = dict(source)
                        continue

                    # Metadata may be produced by different client versions. Merge
                    # fields instead of replacing the whole row, and never allow an
                    # ext_section_*/ext_class_* placeholder to destroy a known title.
                    target = dict(merged[rid])
                    for field, value in source.items():
                        if field == 'name':
                            old_name = target.get('name')
                            if (not _technical_extension_name(old_name, rid)
                                    and _technical_extension_name(value, rid)):
                                continue
                        target[field] = value
                    merged[rid] = target
            return [merged[rid] for rid in order]

        merged_state = dict(current)
        merged_state['version'] = max(int(current.get('version') or 1), int(incoming.get('version') or 1))
        merged_state['sections'] = _merge_rows('sections', ('id', 'code'))
        merged_state['classes'] = _merge_rows('classes', ('id', 'class_id'))
        cur_tpl = current.get('configured_class_templates') if isinstance(current.get('configured_class_templates'), dict) else {}
        inc_tpl = incoming.get('configured_class_templates') if isinstance(incoming.get('configured_class_templates'), dict) else {}
        merged_state['configured_class_templates'] = ({**inc_tpl, **cur_tpl} if seed_only else {**cur_tpl, **inc_tpl})

        # The Android client may send changed extension documents together with
        # the metadata.  This is intentionally the same RawNode representation
        # used everywhere else, only ownership is forced to the authenticated
        # account and only extension-managed payloads are accepted here.
        incoming_nodes = body.get('nodes') if isinstance(body.get('nodes'), list) else []
        now = datetime.now(timezone.utc)
        for item in incoming_nodes:
            if not isinstance(item, dict):
                continue
            payload = item.get('payload') if isinstance(item.get('payload'), dict) else item
            if not isinstance(payload, dict):
                continue
            node_id = str(item.get('node_id') or payload.get('_id') or '').strip()
            if not node_id:
                continue
            data = payload.get('_data') if isinstance(payload.get('_data'), dict) else payload
            marker = data.get('_extension_managed') if isinstance(data, dict) else False
            if marker not in (True, 1, '1', 'true', 'True'):
                continue

            obj = db.session.execute(
                select(RawNode).where(RawNode.node_id == node_id)
            ).scalar_one_or_none()
            if obj is not None and int(getattr(obj, 'owner_user_id', 0) or 0) not in (0, user_id):
                # Never let one account overwrite another account's RawNode even
                # if a malicious client guesses its id.
                continue
            if obj is not None and seed_only:
                # Startup migration of old local-only Android extensions: publish
                # missing rows, but never overwrite a newer server copy.
                continue
            if obj is None:
                obj = RawNode(
                    node_id=node_id,
                    payload_json=payload,
                    content_type='node',
                    owner_user_id=user_id,
                    created_at=now,
                    updated_at=now,
                )
                db.session.add(obj)
            else:
                obj.payload_json = payload
                obj.content_type = 'node'
                obj.owner_user_id = user_id
                obj.updated_at = now

        # Optional tombstones are accepted for forward compatibility.  Current
        # Android/web UI doesn't require them for creation/update sync, but this
        # makes document deletion safe once a client starts sending the list.
        deleted_node_ids = body.get('deleted_node_ids') if isinstance(body.get('deleted_node_ids'), list) else []
        for raw_id in deleted_node_ids:
            node_id = str(raw_id or '').strip()
            if not node_id:
                continue
            obj = db.session.execute(
                select(RawNode).where(
                    RawNode.node_id == node_id,
                    RawNode.owner_user_id == user_id,
                )
            ).scalar_one_or_none()
            if obj is not None:
                db.session.delete(obj)

        if row is None:
            row = ClientExtensionState(
                user_id=user_id,
                state_json=merged_state,
                created_at=now,
                updated_at=now,
            )
            db.session.add(row)
        else:
            row.state_json = merged_state
            row.updated_at = now
        db.session.commit()

    state = dict(getattr(row, 'state_json', None) or {}) if row is not None else {
        'version': 1, 'sections': [], 'classes': [], 'configured_class_templates': {}
    }
    raw_nodes = []
    rows = db.session.execute(
        select(RawNode).where(RawNode.owner_user_id == user_id).order_by(RawNode.updated_at.asc(), RawNode.id.asc())
    ).scalars().all()
    for obj in rows:
        payload = obj.payload_json if isinstance(obj.payload_json, dict) else {}
        data = payload.get('_data') if isinstance(payload.get('_data'), dict) else payload
        marker = data.get('_extension_managed') if isinstance(data, dict) else False
        if marker not in (True, 1, '1', 'true', 'True'):
            continue
        raw_nodes.append({
            'node_id': obj.node_id,
            'updated_at': obj.updated_at.isoformat() if obj.updated_at else None,
            'payload': payload,
        })
    return jsonify({'ok': True, 'state': state, 'nodes': raw_nodes})


@app.route('/api/raw-node/<node_id>', methods=['GET'])
@api_auth_required
def api_raw_node_get(node_id):
    obj = db.session.execute(
        select(RawNode).where(RawNode.node_id == str(node_id))
    ).scalar_one_or_none()

    if obj is None:
        return jsonify({'ok': False, 'error': 'not_found'}), 404

    if (not client_extensions_enabled()
            and extension_data(obj.payload_json).get('_extension_managed') in (True, 1, '1', 'true', 'True')):
        return jsonify({'ok': False, 'error': 'Client extensions are disabled on this server'}), 403

    # Keep this endpoint link-addressable for mobile clients and raw-node
    # download URLs. Authentication is still required by @api_auth_required,
    # but possession of the raw-node URL is enough after Basic/API auth.
    # User-scoping is applied only in web-client listings/opening routes
    # such as Received Nodes and /client/raw-node/<id>.
    return jsonify(obj.payload_json or {})


def _normalized_base_url(value: str) -> str:
    return str(value or '').strip().rstrip('/')


def _api_external_url(endpoint, **values):
    """Use the public HTTPS scheme for the configured host, retaining local LAN URLs."""
    url = url_for(endpoint, _external=True, **values)
    actual = urlparse(url)
    public = urlparse(PUBLIC_API_BASE_URL)
    if public.scheme == 'https' and actual.hostname and actual.hostname == public.hostname:
        return actual._replace(scheme='https').geturl()
    if request.remote_addr in ('127.0.0.1', '::1') and request.headers.get('X-Forwarded-Proto') == 'https':
        return actual._replace(scheme='https').geturl()
    return url


def _current_public_base_url() -> str:
    base = _normalized_base_url(PUBLIC_API_BASE_URL)
    if base:
        return base

    # Behind nginx / reverse proxy Flask often sees http://localhost, while
    # mobile clients work with the public https:// host. Use forwarded headers
    # first so generated raw-node thread_ref matches the client-side thread_ref.
    try:
        forwarded_proto = str(
            request.headers.get('X-Forwarded-Proto')
            or request.headers.get('X-Forwarded-Scheme')
            or request.headers.get('X-Scheme')
            or ''
        ).split(',', 1)[0].strip()
        forwarded_host = str(
            request.headers.get('X-Forwarded-Host')
            or request.headers.get('Host')
            or ''
        ).split(',', 1)[0].strip()
        if forwarded_host:
            if not forwarded_proto:
                forwarded_proto = 'https' if (request.is_secure or str(request.headers.get('X-Forwarded-Ssl') or '').lower() == 'on') else ''
            if forwarded_proto in ('http', 'https'):
                return _normalized_base_url(f'{forwarded_proto}://{forwarded_host}')
    except Exception:
        pass

    try:
        return _normalized_base_url(request.url_root)
    except Exception:
        return ''


def _hostname_candidates(host: str) -> set[str]:
    host = str(host or '').strip().lower()
    result = {host} if host else set()
    if not host:
        return result
    try:
        canon, aliases, addrs = socket.gethostbyname_ex(host)
        if canon:
            result.add(canon.lower())
        for item in aliases or []:
            if item:
                result.add(str(item).lower())
        for item in addrs or []:
            if item:
                result.add(str(item).lower())
    except Exception:
        pass
    return {x for x in result if x}


def _local_host_candidates() -> set[str]:
    result = {
        'localhost',
        '127.0.0.1',
        '::1',
    }

    for value in [
        request.host.split(':', 1)[0] if getattr(request, 'host', None) else '',
        urlparse(_current_public_base_url()).hostname or '',
        os.environ.get('SERVER_NAME', ''),
        socket.gethostname(),
        socket.getfqdn(),
    ]:
        result.update(_hostname_candidates(value))

    try:
        for info in socket.getaddrinfo(socket.gethostname(), None):
            addr = info[4][0]
            if addr:
                result.add(str(addr).lower())
    except Exception:
        pass

    extra = os.environ.get('SELF_BASE_URL_ALIASES', '')
    for item in extra.split(','):
        item = item.strip()
        if not item:
            continue
        parsed = urlparse(item if '://' in item else f'http://{item}')
        result.update(_hostname_candidates(parsed.hostname or item))

    return {x for x in result if x}


def _same_server_base_url(a: str, b: str) -> bool:
    a = _normalized_base_url(a)
    b = _normalized_base_url(b)
    if not a or not b:
        return False

    pa = urlparse(a)
    pb = urlparse(b)

    def _normalized_port(p):
        if p.port is not None:
            return p.port
        scheme = (p.scheme or '').lower()
        return 443 if scheme == 'https' else 80

    host_a = (pa.hostname or '').lower()
    host_b = (pb.hostname or '').lower()

    if not host_a or not host_b:
        return False

    candidates_a = _hostname_candidates(host_a)
    candidates_b = _hostname_candidates(host_b)
    local_candidates = _local_host_candidates()

    same_host = bool(candidates_a & candidates_b)
    if not same_host:
        same_host = bool((candidates_a & local_candidates) and (candidates_b & local_candidates))

    if not same_host:
        return False

    port_a = _normalized_port(pa)
    port_b = _normalized_port(pb)
    if port_a == port_b:
        return True
    # Reverse proxy / internal bind case: treat as same server when both hosts resolve to local machine.
    return bool((candidates_a & local_candidates) and (candidates_b & local_candidates))


def _extract_node_class_name(value) -> str:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict):
        for key in ('full_name', 'code', 'uid', 'id', 'name'):
            item = value.get(key)
            if isinstance(item, str) and item.strip():
                return item.strip()
    return str(value or '').strip()


def _raw_node_public_url(base_url: str, node_id: str) -> str:
    return f"{_normalized_base_url(base_url)}/api/raw-node/{str(node_id or '').strip()}"




















# -----------------------------------------------------------------------------
# Node discussion diagnostics / API datetime formatting
# -----------------------------------------------------------------------------





























































#Rooms







# Websocket handlers
if remote_ui is not None:
    app.add_url_rule('/mcp-pro/ui-image/<export_token>', 'remote_ui_download', remote_ui.download, methods=['GET'])





# API for working with tasks





#Personal account
















''

#API
@app.route('/api/system/config', strict_slashes=False)
@api_auth_required
def api_system_config():
    user = getattr(g, 'api_user', None) or _resolve_request_user_optional()
    if not user:
        return jsonify({'error': 'Unauthorized'}), 401
    cfg = _ensure_system_config_for_owner(_system_owner_id_for_user(user), sync_users=True)
    if not cfg:
        return jsonify({'error': 'System configuration is not available'}), 500
    return get_config(cfg.uid)


@app.route('/api/system/users', strict_slashes=False)
@api_auth_required
def api_system_users():
    user = getattr(g, 'api_user', None) or _resolve_request_user_optional()
    if not user:
        return jsonify({'error': 'Unauthorized'}), 401
    owner_id = _system_owner_id_for_user(user)
    cfg = _ensure_system_config_for_owner(owner_id, sync_users=True)
    if not cfg:
        return jsonify({'error': 'System configuration is not available'}), 500

    # IMPORTANT: this response is the source of truth for Android start/login.
    # Do not build it from the hidden _User sqlite cache only: that cache can be
    # stale exactly when a checkbox was just changed. Rebuild the response from
    # SQL users in the owner scope every time, including the owner/main user.
    users_out = []
    android_auth_required = False
    try:
        sql_users = db.session.execute(
            _owner_scope_users_query(owner_id).order_by(User.parent_user_id.isnot(None), User.email)
        ).scalars().all()
        android_auth_required = any(bool(getattr(u, 'android_authorization', False)) for u in sql_users)

        for sql_u in sql_users:
            payload = _system_user_node_payload_from_user(sql_u, cfg.uid, owner_id=owner_id)
            data = payload.get('_data') if isinstance(payload, dict) else {}
            if not isinstance(data, dict):
                data = {}
            data['access_policy'] = _android_access_policy_for_user(sql_u, owner_id=owner_id)
            raw_android_flag = bool(getattr(sql_u, 'android_authorization', False))
            login_enabled = _android_login_enabled_for_user(sql_u, owner_id, android_auth_required)
            pin_flag = bool(getattr(sql_u, 'offer_pin', False))
            is_owner = bool(data.get('is_system_owner') or data.get('full_access'))
            data['android_authorization_configured'] = raw_android_flag
            data['android_login_enabled'] = login_enabled
            data['android_auth_required'] = bool(android_auth_required)
            users_out.append({
                'id': data.get('_id') or _system_user_full_id(cfg.uid, sql_u),
                'uid': data.get('_id') or _system_user_full_id(cfg.uid, sql_u),
                'local_id': _system_user_local_id(sql_u),
                'class_name': RESERVED_USER_CLASS_NAME,
                'name': data.get('name') or data.get('login') or getattr(sql_u, 'email', ''),
                'login': data.get('login') or data.get('email') or getattr(sql_u, 'email', ''),
                # Backward-compatible field used by older Android builds for the login list:
                # owner/main user is selectable whenever the tenant has Android auth enabled.
                'android_authorization': login_enabled,
                'android_authorization_configured': raw_android_flag,
                'android_login_enabled': login_enabled,
                'android_auth_required': bool(android_auth_required),
                'offer_pin': pin_flag,
                'is_system_owner': is_owner,
                'full_access': is_owner,
                '_data': data,
            })
    except Exception as e:
        return jsonify({'error': str(e)}), 500

    return jsonify({
        'system_config_uid': cfg.uid,
        'system_config_url': _api_external_url('api_system_config'),
        'system_users_url': _api_external_url('api_system_users'),
        'system_login_url': _api_external_url('api_system_login'),
        'class_name': RESERVED_USER_CLASS_NAME,
        'android_auth_required': bool(android_auth_required),
        'users': users_out,
    })


@app.route('/api/system/login', methods=['POST'], strict_slashes=False)
@api_auth_required
def api_system_login():
    # Basic auth is the transport user. The password below is the selected business _User password.
    transport_user = getattr(g, 'auth_user', None) or getattr(g, 'api_user', None) or _resolve_request_user_optional()
    if not transport_user:
        return jsonify({'authenticated': False, 'error': 'Unauthorized'}), 401
    owner_id = _system_owner_id_for_user(transport_user)
    cfg = _ensure_system_config_for_owner(owner_id, sync_users=True)
    if not cfg:
        return jsonify({'authenticated': False, 'error': 'System configuration is not available'}), 500
    payload = request.get_json(silent=True) or {}
    identifier = str(payload.get('user') or payload.get('uid') or payload.get('id') or payload.get('local_id') or payload.get('login') or '').strip()
    password = str(payload.get('password') or '')
    sql_user = _system_user_sql_by_identifier(owner_id, identifier)
    if not sql_user:
        return jsonify({'authenticated': False, 'error': 'User not found'}), 404
    data = _system_user_node_payload_from_user(sql_user, cfg.uid, owner_id=owner_id)['_data']
    android_required = _android_auth_required_for_owner(owner_id)
    if not _android_login_enabled_for_user(sql_user, owner_id, android_required):
        return jsonify({'authenticated': False, 'error': 'Android authorization is disabled for this user'}), 403
    login_enabled = _android_login_enabled_for_user(sql_user, owner_id, android_required)
    ok = check_password_hash(sql_user.password, password)
    if ok:
        try:
            data['access_policy'] = _android_access_policy_for_user(sql_user, owner_id=owner_id)
            data['android_authorization_configured'] = bool(getattr(sql_user, 'android_authorization', False))
            data['android_login_enabled'] = bool(login_enabled)
            data['android_auth_required'] = bool(android_required)
        except Exception:
            pass
    return jsonify({
        'authenticated': bool(ok),
        'system_user_session': _system_session_serializer().dumps(_system_session_claims(transport_user, sql_user)) if ok else '',
        'user': {
            'uid': data.get('_id') or _system_user_full_id(cfg.uid, sql_user),
            'local_id': _system_user_local_id(sql_user),
            'login': data.get('login') or getattr(sql_user, 'email', ''),
            'name': data.get('name') or getattr(sql_user, 'config_display_name', '') or getattr(sql_user, 'email', ''),
            'is_system_owner': bool(data.get('is_system_owner') or data.get('full_access')),
            'full_access': bool(data.get('full_access') or data.get('is_system_owner')),
            '_data': data,
        } if ok else None,
    })


@app.route('/api/config/<uid>')
def get_config(uid):
    #import json
    # Access control:
    # - if basic auth provided: require can_api and config access
    # - else if user logged in: require (can_client OR can_designer) and config access
    #auth = request.authorization
    #if auth:
    #    user = check_api_auth(auth.username, auth.password)
    #    if not user or not bool(getattr(user, 'can_api', False)) or not user_can_access_config(user, uid):
    #        return jsonify({'error': 'Forbidden'}), 403
    #else:
    #    if not getattr(current_user, 'is_authenticated', False):
    #        return jsonify({'error': 'Unauthorized'}), 401
    #    if not (bool(getattr(current_user, 'can_client', False)) or bool(getattr(current_user, 'can_designer', False))):
    #        return jsonify({'error': 'Forbidden'}), 403
    #    if not user_can_access_config(current_user, uid) and not db.session.execute(select(Configuration).where(Configuration.uid==uid, Configuration.user_id==current_user.id)).scalar_one_or_none():
    #        return jsonify({'error': 'Forbidden'}), 403

    config = db.session.execute(
        select(Configuration).where(Configuration.uid == uid)
    ).scalar_one_or_none()

    if not config:
        abort(404)
    request_user = _resolve_request_user_optional()
    if not request_user:
        return jsonify({'error': 'Unauthorized'}), 401

    transport_user = getattr(g, 'auth_user', None) or request_user
    auth_header = str(request.headers.get('Authorization', '') or '')
    has_api_auth = bool(request.authorization) or bool(request.headers.get('X-API-Token')) or auth_header.lower().startswith('bearer ')
    if has_api_auth:
        if not bool(getattr(transport_user, 'can_api', False)):
            return jsonify({'error': 'Forbidden'}), 403
    elif not (bool(getattr(request_user, 'can_client', False)) or bool(getattr(request_user, 'can_designer', False)) or bool(getattr(request_user, 'can_api', False))):
        return jsonify({'error': 'Forbidden'}), 403

    if not user_can_access_config(request_user, uid):
        return jsonify({'error': 'Forbidden'}), 403

    if bool(getattr(config, 'is_system', False)):
        _ensure_system_config_for_owner(_system_owner_id_for_user(request_user), sync_users=True)
    elif request_user:
        _ensure_system_config_for_owner(_system_owner_id_for_user(request_user), sync_users=True)
        _cleanup_reserved_user_classes_from_business_configs(_system_owner_id_for_user(request_user))
        try:
            db.session.refresh(config)
        except Exception:
            pass
    export_classes = [c for c in (config.classes or []) if (request_user is None or user_can_access_class(request_user, uid, c.name))]
    
    provider = (config.user.config_display_name 
               if config.user and hasattr(config.user, 'config_display_name') 
               else (config.user.email if config.user else 'Unknown'))
    
    local_time = config.last_modified.astimezone(g.user_timezone)

    base_url = _api_external_url('get_config', uid=config.uid)
    system_cfg = _ensure_system_config_for_owner(_system_owner_id_for_user(request_user), sync_users=True) if request_user else None
    from system_user_directory import source_for, mobile_snapshot
    directory_source = source_for(uid) if not config.is_system else None
    
    payload = {
        'name': config.name,
        'server_name': config.server_name,
        'uid': config.uid,
        'url':base_url,
        "content_uid": config.content_uid,
        'nodes_handlers': config.nodes_handlers,
        'nodes_server_handlers': config.nodes_server_handlers,
        'ngenie_prompt': getattr(config, 'ngenie_prompt', '') or '',
        'compute_engines': _normalize_compute_engines(getattr(config, 'compute_engines', None)),
        'description': getattr(config, 'description', '') or '',
        'ngenie_code_locked': bool(getattr(config, 'ngenie_code_locked', False)),
        'ngenie_code_instruction': getattr(config, 'ngenie_code_instruction', '') or '',
        'ngenie_code_example': getattr(config, 'ngenie_code_example', '') or '',
        'demo_language': getattr(config, 'demo_language', '') or '',
        'demo_product': bool(getattr(config, 'demo_product', False)),
        'demo_install_allowed': bool(getattr(config, 'demo_install_allowed', False)),
        'version': getattr(config, 'version', '00.00.01'),
        'last_modified': local_time.isoformat(),
        "NodaLogicFormat": NL_FORMAT,
        "NodaLogicType": "ANDROID_SERVER",
        'provider': config.vendor,
        'current_user_access_policy': _android_access_policy_for_user(
            request_user, owner_id=_system_owner_id_for_user(request_user)
        ),
        'is_system': bool(getattr(config, 'is_system', False)),
        'android_auth_required': _android_auth_required_for_owner(_system_owner_id_for_user(request_user)),
        'system_config_uid': getattr(system_cfg, 'uid', '') if system_cfg else '',
        'system_config_url': _api_external_url('api_system_config') if request_user else '',
        'system_users_url': _api_external_url('api_system_users') if request_user else '',
        'system_login_url': _api_external_url('api_system_login') if request_user else '',
        **({'system_user_directory': mobile_snapshot(directory_source, request_user)} if directory_source and request.args.get('revision_only') != '1' else {}),
        'classes': [
            {
                'name': c.name,
                'section': c.section,
                'section_code': c.section_code,
                'has_storage': c.has_storage,
                'display_name': c.display_name,
                'record_view': getattr(c, 'record_view', '') or '',
                'cover_image': c.cover_image,
                'display_image_web': getattr(c, 'display_image_web', '') or '',
                'display_image_table': getattr(c, 'display_image_table', '') or '',
                'init_screen_layout': getattr(c, 'init_screen_layout', '') or '',
                'init_screen_layout_web': getattr(c, 'init_screen_layout_web', '') or '',
                'data_structure': getattr(c, 'data_structure', '') or '',
                'ngenie_role': getattr(c, 'ngenie_role', '') or '',
                'ngenie_prompt': getattr(c, 'ngenie_prompt', '') or '',
                'ngenie_description': getattr(c, 'ngenie_description', '') or '',
                'show_tag_cloud': bool(getattr(c, 'show_tag_cloud', False)),
                'mobile_print_enabled': bool(getattr(c, 'mobile_print_enabled', False)),
                'hide_mobile_client': bool(getattr(c, 'hide_mobile_client', False)),
                'hide_web_client': bool(getattr(c, 'hide_web_client', False)),
                'allow_client_extensions': getattr(c, 'allow_client_extensions', True) is not False,
                'hierarchy_enabled': bool(getattr(c, 'hierarchy_enabled', False)),
                'dashboard_enabled': bool(getattr(c, 'dashboard_enabled', False)),
                'dashboard_width': str(getattr(c, 'dashboard_width', '') or '100'),
                'dashboard_top': bool(getattr(c, 'dashboard_top', False)),
                'plug_in': getattr(c, 'plug_in', '') or '',
                'plug_in_web': getattr(c, 'plug_in_web', '') or '',
                'init_screen_layout_web': getattr(c, 'init_screen_layout_web', '') or '',
                'data_structure': getattr(c, 'data_structure', '') or '',
                'ngenie_role': getattr(c, 'ngenie_role', '') or '',
                'ngenie_prompt': getattr(c, 'ngenie_prompt', '') or '',
                'ngenie_description': getattr(c, 'ngenie_description', '') or '',
                'show_tag_cloud': bool(getattr(c, 'show_tag_cloud', False)),
                'mobile_print_enabled': bool(getattr(c, 'mobile_print_enabled', False)),
                'hide_mobile_client': bool(getattr(c, 'hide_mobile_client', False)),
                'hide_web_client': bool(getattr(c, 'hide_web_client', False)),
                'allow_client_extensions': getattr(c, 'allow_client_extensions', True) is not False,
                'hierarchy_enabled': bool(getattr(c, 'hierarchy_enabled', False)),
                'dashboard_enabled': bool(getattr(c, 'dashboard_enabled', False)),
                'dashboard_width': str(getattr(c, 'dashboard_width', '') or '100'),
                'dashboard_top': bool(getattr(c, 'dashboard_top', False)),
                'plug_in': getattr(c, 'plug_in', '') or '',
                'plug_in_web': getattr(c, 'plug_in_web', '') or '',

                'commands': getattr(c, 'commands', '') or '',
                'use_standard_commands': bool(getattr(c, 'use_standard_commands', True)),
                'svg_commands': getattr(c, 'svg_commands', '') or '',
                # Migration tab
                'migration_register_command': bool(getattr(c, 'migration_register_command', False)),
                'migration_register_on_save': bool(getattr(c, 'migration_register_on_save', False)),
                'migration_send_via_queue': bool(getattr(c, 'migration_send_via_queue', False)),
                'migration_show_contract_nodes_in_section': bool(getattr(c, 'migration_show_contract_nodes_in_section', False)),
                'migration_default_room_uid': getattr(c, 'migration_default_room_uid', '') or '',
                'migration_default_room_alias': getattr(c, 'migration_default_room_alias', '') or '',
                'link_share_mode': getattr(c, 'link_share_mode', '') or '',
                'include_in_contract': bool(getattr(c, 'include_in_contract', False)),
                'indexes': getattr(c, 'indexes_json', None) or [],
                'class_type': c.class_type,
                "system_user_source": bool(getattr(c, "system_user_source", False)),
                'projection_type': getattr(c, 'projection_type', '') or '',
                'projection_kanban_columns': getattr(c, 'projection_kanban_columns', '') or '',
                'print_template_type': getattr(c, 'print_template_type', '') or 'html_jinja',
                'print_target_classes': getattr(c, 'print_target_classes', None) or [],
                'print_html_template': _encode_print_html_template(getattr(c, 'print_html_template', '') or ''),
                'hidden': c.hidden,
                'hide_mobile_client': bool(getattr(c, 'hide_mobile_client', False)),
                'hide_web_client': bool(getattr(c, 'hide_web_client', False)),
                'allow_client_extensions': getattr(c, 'allow_client_extensions', True) is not False,
                'hierarchy_enabled': bool(getattr(c, 'hierarchy_enabled', False)),
                'methods': [{
                    'name': m.name,
                    'source': m.source,
                    'engine': m.engine,
                    'code': m.code
                } for m in c.methods],
                'events': [
                    {
                        'event': e.event,
                        'listener': e.listener,
                        'actions': [
                            {
                                'action': a.action,
                                'source': a.source,
                                'server': a.server,
                                'method': _normalize_special_method_name(a.method),
                                'postExecuteMethod': _normalize_special_method_name(a.post_execute_method),
                                # NodaScript texts (plain JSON-escaped strings)
                                **({"methodText": a.method_text} if _is_script_text_method(a.method) else {}),
                                **({"postExecuteMethodText": a.post_execute_text} if _is_script_text_method(a.post_execute_method) else {}),
                                **({"httpFunctionName": a.http_function_name} if _is_http_request_method(a.method) else {}),
                                **({"postHttpFunctionName": a.post_http_function_name} if _is_http_request_method(a.post_execute_method) else {}),
                            }
                            for a in e.actions
                        ]
                    }
                    for e in c.event_objs
                ]
            } for c in export_classes
        ],
        'profile_templates': getattr(config, 'profile_templates', None) or [],
        'datasets': [
            {
                'name': d.name,
                'hash_indexes': d.hash_indexes.split(',') if d.hash_indexes else [],
                'text_indexes': d.text_indexes.split(',') if d.text_indexes else [],
                'view_template': d.view_template,
                'autoload': d.autoload,
                'created_at': d.created_at.isoformat(),
                'updated_at': d.updated_at.isoformat(),
                'api_url':f"{base_url}/dataset/{d.name}/items",
                'item_count': len(d.items)
            } for d in config.datasets
        ],
        'sections': [
            {
                'name': d.name,
                'code': d.code,
                'commands': d.commands,
                'parent_code': d.parent_code or '',
                'hide_mobile_client': bool(getattr(d, 'hide_mobile_client', False)),
                'hide_web_client': bool(getattr(d, 'hide_web_client', False)),
                'allow_client_extensions': getattr(d, 'allow_client_extensions', True) is not False,
                'mobile_form_node': getattr(d, 'mobile_form_node', '') or '',
                'web_list_view': getattr(d, 'web_list_view', 'grid') or 'grid',
                'web_form_node': getattr(d, 'web_form_node', '') or ''
            } for d in config.sections
        ],
        "servers": [
            {"alias": s.alias, "url": s.url, "is_default": s.is_default}
            for s in config.servers
        ],
        "rooms": [
            {"alias": ra.alias, "room_id": ra.room_uid}
            for ra in (getattr(config, 'room_aliases', None) or [])
        ],
        'CommonEvents': [
            {
                'event': e.event,
                'listener': e.listener,
                'actions': [
                    {
                        'action': a.action,
                        'source': a.source,
                        'server': a.server,
                        'method': _normalize_special_method_name(a.method),
                        'postExecuteMethod': _normalize_special_method_name(a.post_execute_method),
                        # NodaScript texts (plain JSON-escaped strings)
                        **({"methodText": a.method_text} if _is_script_text_method(a.method) else {}),
                        **({"postExecuteMethodText": a.post_execute_text} if _is_script_text_method(a.post_execute_method) else {}),
                        **({"httpFunctionName": a.http_function_name} if _is_http_request_method(a.method) else {}),
                        **({"postHttpFunctionName": a.post_http_function_name} if _is_http_request_method(a.post_execute_method) else {}),
                    }
                    for a in e.actions
                ]
            }
            for e in config.config_events
        ],
        'Timers': [
            t.to_dict() if hasattr(t, 'to_dict') else {
                'id': getattr(t, 'timer_id', '') or '',
                'timer_id': getattr(t, 'timer_id', '') or '',
                'period_seconds': max(900 if ((getattr(t, 'runtime', '') or 'server') == 'server' or bool(getattr(t, 'worker', False))) else 1, getattr(t, 'period_seconds', 0) or 0),
                'active': bool(getattr(t, 'active', False)),
                'worker': bool(getattr(t, 'worker', False)),
                'runtime': (getattr(t, 'runtime', '') or 'server'),
                'actions': t.actions_as_dicts() if hasattr(t, 'actions_as_dicts') else [],
            }
            for t in (getattr(config, 'config_timers', None) or [])
        ]
    }
    if not client_extensions_enabled():
        for definition in payload.get('classes', []) + payload.get('sections', []):
            definition['allow_client_extensions'] = False
    # A revision covers the exported definitions and effective access, but not
    # mutable employee data, dataset counts, or display-time timezone changes.
    revision_payload = {key: value for key, value in payload.items()
                        if key not in ('last_modified', 'system_user_directory')}
    revision_payload['datasets'] = [
        {key: value for key, value in dataset.items() if key != 'item_count'}
        for dataset in payload['datasets']
    ]
    revision = hashlib.sha256(json.dumps(
        revision_payload, ensure_ascii=False, sort_keys=True, separators=(',', ':')
    ).encode('utf-8')).hexdigest()
    if request.args.get('revision_only') == '1':
        return jsonify(uid=config.uid, name=config.name, is_system=bool(config.is_system),
                       _android_revision=revision)
    payload['_android_revision'] = revision
    return json.dumps(payload, ensure_ascii=False, indent=4)


import re


def _build_runtime_parsed_config(config: Configuration) -> dict:
    """Build minimal parsed config dict needed for class events dispatch."""
    classes = {}
    try:
        for c in (config.classes or []):
            events = []
            event_objs = getattr(c, "event_objs", None) or getattr(c, "events", None) or []
            for e in (event_objs or []):
                actions = []
                for a in (getattr(e, "actions", None) or []):
                    actions.append({
                        "action": getattr(a, "action", ""),
                        "source": getattr(a, "source", ""),
                        "server": getattr(a, "server", None),
                        "method": _normalize_special_method_name(getattr(a, "method", "")),
                        "postExecuteMethod": _normalize_special_method_name(getattr(a, "post_execute_method", "") or getattr(a, "postExecuteMethod", "")),
                        "methodText": getattr(a, "method_text", "") or getattr(a, "methodText", ""),
                        "postExecuteMethodText": getattr(a, "post_execute_text", "") or getattr(a, "postExecuteMethodText", ""),
                        "httpFunctionName": getattr(a, "http_function_name", "") or getattr(a, "httpFunctionName", ""),
                        "postHttpFunctionName": getattr(a, "post_http_function_name", "") or getattr(a, "postHttpFunctionName", ""),
                    })
                events.append({
                    "event": getattr(e, "event", ""),
                    "listener": getattr(e, "listener", "") or "",
                    "actions": actions,
                })
            classes[getattr(c, "name", "")] = {
                "events": events,
                "system_user_source": bool(getattr(c, "system_user_source", False)),
                "display_name": getattr(c, "display_name", "") or getattr(c, "name", ""),
                "indexes": getattr(c, "indexes_json", None) or [],
                "section": getattr(c, "section", "") or "",
                "allow_client_extensions": getattr(c, "allow_client_extensions", True) is not False,
            }
            if c.system_user_source:
                from system_user_directory import projection_node_class
                classes[c.name]['node_class'] = projection_node_class(config.uid)
    except Exception:
        pass
    try:
        engine_settings = _normalize_compute_engines(getattr(config, 'compute_engines', None))
    except Exception:
        engine_settings = {"reactive": "python", "cost_graph": "python", "operation_planning": "python"}
    return {
        "classes": classes,
        "profile_templates": getattr(config, 'profile_templates', None) or [],
        "compute_engines": engine_settings,
    }


def _api_class_allows_extensions(runtime_parsed, class_name):
    cls = (runtime_parsed.get('classes') or {}).get(class_name) or {}
    return client_extensions_enabled() and cls.get('allow_client_extensions', True) is not False


def _api_extension_batch_allowed(runtime_parsed, class_name, node_class, config_uid, data):
    if _api_class_allows_extensions(runtime_parsed, class_name):
        return True
    for item in data if isinstance(data, list) else [data]:
        if not extension_metadata(item):
            continue
        raw_id = item.get('_id') or extension_data(item).get('_id')
        node = node_class.get(extract_internal_id(raw_id), config_uid) if raw_id else None
        if extension_metadata_changed(item, node.get_data() if node else {}):
            return False
    return True


def _compact_clean(value):
    if isinstance(value, dict):
        cleaned = {}
        for k, v in value.items():
            vv = _compact_clean(v)
            if vv in (None, "", [], {}):
                continue
            cleaned[k] = vv
        return cleaned
    if isinstance(value, list):
        cleaned = [_compact_clean(v) for v in value]
        return [v for v in cleaned if v not in (None, "", [], {})]
    return value


def _export_class_json(class_obj: ConfigClass) -> dict:
    data = {
        'name': class_obj.name,
    }

    if getattr(class_obj, 'section', None):
        data['section'] = class_obj.section
    if getattr(class_obj, 'section_code', None):
        data['section_code'] = class_obj.section_code
    if bool(getattr(class_obj, 'has_storage', False)):
        data['has_storage'] = True
    if (getattr(class_obj, 'display_name', '') or '').strip() and (class_obj.display_name or '').strip() != (class_obj.name or '').strip():
        data['display_name'] = class_obj.display_name
    if (getattr(class_obj, 'record_view', '') or '').strip():
        data['record_view'] = class_obj.record_view
    if (getattr(class_obj, 'cover_image', '') or '').strip():
        data['cover_image'] = class_obj.cover_image
    if (getattr(class_obj, 'display_image_web', '') or '').strip():
        data['display_image_web'] = class_obj.display_image_web
    if (getattr(class_obj, 'display_image_table', '') or '').strip():
        data['display_image_table'] = class_obj.display_image_table
    if (getattr(class_obj, 'init_screen_layout', '') or '').strip():
        data['init_screen_layout'] = class_obj.init_screen_layout
    if (getattr(class_obj, 'init_screen_layout_web', '') or '').strip():
        data['init_screen_layout_web'] = class_obj.init_screen_layout_web
    if (getattr(class_obj, 'data_structure', '') or '').strip():
        data['data_structure'] = class_obj.data_structure
    if (getattr(class_obj, 'ngenie_role', '') or '').strip():
        data['ngenie_role'] = class_obj.ngenie_role
    if (getattr(class_obj, 'ngenie_prompt', '') or '').strip():
        data['ngenie_prompt'] = class_obj.ngenie_prompt
    if (getattr(class_obj, 'ngenie_description', '') or '').strip():
        data['ngenie_description'] = class_obj.ngenie_description
    if bool(getattr(class_obj, 'hide_mobile_client', False)):
        data['hide_mobile_client'] = True
    if bool(getattr(class_obj, 'hide_web_client', False)):
        data['hide_web_client'] = True
    data['allow_client_extensions'] = getattr(class_obj, 'allow_client_extensions', True) is not False
    if bool(getattr(class_obj, 'hierarchy_enabled', False)):
        data['hierarchy_enabled'] = True
    if bool(getattr(class_obj, 'show_tag_cloud', False)):
        data['show_tag_cloud'] = True
    if bool(getattr(class_obj, 'mobile_print_enabled', False)):
        data['mobile_print_enabled'] = True
    if bool(getattr(class_obj, 'dashboard_enabled', False)):
        data['dashboard_enabled'] = True
        data['dashboard_width'] = str(getattr(class_obj, 'dashboard_width', '') or '100')
        if bool(getattr(class_obj, 'dashboard_top', False)):
            data['dashboard_top'] = True
    if (getattr(class_obj, 'plug_in', '') or '').strip():
        data['plug_in'] = class_obj.plug_in
    if (getattr(class_obj, 'plug_in_web', '') or '').strip():
        data['plug_in_web'] = class_obj.plug_in_web
    if (getattr(class_obj, 'commands', '') or '').strip():
        data['commands'] = class_obj.commands
    if bool(getattr(class_obj, 'use_standard_commands', True)) is False:
        data['use_standard_commands'] = False
    if (getattr(class_obj, 'svg_commands', '') or '').strip():
        data['svg_commands'] = class_obj.svg_commands
    if bool(getattr(class_obj, 'migration_register_command', False)):
        data['migration_register_command'] = True
    if bool(getattr(class_obj, 'migration_register_on_save', False)):
        data['migration_register_on_save'] = True
    if bool(getattr(class_obj, 'migration_send_via_queue', False)):
        data['migration_send_via_queue'] = True
    if bool(getattr(class_obj, 'migration_show_contract_nodes_in_section', False)):
        data['migration_show_contract_nodes_in_section'] = True
    if (getattr(class_obj, 'migration_default_room_uid', '') or '').strip():
        data['migration_default_room_uid'] = class_obj.migration_default_room_uid
    if (getattr(class_obj, 'migration_default_room_alias', '') or '').strip():
        data['migration_default_room_alias'] = class_obj.migration_default_room_alias
    if (getattr(class_obj, 'link_share_mode', '') or '').strip():
        data['link_share_mode'] = class_obj.link_share_mode
    if bool(getattr(class_obj, 'include_in_contract', False)):
        data['include_in_contract'] = True
    if getattr(class_obj, 'indexes_json', None):
        data['indexes'] = class_obj.indexes_json
    if bool(getattr(class_obj, 'system_user_source', False)):
        data['system_user_source'] = True
    if (getattr(class_obj, 'class_type', '') or '').strip():
        data['class_type'] = class_obj.class_type
    if (getattr(class_obj, 'projection_type', '') or '').strip():
        data['projection_type'] = class_obj.projection_type
    if (getattr(class_obj, 'projection_kanban_columns', '') or '').strip():
        data['projection_kanban_columns'] = class_obj.projection_kanban_columns
    if (getattr(class_obj, 'print_template_type', '') or '').strip():
        data['print_template_type'] = class_obj.print_template_type
    if getattr(class_obj, 'print_target_classes', None):
        data['print_target_classes'] = class_obj.print_target_classes or []
    if (getattr(class_obj, 'print_html_template', '') or '').strip():
        data['print_html_template'] = _encode_print_html_template(class_obj.print_html_template)
    if bool(getattr(class_obj, 'hidden', False)):
        data['hidden'] = True

    methods = []
    for m in (getattr(class_obj, 'methods', None) or []):
        md = {
            'name': m.name,
            'code': m.code,
        }
        if (getattr(m, 'source', '') or '').strip() and (m.source or '').strip() != 'internal':
            md['source'] = m.source
        if (getattr(m, 'engine', '') or '').strip():
            md['engine'] = m.engine
        if (getattr(m, 'server', '') or '').strip() and (m.server or '').strip() != 'internal':
            md['server'] = m.server
        methods.append(_compact_clean(md))
    if methods:
        data['methods'] = methods

    events = []
    for e in (getattr(class_obj, 'event_objs', None) or []):
        ed = {
            'event': getattr(e, 'event', ''),
        }
        if (getattr(e, 'listener', '') or '').strip():
            ed['listener'] = e.listener
        actions = []
        for a in (getattr(e, 'actions', None) or []):
            actions.append(_compact_clean({
                'action': getattr(a, 'action', ''),
                'source': getattr(a, 'source', ''),
                'server': getattr(a, 'server', ''),
                'method': getattr(a, 'method', ''),
                'postExecuteMethod': getattr(a, 'post_execute_method', ''),
                'methodText': getattr(a, 'method_text', ''),
                'postExecuteMethodText': getattr(a, 'post_execute_text', ''),
                'httpFunctionName': getattr(a, 'http_function_name', ''),
                'postHttpFunctionName': getattr(a, 'post_http_function_name', ''),
            }))
        if actions:
            ed['actions'] = actions
        events.append(_compact_clean(ed))
    if events:
        data['events'] = events

    return _compact_clean(data)


def _first_present(data: dict, *keys, default=None):
    if not isinstance(data, dict):
        return default
    for key in keys:
        if key in data:
            return data.get(key)
    return default


def _normalize_class_indexes_json(raw_indexes):
    """Normalize current kind/keys and legacy type/field index definitions."""
    if isinstance(raw_indexes, str):
        try:
            raw_indexes = json.loads(raw_indexes)
        except Exception:
            raw_indexes = []
    if not isinstance(raw_indexes, list):
        return []
    out = []
    positions = {}
    for raw in raw_indexes:
        if not isinstance(raw, dict):
            continue
        item = dict(raw)
        name = str(item.get('name') or item.get('index') or item.get('id') or '').strip()
        if not name:
            continue
        kind = str(item.get('kind') or item.get('type') or 'hash_index').strip().lower() or 'hash_index'
        keys = item.get('keys')
        if keys in (None, '', []):
            keys = item.get('field')
        if keys in (None, '', []):
            keys = item.get('key')
        if keys in (None, '', []):
            keys = item.get('fields')
        if isinstance(keys, (list, tuple, set)):
            keys = '|'.join(str(x or '').strip() for x in keys if str(x or '').strip())
        else:
            keys = str(keys or '').strip()
        item['name'] = name
        item['kind'] = kind
        item['keys'] = keys
        item.setdefault('type', kind)
        if keys and not item.get('field') and '|' not in keys:
            item['field'] = keys
        if name in positions:
            out[positions[name]] = item
        else:
            positions[name] = len(out)
            out.append(item)
    return out


def _json_bool(value, default=False) -> bool:
    if value is None:
        return bool(default)
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    value = str(value).strip().lower()
    if value in {'1', 'true', 'yes', 'y', 'on', 'РґР°'}:
        return True
    if value in {'0', 'false', 'no', 'n', 'off', 'РЅРµС‚'}:
        return False
    return bool(default)


def _class_json_from_request(data):
    """Accept either a raw class JSON or an envelope: {"class": {...}} / {"class_json": {...}}."""
    if not isinstance(data, dict):
        return None
    for key in ('class', 'class_json', '_class', 'schema', 'node_class'):
        value = data.get(key)
        if isinstance(value, dict):
            return value
    return data


def _upsert_config_class_from_json(config: Configuration, class_json: dict, *, path_class_name: str = ''):
    if not isinstance(class_json, dict):
        raise ValueError('JSON class object is required')

    body_name = str(_first_present(class_json, 'name', 'class_name', 'code', 'uid', 'id', default='') or '').strip()
    path_class_name = str(path_class_name or '').strip()

    if path_class_name and body_name and body_name != path_class_name:
        raise ValueError('class name in URL and JSON body are different')

    class_name = path_class_name or body_name
    if not class_name:
        raise ValueError('class name is required')

    cls = db.session.execute(
        select(ConfigClass).where(ConfigClass.config_id == config.id, ConfigClass.name == class_name)
    ).scalar_one_or_none()
    created = cls is None

    if cls is None:
        cls = ConfigClass(config_id=config.id, name=class_name)
        db.session.add(cls)
        db.session.flush()

    # Scalar fields. Missing fields are not cleared, so PATCH-like updates are safe.
    scalar_fields = {
        'section': ('section',),
        'section_code': ('section_code', 'sectionCode'),
        'display_name': ('display_name', 'displayName', 'title'),
        'record_view': ('record_view', 'recordView'),
        'cover_image': ('cover_image', 'coverImage'),
        'display_image_web': ('display_image_web', 'displayImageWeb'),
        'display_image_table': ('display_image_table', 'displayImageTable'),
        'init_screen_layout': ('init_screen_layout', 'initScreenLayout'),
        'init_screen_layout_web': ('init_screen_layout_web', 'initScreenLayoutWeb'),
        'data_structure': ('data_structure', 'dataStructure'),
        'ngenie_role': ('ngenie_role', 'ngenieRole', 'nGenieRole'),
        'ngenie_prompt': ('ngenie_prompt', 'ngeniePrompt', 'nGeniePrompt'),
        'ngenie_description': ('ngenie_description', 'ngenieDescription', 'nGenieDescription'),
        'plug_in': ('plug_in', 'plugIn'),
        'plug_in_web': ('plug_in_web', 'plugInWeb'),
        'commands': ('commands',),
        'svg_commands': ('svg_commands', 'svgCommands'),
        'migration_default_room_uid': ('migration_default_room_uid', 'migrationDefaultRoomUid'),
        'migration_default_room_alias': ('migration_default_room_alias', 'migrationDefaultRoomAlias'),
        'link_share_mode': ('link_share_mode', 'linkShareMode'),
        'class_type': ('class_type', 'classType'),
        'projection_type': ('projection_type', 'projectionType'),
        'projection_kanban_columns': ('projection_kanban_columns', 'projectionKanbanColumns'),
        'print_template_type': ('print_template_type', 'printTemplateType'),
        'dashboard_width': ('dashboard_width', 'dashboardWidth'),
    }
    for attr, keys in scalar_fields.items():
        value = _first_present(class_json, *keys, default=None)
        if value is not None and hasattr(cls, attr):
            setattr(cls, attr, str(value) if value is not None else '')

    html_template_value = _first_present(class_json, 'print_html_template', 'printHtmlTemplate', 'html_template', 'htmlTemplate', default=None)
    if html_template_value is not None and hasattr(cls, 'print_html_template'):
        cls.print_html_template = _encode_print_html_template(html_template_value)

    bool_fields = {
        'has_storage': ('has_storage', 'hasStorage'),
        'system_user_source': ('system_user_source',),
        'hidden': ('hidden',),
        'use_standard_commands': ('use_standard_commands', 'useStandardCommands'),
        'migration_register_command': ('migration_register_command', 'migrationRegisterCommand'),
        'migration_register_on_save': ('migration_register_on_save', 'migrationRegisterOnSave'),
        'migration_send_via_queue': ('migration_send_via_queue', 'migrationSendViaQueue'),
        'migration_show_contract_nodes_in_section': ('migration_show_contract_nodes_in_section', 'migrationShowContractNodesInSection'),
        'show_tag_cloud': ('show_tag_cloud', 'showTagCloud'),
        'mobile_print_enabled': ('mobile_print_enabled', 'mobilePrintEnabled'),
        'dashboard_enabled': ('dashboard_enabled', 'dashboardEnabled'),
        'dashboard_top': ('dashboard_top', 'dashboardTop'),
        'include_in_contract': ('include_in_contract', 'includeInContract'),
        'hierarchy_enabled': ('hierarchy_enabled', 'hierarchyEnabled', 'has_groups', 'hasGroups'),
    }
    for attr, keys in bool_fields.items():
        value = _first_present(class_json, *keys, default=None)
        if value is not None and hasattr(cls, attr):
            setattr(cls, attr, _json_bool(value, getattr(cls, attr, False)))
    if cls.system_user_source:
        if class_name != '_User' or config.is_system:
            raise ValueError('The system user source must be named _User in a business configuration')
        cls.class_type = 'data_node'
        cls.has_storage = True
        cls.allow_client_extensions = False
        cls.include_in_contract = False
        from system_user_directory import validate_schema
        validate_schema(cls.data_structure)

    indexes = _first_present(class_json, 'indexes', 'indexes_json', 'indexesJson', default=None)
    if indexes is not None and hasattr(cls, 'indexes_json'):
        cls.indexes_json = _normalize_class_indexes_json(indexes)

    print_targets = _first_present(class_json, 'print_target_classes', 'printTargetClasses', 'target_classes', 'targetClasses', default=None)
    if print_targets is not None and hasattr(cls, 'print_target_classes'):
        if isinstance(print_targets, list):
            cls.print_target_classes = [str(x).strip() for x in print_targets if str(x or '').strip()]
        elif isinstance(print_targets, str):
            try:
                parsed_targets = json.loads(print_targets)
                if isinstance(parsed_targets, list):
                    cls.print_target_classes = [str(x).strip() for x in parsed_targets if str(x or '').strip()]
                else:
                    cls.print_target_classes = [x.strip() for x in print_targets.split(',') if x.strip()]
            except Exception:
                cls.print_target_classes = [x.strip() for x in print_targets.split(',') if x.strip()]
        else:
            cls.print_target_classes = []

    # Replace methods only when methods are explicitly present in JSON.
    if 'methods' in class_json or 'Methods' in class_json:
        methods = class_json.get('methods') if 'methods' in class_json else class_json.get('Methods')
        if methods is None:
            methods = []
        if not isinstance(methods, list):
            raise ValueError('methods must be an array')

        for old in list(getattr(cls, 'methods', []) or []):
            db.session.delete(old)
        db.session.flush()

        for item in methods:
            if not isinstance(item, dict):
                continue
            method_name = str(_first_present(item, 'name', 'method', 'method_name', default='') or '').strip()
            if not method_name:
                continue
            db.session.add(ClassMethod(
                class_id=cls.id,
                name=method_name,
                source=str(_first_present(item, 'source', default='internal') or 'internal'),
                server=str(_first_present(item, 'server', default='internal') or 'internal'),
                engine=str(_first_present(item, 'engine', default='') or ''),
                code=str(_first_present(item, 'code', 'body', 'text', default='') or ''),
            ))

    # Replace events only when events are explicitly present in JSON.
    if 'events' in class_json or 'Events' in class_json:
        events = class_json.get('events') if 'events' in class_json else class_json.get('Events')
        if events is None:
            events = []
        if not isinstance(events, list):
            raise ValueError('events must be an array')

        for old_event in list(getattr(cls, 'event_objs', []) or []):
            for old_action in list(getattr(old_event, 'actions', []) or []):
                db.session.delete(old_action)
            db.session.delete(old_event)
        db.session.flush()

        if hasattr(cls, 'events'):
            try:
                cls.events = json.dumps(events, ensure_ascii=False)
            except Exception:
                cls.events = None

        for event_item in events:
            if isinstance(event_item, str):
                event_item = {'event': event_item, 'actions': []}
            if not isinstance(event_item, dict):
                continue
            event_name = str(_first_present(event_item, 'event', 'name', 'event_name', default='') or '').strip()
            if not event_name:
                continue
            ce = ClassEvent(
                class_id=cls.id,
                event=event_name,
                listener=str(_first_present(event_item, 'listener', 'listener_name', default='') or ''),
            )
            db.session.add(ce)
            db.session.flush()

            actions = event_item.get('actions') or []
            if not isinstance(actions, list):
                actions = []
            for order, action_item in enumerate(actions, start=1):
                if not isinstance(action_item, dict):
                    continue
                db.session.add(EventAction(
                    event_id=ce.id,
                    order=order,
                    action=str(_first_present(action_item, 'action', default='run') or 'run'),
                    source=str(_first_present(action_item, 'source', default='internal') or 'internal'),
                    server=str(_first_present(action_item, 'server', default='') or ''),
                    method=_normalize_special_method_name(_first_present(action_item, 'method', 'method_name', default='') or ''),
                    post_execute_method=_normalize_special_method_name(_first_present(action_item, 'postExecuteMethod', 'post_execute_method', 'postExecute', default='') or ''),
                    method_text=str(_first_present(action_item, 'methodText', 'method_text', default='') or ''),
                    post_execute_text=str(_first_present(action_item, 'postExecuteMethodText', 'post_execute_text', default='') or ''),
                    http_function_name=str(_first_present(action_item, 'httpFunctionName', 'http_function_name', default='') or ''),
                    post_http_function_name=str(_first_present(action_item, 'postHttpFunctionName', 'post_http_function_name', default='') or ''),
                ))

    if any(key in class_json for key in ('hierarchy_enabled', 'hierarchyEnabled', 'has_groups', 'hasGroups')):
        sync_hierarchy_class_ui(cls)
    now = datetime.now(timezone.utc)
    if hasattr(config, 'last_modified'):
        config.last_modified = now
    if hasattr(config, 'content_uid'):
        config.content_uid = str(uuid.uuid4())

    db.session.flush()
    return cls, created


@app.route('/api/config/<config_uid>/class', methods=['POST'])
@app.route('/api/config/<config_uid>/class/<class_name>', methods=['POST', 'PUT', 'PATCH'])
@api_auth_required
def upsert_config_class_api(config_uid, class_name=None):
    """Create or update a ConfigClass from JSON inside an existing Configuration."""
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == str(config_uid).strip())
    ).scalar_one_or_none()
    if not config:
        return jsonify({'error': 'Configuration not found'}), 404

    actor = getattr(g, 'api_user', None)
    if not actor or not user_can_access_config(actor, str(config_uid)):
        return jsonify({'error': 'Forbidden'}), 403

    data = request.get_json(silent=True)
    if data is None:
        return jsonify({'error': 'JSON body is required'}), 400

    class_json = _class_json_from_request(data)
    try:
        cls, created = _upsert_config_class_from_json(config, class_json, path_class_name=class_name or '')
        db.session.commit()
    except ValueError as e:
        db.session.rollback()
        return jsonify({'error': str(e)}), 400
    except Exception as e:
        db.session.rollback()
        traceback.print_exc()
        return jsonify({'error': 'Could not upsert class', 'details': str(e)}), 500

    return jsonify({
        'ok': True,
        'created': bool(created),
        'config_uid': config.uid,
        'class': _export_class_json(cls),
    }), (201 if created else 200)


@app.route('/api/config/<config_uid>/class/<class_name>', methods=['GET'])
@api_auth_required
def get_config_class_api(config_uid, class_name):
    """Return one class JSON from a Configuration."""
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == str(config_uid).strip())
    ).scalar_one_or_none()
    if not config:
        return jsonify({'error': 'Configuration not found'}), 404

    actor = getattr(g, 'api_user', None)
    if not actor or not user_can_access_config(actor, str(config_uid)):
        return jsonify({'error': 'Forbidden'}), 403

    cls = db.session.execute(
        select(ConfigClass).where(ConfigClass.config_id == config.id, ConfigClass.name == str(class_name).strip())
    ).scalar_one_or_none()
    if not cls:
        return jsonify({'error': 'Class not found'}), 404

    class_json = _export_class_json(cls)
    if not client_extensions_enabled():
        class_json['allow_client_extensions'] = False
    return jsonify({'ok': True, 'config_uid': config.uid, 'class': class_json})



# Contract services and routes are registered with the existing runtime helpers.
import contracts as _contracts_module


def _generate_registration_handler(rules):
    return _build_rls_handler_from_rules(rules, registration=True)


_REGISTRATION_HELPERS = {'_rls_get': _rls_get, '_rls_list': _rls_list, '_rls_norm': _rls_normalize_scalar}


def _run_contract_registration(code, cfg, cls, node, data):
    return _server_exchange.run_registration_handler(code, cfg, cls, node, data, _eval_rls_rules, _REGISTRATION_HELPERS)


globals().update(_contracts_module.register(app, api_auth_required, login_required, {
    'PUBLIC_API_BASE_URL': PUBLIC_API_BASE_URL,
    'check_api_auth': check_api_auth,
    'user_can_access_config': user_can_access_config,
    'user_can_access_class': user_can_access_class,
    'user_can_access_node': user_can_access_node,
    '_api_external_url': _api_external_url,
    '_build_runtime_parsed_config': _build_runtime_parsed_config,
    '_load_server_handlers_ns': _load_server_handlers_ns,
    '_runtime_system_user_payload_for_request': _runtime_system_user_payload_for_request,
    '_eval_rls_rules': _eval_rls_rules,
    '_generate_registration_handler': _generate_registration_handler,
    '_run_contract_registration': _run_contract_registration,
}))

import contract_subscriptions as _contract_subscriptions
_contract_subscriptions.register(app, login_required)

import server_exchange as _server_exchange
from contextlib import contextmanager as _exchange_contextmanager


def _can_administer_server_exchange():
    email = str(getattr(current_user, 'email', '') or '').strip().casefold()
    return bool(ADMIN_LOGIN.strip() and email == ADMIN_LOGIN.strip().casefold())


@_exchange_contextmanager
def _exchange_node_class(config_uid, class_name):
    config = db.session.execute(select(Configuration).where(Configuration.uid == config_uid)).scalar_one_or_none()
    if config is None or config.is_system or class_name == RESERVED_USER_CLASS_NAME:
        raise _server_exchange.ExchangeError('Конфигурация недоступна для серверного обмена.')
    declaration = next((cls for cls in config.classes if cls.name == class_name
                        and (cls.has_storage or cls.class_type == 'data_node')), None)
    if declaration is None:
        raise _server_exchange.ExchangeError('Укажите класс с хранилищем в этой конфигурации.')
    runtime = _build_runtime_parsed_config(config)
    system_user = {'_id': '', '_class': RESERVED_USER_CLASS_NAME, '_data': {}}
    tokens = _nodes_mod.set_runtime_context(config_uid, runtime, system_user=system_user)
    try:
        namespace = _load_server_handlers_ns(config_uid, config) or {}
        node_class = namespace.get(class_name) or _nodes_mod._resolve_node_class(runtime, class_name)
        if not isinstance(node_class, type) or not issubclass(node_class, _nodes_mod.Node) or node_class.__name__ != class_name:
            raise _server_exchange.ExchangeError('Серверный класс не загружен. Сохраните серверные обработчики конфигурации.')
        yield node_class
    finally:
        _nodes_mod.reset_runtime_context(tokens)


def _exchange_class_catalog():
    rows = db.session.execute(
        select(Configuration.uid, Configuration.name, ConfigClass)
        .join(ConfigClass, ConfigClass.config_id == Configuration.id)
        .where(Configuration.is_system.is_not(True), ConfigClass.name != RESERVED_USER_CLASS_NAME,
               sa.or_(ConfigClass.has_storage.is_(True), ConfigClass.class_type == 'data_node'))
        .order_by(Configuration.name, ConfigClass.display_name, ConfigClass.name)
    ).all()
    catalog = {}
    for uid, name, declaration in rows:
        class_name = declaration.name or ''
        if not uid or not _server_exchange.ID_PATTERN.fullmatch(uid) or not _server_exchange.CLASS_PATTERN.fullmatch(class_name):
            continue
        cfg = catalog.setdefault(uid, dict(uid=uid, name=name or uid, classes=[]))
        cfg['classes'].append(dict(name=class_name, label=declaration.display_name or class_name,
                                   fields=_parse_class_fields_meta_for_profile_editor(declaration)))
    return list(catalog.values())


def _exchange_value_options(args):
    cfg_uid = (args.get('config_uid') or '').strip()
    class_name = (args.get('class_name') or '').strip()
    if not _server_exchange.ID_PATTERN.fullmatch(cfg_uid) or not _server_exchange.CLASS_PATTERN.fullmatch(class_name):
        abort(404)
    cls = db.session.execute(select(ConfigClass).join(Configuration).where(
        Configuration.uid == cfg_uid, Configuration.is_system.is_not(True), ConfigClass.name == class_name,
        ConfigClass.name != RESERVED_USER_CLASS_NAME,
        sa.or_(ConfigClass.has_storage.is_(True), ConfigClass.class_type == 'data_node'),
    )).scalar_one_or_none()
    if cls is None:
        abort(404)
    page = _contract_value_page(cfg_uid, cls, args)
    # The selector needs labels and IDs only, including for previously selected values.
    page['items'] = [{'uid': row['uid'], 'text': row['_view']} for row in page['items']]
    return page


_server_exchange.register(app, login_required, is_admin=_can_administer_server_exchange,
                          resolve=_exchange_node_class, evaluate=_eval_rls_rules, catalog=_exchange_class_catalog,
                          helpers=_REGISTRATION_HELPERS, options=_exchange_value_options, generate=_generate_registration_handler,
                          contract_specs=_contracts_module.registration_specs, contract_payload=_contracts_module.registered_payload)































































































































# Best-effort creation of newly added tables when the app is imported via WSGI/flask run.
try:
    with app.app_context():
        db.create_all()
except Exception as _e:
    print('Late db.create_all skipped:', _e)

def _record_solution_runtime_exception(config_uid, exc, *, source='runtime', class_name='', node_id='', event_name='', method_name='', input_data=None, context=None):
    """Best-effort bridge to the optional Solutions runtime journal."""
    try:
        from solutions.runtime_errors import record_runtime_error
        record_runtime_error(
            config_uid, exception=exc, traceback_text=traceback.format_exc(), source=source,
            class_name=class_name, node_id=node_id, event_name=event_name, method_name=method_name,
            input_data=input_data, context=context,
        )
    except Exception:
        pass


@app.route('/api/config/<config_uid>/system_user_directory', methods=['GET'])
@api_auth_required
def api_system_user_directory(config_uid):
    from system_user_directory import source_for, mobile_snapshot, can_select
    directory = source_for(config_uid)
    if not directory or not can_select(directory, getattr(g, 'api_user', None)):
        return _forbidden_response()
    return jsonify(mobile_snapshot(directory, getattr(g, 'api_user', None)))


@app.route('/api/config/<config_uid>/node/<class_name>/<node_id>/<method_name>', methods=['POST'])
@api_auth_required
def execute_node_method(config_uid, class_name, node_id, method_name):
    """API for node execution"""
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == config_uid)
    ).scalar_one_or_none()
    
    if not config:
        abort(404)
    from system_user_directory import source_for, save_node as directory_save
    directory = source_for(config_uid, class_name)
    if directory:
        if method_name not in ('save', 'update_data'):
            return _forbidden_response()
        try:
            return jsonify(directory_save(directory, node_id, request.get_json() or {}, getattr(g, 'api_user', None)))
        except (PermissionError, LookupError, ValueError):
            return _forbidden_response()
    runtime_parsed = _build_runtime_parsed_config(config)
    _ctx_tokens = _nodes_mod.set_runtime_context(config_uid, runtime_parsed, system_user=_runtime_system_user_payload_for_request())

    @after_this_request
    def _reset_ctx(resp):
        _nodes_mod.reset_runtime_context(_ctx_tokens)
        return resp

    
    try:
        if os.path.isfile(_handlers_file_path(config_uid)) or config.nodes_server_handlers:
            isolated_globals = _load_server_handlers_ns(config_uid, config)
            
            # Check that the class exists and is a subclass of Node
            if (class_name in isolated_globals and 
                hasattr(isolated_globals[class_name], '__bases__') and
                any(base.__name__ == 'Node' for base in isolated_globals[class_name].__bases__)):
                
                node_class = isolated_globals[class_name]
                
                # Get the node
                node = node_class.get(node_id, config_uid)
                if not node:
                    abort(404, description=f"Node {node_id} not found")

                request_user = getattr(g, 'api_user', None)
                if not user_can_access_class(request_user, config_uid, class_name):
                    return _forbidden_response()
                _node_payload = node.to_dict()
                if not user_can_access_node(request_user, config_uid, class_name, extract_internal_id(node_id), _node_payload.get('_data', {})):
                    return _forbidden_response()
                
                # Check the existence of the method
                if not hasattr(node, method_name):
                    abort(404, description=f"Method {method_name} not found in class {class_name}")
                
                # Getting input data
                request_data = request.get_json() or {}
                if not _api_class_allows_extensions(runtime_parsed, class_name):
                    if extension_metadata_changed(request_data, _node_payload):
                        return _forbidden_response()
                    if method_name == '_save' and request_data:
                        extension_data(request_data).update(extension_metadata(_node_payload))
                
                # Determine the method type
                custom_methods = ['_sum_transaction', '_sum_transaction_unique', '_remove_sum_transaction_unique',
            '_rebuild_sum_transactions', '_get_sum_balance', '_get_balance', '_get_sum_transactions',
            '_state_transaction', '_get_state_balance', '_get_state_transactions',
            '_add_scheme', '_remove_scheme']
                
                if method_name in custom_methods:
                    # Handling arbitrary methods
                    args = request_data.get('args', [])
                    kwargs = request_data.get('kwargs', {})
                    
                    try:
                        result = getattr(node, method_name)(*args, **kwargs)
                        return jsonify({
                            'status': True,
                            'result': result
                        })
                    except _nodes_mod.AcceptRejected as e:

                        return _accept_rejected_response(e)

                    except Exception as e:
                        _record_solution_runtime_exception(
                            config_uid, e, source='node_api', class_name=class_name, node_id=node_id,
                            method_name=method_name, input_data={'args': args, 'kwargs': kwargs},
                            context={'request_path': request.path, 'method_kind': 'custom'},
                        )
                        return jsonify({
                            'status': False,
                            'error': str(e)
                        }), 500
                
                else:
                    # Processing standard methods
                    input_data = request_data
                    
                    try:
                        if method_name == "_save":
                            if input_data:
                                node._data_cache = input_data
                            result = node._save()

                            return jsonify({
                                'status': result,
                                'node': node.to_dict()
                            })
                        else:
                            result = getattr(node, method_name)(input_data)
                            if isinstance(result, tuple) and len(result) == 2:

                                success, data = result
                                if hasattr(node, "_ui_layout") and node._ui_layout is not None:
                                    data["_ui_layout"] = node._ui_layout

                                return jsonify({'status': success, 'data': data})
                            else:
                                return jsonify(result)
                    except _nodes_mod.AcceptRejected as e:
                        return _accept_rejected_response(e)
                    except Exception as e:
                        _record_solution_runtime_exception(
                            config_uid, e, source='node_api', class_name=class_name, node_id=node_id,
                            method_name=method_name, input_data=input_data,
                            context={'request_path': request.path, 'method_kind': 'node'},
                        )
                        return jsonify({
                            'status': False,
                            'error': str(e),
                            'node': node.to_dict()
                        }), 500
        
        abort(404, description=f"Class {class_name} not found")
        
    except _nodes_mod.AcceptRejected as e:
        return _accept_rejected_response(e)
    except Exception as e:
        _record_solution_runtime_exception(
            config_uid, e, source='node_api_outer', class_name=class_name, node_id=node_id,
            method_name=method_name, input_data=(request.get_json(silent=True) or {}),
            context={'request_path': request.path},
        )
        return jsonify({'status': False, "error": str(e)}), 500

#API for calling remote nodes
@app.route('/api/<room_uid>/<target_user>/<config_uid>/remote_node/<class_name>/<node_id>/<method_name>', methods=['POST'])
def execute_remote_method(room_uid, target_user, config_uid, class_name, node_id, method_name):
    """Executing a method on a remote device via WebSocket"""
    
    # Check if the target user is active in the room
    if (room_uid not in active_connections or 
        target_user not in active_connections[room_uid]):
        return jsonify({
            'success': False,
            'error': f'A user {target_user} not in the room {room_uid}'
        }), 404
    
    # Get the target user's WebSocket connection
    target_ws = active_connections[room_uid][target_user]
    if not _ws_is_usable(target_ws):
        return jsonify({
            'success': False,
            'error': f'Connection with {target_user} was closed'
        }), 404
    
    # Generate a unique request ID
    request_id = str(uuid.uuid4())
    
    # Getting input data
    input_data = request.get_json() or {}
    
    # Create a message to send
    message = {
        'type': 'remote_method',
        'request_id': request_id,
        'config_uid': config_uid,
        'class_name': class_name,
        'node_id': node_id,
        'method_name': method_name,
        'input_data': input_data,
        'timestamp': datetime.now(timezone.utc).isoformat()
    }
    
    # Initialize the query in the waiting dictionary
    if room_uid not in pending_remote_requests:
        pending_remote_requests[room_uid] = {}
    
    pending_remote_requests[room_uid][request_id] = {
        'result': None,
        'error': None,
        'completed': False
    }
    
    
        
    request_id = str(uuid.uuid4())
    
    # Create a record about waiting for a response
    pending_responses[request_id] = {
        'room_uid': room_uid,
        'completed': False,
        'result': None,
        'error': None,
        'created_at': time.time()
    }
    
    # Add request_id to the message
    message['request_id'] = request_id
    
    if _safe_ws_send(target_ws, json.dumps(message), context='remote method', fail_if_busy=True):
        return jsonify({
            'success': True,
            'request_id': request_id,
            'status': 'pending',
            'message': 'The request has been sent. Use /api/check-response to check the status.'
        }), 202

    # Best-effort WebSocket delivery failed or the writer was busy.  Treat it
    # as a disconnected realtime channel instead of letting an exception reach
    # gevent.
    pending_responses.pop(request_id, None)
    active_connections.get(room_uid, {}).pop(target_user, None)
    return jsonify({
        'success': False,
        'error': f'WebSocket delivery to {target_user} failed'
    }), 503
        


@app.route('/api/check-response/<request_id>')
@api_auth_required
def check_response(request_id):
    """Checking the status of a remote request"""
    if request_id not in pending_responses:
        return jsonify({
            'status': 'not_found',
            'message': 'Request not found or expired'
        }), 404
    
    response_data = pending_responses[request_id]
    
    if response_data['completed']:
        # The request is complete, we return the result and clean up
        result = response_data
        del pending_responses[request_id]
        
        if result['error']:
            return jsonify({
                'status': 'error',
                'error': result['error']
            }), 500
        else:
            return jsonify({
                'status': 'completed',
                'data': result['result']
            })
    else:
        # The request is still in process
        elapsed = time.time() - response_data['created_at']
        return jsonify({
            'status': 'pending',
            'elapsed_seconds': round(elapsed, 1),
            'message': 'The request is still being processed.'
        })

@app.route('/api/config/<config_uid>/node/<class_name>/<node_id>', methods=['GET', 'PUT', 'DELETE'])
@api_auth_required
def node_api(config_uid, class_name, node_id):
    """API for working with a specific node"""
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == config_uid)
    ).scalar_one_or_none()
    
    if not config:
        abort(404)
    runtime_parsed = _build_runtime_parsed_config(config)
    _ctx_tokens = _nodes_mod.set_runtime_context(config_uid, runtime_parsed, system_user=_runtime_system_user_payload_for_request())

    @after_this_request
    def _reset_ctx(resp):
        _nodes_mod.reset_runtime_context(_ctx_tokens)
        return resp


    from system_user_directory import source_for, get_node as directory_get, save_node as directory_save
    directory = source_for(config_uid, class_name)
    if directory:
        actor = getattr(g, 'api_user', None)
        if request.method == 'DELETE':
            return _forbidden_response()
        try:
            record = directory_get(directory, node_id, actor) if request.method == 'GET' else directory_save(directory, node_id, request.get_json(), actor)
            if record is None:
                abort(404)
            return jsonify(record)
        except (PermissionError, LookupError, ValueError):
            return _forbidden_response()

    internal_id = extract_internal_id(node_id)    
    
    try:
        if os.path.isfile(_handlers_file_path(config_uid)) or config.nodes_server_handlers:
            isolated_globals = _load_server_handlers_ns(config_uid, config)
            
            # We check that the class exists and is a subclass of Node from this space
            if (class_name in isolated_globals and 
                hasattr(isolated_globals[class_name], '__bases__') and
                any(base.__name__ == 'Node' for base in isolated_globals[class_name].__bases__)):
                
                node_class = isolated_globals[class_name]
                request_user = getattr(g, 'api_user', None)
                if not user_can_access_class(request_user, config_uid, class_name):
                    return _forbidden_response()
                
                if request.method == 'GET':
                    node = node_class.get(internal_id , config_uid)
                    if node:
                        payload = node.to_dict()
                        if not user_can_access_node(request_user, config_uid, class_name, internal_id, payload.get('_data', {})):
                            return _forbidden_response()
                        return jsonify(payload)
                    abort(404)
                
                elif request.method == 'PUT':
                    old_node = node_class.get(internal_id, config_uid)
                    if old_node and not user_can_access_node(request_user, config_uid, class_name, internal_id, old_node.to_dict().get('_data', {})):
                        return _forbidden_response()
                    data = request.get_json()
                    if (not _api_class_allows_extensions(runtime_parsed, class_name)
                            and extension_metadata_changed(data, old_node.get_data() if old_node else {})):
                        return _forbidden_response()
                    node = node_class(internal_id , config_uid)
                    if data:
                        node.update_data(data)

    
                    return jsonify(node.to_dict())
                
                elif request.method == 'DELETE':
                    node = node_class.get(internal_id , config_uid)
                    if node:
                        if not user_can_access_node(request_user, config_uid, class_name, internal_id, node.to_dict().get('_data', {})):
                            return _forbidden_response()
                        node.delete()

                        return jsonify({"status": "deleted"})
                    abort(404)
        
        abort(404)
        
    except _nodes_mod.AcceptRejected as e:

        
        return _accept_rejected_response(e)

        
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/config/<config_uid>/node/<class_name>/register/<room_uid>', methods=['POST'])
@api_auth_required
def register_nodes(config_uid, class_name, room_uid):
    """Registers nodes of the specified class in the download room"""
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == config_uid)
    ).scalar_one_or_none()
    
    if not config:
        abort(404)
    
    try:
        # Safely retrieve JSON from the request body
        node_ids = []
        if request.data:  # Check if there is a request body
            try:
                #request_data = request.get_json() or {}
                node_ids = request.get_json() or []
            except Exception:
                # If the JSON is invalid, we assume that the body is empty.
                node_ids = []
        
        if os.path.isfile(_handlers_file_path(config_uid)) or config.nodes_server_handlers:
            isolated_globals = _load_server_handlers_ns(config_uid, config)
            
            # Checking that the class exists
            if (class_name in isolated_globals and 
                hasattr(isolated_globals[class_name], '__bases__') and
                any(base.__name__ == 'Node' for base in isolated_globals[class_name].__bases__)):
                
                node_class = isolated_globals[class_name]
                
                # We receive nodes
                if node_ids:
                    # We register only selected nodes
                    nodes_data = []
                    for node_id in node_ids:
                        node = node_class.get(node_id, config_uid)
                        if node:
                            node_dict = node.to_dict()
                            #node_dict['_id'] = node_id
                            node_dict = node.to_dict()
                            node_dict['_id'] = node_dict.get('_data', {}).get('_id') or node_id
                            nodes_data.append(node_dict)
                    
                    message = f"Registered {len(nodes_data)} selected nodes"
                else:
                    # Register all class nodes
                    total = node_class.count(config_uid) if hasattr(node_class, "count") else 0
                    try:
                        register_max = max(
                            1, int(os.environ.get("NODA_REGISTER_ALL_MAX_ROWS") or 10000)
                        )
                    except Exception:
                        register_max = 10000
                    if total > register_max:
                        return jsonify({
                            "ok": False,
                            "error": "Register-all is disabled for large classes",
                            "total": total,
                            "limit": register_max,
                            "hint": "Send explicit node ids in bounded batches",
                        }), 413
                    nodes = node_class.get_all(config_uid)
                    nodes_data = []
                    for node_id, node in nodes.items():
                        node_dict = node.to_dict()
                        #node_dict['_id'] = node_id
                        node_dict = node.to_dict()
                        node_dict['_id'] = node_dict.get('_data', {}).get('_id') or node_id
                        nodes_data.append(node_dict)
                    
                    message = f"Registered all {len(nodes_data)} nodes"
                
                # We register in the room
                return  handle_room_objects(config_uid, class_name, room_uid, nodes_data)
                
                
              
                
                
        
        abort(404, description=f"Class {class_name} not found")
        
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/config/<config_uid>/class_method/<class_name>/<method_name>', methods=['POST'])
@api_auth_required
def execute_class_method(config_uid, class_name, method_name):

    data = request.get_json() or {}
    date = data.get("date")

    config = db.session.execute(
        select(Configuration).where(Configuration.uid == config_uid)
    ).scalar_one_or_none()

    if not config:
        abort(404)

    runtime_parsed = _build_runtime_parsed_config(config)
    _ctx_tokens = _nodes_mod.set_runtime_context(config_uid, runtime_parsed, system_user=_runtime_system_user_payload_for_request())

    @after_this_request
    def _reset_ctx(resp):
        _nodes_mod.reset_runtime_context(_ctx_tokens)
        return resp

    try:

        isolated_globals = _load_server_handlers_ns(config_uid, config)

        if class_name not in isolated_globals:
            return jsonify({"status": False, "error": "class not found"}), 404

        node_class = isolated_globals[class_name]
        request_user = getattr(g, 'api_user', None)
        if not user_can_access_class(request_user, config_uid, class_name):
            return _forbidden_response()

        if not hasattr(node_class, method_name):
            return jsonify({"status": False, "error": "method not found"}), 404

        fn = getattr(node_class, method_name)

        if date is not None:
            result = fn(date)
        else:
            result = fn()

        return jsonify({
            "status": True,
            "result": result
        })

    except Exception as e:
        _record_solution_runtime_exception(
            config_uid, e, source='class_method_api', class_name=class_name, method_name=method_name,
            input_data=data, context={'request_path': request.path},
        )
        return jsonify({
            "status": False,
            "error": str(e)
        }), 500


@app.route("/api/config/<config_uid>/date_range", methods=["GET"])
@api_auth_required
def config_date_range(config_uid):
    """
    Returns min/max dates across ALL node classes for given config_uid.

    Prefers date index DBs:
      node_storage/<Class>_<config_uid>__date_index.sqlite
    Fallback: scans main storage DB:
      node_storage/<Class>_<config_uid>.sqlite

    Output date format:
      min_date_key/max_date_key: 'YYYYMMDD'
      min_date/max_date: 'YYYY-MM-DD'
    """
    import os, glob, sqlite3, pickle
    import nodes as _nodes_mod

    # ensure config exists (optional, but good)
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == config_uid)
    ).scalar_one_or_none()
    if not config:
        abort(404)

    base_dir = "node_storage"
    table = "unnamed"

    def key_to_iso(dk: str | None) -> str | None:
        if not dk or len(dk) != 8:
            return None
        return f"{dk[0:4]}-{dk[4:6]}-{dk[6:8]}"

    def unpack(blob):
        try:
            return pickle.loads(blob)
        except Exception:
            return None

    # discover classes by scanning storage files
    pattern = os.path.join(base_dir, f"*_{config_uid}.sqlite")
    main_files = [
        p for p in glob.glob(pattern)
        if not p.endswith("__date_index.sqlite")
    ]

    per_class = []
    global_min = None
    global_max = None

    for main_path in sorted(main_files):
        fname = os.path.basename(main_path)
        # "<Class>_<config_uid>.sqlite"  -> class_name
        suffix = f"_{config_uid}.sqlite"
        if not fname.endswith(suffix):
            continue
        class_name = fname[:-len(suffix)]

        idx_path = os.path.join(base_dir, f"{class_name}_{config_uid}__date_index.sqlite")

        cls_min = None
        cls_max = None
        used = None

        # 1) Fast path: read min/max from index
        if os.path.exists(idx_path):
            conn = sqlite3.connect(idx_path)
            try:
                cur = conn.cursor()
                # keys are "YYYYMMDD|node_id" so MIN/MAX works lexicographically
                cur.execute(f"SELECT MIN(key), MAX(key) FROM {table}")
                row = cur.fetchone()
                if row:
                    kmin, kmax = row
                    if kmin:
                        cls_min = str(kmin)[0:8]
                    if kmax:
                        cls_max = str(kmax)[0:8]
                used = "date_index"
            finally:
                conn.close()

        # 2) Fallback: scan main DB values for _data._date_key / _data._date
        if (cls_min is None and cls_max is None) and os.path.exists(main_path):
            conn = sqlite3.connect(main_path)
            try:
                cur = conn.cursor()
                cur.execute(f"SELECT value FROM {table}")
                for (blob,) in cur.fetchall():
                    obj = unpack(blob)
                    if not isinstance(obj, dict):
                        continue
                    data = obj.get("_data") or {}
                    if not isinstance(data, dict):
                        continue
                    dk = data.get("_date_key") or _nodes_mod.normalize_date_key(data.get("_date"))
                    if not dk:
                        continue
                    # update min/max
                    if cls_min is None or dk < cls_min:
                        cls_min = dk
                    if cls_max is None or dk > cls_max:
                        cls_max = dk
                used = "scan_main_db"
            finally:
                conn.close()

        # update global min/max
        if cls_min:
            if global_min is None or cls_min < global_min:
                global_min = cls_min
        if cls_max:
            if global_max is None or cls_max > global_max:
                global_max = cls_max

        per_class.append({
            "class": class_name,
            "min_date_key": cls_min,
            "max_date_key": cls_max,
            "min_date": key_to_iso(cls_min),
            "max_date": key_to_iso(cls_max),
            "source": used,
        })

    return jsonify({
        "status": True,
        "config_uid": config_uid,
        "min_date_key": global_min,
        "max_date_key": global_max,
        "min_date": key_to_iso(global_min),
        "max_date": key_to_iso(global_max),
        "classes": per_class,
    })

@app.route("/api/config/<config_uid>/node/<class_name>/page_at_date", methods=["GET"])
@api_auth_required
def nodes_api_page_at_date(config_uid, class_name):
    """
    Fast paged nodes list up to date (inclusive) using date index.
    Query:
      date (YYYY-MM-DD|YYYYMMDD), offset (int), limit (int)
    """
    # validate config exists
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == config_uid)
    ).scalar_one_or_none()
    if not config:
        abort(404)

    request_user = getattr(g, 'api_user', None)
    if not user_can_access_class(request_user, config_uid, class_name):
        return jsonify({"total": 0, "offset": 0, "limit": 50, "items": []})

    import os, sqlite3, pickle
    import nodes as _nodes_mod

    date = (request.args.get("date") or "").strip()
    try:
        offset = max(0, int(request.args.get("offset", 0) or 0))
    except Exception:
        offset = 0
    try:
        page_max = max(1, number_setting("NODA_API_PAGE_MAX"))
    except Exception:
        page_max = 2000
    try:
        requested_limit = int(request.args.get("limit", 50) or 50)
    except Exception:
        requested_limit = 50
    limit = max(1, min(page_max, requested_limit))
    try:
        offset_max = max(0, int(os.environ.get("NODA_API_OFFSET_MAX") or 100000))
    except Exception:
        offset_max = 100000
    if offset > offset_max:
        return jsonify({
            "ok": False,
            "error": "Offset is too large for the date-index endpoint",
            "offset": offset,
            "max_offset": offset_max,
        }), 400
    # normalize date to YYYYMMDD
    dk = _nodes_mod.normalize_date_key(date)
    if not dk:
        return jsonify({"total": 0, "offset": offset, "limit": limit, "items": [], "error": "bad date format"}), 400

    storage_key = f"{class_name}_{config_uid}"
    main_db_path = os.path.join("node_storage", f"{storage_key}.sqlite")
    idx_db_path = os.path.join("node_storage", f"{storage_key}__date_index.sqlite")

    if not os.path.exists(main_db_path):
        return jsonify({"total": 0, "offset": offset, "limit": limit, "items": []})

    if not os.path.exists(idx_db_path):
        # index not built yet
        return jsonify({"total": 0, "offset": offset, "limit": limit, "items": [], "warning": "date index missing"}), 200

    table = "unnamed"

    def unpack(blob):
        try:
            return pickle.loads(blob)
        except Exception:
            return None

    upper = f"{dk}|~"

    # 1) get page of node_ids from index (fast)
    conn = sqlite3.connect(idx_db_path)
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT COUNT(1) FROM {table} WHERE key <= ?", (upper,))
        total = int(cur.fetchone()[0] or 0)

        cur.execute(
            f"SELECT key FROM {table} WHERE key <= ? ORDER BY key LIMIT ? OFFSET ?",
            (upper, limit, offset),
        )
        idx_rows = cur.fetchall()
        idx_keys = [r[0] for r in idx_rows]
    finally:
        conn.close()

    node_ids = []
    for k in idx_keys:
        try:
            _, node_id = k.split("|", 1)
            node_ids.append(node_id)
        except Exception:
            pass

    if not node_ids:
        return jsonify({"total": total, "offset": offset, "limit": limit, "items": []})

    # 2) fetch docs from main storage by ids (page sized -> OK)
    conn = sqlite3.connect(main_db_path)
    try:
        cur = conn.cursor()
        items = []
        for node_id in node_ids:
            cur.execute(f"SELECT value FROM {table} WHERE key = ?", (node_id,))
            row = cur.fetchone()
            if not row:
                continue
            obj = unpack(row[0])
            if obj is not None:
                try:
                    data = (obj or {}).get('_data', {}) if isinstance(obj, dict) else {}
                    raw_id = (obj or {}).get('_id') if isinstance(obj, dict) else node_id
                    nid = extract_internal_id(raw_id) if raw_id else str(node_id)
                    if not user_can_access_node(request_user, config_uid, class_name, nid, data):
                        continue
                except Exception:
                    continue
                items.append(obj)

        return jsonify({"total": total, "offset": offset, "limit": limit, "items": items})
    finally:
        conn.close()        

def _api_background_job_owner():
    user = getattr(g, "api_user", None)
    identity = getattr(user, "id", None) or getattr(user, "email", None) or getattr(user, "username", None) or "anonymous"
    return "api:" + str(identity)


@app.route('/api/jobs/<job_id>', methods=['GET'])
@api_auth_required
def api_background_job_status(job_id):
    job = _background_jobs.get(job_id, owner=_api_background_job_owner())
    if job is None:
        return jsonify({"ok": False, "error": "job not found"}), 404
    return jsonify({"ok": True, "job": job})


@app.route('/api/jobs/<job_id>/cancel', methods=['POST'])
@api_auth_required
def api_background_job_cancel(job_id):
    ok = _background_jobs.request_cancel(job_id, owner=_api_background_job_owner())
    return jsonify({"ok": bool(ok)})


@app.route('/api/config/<config_uid>/node/<class_name>', methods=['GET', 'POST'])
@api_auth_required
def nodes_api(config_uid, class_name):
    """API for working with all class nodes"""
    import nodes as _nodes_mod

    config = db.session.execute(
        select(Configuration).where(Configuration.uid == config_uid)
    ).scalar_one_or_none()

    if not config:
        abort(404)

    # --- runtime context for onAcceptServer ---
    runtime_parsed = _build_runtime_parsed_config(config)
    _ctx_tokens = _nodes_mod.set_runtime_context(config_uid, runtime_parsed, system_user=_runtime_system_user_payload_for_request())

    @after_this_request
    def _reset_ctx(resp):
        _nodes_mod.reset_runtime_context(_ctx_tokens)
        return resp

    from system_user_directory import source_for, list_nodes, save_node as directory_save
    directory = source_for(config_uid, class_name)
    if directory:
        actor = getattr(g, 'api_user', None)
        if not user_can_access_class(actor, config_uid, class_name):
            return _forbidden_response()
        if request.method == 'GET':
            return jsonify({record['_data']['_id']: record for record in list_nodes(directory, actor)})
        data = request.get_json(silent=True) or {}
        batch = data if isinstance(data, list) else [data]
        if not batch or any(not isinstance(item, dict) or not item.get('_id') for item in batch):
            return _forbidden_response()
        try:
            records = [directory_save(directory, item['_id'], item, actor, commit=False) for item in batch]
            db.session.commit()
            return jsonify(records if isinstance(data, list) else records[0])
        except (PermissionError, LookupError, ValueError):
            db.session.rollback()
            return _forbidden_response()

    room_uid = request.args.get('room')

    post_data = None
    if request.method == 'POST':
        post_data, json_error = _read_json_request_payload()
        if json_error is not None:
            return json_error
        if post_data is None:
            post_data = {}

    try:
        # ============================================================
        # ROOM MODE (special create path)
        # ============================================================
        if room_uid and request.method == 'POST':
            data = post_data

            if not (os.path.isfile(_handlers_file_path(config_uid)) or config.nodes_server_handlers):
                abort(404)

            isolated_globals = _load_server_handlers_ns(config_uid, config)

            if (
                class_name not in isolated_globals or
                not hasattr(isolated_globals[class_name], '__bases__') or
                not any(base.__name__ == 'Node'
                        for base in isolated_globals[class_name].__bases__)
            ):
                abort(404)

            node_class = isolated_globals[class_name]
            request_user = getattr(g, 'api_user', None)
            if not user_can_access_class(request_user, config_uid, class_name):
                return _forbidden_response()

            objects_data = data if isinstance(data, list) else [data]
            if not _api_extension_batch_allowed(runtime_parsed, class_name, node_class, config_uid, objects_data):
                return _forbidden_response()

            for item_data in objects_data:
                raw_id = item_data.get('_id')
                node_id = extract_internal_id(raw_id) if raw_id else str(uuid.uuid4())

                user_data = dict(item_data)

                existing_node = node_class.get(node_id, config_uid)
                created_here = existing_node is None
                discard_on_reject = created_here or (existing_node is not None and _api_node_is_empty_placeholder(existing_node))
                node = existing_node if existing_node is not None else node_class(node_id, config_uid)
                try:
                    if user_data:
                        node.update_data(user_data)   # <-- AcceptRejected here
                except _nodes_mod.AcceptRejected:
                    # Node.__init__ creates a minimal storage row immediately. If the
                    # first onAcceptServer rejects this create, remove the placeholder
                    # so the server doesn't retain a misleading empty node.
                    if discard_on_reject:
                        try:
                            node.delete()
                        except Exception:
                            pass
                    raise

            return handle_room_objects(config_uid, class_name, room_uid, data)

        # ============================================================
        # NORMAL MODE
        # ============================================================
        if not (os.path.isfile(_handlers_file_path(config_uid)) or config.nodes_server_handlers):
            abort(404)

        isolated_globals = _load_server_handlers_ns(config_uid, config)

        if (
            class_name not in isolated_globals or
            not hasattr(isolated_globals[class_name], '__bases__') or
            not any(base.__name__ == 'Node'
                    for base in isolated_globals[class_name].__bases__)
        ):
            abort(404)

        node_class = isolated_globals[class_name]
        request_user = getattr(g, 'api_user', None)
        if not user_can_access_class(request_user, config_uid, class_name):
            return _forbidden_response()

        # ---------------- GET ----------------
        if request.method == 'GET':
            total = node_class.count(config_uid) if hasattr(node_class, "count") else 0
            try:
                legacy_max = max(1, number_setting("NODA_LEGACY_GET_ALL_MAX_ROWS"))
            except Exception:
                legacy_max = 2000
            if total > legacy_max:
                return jsonify({
                    "ok": False,
                    "error": "Unbounded collection GET is disabled for large classes",
                    "class": class_name,
                    "total": total,
                    "limit": legacy_max,
                    "page_url": f"/api/config/{config_uid}/node/{class_name}/page",
                    "developer_hint": (
                        f"Use {class_name}.count() and {class_name}.iter_all(page_size=...) "
                        "in server handlers"
                    ),
                }), 413
            nodes = node_class.get_all(config_uid)
            result = {node_id: node.to_dict() for node_id, node in nodes.items()}
            result = filter_nodes_for_authorized_user(request_user, config_uid, class_name, result)
            return jsonify(result)

        # ---------------- POST ----------------
        if request.method == 'POST':
            data = post_data
            if not _api_extension_batch_allowed(runtime_parsed, class_name, node_class, config_uid, data):
                return _forbidden_response()

            # ----- array -----
            if isinstance(data, list):
                try:
                    async_threshold = max(100, number_setting("NODA_API_ASYNC_BULK_THRESHOLD"))
                except Exception:
                    async_threshold = 2000

                if len(data) >= async_threshold:
                    # A 100k payload must not occupy the HTTP/gevent worker. The
                    # optimized writer validates in chunks, commits one SQLite
                    # transaction per chunk, then rebuilds ordinary indexes once.
                    app_obj = app
                    data_copy = [dict(item) for item in data]
                    runtime_user_payload = _runtime_system_user_payload_for_request()
                    owner_key = _api_background_job_owner()

                    def _run_bulk_api_import():
                        with app_obj.app_context():
                            # A forked job must not reuse SQLAlchemy connections
                            # inherited from the web worker.
                            try:
                                db.session.remove()
                                db.engine.dispose(close=False)
                            except TypeError:
                                db.engine.dispose()
                            except Exception:
                                pass
                            import nodes as _bulk_nodes_mod
                            cfg_obj = db.session.execute(
                                select(Configuration).where(Configuration.uid == config_uid)
                            ).scalar_one_or_none()
                            if not cfg_obj:
                                raise RuntimeError("Configuration not found")
                            parsed_cfg = _build_runtime_parsed_config(cfg_obj)
                            tokens = _bulk_nodes_mod.set_runtime_context(
                                config_uid, parsed_cfg, system_user=runtime_user_payload
                            )
                            try:
                                namespace = _load_server_handlers_ns(config_uid, cfg_obj)
                                bulk_class = namespace.get(class_name)
                                if bulk_class is None:
                                    raise RuntimeError("Node class not found")
                                result = bulk_class.bulk_upsert(
                                    data_copy,
                                    config_uid,
                                    chunk_size=1000,
                                    rebuild_indexes=True,
                                    run_handlers=True,
                                )
                                result["accepted"] = len(data_copy)
                                return {"ok": True, "result": result}
                            finally:
                                _bulk_nodes_mod.reset_runtime_context(tokens)
                                try:
                                    db.session.remove()
                                except Exception:
                                    pass

                    try:
                        job = _background_jobs.submit(
                            _run_bulk_api_import,
                            owner=owner_key,
                            mode="runprogress",
                            title=f"Import {class_name}: {len(data_copy)} nodes",
                        )
                    except _background_jobs.JobQueueFull as exc:
                        return jsonify({"ok": False, "error": str(exc)}), 503
                    job_id = str(job.get("id") or "")
                    return jsonify({
                        "ok": True,
                        "accepted": len(data_copy),
                        "background": True,
                        "job": {
                            **job,
                            "status_url": f"/api/jobs/{job_id}",
                            "cancel_url": f"/api/jobs/{job_id}/cancel",
                        },
                    }), 202

                created_nodes = []
                for item_data in data:
                    raw_id = item_data.get('_id')
                    node_id = extract_internal_id(raw_id) if raw_id else str(uuid.uuid4())
                    user_data = dict(item_data)
                    existing_node = node_class.get(node_id, config_uid)
                    created_here = existing_node is None
                    discard_on_reject = created_here or (existing_node is not None and _api_node_is_empty_placeholder(existing_node))
                    node = existing_node if existing_node is not None else node_class(node_id, config_uid)
                    try:
                        if user_data:
                            node.update_data(user_data)
                    except _nodes_mod.AcceptRejected:
                        if discard_on_reject:
                            try:
                                node.delete()
                            except Exception:
                                pass
                        raise
                    created_nodes.append(node.to_dict())
                return jsonify(created_nodes), 201

            # ----- single -----
            raw_id = data.get('_id')
            node_id = extract_internal_id(raw_id) if raw_id else str(uuid.uuid4())

            user_data = dict(data)

            existing_node = node_class.get(node_id, config_uid)
            created_here = existing_node is None
            discard_on_reject = created_here or (existing_node is not None and _api_node_is_empty_placeholder(existing_node))
            node = existing_node if existing_node is not None else node_class(node_id, config_uid)
            try:
                if user_data:
                    node.update_data(user_data)   # <-- AcceptRejected here
            except _nodes_mod.AcceptRejected:
                if discard_on_reject:
                    try:
                        node.delete()
                    except Exception:
                        pass
                raise

            return jsonify(node.to_dict()), 201

        abort(404)

    # ============================================================
    # ACCEPT REJECT (EXPECTED BUSINESS ERROR)
    # ============================================================
    except _nodes_mod.AcceptRejected as e:
        return _accept_rejected_response(e)

    # ============================================================
    # REAL ERROR
    # ============================================================
    except Exception as e:
        return jsonify({
            "error": str(e)
        }), 500


@app.route("/api/config/<config_uid>/node/batch_get", methods=["POST"])
@api_auth_required
def node_batch_get(config_uid):

    data = request.get_json() or {}

    class_name = data.get("class")
    ids = data.get("ids", [])
    date = data.get("date")

    config = db.session.execute(
        select(Configuration).where(Configuration.uid == config_uid)
    ).scalar_one_or_none()

    if not config:
        abort(404)

    runtime_parsed = _build_runtime_parsed_config(config)
    _ctx_tokens = _nodes_mod.set_runtime_context(config_uid, runtime_parsed, system_user=_runtime_system_user_payload_for_request())

    @after_this_request
    def _reset_ctx(resp):
        _nodes_mod.reset_runtime_context(_ctx_tokens)
        return resp

    isolated_globals = _load_server_handlers_ns(config_uid, config)

    if class_name not in isolated_globals:
        return jsonify({"status":True,"items":[]})

    node_class = isolated_globals[class_name]
    request_user = getattr(g, 'api_user', None)
    if not user_can_access_class(request_user, config_uid, class_name):
        return _forbidden_response()

    result = []

    for nid in ids:

        node = node_class.get(nid, config_uid)

        if not node:
            continue

        if not user_can_access_node(request_user, config_uid, class_name, nid, node._data):
            continue
        result.append(node._data)

    return jsonify({
        "status":True,
        "items":result
    })

@app.route("/api/config/<config_uid>/node/batch_summary", methods=["POST"])
@api_auth_required
def node_batch_summary(config_uid):

    data = request.get_json() or {}

    class_name = data.get("class")
    ids = data.get("ids",[])
    date = data.get("date")

    config = db.session.execute(
        select(Configuration).where(Configuration.uid == config_uid)
    ).scalar_one_or_none()

    if not config:
        abort(404)

    runtime_parsed = _build_runtime_parsed_config(config)
    _ctx_tokens = _nodes_mod.set_runtime_context(config_uid, runtime_parsed, system_user=_runtime_system_user_payload_for_request())

    @after_this_request
    def _reset_ctx(resp):
        _nodes_mod.reset_runtime_context(_ctx_tokens)
        return resp

    isolated_globals = _load_server_handlers_ns(config_uid, config)

    if class_name not in isolated_globals:
        return jsonify({"status":True,"items":[]})

    node_class = isolated_globals[class_name]
    request_user = getattr(g, 'api_user', None)
    if not user_can_access_class(request_user, config_uid, class_name):
        return _forbidden_response()

    result = []

    for nid in ids:

        node = node_class.get(nid, config_uid)

        if not node:
            continue
        if not user_can_access_node(request_user, config_uid, class_name, nid, node._data):
            continue

        fn = getattr(node, "_summary", None)

        if not callable(fn):
            continue

        try:

            r = fn(date)

            result.append({
                "id":nid,
                "summary":r
            })

        except Exception:
            pass

    return jsonify({
        "status":True,
        "items":result
    })


@app.route('/api/config/<config_uid>/node/<class_name>/page', methods=['GET'])
@api_auth_required
def nodes_api_page(config_uid, class_name):
    """
    Fast paged nodes list from sqlitedict storage (no exec, no Node instantiation).

    Query:
      cursor (str, preferred), offset (bounded compatibility), limit (capped), q (str)
    Sorting:
      stable storage-key order, suitable for keyset pagination
    Search:
      configured indexes are preferred; unindexed substring search scans a
      bounded window and returns next_cursor
    """
    # validate config exists
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == config_uid)
    ).scalar_one_or_none()
    if not config:
        abort(404)

    request_user = getattr(g, 'api_user', None)
    if not user_can_access_class(request_user, config_uid, class_name):
        return jsonify({"total": 0, "offset": 0, "limit": 50, "items": []})

    import os, sqlite3, pickle

    try:
        offset = max(0, int(request.args.get("offset", 0) or 0))
    except Exception:
        offset = 0
    try:
        page_max = max(1, number_setting("NODA_API_PAGE_MAX"))
    except Exception:
        page_max = 2000
    try:
        requested_limit = int(request.args.get("limit", 50) or 50)
    except Exception:
        requested_limit = 50
    limit = max(1, min(page_max, requested_limit))
    try:
        offset_max = max(0, int(os.environ.get("NODA_API_OFFSET_MAX") or 100000))
    except Exception:
        offset_max = 100000
    if offset > offset_max:
        return jsonify({
            "ok": False,
            "error": "Offset is too large; continue with the returned cursor",
            "offset": offset,
            "max_offset": offset_max,
        }), 400
    cursor_key = str(request.args.get("cursor") or "")
    # Keep the original text for embedding models; use q_lower only for the
    # substring fallback below.
    q = (request.args.get("q") or "").strip()
    q_lower = q.lower()
    index_name = (request.args.get("index_name") or "").strip()
    index_value = request.args.get("index_value")

    if class_name == '_User':
        from system_user_directory import source_for, list_nodes
        source = source_for(config_uid, class_name)
        if source:
            items = list_nodes(source, request_user, q=q, index_name=index_name, index_value=index_value)
            if cursor_key:
                try:
                    offset = max(0, int(cursor_key))
                except ValueError:
                    return jsonify({'error': 'Invalid cursor'}), 400
            return jsonify({'total': len(items), 'offset': offset, 'limit': limit,
                            'items': items[offset:offset+limit], 'has_more': offset+limit < len(items),
                            'next_cursor': str(offset+limit) if offset+limit < len(items) else None})

    storage_key = f"{class_name}_{config_uid}"
    db_path = os.path.join("node_storage", f"{storage_key}.sqlite")
    if not os.path.exists(db_path):
        return jsonify({"total": 0, "offset": offset, "limit": limit, "items": []})

    # sqlitedict default table name is "unnamed" unless specified
    table = "unnamed"

    def unpack(blob):
        try:
            return pickle.loads(blob)
        except Exception:
            return None

    def _page_item_allowed(obj, fallback_id=None):
        if obj is None:
            return False
        try:
            data = (obj or {}).get('_data', {}) if isinstance(obj, dict) else {}
            raw_id = (obj or {}).get('_id') if isinstance(obj, dict) else fallback_id
            nid = extract_internal_id(raw_id) if raw_id else str(fallback_id or '')
            return user_can_access_node(request_user, config_uid, class_name, nid, data)
        except Exception:
            return False

    def fetch_items_by_ids(node_ids):
        conn = sqlite3.connect(db_path)
        try:
            cur = conn.cursor()
            items = []
            for nid in (node_ids or [])[offset: offset + limit]:
                try:
                    cur.execute(f"SELECT value FROM {table} WHERE key = ?", (str(nid),))
                    row = cur.fetchone()
                    if not row:
                        continue
                    obj = unpack(row[0])
                except Exception:
                    obj = None
                if obj is not None and _page_item_allowed(obj, nid):
                    items.append(obj)
            return items
        finally:
            conn.close()

    def find_text_like_index_ids():
        if not q:
            return None
        try:
            isolated_globals = _load_server_handlers_ns(config_uid, config)
            node_class = isolated_globals.get(class_name)
            if node_class is None:
                return None
            defs = node_class._get_defined_indexes(config_uid) if hasattr(node_class, "_get_defined_indexes") else []
        except Exception:
            return None

        idx_names = []
        for idx in defs or []:
            if not isinstance(idx, dict):
                continue
            kind = str(idx.get("kind") or "hash_index").strip().lower()
            if kind not in ("text_index", "trigram_index", "text_index_full", "semantic", "semantic_index", "semanic_index"):
                continue
            name = str(idx.get("name") or "").strip()
            if name and name not in idx_names:
                idx_names.append(name)
        if not idx_names:
            return None

        out = []
        seen = set()
        has_index_rows = False
        for name in idx_names:
            try:
                if hasattr(node_class, "_defined_index_has_rows") and node_class._defined_index_has_rows(name, config_uid):
                    has_index_rows = True
                else:
                    store = node_class._defined_index_storage(name, config_uid)
                    if next(iter(store.keys()), None) is not None:
                        has_index_rows = True
            except Exception:
                pass
            try:
                ids = node_class.find_ids_by_index(
                    name, q, config_uid, limit=offset + limit + 1
                )
            except Exception:
                ids = []
            for nid in ids or []:
                sid = str(nid)
                if sid not in seen:
                    seen.add(sid)
                    out.append(sid)
        return out if has_index_rows else None

    # Additive range/order options. Default key paging remains compatible with
    # mobile synchronisation and older API consumers.
    raw_filters = request.args.get("index_filters")
    date_range_requested = index_name and ("date_from" in request.args or "date_to" in request.args)
    if raw_filters or date_range_requested or (request.args.get("order") == "created" and not q and not (index_name and index_value not in (None, ""))):
        try:
            namespace = _load_server_handlers_ns(config_uid, config)
            node_class = namespace.get(class_name)
            if node_class is None:
                abort(404)
            if raw_filters:
                filters = json.loads(raw_filters)
                if not isinstance(filters, list):
                    raise ValueError("index_filters must be a list")
                ids = node_class.find_ids_by_index_filters(filters, config_uid, limit=offset + limit + 1)
                items = fetch_items_by_ids(ids)
                return jsonify({"items": items, "limit": limit, "offset": offset, "has_more": len(ids) > offset + limit})
            if date_range_requested:
                page = node_class._date_index_ids_page(index_name, request.args.get("date_from"),
                    request.args.get("date_to"), config_uid, limit=limit, cursor=cursor_key or None,
                    offset=offset, descending=request.args.get("descending", "true").lower() != "false")
                ids = page.pop("ids")
                # Date cursor/offset was already applied by the range index.
                offset = 0
                page["items"] = fetch_items_by_ids(ids)
            else:
                page = node_class.creation_page_data(config_uid, limit=limit, offset=offset, cursor=cursor_key or None)
                page["items"] = [obj for obj in page["items"] if _page_item_allowed(obj)]
            return jsonify(page | {"limit": limit})
        except ValueError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 400
        except RuntimeError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 409

    if index_name and index_value not in (None, ""):
        try:
            isolated_globals = _load_server_handlers_ns(config_uid, config)
            node_class = isolated_globals.get(class_name)
            if node_class is None:
                return jsonify({"total": 0, "offset": offset, "limit": limit, "items": []})
            node_ids = node_class.find_ids_by_index(
                index_name, index_value, config_uid, limit=offset + limit + 1
            )
            items = fetch_items_by_ids(node_ids)
            return jsonify({"total": len(items), "offset": offset, "limit": limit, "items": items})
        except Exception:
            pass

    indexed_q_ids = find_text_like_index_ids()
    if indexed_q_ids is not None:
        items = fetch_items_by_ids(indexed_q_ids)
        return jsonify({"total": len(items), "offset": offset, "limit": limit, "items": items})

    # FAST PATH: no search -> return page ordered by key, without scanning whole DB
    # (Sorting by _sort_string would require unpickling everything anyway.)
    if not q:
        conn = sqlite3.connect(db_path)
        try:
            cur = conn.cursor()
            # total count
            cur.execute(f"SELECT COUNT(1) FROM {table}")
            total = int(cur.fetchone()[0] or 0)

            # Prefer keyset/cursor paging. OFFSET remains for compatibility and
            # is capped above so it cannot force an unbounded walk.
            if cursor_key:
                cur.execute(
                    f"SELECT key,value FROM {table} WHERE key>? ORDER BY key LIMIT ?",
                    (cursor_key, limit + 1),
                )
            else:
                cur.execute(
                    f"SELECT key,value FROM {table} ORDER BY key LIMIT ? OFFSET ?",
                    (limit + 1, offset),
                )
            rows = cur.fetchall()
            has_more = len(rows) > limit
            page_rows = rows[:limit]

            items = []
            for row_key, val_blob in page_rows:
                obj = unpack(val_blob)
                if obj is not None and _page_item_allowed(obj, row_key):
                    items.append(obj)

            next_cursor = str(page_rows[-1][0]) if page_rows else cursor_key
            return jsonify({
                "total": total,
                "offset": 0 if cursor_key else offset,
                "limit": limit,
                "items": items,
                "next_cursor": next_cursor if has_more else None,
                "has_more": has_more,
                "order": "key",
            })
        finally:
            conn.close()

    # BOUNDED FALLBACK: pickle prevents SQL filtering. Scan only a configured
    # window and continue with a keyset cursor instead of loading the class.
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT COUNT(1) FROM {table}")
        total_all = int(cur.fetchone()[0] or 0)
        try:
            scan_max = max(100, number_setting("NODA_API_SEARCH_SCAN_MAX"))
        except Exception:
            scan_max = 10000

        def match(item: dict) -> bool:
            data = (item or {}).get("_data") or {}
            for v in data.values():
                try:
                    if q_lower in str(v).lower():
                        return True
                except Exception:
                    pass
            return False

        cur.execute(
            f"SELECT key,value FROM {table} WHERE key>? ORDER BY key",
            (cursor_key,),
        )
        items = []
        scanned = 0
        matched = 0
        last_key = cursor_key
        effective_offset = 0 if cursor_key else offset
        for row_key, val_blob in cur:
            last_key = str(row_key)
            scanned += 1
            obj = unpack(val_blob)
            if obj is not None and match(obj) and _page_item_allowed(obj, row_key):
                if matched >= effective_offset:
                    items.append(obj)
                matched += 1
                if len(items) >= limit:
                    break
            if scanned >= scan_max:
                break

        has_more = False
        if last_key:
            has_more = conn.execute(
                f"SELECT 1 FROM {table} WHERE key>? LIMIT 1", (last_key,)
            ).fetchone() is not None
        return jsonify({
            "total": None,
            "total_all": total_all,
            "offset": effective_offset,
            "limit": limit,
            "items": items,
            "scanned": scanned,
            "scan_limit": scan_max,
            "next_cursor": last_key if has_more else None,
            "has_more": has_more,
            "order": "key",
            "warning": "Unindexed search is bounded; continue with next_cursor",
        })
    finally:
        conn.close()















































    























# ------------------------------------------------------------------
# Bridge functions for PythonScript handlers (called from nodes.py).
# sender_user is intentionally fixed to "server" for these helpers.
# ------------------------------------------------------------------
SCRIPT_HANDLER_SENDER = "server"









































































# ------------------------------------------------------------------
# Server-side node input events for chat/data messages.
#
# This block preserves the existing message routes and only adds the
# server-event interception path:
#   - /api/user/_server/messages  -> onInputServer / onDataMessage
#   - node_discussion messages    -> onInputServer / onDiscussionMessage
# It supports both local config nodes and JSON nodes/classes by download_url.
# ------------------------------------------------------------------
SERVER_INPUT_EVENT = "onInputServer"
SERVER_INPUT_LISTENER = "onDataMessage"
DISCUSSION_INPUT_EVENT = "onInputServer"
DISCUSSION_INPUT_LISTENER = "onDiscussionMessage"































































































  


@app.route('/api/config/<config_uid>/node/<class_name>/search', methods=['POST'])
@api_auth_required
def search_nodes(config_uid, class_name):
    """API for searching nodes by condition"""
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == config_uid)
    ).scalar_one_or_none()
    
    if not config:
        abort(404)
    
    try:
        if os.path.isfile(_handlers_file_path(config_uid)) or config.nodes_server_handlers:
            isolated_globals = _load_server_handlers_ns(config_uid, config)
            
            # We check that the class exists and is a subclass of Node from this space
            if (class_name in isolated_globals and 
                hasattr(isolated_globals[class_name], '__bases__') and
                any(base.__name__ == 'Node' for base in isolated_globals[class_name].__bases__)):
                
                node_class = isolated_globals[class_name]
                request_user = getattr(g, 'api_user', None)
                if not user_can_access_class(request_user, config_uid, class_name):
                    return _forbidden_response()
                
                # We get the search condition from the request body
                search_condition = request.get_json() or {}
                
                def condition_func(node):
                    node_data = node.to_dict().get('_data', {})
                    for key, value in search_condition.items():
                        if key not in node_data or str(node_data[key]) != str(value):
                            return False
                    return True
                
                # We perform a search
                results = node_class.find(condition_func, config_uid)
                out = {node_id: node.to_dict() for node_id, node in results.items()}
                out = filter_nodes_for_authorized_user(request_user, config_uid, class_name, out)
                return jsonify(out)
        
        abort(404)
        
    except Exception as e:
        return jsonify({"error": str(e)}), 500


def _api_coerce_number(x):
    if isinstance(x, (int, float)):
        return x
    if isinstance(x, str):
        try:
            if "." in x:
                return float(x)
            return int(x)
        except Exception:
            return None
    return None

def _api_like(pattern: str, value: str) -> bool:
    pat = re.escape(pattern).replace(r"\%", ".*")
    return re.fullmatch(pat, value or "", flags=re.IGNORECASE) is not None

def _api_eval_leaf(node_data: dict, leaf: dict) -> bool:
    key = leaf.get("key")
    exp = leaf.get("exp")
    wanted = leaf.get("value")

    actual = (node_data or {}).get(key)

    if exp == "~":
        return _api_like(str(wanted or ""), str(actual or ""))

    a_num = _api_coerce_number(actual)
    w_num = _api_coerce_number(wanted)
    if a_num is not None and w_num is not None and exp in ("<", ">", "=", "!="):
        if exp == "<":
            return a_num < w_num
        if exp == ">":
            return a_num > w_num
        if exp == "=":
            return a_num == w_num
        if exp == "!=":
            return a_num != w_num

    a = str(actual) if actual is not None else ""
    w = str(wanted) if wanted is not None else ""

    if exp == "=":
        return a == w
    if exp == "!=":
        return a != w
    if exp == "<":
        return a < w
    if exp == ">":
        return a > w

    return False

def _api_eval_condition(node_data: dict, cond) -> bool:
    if cond is None:
        return True

    if isinstance(cond, dict):
        if "&&" in cond:
            return all(_api_eval_condition(node_data, c) for c in (cond.get("&&") or []))
        if "||" in cond:
            return any(_api_eval_condition(node_data, c) for c in (cond.get("||") or []))
        if "!" in cond:
            inner = cond.get("!")
            if isinstance(inner, list):
                return not all(_api_eval_condition(node_data, c) for c in inner)
            return not _api_eval_condition(node_data, inner)
        if "key" in cond and "exp" in cond:
            return _api_eval_leaf(node_data, cond)

    return False

@app.route('/api/config/<config_uid>/node/<class_name>/query', methods=['POST'])
@api_auth_required
def nodes_api_query(config_uid, class_name):
    import nodes as _nodes_mod

    config = db.session.execute(
        select(Configuration).where(Configuration.uid == config_uid)
    ).scalar_one_or_none()
    if not config:
        abort(404)

    runtime_parsed = _build_runtime_parsed_config(config)
    ctx_tokens = _nodes_mod.set_runtime_context(config_uid, runtime_parsed, system_user=_runtime_system_user_payload_for_request())

    @after_this_request
    def _reset_ctx(resp):
        _nodes_mod.reset_runtime_context(ctx_tokens)
        return resp

    if not (os.path.isfile(_handlers_file_path(config_uid)) or config.nodes_server_handlers):
        abort(404)

    isolated_globals = _load_server_handlers_ns(config_uid, config)

    if (
        class_name not in isolated_globals or
        not hasattr(isolated_globals[class_name], '__bases__') or
        not any(base.__name__ == 'Node'
                for base in isolated_globals[class_name].__bases__)
    ):
        abort(404)

    node_class = isolated_globals[class_name]
    request_user = getattr(g, 'api_user', None)
    if not user_can_access_class(request_user, config_uid, class_name):
        return _forbidden_response()

    try:
        payload = request.get_json(silent=True)

        # ["uid1","uid2",...]
        if isinstance(payload, list):
            try:
                query_max = max(1, int(os.environ.get("NODA_API_QUERY_IDS_MAX") or 2000))
            except Exception:
                query_max = 2000
            wanted = list(dict.fromkeys(str(x) for x in payload if x is not None))
            if len(wanted) > query_max:
                return jsonify({
                    "ok": False,
                    "error": "Too many ids in one query",
                    "limit": query_max,
                }), 413
            out = {}
            for requested_id in wanted:
                node_id = extract_internal_id(requested_id)
                node = node_class.get(node_id, config_uid)
                if node is None:
                    continue
                d = node.to_dict()
                out[str(node_id)] = d
            out = filter_nodes_for_authorized_user(request_user, config_uid, class_name, out)
            return jsonify(out)

        # condition object
        if isinstance(payload, dict):
            total = node_class.count(config_uid) if hasattr(node_class, "count") else 0
            try:
                condition_max = max(
                    1, number_setting("NODA_API_CONDITION_SCAN_MAX_ROWS")
                )
            except Exception:
                condition_max = 10000
            if total > condition_max:
                return jsonify({
                    "ok": False,
                    "error": "Unindexed condition query is disabled for large classes",
                    "total": total,
                    "limit": condition_max,
                    "hint": "Use a configured index or the paged endpoint",
                }), 413
            nodes = node_class.get_all(config_uid)
            out = {}
            for node_id, node in nodes.items():
                d = node.to_dict()
                data = d.get("_data", {}) or {}
                if _api_eval_condition(data, payload):
                    out[node_id] = d
            out = filter_nodes_for_authorized_user(request_user, config_uid, class_name, out)
            return jsonify(out)

        return jsonify({"error": "Body must be array of ids or condition object"}), 400

    except _nodes_mod.AcceptRejected as e:
        return _accept_rejected_response(e)
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/catalog', methods=['GET'])
@api_auth_required
def api_catalog():
    user = getattr(g, "api_user", None)
    if not user:
        return jsonify({"error": "Unauthorized"}), 401

    owner_id = _system_owner_id_for_user(user)
    _ensure_system_config_for_owner(owner_id, sync_users=True)

    try:
        is_owner = int(getattr(user, 'id', 0) or 0) == int(owner_id or 0)
    except Exception:
        is_owner = getattr(user, 'id', None) == owner_id

    if is_owner:
        scope_user_ids = select(User.id).where(
            sa.or_(User.id == int(owner_id), User.parent_user_id == int(owner_id))
        )
        owned = db.session.execute(
            select(Configuration).where(
                Configuration.user_id.in_(scope_user_ids),
                sa.or_(Configuration.is_system == False, Configuration.is_system.is_(None)),
            )
        ).scalars().all()
    else:
        owned = db.session.execute(
            select(Configuration).where(
                Configuration.user_id == user.id,
                sa.or_(Configuration.is_system == False, Configuration.is_system.is_(None)),
            )
        ).scalars().all()

    shared = db.session.execute(
        select(Configuration)
        .join(UserConfigAccess, UserConfigAccess.config_id == Configuration.id)
        .where(
            UserConfigAccess.user_id == user.id,
            sa.or_(Configuration.is_system == False, Configuration.is_system.is_(None)),
        )
    ).scalars().all()

    configs = {c.id: c for c in owned + shared if user_can_access_config(user, c.uid)}

    result = []
    for cfg in configs.values():
        cfg_uid = cfg.uid

        base_url = _api_external_url('get_config', uid=cfg_uid).replace('/api/config/', '/api/config/')


        classes = []
        for c in (cfg.classes or []):
            name = c.name
            if not user_can_access_class(user, cfg_uid, name):
                continue
            classes.append({
                "name": name,
                "display_name": c.display_name or name,
                "urls": {
                    "get": f"{base_url}/node/{name}",
                    "post": f"{base_url}/node/{name}",
                    "query": f"{base_url}/node/{name}/query",
                }
            })

        datasets = []
        for d in (cfg.datasets or []):
            datasets.append({
                "name": d.name,
                "url": f"{base_url}/dataset/{d.name}/items"
            })

        result.append({
            "name": cfg.name,
            "uid": cfg_uid,
            "classes": classes,
            "datasets": datasets
        })

    return jsonify(result)









import ast


def remove_example_method_from_class(module_code, class_name):
   
    lines = module_code.split('\n')
    class_start = -1
    class_indent = 0
    
    # Looking for the beginning of the class
    for i, line in enumerate(lines):
        if line.strip().startswith(f'class {class_name}('):
            class_start = i
            class_indent = len(line) - len(line.lstrip())
            break
    
    if class_start == -1:
        return module_code
    
    # Search for example_method
    example_start = -1
    example_end = -1
    in_example = False
    
    for i in range(class_start + 1, len(lines)):
        line = lines[i]
        current_indent = len(line) - len(line.lstrip())
        
        if current_indent <= class_indent and line.strip():
            # End of class
            break
        
        if line.strip().startswith('def example_method('):
            example_start = i
            in_example = True
            continue
        
        if in_example and current_indent == class_indent + 4:
            # Still inside the method
            continue
        
        if in_example and current_indent <= class_indent:
            # End of method
            example_end = i
            break
    
    if example_start != -1:
        if example_end == -1:
            example_end = len(lines)
        
        # Remove example_method
        new_lines = lines[:example_start] + lines[example_end:]
        return '\n'.join(new_lines)
    
    return module_code
    


def _userfiles_root_dir() -> Path:
    
    return Path(os.path.dirname(os.path.abspath(__file__))) / "UserFiles"


def _userfiles_safe_name(raw_name: str) -> str:
    """A single safe Unicode basename; keep Cyrillic display names intact.

    Unlike werkzeug.secure_filename, this doesn't transliterate or remove
    non-ASCII letters. No directories or control characters are permitted.
    """
    import unicodedata
    name = unicodedata.normalize("NFC", str(raw_name or "")).strip()
    if (not name or name in (".", "..") or "/" in name or "\\" in name
            or any(ord(ch) < 32 or ord(ch) == 127 for ch in name)):
        return ""
    if len(name.encode("utf-8")) > 240:
        return ""
    return name


def _userfiles_dir_for_config(config_uid: str) -> Path:
    # Р·Р°С‰РёС‚Р° РѕС‚ path traversal
    if "/" in config_uid or "\\" in config_uid:
        abort(400, "invalid config uid")

    return _userfiles_root_dir() / config_uid


@app.post("/api/userfiles/<config_uid>/images")
def upload_images(config_uid):
    target_dir = _userfiles_dir_for_config(config_uid)
    target_dir.mkdir(parents=True, exist_ok=True)

    # РјРѕР¶РЅРѕ РїСЂРёСЃС‹Р»Р°С‚СЊ Р»РёР±Рѕ files[], Р»РёР±Рѕ file
    files = request.files.getlist("files")
    if not files and "file" in request.files:
        files = [request.files["file"]]

    if not files:
        return jsonify({"ok": False, "error": "No files provided"}), 400

    overwrite = request.form.get("overwrite", "0") == "1"

    saved = []
    errors = []

    for f in files:
        name = _userfiles_safe_name(f.filename or "")
        if not name:
            errors.append("empty filename")
            continue

        dst = target_dir / name

        if dst.exists() and not overwrite:
            stem = dst.stem
            suffix = dst.suffix
            i = 1
            while True:
                candidate = target_dir / f"{stem}_{i}{suffix}"
                if not candidate.exists():
                    dst = candidate
                    break
                i += 1

        try:
            f.save(dst)
            saved.append(dst.name)
        except Exception as e:
            errors.append(f"{name}: {str(e)}")

    return jsonify({
        "ok": len(saved) > 0,
        "files": saved,
        "errors": errors
    }), (200 if saved else 400)


@app.post("/api/userfiles/<config_uid>/files")
@api_auth_required
def upload_userfile_binary(config_uid):
    """Authenticated binary upload for Android Files (no multipart dependency).

    Never expose an unauthenticated arbitrary-file upload. Reuses UserFiles
    storage and ownership checks from the normal API auth decorator.
    """
    from urllib.parse import quote
    target_dir = _userfiles_dir_for_config(config_uid)
    target_dir.mkdir(parents=True, exist_ok=True)
    # Bound request size even if the reverse proxy has no limit.
    max_size = 50 * 1024 * 1024
    if request.content_length is not None and request.content_length > max_size:
        return jsonify({"ok": False, "error": "File is too large (50 MB max)"}), 413
    original = request.headers.get("X-Filename") or "upload.bin"
    name = _userfiles_safe_name(original)
    if not name:
        name = "upload.bin"
    stem, suffix = os.path.splitext(name)
    out_name = f"{stem}_{uuid.uuid4().hex[:16]}{suffix.lower()}"
    dest = target_dir / out_name
    partial = target_dir / f".{out_name}.upload"
    total = 0
    try:
        with open(partial, "wb") as out:
            while True:
                chunk = request.stream.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > max_size:
                    raise ValueError("File is too large (50 MB max)")
                out.write(chunk)
        os.replace(partial, dest)
    except Exception as ex:
        try:
            partial.unlink(missing_ok=True)
        except Exception:
            pass
        return jsonify({"ok": False, "error": str(ex)}), 413 if isinstance(ex, ValueError) else 500
    # Keep local/self-hosted instances local; never force files to nmaker.pw.
    from urllib.parse import urlparse
    base = request.host_url.rstrip("/")
    configured = str(PUBLIC_API_BASE_URL or "").strip().rstrip("/")
    if configured and urlparse(configured).hostname == urlparse(base).hostname:
        base = configured
    public_url = (f"{base}/api/userfiles/{quote(config_uid, safe='')}/raw/"
                  f"{quote(out_name, safe='')}")
    return jsonify({"ok": True, "filename": out_name, "url": public_url,
                    "size": total, "storage": "server"})


@app.get("/api/userfiles/<config_uid>/raw/<path:filename>")
def get_userfile(config_uid, filename):
    target_dir = _userfiles_dir_for_config(config_uid)

    safe_name = _userfiles_safe_name(filename)
    if not safe_name:
        abort(404)

    file_path = target_dir / safe_name
    if not file_path.exists():
        abort(404)

    return send_from_directory(target_dir, safe_name, as_attachment=False)


#Datasets API
@app.route('/api/config/<uid>/dataset/<dataset_name>/items', methods=['GET'])
@api_auth_required
def get_dataset_items(uid, dataset_name):
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == uid)
    ).scalar_one_or_none()
    
    if not config:
        abort(404)
    
    dataset = next((d for d in config.datasets if d.name == dataset_name), None)
    if not dataset:
        abort(404)
    
    items = []
    for item in dataset.items:
        item_data = item.data.copy()  
        item_data['_id'] = item.item_id 
        items.append(item_data)
    return jsonify(items)


@app.route('/api/config/<uid>/dataset/<dataset_name>/items', methods=['DELETE'])
@api_auth_required
def delete_all_dataset_items(uid, dataset_name):
    """Delete all records from the dataset"""
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == uid)
    ).scalar_one_or_none()
    
    if not config:
        abort(404)
    
    dataset = next((d for d in config.datasets if d.name == dataset_name), None)
    if not dataset:
        abort(404)
    
    try:
        
        deleted_count = DatasetItem.query.filter_by(dataset_id=dataset.id).delete()
        db.session.commit()
        
        return jsonify({
            "status": "success", 
            "message": f"Deleted {deleted_count} items",
            "deleted_count": deleted_count
        })
        
    except Exception as e:
        db.session.rollback()
        return jsonify({"error": str(e)}), 500

@app.route('/api/config/<uid>/dataset/<dataset_name>/items/<item_id>', methods=['DELETE'])
@api_auth_required
def delete_dataset_item(uid, dataset_name, item_id):
    """Delete a specific record from a dataset by ID"""
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == uid)
    ).scalar_one_or_none()
    
    if not config:
        abort(404)
    
    dataset = next((d for d in config.datasets if d.name == dataset_name), None)
    if not dataset:
        abort(404)
    
    
    item = DatasetItem.query.filter_by(dataset_id=dataset.id, item_id=item_id).first()
    if not item:
        return jsonify({"error": "Item not found"}), 404
    
    try:
        db.session.delete(item)
        db.session.commit()
        
        return jsonify({
            "status": "success", 
            "message": f"Item {item_id} deleted"
        })
        
    except Exception as e:
        db.session.rollback()
        return jsonify({"error": str(e)}), 500

@app.route('/api/config/<uid>/dataset/<dataset_name>/items', methods=['POST'])
@api_auth_required
def add_dataset_items(uid, dataset_name):
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == uid)
    ).scalar_one_or_none()
    
    if not config:
        abort(404)
    
    dataset = next((d for d in config.datasets if d.name == dataset_name), None)
    if not dataset:
        abort(404)
    
    items = request.get_json()
    
    if not isinstance(items, list):
        abort(400, description="Request body must be a JSON array")
    
    for item in items:
        if not isinstance(item, dict):
            continue
            
        item_id = item.get('_id')
        if '_id' not in item:
            item['_id'] = str(uuid.uuid4())
            
        item_id = item['_id']
            
        # Check if item already exists
        existing_item = DatasetItem.query.filter_by(dataset_id=dataset.id, item_id=item_id).first()
        
        if existing_item:
            # Update existing item
            existing_item.data = item
            existing_item.updated_at = datetime.now(timezone.utc)
        else:
            # Create new item
            new_item = DatasetItem(
                dataset_id=dataset.id,
                item_id=item_id,
                data=item
            )
            db.session.add(new_item)
    
    db.session.commit()
    return jsonify({"status": "success", "count": len(items)})

#Datasets - UI
# Add these routes for dataset management in the UI

from sqlalchemy.orm import joinedload

def migrate_events_json_to_tables(dry_run=False, commit=True):

    stats = {'classes_scanned':0, 'events_migrated':0, 'actions_migrated':0, 'skipped_existing':0}
    with app.app_context():
        classes = db.session.query(ConfigClass).options(joinedload(ConfigClass.event_objs)).all()
        for cls in classes:
            stats['classes_scanned'] += 1
            events_json = cls.events or []  
            
            if not isinstance(events_json, list) or len(events_json) == 0:
                continue

           
            if cls.event_objs and len(cls.event_objs) > 0:
                stats['skipped_existing'] += 1
                continue

            for ev in events_json:
                
                
                try:
                    if isinstance(ev, str):
                        ev_obj = {'event': ev, 'listener': '', 'source': 'internal', 'server': '', 'method': ''}
                    elif isinstance(ev, dict):
                        ev_obj = ev.copy()
                    else:
                        continue

                    event_name = ev_obj.get('event') or ev_obj.get('event_name') or ''
                    listener = ev_obj.get('listener', '') or ev_obj.get('listener_name','') or ''

                    
                    ce = ClassEvent(event=event_name, listener=listener, class_id=cls.id)
                    if not dry_run:
                        db.session.add(ce)
                        db.session.flush()  

                    
                    
                    actions_list = []
                    if isinstance(ev_obj.get('actions'), list) and len(ev_obj.get('actions'))>0:
                        actions_list = ev_obj.get('actions')
                    else:
                        
                        actions_list = [{
                            'action': 'run',
                            'source': ev_obj.get('source','internal') or 'internal',
                            'server': ev_obj.get('server','') or '',
                            'method': ev_obj.get('method','') or ev_obj.get('method_name','') or '',
                            'postExecuteMethod': ''
                        }]

                    
                    order = 0
                    for a in actions_list:
                        order += 1
                        act = EventAction(
                            action = a.get('action','run'),
                            source = a.get('source','internal') or 'internal',
                            server = a.get('server','') or '',
                            method = a.get('method','') or a.get('method_name','') or '',
                            post_execute_method = a.get('postExecuteMethod','') or a.get('postExecute','') or '',
                            order = order,
                            event_id = ce.id if not dry_run else None
                        )
                        if not dry_run:
                            db.session.add(act)
                        stats['actions_migrated'] += 1

                    stats['events_migrated'] += 1

                except Exception as e:
                    print("Error migrating event for class", cls.id, e)
                    db.session.rollback()
                    continue

        if not dry_run and commit:
            db.session.commit()
    return stats

def get_ws_scheme():
    # If Flask runs behind HTTPS (for example, via nginx with SSL)
    if request.is_secure or request.headers.get('X-Forwarded-Proto', '').lower() == 'https':
        return 'wss'
    return 'ws'

#NL_graph API
@app.route("/api/config/<uid>/handlers-server/save", methods=["POST"])
@api_auth_required
def api_handlers_server_save(uid):
    data = request.get_json(silent=True) or {}
    code = data.get("code") or ""

    user = getattr(request, "api_user", None)
    if not user:
        return jsonify({"error": "Unauthorized"}), 401

    config = db.session.scalars(
        select(Configuration).where(Configuration.uid == uid, Configuration.user_id == user.id)
    ).first()
    if not config:
        return jsonify({"error": "not_found"}), 404

    if not code.strip():
        return jsonify({"error": "empty_code"}), 400

    is_valid, error = validate_python_syntax(code)
    if not is_valid:
        return jsonify({"error": "python_syntax_error", "details": error}), 400

    encoded = base64.b64encode(code.encode("utf-8")).decode("utf-8")
    config.nodes_server_handlers = encoded
    config.update_last_modified()
    db.session.commit()

    handlers_dir = os.path.join("Handlers", config.uid)
    os.makedirs(handlers_dir, exist_ok=True)
    with open(os.path.join(handlers_dir, "handlers.py"), "w", encoding="utf-8", newline="\n") as f:
        f.write(code)

    sync_classes_from_server_handlers(config)
    sync_methods_from_code(config)

    return jsonify({"ok": True})

@app.route("/api/config/create", methods=["POST"])
@api_auth_required
def api_config_create():
    data = request.get_json(silent=True) or {}
    name = (data.get("name") or "New configuration").strip() or "New configuration"

    # user Р±РµСЂС‘Рј РёР· api_auth_required (РєР°Рє current_user Р°РЅР°Р»РѕРі)
    user = getattr(request, "api_user", None)  # <- РєР°Рє Сѓ С‚РµР±СЏ СЂРµР°Р»РёР·РѕРІР°РЅРѕ РІ api_auth_required
    if not user:
        return jsonify({"error": "Unauthorized"}), 401

    new_config = Configuration(
        name=name,
        user_id=user.id,
        content_uid=str(uuid.uuid4()),
        vendor=getattr(user, "config_display_name", None) or user.email,
        version="00.00.01",
        ngenie_prompt=str(data.get("ngenie_prompt") or data.get("nGeniePrompt") or ""),
        ngenie_code_locked=bool(data.get("ngenie_code_locked") or data.get("nGenieCodeLocked") or False),
    )
    new_config.uid = str(uuid.uuid4())

    # android handlers РјРѕР¶РЅРѕ РєР°Рє СЂР°РЅСЊС€Рµ (РµСЃР»Рё РЅСѓР¶РЅРѕ), РЅРѕ nl_graph РїСЂРѕСЃРёС‚ С‚РѕР»СЊРєРѕ server handlers
    default_server_handlers = get_default_server_handlers()
    new_config.nodes_server_handlers = base64.b64encode(default_server_handlers.encode("utf-8")).decode("utf-8")

    db.session.add(new_config)
    db.session.commit()

    handlers_dir = os.path.join("Handlers", new_config.uid)
    os.makedirs(handlers_dir, exist_ok=True)
    with open(os.path.join(handlers_dir, "handlers.py"), "w", encoding="utf-8", newline="\n") as f:
        f.write(default_server_handlers)

    return jsonify({"ok": True, "uid": new_config.uid, "name": new_config.name})
#



@app.route('/ngenie/class-settings/<int:class_id>', methods=['POST'])
@login_required
def ngenie_class_settings_save(class_id):
    """Small session-authenticated save endpoint for fields that older editor routes may ignore."""
    cls = db.session.execute(
        select(ConfigClass).where(ConfigClass.id == class_id)
    ).scalar_one_or_none()
    if not cls or not getattr(cls, 'config', None):
        return jsonify({'ok': False, 'error': 'class not found'}), 404

    if not user_can_access_config(current_user, str(cls.config.uid or '')):
        return jsonify({'ok': False, 'error': 'forbidden'}), 403

    data = request.get_json(silent=True) if request.is_json else None
    if not isinstance(data, dict):
        data = request.form or {}

    role = str(data.get('ngenie_role') or data.get('ngenieRole') or '').strip()
    allowed_roles = {'', 'catalog', 'reference', 'document', 'document_line', 'register', 'report', 'projection', 'service', 'system'}
    if role not in allowed_roles:
        return jsonify({'ok': False, 'error': 'bad ngenie_role'}), 400

    cls.ngenie_role = role
    cls.ngenie_prompt = str(data.get('ngenie_prompt') or data.get('ngeniePrompt') or '')
    if hasattr(cls, 'ngenie_description'):
        cls.ngenie_description = str(data.get('ngenie_description') or data.get('ngenieDescription') or getattr(cls, 'ngenie_description', '') or '')
    try:
        cls.config.last_modified = datetime.now()
    except Exception:
        pass
    db.session.commit()
    return jsonify({
        'ok': True,
        'class_id': cls.id,
        'class_name': cls.name,
        'ngenie_role': cls.ngenie_role or '',
        'ngenie_prompt': cls.ngenie_prompt or '',
        'ngenie_description': getattr(cls, 'ngenie_description', '') or '',
    })



# -----------------------------------------------------------------------------
# Simple fixed-domain contract preparation route.
#
# This route lives in app.py and is registered before editor_routes.  Therefore
# the WMS button works even when an older editor_routes.py still contains the
# former owner-only lookup or does not contain the route at all.
# -----------------------------------------------------------------------------




# Share the existing runtime objects and preserve the original endpoint names.
import messaging as _messaging_module
import rooms as _rooms_module
globals().update(_messaging_module.exports())
globals().update(_rooms_module.exports())
_messaging_module.bind(globals())
_rooms_module.bind(globals())
globals().update(_messaging_module.register(app, api_auth_required, login_required))
globals().update(_rooms_module.register(app, api_auth_required, login_required))


# Editor/configuration routes are kept in a separate module; API/runtime routes stay here.
if __name__ == '__main__':
    os.environ.setdefault('NODA_PUBLIC_SITE_V2', '1')

try:
    from editor_routes import register_editor_routes
    register_editor_routes(app, globals())
except Exception as _e:
    print('Editor routes not loaded:', _e)

# Optional Resource Specifications module. Remove this folder to disable the
# feature, including its editor and APIs, without schema migrations.
try:
    import resource_specs
    resource_specs.init_app(app)
except ImportError as _e:
    print('Resource specifications module not loaded:', _e)

# The generic resource_planning engine has no Flask blueprint. Its Python and
# optional Rust compute kernels share one JSON contract; domain workstations,
# production tasks and MES events remain NodaLogic configuration nodes.

try:
    import production_planning
    production_planning.init_app(app)
except ImportError as _e:
    print('Production planning module not loaded:', _e)

# Optional Trackers module: removing trackers/ disables its API and menu.
if (Path(__file__).resolve().parent / "trackers").is_dir():
    import trackers
    trackers.init_app(app, globals())

# Optional Solutions module. Folder-based feature flag: remove the `solutions`
# package and no model/migration/routes/templates are loaded.
if not SELF_HOSTED:
    try:
        import solutions
        if solutions.available():
            solutions.init_app(app, globals())
    except Exception as _e:
        print('Solutions module not loaded:', _e)


_SEMANTIC_MODEL_WARMUP_STARTED = False


def _semantic_model_preload_enabled() -> bool:
    # Loading every model from every historical class at import time can hold
    # the model-loader lock while Hugging Face is unavailable.  The visible
    # symptom is an endless ``Loading: ...`` in the section although the
    # current index/model is valid.  Rebuild already prepares the selected
    # model, so startup warm-up is opt-in for deployments that explicitly want
    # it and have reliable model storage/network access.
    return str(os.environ.get("NODE_SEMANTIC_MODEL_PRELOAD", "0")).strip().lower() not in {"0", "false", "no", "off"}


def _collect_semantic_models_for_warmup() -> list:
    """Return unique SentenceTransformer model names referenced by configured semantic indexes."""
    models_seen = []
    try:
        class_rows = ConfigClass.query.all()
    except Exception as exc:
        print("Semantic model warmup: cannot read ConfigClass rows:", exc)
        return models_seen

    for class_obj in class_rows or []:
        indexes = getattr(class_obj, "indexes_json", None) or []
        if isinstance(indexes, str):
            try:
                indexes = json.loads(indexes)
            except Exception:
                indexes = []
        if not isinstance(indexes, list):
            continue
        for idx in indexes:
            if not isinstance(idx, dict):
                continue
            kind = str(idx.get("kind") or idx.get("type") or "").strip().lower()
            if not _nodes_mod.Node._is_semantic_index_kind(kind):
                continue
            model_name = _nodes_mod.Node._semantic_index_model(idx)
            if model_name and model_name not in models_seen:
                models_seen.append(model_name)
    return models_seen


def _semantic_model_warmup_worker():
    try:
        with app.app_context():
            model_names = _collect_semantic_models_for_warmup()
        if not model_names:
            return
        print("Semantic model warmup: loading", ", ".join(model_names))
        for model_name in model_names:
            try:
                _nodes_mod.Node._semantic_embedding_model(model_name)
                print("Semantic model warmup: ready", model_name)
            except Exception as exc:
                print("Semantic model warmup failed for", model_name, ":", exc)
    except Exception as exc:
        print("Semantic model warmup failed:", exc)


def start_semantic_model_warmup() -> None:
    """Warm semantic index models after server start so first nGenie/search request does not pay the load cost."""
    global _SEMANTIC_MODEL_WARMUP_STARTED
    if _SEMANTIC_MODEL_WARMUP_STARTED or not _semantic_model_preload_enabled():
        return
    _SEMANTIC_MODEL_WARMUP_STARTED = True
    thread = threading.Thread(target=_semantic_model_warmup_worker, name="semantic-model-warmup", daemon=True)
    thread.start()


try:
    start_semantic_model_warmup()
except Exception as _e:
    print('Semantic model warmup not started:', _e)


# NodaLogic runtime MCP (one endpoint per deployed configuration credential)
try:
    import sys as _sys
    from mcp_server import register_mcp as _register_mcp
    _register_mcp(app, _sys.modules[__name__])
except Exception as _mcp_e:
    print("MCP runtime not loaded:", _mcp_e)


# Optional NodaLogic MCP Pro (admin-only; folder-presence switch)
# Remove the mcp_pro/ directory to disable the endpoint on next restart.
if not SELF_HOSTED:
    try:
        import sys as _mcp_pro_sys
        from mcp_pro import register_mcp_pro as _register_mcp_pro
        _register_mcp_pro(app, _mcp_pro_sys.modules[__name__])
    except ImportError as _mcp_pro_import_error:
        print("MCP Pro not installed:", _mcp_pro_import_error)
    except Exception as _mcp_pro_load_error:
        print("MCP Pro initialization FAILED:", _mcp_pro_load_error)

from self_hosted.bootstrap import register_bootstrap_command
register_bootstrap_command(app, ADMIN_LOGIN)

if __name__ == '__main__':
    with app.app_context():
        db.create_all()
        
        print(migrate_events_json_to_tables(dry_run=False))
        try:
            db.create_all(bind_key='client')
        except Exception as e:
            print('Could not init client bind:', e)


        inspector = db.inspect(db.engine)
        columns = inspector.get_columns('config_class')

        # --- lightweight sqlite migration for new ConfigClass fields (Migration tab) ---
        try:
            col_names = [c.get('name') for c in (columns or [])]
            with db.engine.begin() as conn:
                if 'migration_register_command' not in col_names:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN migration_register_command BOOLEAN DEFAULT 0'))
                if 'migration_register_on_save' not in col_names:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN migration_register_on_save BOOLEAN DEFAULT 0'))
                if 'migration_send_via_queue' not in col_names:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN migration_send_via_queue BOOLEAN DEFAULT 0'))
                if 'migration_show_contract_nodes_in_section' not in col_names:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN migration_show_contract_nodes_in_section BOOLEAN DEFAULT 0'))
                if 'migration_default_room_uid' not in col_names:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN migration_default_room_uid VARCHAR(36) DEFAULT ""'))
                if 'migration_default_room_alias' not in col_names:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN migration_default_room_alias VARCHAR(100) DEFAULT ""'))
                if 'link_share_mode' not in col_names:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN link_share_mode VARCHAR(30) DEFAULT ""'))
                if 'include_in_contract' not in col_names:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN include_in_contract BOOLEAN DEFAULT 0'))
                if 'indexes_json' not in col_names:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN indexes_json JSON'))
                if 'ngenie_description' not in col_names:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN ngenie_description TEXT DEFAULT ""'))
        except Exception as e:
            print('Could not migrate config_class Migration fields:', e)

         
        if 'config_event' not in inspector.get_table_names():
            db.create_all()
            print("Created config_event table")
        
        if 'config_event_action' not in inspector.get_table_names():
            db.create_all()
            print("Created config_event_action table")
        
        
        if 'config_event' in inspector.get_table_names():
            config_event_columns = [col['name'] for col in inspector.get_columns('config_event')]
            
           
            if 'config_id' not in config_event_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_event ADD COLUMN config_id INTEGER'))
                    conn.execute(text('CREATE INDEX ix_config_event_config_id ON config_event (config_id)'))
                print("Added config_id to config_event table")
        
        if 'config_event_action' in inspector.get_table_names():
            config_event_action_columns = [col['name'] for col in inspector.get_columns('config_event_action')]
            
            if 'event_id' not in config_event_action_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_event_action ADD COLUMN event_id INTEGER'))
                    conn.execute(text('CREATE INDEX ix_config_event_action_event_id ON config_event_action (event_id)'))
                print("Added event_id to config_event_action table")

        if 'class_method' in inspector.get_table_names():
            class_method_columns = [col['name'] for col in inspector.get_columns('class_method')]
            
            if 'source' not in class_method_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE class_method ADD COLUMN source VARCHAR(100) DEFAULT "internal"'))
                print("Added source column to class_method table")   

            if 'server' not in class_method_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE class_method ADD COLUMN server VARCHAR(255) DEFAULT "internal"'))
                print("Added source column to class_method table")         


        if 'room_objects' in inspector.get_table_names():
            room_objects_columns = [col['name'] for col in inspector.get_columns('room_objects')]
        
        if 'acknowledged_by' not in room_objects_columns:
            with db.engine.begin() as conn:
                conn.execute(text('ALTER TABLE room_objects ADD COLUMN acknowledged_by JSON DEFAULT "[]"'))
            print("Added acknowledged_by column to room_objects table")

        if 'config_class' in inspector.get_table_names():
            columns = [col['name'] for col in inspector.get_columns('config_class')]
            
            if 'has_storage' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN has_storage BOOLEAN DEFAULT FALSE'))
            
            if 'class_type' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN class_type VARCHAR(50)'))
            if 'hidden' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN hidden BOOLEAN DEFAULT FALSE'))        
            
            if 'section' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN section VARCHAR(100)'))
            if 'section_code' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN section_code VARCHAR(100)'))     

            if 'display_name' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN display_name VARCHAR(100)'))
            
            if 'cover_image' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN cover_image TEXT'))  
                    
                             
        
        
        if 'config_section' not in inspector.get_table_names():
            section_columns = [col['name'] for col in inspector.get_columns('config_section')]
        
        if 'config_section' in inspector.get_table_names():
            section_columns = [col['name'] for col in inspector.get_columns('config_section')]
            if 'commands' not in section_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_section ADD COLUMN commands TEXT'))
                
            db.create_all()

        
        if 'user' in inspector.get_table_names():
            user_columns = [col['name'] for col in inspector.get_columns('user')]
            if 'config_display_name' not in user_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE user ADD COLUMN config_display_name VARCHAR(100) DEFAULT ""'))

            # Backward compatible defaults: existing users keep access to everything
            if 'can_designer' not in user_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE user ADD COLUMN can_designer BOOLEAN DEFAULT TRUE'))
            if 'can_client' not in user_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE user ADD COLUMN can_client BOOLEAN DEFAULT TRUE'))
            if 'can_api' not in user_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE user ADD COLUMN can_api BOOLEAN DEFAULT TRUE'))
            if 'can_manage_users' not in user_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE user ADD COLUMN can_manage_users BOOLEAN DEFAULT FALSE'))
            if 'can_manage_rooms' not in user_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE user ADD COLUMN can_manage_rooms BOOLEAN DEFAULT FALSE'))
            if 'can_manage_servers' not in user_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE user ADD COLUMN can_manage_servers BOOLEAN DEFAULT FALSE'))
            if 'parent_user_id' not in user_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE user ADD COLUMN parent_user_id INTEGER'))
            if 'android_password_sha256' not in user_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE user ADD COLUMN android_password_sha256 VARCHAR(64) DEFAULT ""'))

            db.create_all()

        if 'dataset' in inspector.get_table_names():
            dataset_columns = [col['name'] for col in inspector.get_columns('dataset')]
            if 'view_template' not in dataset_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE dataset ADD COLUMN view_template TEXT'))
            if 'autoload' not in dataset_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE dataset ADD COLUMN autoload BOOLEAN DEFAULT FALSE'))
            db.create_all()  

       
        if 'config_section' in inspector.get_table_names():
            section_columns = [col['name'] for col in inspector.get_columns('config_section')]
            if 'hide_mobile_client' not in section_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_section ADD COLUMN hide_mobile_client BOOLEAN DEFAULT FALSE'))
            if 'hide_web_client' not in section_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_section ADD COLUMN hide_web_client BOOLEAN DEFAULT FALSE'))
            if 'allow_client_extensions' not in section_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_section ADD COLUMN allow_client_extensions BOOLEAN DEFAULT TRUE'))

        if 'configuration' in inspector.get_table_names():
            config_columns = [col['name'] for col in inspector.get_columns('configuration')]

            if 'content_uid' not in config_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE configuration ADD COLUMN content_uid VARCHAR(100)'))
            if 'vendor' not in config_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE configuration ADD COLUMN vendor TEXT'))   

            insp = sa.inspect(db.engine)
            if Configuration.__tablename__ in insp.get_table_names():
                columns = [c["name"] for c in insp.get_columns(Configuration.__tablename__)]
                if "common_layouts" not in columns:
                    print("Migration: add Configuration.common_layouts")
                    with db.engine.begin() as con:
                        con.execute(
                            sa.text(
                                f'ALTER TABLE {Configuration.__tablename__} '
                                'ADD COLUMN common_layouts JSON'
                            )
                        )            

            if 'user_id' not in config_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE configuration ADD COLUMN user_id INTEGER'))
                    
                    first_user = db.session.execute(select(User)).scalar()
                    if first_user:
                        conn.execute(text('UPDATE configuration SET user_id = :user_id WHERE user_id IS NULL'), 
                                   {'user_id': first_user.id})
                    
                    conn.execute(text('CREATE INDEX ix_configuration_user_id ON configuration (user_id)'))

            if 'server_name' not in config_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE configuration ADD COLUMN server_name VARCHAR(100) DEFAULT ""'))

            if 'compute_engines' not in config_columns:
                with db.engine.begin() as conn:
                    conn.execute(text("ALTER TABLE configuration ADD COLUMN compute_engines JSON DEFAULT '{}'"))
            
            if 'nodes_server_handlers' not in config_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE configuration ADD COLUMN nodes_server_handlers TEXT'))
                    conn.execute(text('ALTER TABLE configuration ADD COLUMN nodes_server_handlers_meta JSON'))        

            
            if 'version' not in config_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE configuration ADD COLUMN version VARCHAR(20) DEFAULT "00.00.01"'))
            
            if 'last_modified' not in config_columns:
                with db.engine.begin() as conn:
                    
                    conn.execute(text('ALTER TABLE configuration ADD COLUMN last_modified DATETIME'))
                   
                    conn.execute(text('UPDATE configuration SET last_modified = CURRENT_TIMESTAMP WHERE last_modified IS NULL'))

            if 'profile_templates' not in config_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE configuration ADD COLUMN profile_templates JSON'))
            if 'is_system' not in config_columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE configuration ADD COLUMN is_system BOOLEAN DEFAULT 0'))
        
        with app.app_context():
            for cfg in Configuration.query.all():
                if not cfg.content_uid:
                    cfg.content_uid = str(uuid.uuid4())
                if not cfg.vendor:
                    cfg.vendor = cfg.user.config_display_name or cfg.user.email
            db.session.commit()


        if 'config_class' in inspector.get_table_names():
            columns = [col['name'] for col in inspector.get_columns('config_class')]
            
            if 'events' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN events TEXT'))
            if 'display_image_web' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN display_image_web TEXT DEFAULT ""'))

            if 'display_image_table' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN display_image_table TEXT DEFAULT ""'))

            if 'commands' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN commands TEXT DEFAULT ""'))

            if 'use_standard_commands' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN use_standard_commands BOOLEAN DEFAULT TRUE'))

            if 'svg_commands' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN svg_commands TEXT DEFAULT ""'))

            if 'init_screen_layout' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN init_screen_layout TEXT DEFAULT ""'))

            if 'init_screen_layout_web' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN init_screen_layout_web TEXT DEFAULT ""'))

            if 'data_structure' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN data_structure TEXT DEFAULT ""'))

            if 'show_tag_cloud' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN show_tag_cloud BOOLEAN DEFAULT FALSE'))

            if 'mobile_print_enabled' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN mobile_print_enabled BOOLEAN DEFAULT FALSE'))

            if 'hide_mobile_client' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN hide_mobile_client BOOLEAN DEFAULT FALSE'))
            if 'hide_web_client' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN hide_web_client BOOLEAN DEFAULT FALSE'))
            if 'allow_client_extensions' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN allow_client_extensions BOOLEAN DEFAULT TRUE'))
            if 'dashboard_enabled' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN dashboard_enabled BOOLEAN DEFAULT FALSE'))
            if 'dashboard_width' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN dashboard_width VARCHAR(10) DEFAULT "100"'))
            if 'dashboard_top' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN dashboard_top BOOLEAN DEFAULT FALSE'))

            if 'projection_type' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN projection_type VARCHAR(50) DEFAULT ""'))

            if 'projection_kanban_columns' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN projection_kanban_columns TEXT DEFAULT ""'))

            if 'plug_in' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN plug_in TEXT DEFAULT ""'))

            if 'plug_in_web' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE config_class ADD COLUMN plug_in_web TEXT DEFAULT ""'))
               

        if 'configuration' in inspector.get_table_names():
            columns = [col['name'] for col in inspector.get_columns('configuration')]
            if 'nodes_handlers' not in columns:
                with db.engine.begin() as conn:
                    conn.execute(text('ALTER TABLE configuration ADD COLUMN nodes_handlers TEXT'))
                    conn.execute(text('ALTER TABLE configuration ADD COLUMN nodes_handlers_meta JSON'))
        
        
        
    

    # Create a custom WSGI server with WebSocket support
    def _run_ws_handler(handler, ws, *args, label='websocket'):
        """Contain all WebSocket failures inside the realtime channel."""
        try:
            handler(ws, *args)
        except Timeout as exc:
            print(f"WebSocket handler timeout suppressed ({label}): {exc}")
        except Exception as exc:
            print(f"WebSocket handler exception suppressed ({label}): {type(exc).__name__}: {exc}")
        finally:
            # Uses the same writer lock as sends, so close cannot race a send.
            _safe_ws_close(ws, context=f'{label} handler exit')

    def application(environ, start_response):
        path = environ.get('PATH_INFO', '')
        
        # Intercept WebSocket requests
        if path == '/ws' and 'wsgi.websocket' in environ:
            ws = environ['wsgi.websocket']
            query_string = environ.get('QUERY_STRING', '')
            parsed_params = parse_qs(query_string)

            channel = parsed_params.get('channel', [''])[0]

            if channel == 'remote_ui':
                import remote_ui_web
                import sys
                _run_ws_handler(lambda socket: remote_ui_web.handle(sys.modules[__name__], socket), ws, label='remote UI web')
                return []

            # Node browser channel (separate from Rooms channel)
            if channel == 'nodes':
                _run_ws_handler(handle_nodes_websocket, ws, label='nodes')
                return []

            # Node discussion channel for web-client Chat tabs.
            if channel == 'discussion':
                _run_ws_handler(handle_discussion_websocket, ws, label='discussion')
                return []

            room_uid = parsed_params.get('room', [''])[0]
            android_id = parsed_params.get('android_id', [''])[0]
            device_model = parsed_params.get('device_model', [''])[0]
            if room_uid:
                _run_ws_handler(handle_websocket, ws, room_uid, label=f'room:{room_uid}')
                return []
        
        # All other requests are processed through Flask
        return app(environ, start_response)
    
    server = WSGIServer(
        ('0.0.0.0', 5000),
        application,
        handler_class=WebSocketHandler
    )
    print("Server running on:")
    print("HTTP: http://0.0.0.0:5000")
    print("WebSocket: ws://0.0.0.0:5000/ws?room=ROOM_UID")

    server.serve_forever()#test
