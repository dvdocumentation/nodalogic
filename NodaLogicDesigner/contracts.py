"""Contract API and data delivery. Dependencies on the main runtime are bound at startup."""
import base64
import hashlib
import json
import os
import pickle
import re
import sqlite3
import threading
import time
from datetime import datetime, timezone
from flask import abort, current_app, flash, g, has_request_context, jsonify, redirect, render_template, request, url_for
from flask_login import current_user
from sqlalchemy import select, text
import sqlalchemy as sa
import nodes as _nodes_mod
from nodes import extract_internal_id
from extensions import db
from models import Configuration, Contract, ContractAck, ContractObject, UserConfigAccess

def _contract_raw_storage_count(ref: dict) -> int:
    """Count stored nodes without loading payloads or constructing Node objects."""
    cfg_uid = str((ref or {}).get('config_uid') or '').strip()
    class_name = str((ref or {}).get('class_name') or '').strip()
    if not cfg_uid or not class_name:
        return 0
    base_path = str(getattr(_nodes_mod, 'STORAGE_BASE_PATH', 'node_storage') or 'node_storage')
    db_path = os.path.join(base_path, f'{class_name}_{cfg_uid}.sqlite')
    if not os.path.isfile(db_path):
        return 0
    conn = sqlite3.connect(db_path, timeout=2.0)
    try:
        conn.execute('PRAGMA busy_timeout=2000')
        conn.execute('PRAGMA query_only=ON')
        table = _nodes_mod.Node._atomic_sqlite_table(conn)
        qtable = '"' + str(table).replace('"', '""') + '"'
        row = conn.execute(f'SELECT COUNT(*) FROM {qtable}').fetchone()
        return int((row or [0])[0] or 0)
    finally:
        conn.close()


def _contract_total_object_count(contract: Contract):
    """Fast count for the contracts list page.

    Opening the page must never build a live snapshot. Class contracts are counted
    directly in their SqliteDict tables; pushed rows are counted by SQL. Pushed
    overrides can make the displayed number slightly higher than the delivered
    unique-object count, but the operation stays bounded and does not block the server.
    """
    source_type = _normalize_contract_source_type(getattr(contract, 'source_type', 'class'))
    try:
        pushed_count = int(db.session.execute(
            select(sa.func.count(ContractObject.id)).where(ContractObject.contract_id == contract.id)
        ).scalar_one() or 0)
    except Exception:
        pushed_count = 0

    if source_type == 'class':
        live_count = 0
        for ref in (_contract_class_refs(contract) or []):
            try:
                live_count += _contract_raw_storage_count(ref)
            except Exception:
                continue
        return live_count + pushed_count
    if source_type == 'external_only':
        return pushed_count
    # A global-index count requires executing the index query. Do it only when the
    # contract is downloaded, not merely when the management page is opened.
    return None


def _normalize_contract_source_type(raw_value: str) -> str:
    val = str(raw_value or '').strip().lower()
    if val in {'class', 'global_index', 'external_only'}:
        return val
    if val in {'external', 'post', 'push', 'post_only'}:
        return 'external_only'
    return 'class'


def _object_id_from_payload(payload: dict) -> str:
    if not isinstance(payload, dict):
        return ''
    for key in ('_id', 'id', 'uid'):
        v = payload.get(key)
        if v:
            return str(v).strip()
    data = payload.get('_data')
    if isinstance(data, dict):
        for key in ('_id', 'id', 'uid'):
            v = data.get(key)
            if v:
                return str(v).strip()
    return ''


_CONTRACT_VOLATILE_VERSION_KEYS = {
    '_created_at', '_updated_at', 'created_at', 'updated_at',
    '_created_date', '_last_change_date',
    '_created_user', '_last_change_user',
    '_user_modification',
}


def _object_version_from_payload(payload: dict) -> str:
    """Return a caller-managed explicit version, if one is present.

    Server timestamps such as ``_updated_at`` are deliberately not treated as
    contract versions. They are transport/audit metadata and can change without
    any business data change. The stable payload hash below remains the source
    of truth for ordinary node changes.
    """
    if not isinstance(payload, dict):
        return ''
    for key in ('_version', 'version'):
        v = payload.get(key)
        if v:
            return str(v).strip()
    data = payload.get('_data')
    if isinstance(data, dict):
        for key in ('_version', 'version'):
            v = data.get(key)
            if v:
                return str(v).strip()
    return ''


def _contract_payload_for_hash(payload: dict) -> dict:
    """Return business content used for contract ACK/change detection."""
    out = dict(payload or {})
    for key in _CONTRACT_VOLATILE_VERSION_KEYS:
        out.pop(key, None)
    nested = out.get('_data')
    if isinstance(nested, dict):
        nested = dict(nested)
        for key in _CONTRACT_VOLATILE_VERSION_KEYS:
            nested.pop(key, None)
        out['_data'] = nested
    return out


def _contract_payload_hash(payload: dict) -> str:
    """Stable hash of business payload content for change detection."""
    if not isinstance(payload, dict):
        return ''
    stable_payload = _contract_payload_for_hash(payload)
    try:
        text = json.dumps(stable_payload, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    except Exception:
        text = str(stable_payload)
    return hashlib.sha256(text.encode('utf-8')).hexdigest()


def _contract_object_version(payload: dict) -> str:
    """Version token used by contract ack/delivery.

    Combine an explicit external version with a content hash when present. This
    keeps compatibility with systems that do send versions, while still catching
    payload edits when that external version is stale or absent.
    """
    explicit = _object_version_from_payload(payload)
    digest = _contract_payload_hash(payload)
    if explicit and digest:
        return f'{explicit}:{digest}'
    return explicit or digest


def _contract_public_url(contract: Contract) -> str:
    if has_request_context():
        return url_for("contract_download", contract_uid=contract.uid, _external=True)
    return f"{PUBLIC_API_BASE_URL}/api/contracts/{contract.uid}"


def _contract_ack_url(contract: Contract) -> str:
    if has_request_context():
        return url_for("contract_ack", contract_uid=contract.uid, _external=True)
    return f"{PUBLIC_API_BASE_URL}/api/contracts/{contract.uid}/ack"


def _contract_add_url(contract: Contract) -> str:
    if has_request_context():
        return url_for("contract_add_info", contract_uid=contract.uid, _external=True)
    return f"{PUBLIC_API_BASE_URL}/api/contracts/{contract.uid}/add"


def _contract_add_payload(contract: Contract) -> dict:
    return {
        'name': contract.name or '',
        'display_name': contract.display_name or '',
        'download_url': _contract_public_url(contract),
        'ack_url': _contract_ack_url(contract),
    }


def _contract_accessible_configs(user):
    if not user:
        return []
    shared_cfg_ids = select(UserConfigAccess.config_id).where(UserConfigAccess.user_id == user.id)
    stmt = (
        select(Configuration)
        .where(
            sa.or_(Configuration.user_id == user.id, Configuration.id.in_(shared_cfg_ids)),
            sa.or_(Configuration.designer_hidden == False, Configuration.designer_hidden.is_(None)),
        )
        .order_by(Configuration.name)
    )
    return db.session.execute(stmt).scalars().all()


def _parse_contract_class_refs_value(value):
    """Normalize class refs from JSON/list/string/form values.

    Accepted forms:
    - [{'config_uid': 'cfg', 'class_name': 'Product'}]
    - ['cfg$Product', 'cfg:Product']
    - 'cfg$Product\notherCfg$OtherClass'
    """
    refs = []
    if value is None:
        return refs
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return refs
        try:
            decoded = json.loads(text)
            if isinstance(decoded, (list, tuple)):
                return _parse_contract_class_refs_value(decoded)
            if isinstance(decoded, dict):
                return _parse_contract_class_refs_value([decoded])
        except Exception:
            pass
        items = re.split(r'[\r\n,;]+', text)
        for item in items:
            item = (item or '').strip()
            if not item:
                continue
            if '$' in item:
                cfg_uid, class_name = item.split('$', 1)
            elif ':' in item:
                cfg_uid, class_name = item.split(':', 1)
            else:
                continue
            refs.append({'config_uid': str(cfg_uid or '').strip(), 'class_name': str(class_name or '').strip()})
        return refs
    if isinstance(value, dict):
        value = [value]
    if isinstance(value, (list, tuple)):
        for item in value:
            if isinstance(item, str):
                refs.extend(_parse_contract_class_refs_value(item))
            elif isinstance(item, dict):
                cfg_uid = str(item.get('config_uid') or item.get('source_config_uid') or item.get('uid') or '').strip()
                class_name = str(item.get('class_name') or item.get('name') or '').strip()
                refs.append({'config_uid': cfg_uid, 'class_name': class_name})
    return refs


def _contract_class_refs_from_data(data: dict, fallback_config_uid: str = '', fallback_class_name: str = ''):
    data = data or {}
    raw = None
    for key in ('source_classes_json', 'source_classes', 'classes', 'class_refs'):
        if key in data:
            raw = data.get(key)
            break
    if raw is None and 'source_classes_text' in data:
        raw = data.get('source_classes_text')
    refs = _parse_contract_class_refs_value(raw)
    if not refs and fallback_config_uid and fallback_class_name:
        refs = [{'config_uid': fallback_config_uid, 'class_name': fallback_class_name}]
    # de-duplicate while preserving order
    seen = set()
    out = []
    for ref in refs:
        cfg_uid = str((ref or {}).get('config_uid') or '').strip()
        class_name = str((ref or {}).get('class_name') or '').strip()
        if not cfg_uid or not class_name:
            continue
        key = (cfg_uid, class_name)
        if key in seen:
            continue
        seen.add(key)
        out.append({'config_uid': cfg_uid, 'class_name': class_name})
    return out


def _contract_class_refs(contract: Contract):
    refs = _parse_contract_class_refs_value(getattr(contract, 'source_classes_json', None))
    if not refs:
        cfg_uid = str(getattr(contract, 'source_config_uid', '') or '').strip()
        class_name = str(getattr(contract, 'class_name', '') or '').strip()
        refs = _contract_class_refs_from_data({}, cfg_uid, class_name)
    return refs


def _assert_contract_class_refs_accessible(refs, actor):
    if not actor:
        return
    for ref in refs or []:
        cfg_uid = str((ref or {}).get('config_uid') or '').strip()
        if not cfg_uid:
            continue
        if user_can_access_config(actor, cfg_uid):
            continue
        own_cfg = db.session.execute(
            select(Configuration).where(Configuration.uid == cfg_uid, Configuration.user_id == actor.id)
        ).scalar_one_or_none()
        if own_cfg is None:
            raise PermissionError('Forbidden')


def _contract_ref_prefix(ref: dict) -> str:
    return f"{str((ref or {}).get('config_uid') or '').strip()}${str((ref or {}).get('class_name') or '').strip()}$"


def _contract_class_ref_string(ref: dict) -> str:
    """Normalized class reference used in contract payloads.

    The device already knows the configuration/class definitions, so each
    delivered object carries only a string reference: <config_uid>$<class_name>.
    """
    cfg_uid = str((ref or {}).get('config_uid') or '').strip()
    class_name = str((ref or {}).get('class_name') or '').strip()
    return f'{cfg_uid}${class_name}' if cfg_uid and class_name else ''


def _contract_class_ref_json(ref: dict) -> str:
    # Kept as a compatibility wrapper for older call sites. Despite the old
    # function name, source_type=class now uses a plain string class reference,
    # not an object and not an array.
    return _contract_class_ref_string(ref)


def _raw_id_part_for_contract(raw_id: str) -> str:
    raw_id = str(raw_id or '').strip()
    if raw_id.count('$') >= 2:
        return raw_id.rsplit('$', 1)[-1]
    return raw_id


def _contract_flatten_payload(raw: dict) -> dict:
    """Return the flat contract object format consumed by Android/Web contracts.

    Node.to_dict() returns the backend storage envelope:
        {'_id': ..., '_class': ..., '_config_uid': ..., '_data': {...}}
    Contract consumers pass each _data_objects item directly into NodeEx._data.
    If we deliver the storage envelope unchanged, the real fields become nested
    under _data._data on the device.  Contracts therefore must deliver a flat
    object: business fields at the top level plus _id/_class/_config_uid metadata.
    """
    if not isinstance(raw, dict):
        return {}

    nested = raw.get('_data')
    if isinstance(nested, dict):
        payload = dict(nested)
    else:
        payload = {}

    # Keep top-level metadata and also support already-flat external payloads.
    # The reserved _data wrapper itself is intentionally not copied.
    for key, value in raw.items():
        if key == '_data':
            continue
        payload[key] = value

    payload.pop('_data', None)
    return payload


def _contract_ensure_full_refs(payload: dict, ref: dict | None = None) -> dict:
    payload = dict(payload or {})

    cfg_uid = str((ref or {}).get('config_uid') or payload.get('_config_uid') or '').strip()
    class_name = str((ref or {}).get('class_name') or '').strip()

    class_ref = str(payload.get('_class') or '').strip()
    if not cfg_uid or not class_name:
        if '$' in class_ref:
            parts = class_ref.split('$')
            if len(parts) >= 2:
                cfg_uid = cfg_uid or str(parts[0] or '').strip()
                class_name = class_name or str(parts[1] or '').strip()
        object_id = _object_id_from_payload(payload)
        if object_id and object_id.count('$') >= 2:
            parts = object_id.split('$', 2)
            cfg_uid = cfg_uid or str(parts[0] or '').strip()
            class_name = class_name or str(parts[1] or '').strip()

    if cfg_uid and class_name:
        full_class_ref = f'{cfg_uid}${class_name}'
        raw_id = _object_id_from_payload(payload)
        local_id = _raw_id_part_for_contract(raw_id)
        if local_id:
            payload['_id'] = f'{cfg_uid}${class_name}${local_id}'
        payload['_class'] = full_class_ref
        payload['_config_uid'] = cfg_uid
    elif cfg_uid:
        payload['_config_uid'] = cfg_uid

    payload.pop('_data', None)
    return payload


def _normalize_contract_object_for_class(raw: dict, ref: dict) -> dict:
    # Class contracts always use the flat object format in delivery/cache.
    payload = _contract_flatten_payload(raw or {})
    return _contract_ensure_full_refs(payload, ref)


def _contract_update_from_data(contract: Contract, data: dict, actor) -> Contract:
    name = str((data or {}).get('name') or '').strip()
    if not name:
        raise ValueError('Name is required')

    source_type = _normalize_contract_source_type((data or {}).get('source_type'))
    # UI/API now treats class source settings as a list of config/class refs.
    # Legacy source_config_uid/class_name are still accepted as input and are
    # populated from the first ref for old integrations and global_index mode.
    legacy_config_uid = str((data or {}).get('source_config_uid') or (data or {}).get('config_uid') or '').strip()
    legacy_class_name = str((data or {}).get('class_name') or '').strip()
    source_refs = _contract_class_refs_from_data(data or {}, legacy_config_uid, legacy_class_name) if source_type in {'class', 'global_index'} else []
    first_ref = source_refs[0] if source_refs else {}
    source_config_uid = legacy_config_uid or str((first_ref or {}).get('config_uid') or '').strip()
    class_name = legacy_class_name or str((first_ref or {}).get('class_name') or '').strip()

    if source_type in {'class', 'global_index'}:
        _assert_contract_class_refs_accessible(source_refs, actor)

    contract.name = name
    contract.display_name = str((data or {}).get('display_name') or '').strip()
    contract.source_type = source_type
    contract.source_config_uid = source_config_uid
    contract.class_name = class_name
    contract.source_classes_json = source_refs if source_type == 'class' else None
    contract.global_index_name = str((data or {}).get('global_index_name') or (data or {}).get('index_name') or '').strip()
    contract.global_index_value = str((data or {}).get('global_index_value') or (data or {}).get('index_value') or '').strip()
    if source_type == 'global_index' and not contract.global_index_name:
        raise ValueError('Global index name is required for source_type=global_index')
    # External class JSON belongs only to external/post-only contracts. Otherwise it can
    # shadow live class definitions and produce the "foreign _class" bug.
    if source_type != 'external_only':
        contract.external_class_json = None
    elif 'external_class_json' in (data or {}):
        contract.external_class_json = (data or {}).get('external_class_json') if isinstance((data or {}).get('external_class_json'), dict) else None
    contract.updated_at = datetime.now(timezone.utc)
    return contract


def _request_actor_for_contract_write():
    # Prefer the user resolved by @api_auth_required. This also supports
    # Bearer tokens and X-API-Token, not only Basic auth.
    user = getattr(g, 'api_user', None)
    if user and bool(getattr(user, 'can_api', False)):
        return user

    auth = request.authorization
    if auth:
        user = check_api_auth(auth.username, auth.password)
        if user and bool(getattr(user, 'can_api', False)):
            return user
    if getattr(current_user, 'is_authenticated', False):
        return current_user
    return None


def _get_owned_contract_or_404(contract_uid: str, actor=None) -> Contract:
    actor = actor or _request_actor_for_contract_write()
    if actor is None:
        abort(401)
    contract = db.session.execute(
        select(Contract).where(Contract.uid == str(contract_uid).strip())
    ).scalar_one_or_none()
    if not contract:
        abort(404)
    if int(contract.user_id) != int(actor.id):
        abort(403)
    return contract


def _load_live_contract_snapshot(contract: Contract):
    class_jsons = []
    items = {}

    source_type = _normalize_contract_source_type(getattr(contract, 'source_type', 'class'))
    refs = _contract_class_refs(contract) if source_type == 'class' else _contract_class_refs_from_data({}, str(getattr(contract, 'source_config_uid', '') or '').strip(), str(getattr(contract, 'class_name', '') or '').strip())
    if not refs:
        return class_jsons, items

    for ref in refs:
        cfg_uid = str((ref or {}).get('config_uid') or '').strip()
        class_name = str((ref or {}).get('class_name') or '').strip()
        if not cfg_uid or not class_name:
            continue

        config = db.session.execute(select(Configuration).where(Configuration.uid == cfg_uid)).scalar_one_or_none()
        if not config:
            continue

        class_obj = next((c for c in (config.classes or []) if str(c.name or '') == class_name), None)
        if class_obj is not None:
            # In contract delivery for source_type=class we send only a reference
            # to the class, not the whole exported class schema. The target
            # configuration already contains the class definition.
            class_jsons.append(_contract_class_ref_json(ref))

        runtime_parsed = _build_runtime_parsed_config(config)
        ctx_tokens = _nodes_mod.set_runtime_context(cfg_uid, runtime_parsed, system_user=_runtime_system_user_payload_for_request())
        try:
            isolated_globals = _load_server_handlers_ns(cfg_uid, config) or {}
            node_class = isolated_globals.get(class_name)
            if node_class is None:
                continue

            if source_type == 'global_index':
                idx_name = str(getattr(contract, 'global_index_name', '') or '').strip()
                idx_value = str(getattr(contract, 'global_index_value', '') or '').strip()
                if not idx_name:
                    iterable = []
                else:
                    global_finder = getattr(_nodes_mod, 'findByGlobalIndex', None) or getattr(_nodes_mod, 'find_by_global_index', None)
                    global_getter = getattr(_nodes_mod, 'getByGlobalIndex', None) or getattr(_nodes_mod, 'get_by_global_index', None)
                    if callable(global_finder):
                        raw_nodes = global_finder(idx_name, idx_value)
                        if isinstance(raw_nodes, dict):
                            iterable = list((raw_nodes or {}).values())
                        elif isinstance(raw_nodes, (list, tuple, set)):
                            iterable = list(raw_nodes)
                        elif raw_nodes is None:
                            iterable = []
                        else:
                            iterable = [raw_nodes]
                    elif callable(global_getter):
                        one_node = global_getter(idx_name, idx_value)
                        iterable = [one_node] if one_node is not None else []
                    else:
                        iterable = []
            else:
                raw_nodes = node_class.get_all(cfg_uid) or {}
                iterable = list(raw_nodes.values())

            for node in iterable:
                try:
                    payload = node.to_dict()
                except Exception:
                    continue
                if not isinstance(payload, dict):
                    continue

                payload_cfg = str(payload.get('_config_uid') or getattr(node, '_config_uid', '') or '').strip()
                payload_class = str(payload.get('_class') or payload.get('_data', {}).get('_class') or node.__class__.__name__ or '').strip()
                expected_class_ref = _contract_class_ref_string(ref)
                if payload_cfg and payload_cfg != cfg_uid:
                    continue
                if payload_class and payload_class not in {class_name, expected_class_ref}:
                    continue

                object_id = _object_id_from_payload(payload)
                if not object_id:
                    continue
                normalized = _normalize_contract_object_for_class(payload, ref) if source_type == 'class' else payload
                normalized_id = _object_id_from_payload(normalized) or object_id
                items[normalized_id] = {
                    'payload': normalized,
                    'version': _contract_object_version(normalized),
                    'source': 'live',
                }
        finally:
            _nodes_mod.reset_runtime_context(ctx_tokens)

    return class_jsons, items


def _load_pushed_contract_snapshot(contract: Contract):
    items = {}
    source_type = _normalize_contract_source_type(getattr(contract, 'source_type', 'class'))
    for row in (getattr(contract, 'pushed_objects', None) or []):
        payload = row.payload_json if isinstance(row.payload_json, dict) else {}
        if source_type == 'class':
            ref = _contract_payload_target_ref(payload)
            if ref:
                payload = _contract_ensure_full_refs(_contract_flatten_payload(payload), ref)
            else:
                payload = _contract_flatten_payload(payload)
        object_id = _object_id_from_payload(payload) or str(row.object_id or '').strip()
        if not object_id:
            continue
        items[object_id] = {
            'payload': payload,
            # Use the delivered payload hash, not only the stored row version, so
            # old nested-envelope rows are re-sent once after flattening.
            'version': _contract_object_version(payload) or str(row.object_version or (row.updated_at.isoformat() if row.updated_at else '')),
            'source': 'push',
        }
    return items


def _contract_payload_data_for_node(payload: dict) -> dict:
    """Convert a contract object payload to the flat data expected by Node.update_data()."""
    if not isinstance(payload, dict):
        return {}

    data = {}
    nested = payload.get('_data')
    if isinstance(nested, dict):
        data.update(nested)

    # External callers sometimes push flat objects instead of Node.to_dict().
    # Keep business fields from the top level, but do not copy storage metadata.
    storage_meta = {'_data', '_created_at', '_updated_at', '_config_uid', '_version', 'version', 'updated_at'}
    for key, value in payload.items():
        skey = str(key or '')
        if not skey or skey in storage_meta:
            continue
        if skey.startswith('_') and skey not in {'_id', '_class'}:
            continue
        data[skey] = value

    return data


def _contract_payload_target_ref(payload: dict) -> dict:
    if not isinstance(payload, dict):
        return {}
    data = payload.get('_data') if isinstance(payload.get('_data'), dict) else {}
    cfg_uid = str(payload.get('_config_uid') or data.get('_config_uid') or '').strip()
    class_ref = str(payload.get('_class') or data.get('_class') or '').strip()
    class_name = ''
    if '$' in class_ref:
        parts = class_ref.split('$')
        if len(parts) >= 2:
            cfg_uid = cfg_uid or str(parts[0] or '').strip()
            class_name = str(parts[1] or '').strip()
    elif class_ref:
        class_name = class_ref
    if not cfg_uid:
        object_id = _object_id_from_payload(payload)
        if object_id and object_id.count('$') >= 2:
            parts = object_id.split('$', 2)
            cfg_uid = str(parts[0] or '').strip()
            class_name = class_name or str(parts[1] or '').strip()
    return {'config_uid': cfg_uid, 'class_name': class_name} if cfg_uid and class_name else {}


def _contract_materialize_class_payloads(contract: Contract, payloads) -> dict:
    """Create/update real Node objects for source_type=class contract payloads.

    ContractObject is the delivery cache. This helper additionally writes the same
    data into the configured classes, using the same Node.update_data() path as
    /api/config/<uid>/node/<class>, so onAcceptServer, indexes and storage are updated.
    """
    stats = {'created': 0, 'updated': 0, 'skipped': 0, 'errors': []}
    if _normalize_contract_source_type(getattr(contract, 'source_type', 'class')) != 'class':
        return stats

    allowed = {
        (str(ref.get('config_uid') or '').strip(), str(ref.get('class_name') or '').strip())
        for ref in (_contract_class_refs(contract) or [])
        if str(ref.get('config_uid') or '').strip() and str(ref.get('class_name') or '').strip()
    }
    if not allowed:
        stats['skipped'] += len(payloads or [])
        return stats

    grouped = {}
    for payload in (payloads or []):
        if not isinstance(payload, dict):
            stats['skipped'] += 1
            continue
        ref = _contract_payload_target_ref(payload)
        key = (str(ref.get('config_uid') or '').strip(), str(ref.get('class_name') or '').strip())
        if key not in allowed:
            stats['skipped'] += 1
            continue
        object_id = _object_id_from_payload(payload)
        internal_id = extract_internal_id(object_id) if object_id else ''
        if not internal_id:
            stats['skipped'] += 1
            continue
        grouped.setdefault(key, []).append((internal_id, payload))

    for (cfg_uid, class_name), items in grouped.items():
        config = db.session.execute(select(Configuration).where(Configuration.uid == cfg_uid)).scalar_one_or_none()
        if not config:
            stats['errors'].append(f'{cfg_uid}${class_name}: configuration not found')
            continue

        runtime_parsed = _build_runtime_parsed_config(config)
        ctx_tokens = _nodes_mod.set_runtime_context(cfg_uid, runtime_parsed, system_user=_runtime_system_user_payload_for_request())
        try:
            isolated_globals = _load_server_handlers_ns(cfg_uid, config) or {}
            node_class = isolated_globals.get(class_name)
            if (
                node_class is None or
                not hasattr(node_class, '__bases__') or
                not any(base.__name__ == 'Node' for base in node_class.__bases__)
            ):
                stats['errors'].append(f'{cfg_uid}${class_name}: class not found')
                continue

            for internal_id, payload in items:
                try:
                    existed = node_class.get(internal_id, cfg_uid) is not None
                    node = node_class(internal_id, cfg_uid)
                    node_data = _contract_payload_data_for_node(payload)
                    if node_data:
                        node.update_data(node_data)
                    if existed:
                        stats['updated'] += 1
                    else:
                        stats['created'] += 1
                except _nodes_mod.AcceptRejected as e:
                    stats['errors'].append(f'{cfg_uid}${class_name}${internal_id}: {e.payload}')
                except Exception as e:
                    stats['errors'].append(f'{cfg_uid}${class_name}${internal_id}: {e}')
        finally:
            _nodes_mod.reset_runtime_context(ctx_tokens)

    return stats


def _contract_recreate_nodes_for_contract(contract: Contract) -> dict:
    total = {'created': 0, 'updated': 0, 'skipped': 0, 'errors': [], 'total_contract_objects': 0}
    last_id = 0
    chunk_size = 500
    while True:
        rows = db.session.execute(
            select(ContractObject).where(
                ContractObject.contract_id == contract.id,
                ContractObject.id > last_id,
            ).order_by(ContractObject.id).limit(chunk_size)
        ).scalars().all()
        if not rows:
            break
        last_id = int(rows[-1].id)
        payloads = [row.payload_json for row in rows if isinstance(row.payload_json, dict)]
        part = _contract_materialize_class_payloads(contract, payloads)
        total['created'] += int(part.get('created') or 0)
        total['updated'] += int(part.get('updated') or 0)
        total['skipped'] += int(part.get('skipped') or 0)
        total['errors'].extend(list(part.get('errors') or []))
        total['total_contract_objects'] += len(payloads)
        db.session.flush()
        if len(rows) < chunk_size:
            break
    return total


def _build_contract_delivery(contract: Contract, device_id: str = ''):
    live_class_jsons, live_items = _load_live_contract_snapshot(contract)
    pushed_items = _load_pushed_contract_snapshot(contract)

    items = dict(live_items or {})
    items.update(pushed_items or {})

    source_type = _normalize_contract_source_type(getattr(contract, 'source_type', 'class'))
    if source_type == 'external_only':
        class_json = contract.external_class_json or {}
        class_jsons = [class_json] if class_json else []
    elif source_type == 'class':
        # For class contracts, class binding is per object: every object has
        # _class='<config_uid>$<class_name>'. There is intentionally no top-level
        # array of classes. If exactly one class is selected, keep top-level
        # _class as the same string for old consumers; for multiple classes it is
        # empty because the objects themselves carry the concrete class refs.
        class_refs = [c for c in (live_class_jsons or []) if isinstance(c, str) and c]
        class_jsons = []
        class_json = class_refs[0] if len(class_refs) == 1 else ''
    else:
        class_jsons = [c for c in (live_class_jsons or []) if isinstance(c, (dict, str))]
        class_json = class_jsons[0] if len(class_jsons) == 1 else {}

    ack_map = {}
    if device_id:
        ack_rows = db.session.execute(
            select(ContractAck).where(ContractAck.contract_id == contract.id, ContractAck.device_id == device_id)
        ).scalars().all()
        ack_map = {str(a.object_id): str(a.object_version or '') for a in ack_rows}

    out_objects = []
    for object_id, item in sorted(items.items(), key=lambda kv: str(kv[0])):
        version = str(item.get('version') or '')
        if device_id and ack_map.get(str(object_id)) == version:
            continue
        payload = item.get('payload') if isinstance(item.get('payload'), dict) else {}
        if isinstance(payload, dict):
            out_objects.append(payload)

    result = {
        '_class': class_json or {},
        '_data_objects': out_objects,
    }
    if source_type != 'class' and len(class_jsons) > 1:
        result['_classes'] = class_jsons
    return result


def _contract_cursor_encode(state: dict) -> str:
    """Encode a small, opaque paging cursor without keeping server-side session state."""
    raw = json.dumps(state or {}, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    return base64.urlsafe_b64encode(raw).decode('ascii').rstrip('=')


def _contract_cursor_decode(value: str, *, source_type: str = 'class') -> dict:
    text = str(value or '').strip()
    if not text:
        return {'phase': 'live' if source_type == 'class' else 'push', 'ref': 0, 'key': '', 'push_id': 0}
    try:
        padded = text + ('=' * ((4 - len(text) % 4) % 4))
        state = json.loads(base64.urlsafe_b64decode(padded.encode('ascii')).decode('utf-8'))
        if not isinstance(state, dict):
            raise ValueError('bad cursor')
        phase = str(state.get('phase') or '').strip().lower()
        if phase not in {'live', 'push', 'done'}:
            phase = 'live' if source_type == 'class' else 'push'
        return {
            'phase': phase,
            'ref': max(0, int(state.get('ref') or 0)),
            'key': str(state.get('key') or ''),
            'push_id': max(0, int(state.get('push_id') or 0)),
        }
    except Exception:
        # An invalid/stale cursor is safe to restart: ACK filtering prevents duplicates.
        return {'phase': 'live' if source_type == 'class' else 'push', 'ref': 0, 'key': '', 'push_id': 0}


def _contract_chunked(values, size=700):
    values = list(values or [])
    for start in range(0, len(values), max(1, int(size or 700))):
        yield values[start:start + max(1, int(size or 700))]


def _contract_ack_map_for_ids(contract_id: int, device_id: str, object_ids) -> dict:
    ids = [str(x).strip() for x in (object_ids or []) if str(x).strip()]
    if not device_id or not ids:
        return {}
    result = {}
    for part in _contract_chunked(list(dict.fromkeys(ids))):
        rows = db.session.execute(
            select(ContractAck).where(
                ContractAck.contract_id == contract_id,
                ContractAck.device_id == device_id,
                ContractAck.object_id.in_(part),
            )
        ).scalars().all()
        for row in rows:
            result[str(row.object_id)] = str(row.object_version or '')
    return result


def _contract_pushed_override_ids(contract_id: int, object_ids) -> set:
    ids = [str(x).strip() for x in (object_ids or []) if str(x).strip()]
    if not ids:
        return set()
    result = set()
    for part in _contract_chunked(list(dict.fromkeys(ids))):
        rows = db.session.execute(
            select(ContractObject.object_id).where(
                ContractObject.contract_id == contract_id,
                ContractObject.object_id.in_(part),
            )
        ).all()
        for row in rows:
            value = row[0] if isinstance(row, (tuple, list)) else getattr(row, 'object_id', None)
            if value:
                result.add(str(value))
    return result


def _contract_raw_storage_page(ref: dict, after_key: str, row_limit: int):
    """Read a bounded raw SqliteDict page without constructing Node objects."""
    cfg_uid = str((ref or {}).get('config_uid') or '').strip()
    class_name = str((ref or {}).get('class_name') or '').strip()
    if not cfg_uid or not class_name or row_limit <= 0:
        return []
    base_path = str(getattr(_nodes_mod, 'STORAGE_BASE_PATH', 'node_storage') or 'node_storage')
    db_path = os.path.join(base_path, f'{class_name}_{cfg_uid}.sqlite')
    if not os.path.isfile(db_path):
        return []
    conn = sqlite3.connect(db_path, timeout=15.0)
    try:
        conn.execute('PRAGMA busy_timeout=15000')
        conn.execute('PRAGMA query_only=ON')
        table = _nodes_mod.Node._atomic_sqlite_table(conn)
        qtable = '"' + str(table).replace('"', '""') + '"'
        rows = conn.execute(
            f'SELECT key, value FROM {qtable} WHERE key > ? ORDER BY key LIMIT ?',
            (str(after_key or ''), int(row_limit)),
        ).fetchall()
        out = []
        for key, raw in rows:
            if isinstance(raw, memoryview):
                raw = raw.tobytes()
            try:
                record = pickle.loads(raw)
            except Exception:
                continue
            if isinstance(record, dict):
                out.append((str(key), record))
        return out
    finally:
        conn.close()


def _contract_live_candidates(contract: Contract, ref: dict, after_key: str, row_limit: int):
    candidates = []
    for storage_key, raw in _contract_raw_storage_page(ref, after_key, row_limit):
        payload = _normalize_contract_object_for_class(raw, ref)
        object_id = _object_id_from_payload(payload)
        if not object_id:
            continue
        candidates.append({
            'scan_key': storage_key,
            'object_id': str(object_id),
            'payload': payload,
            'version': _contract_object_version(payload),
        })
    return candidates


_CONTRACT_CHANGE_TRACKING_READY = set()


_CONTRACT_CHANGE_TRACKING_LOCK = threading.RLock()


def _contract_cooperate():
    """Yield to gevent between bounded chunks of contract packing."""
    try:
        import gevent
        gevent.sleep(0)
    except Exception:
        pass


def _contract_live_object_version(payload: dict) -> str:
    """Cheap version for live Node storage rows.

    Normal Node writes maintain _last_change_date/_version. The SQLite change log
    detects which rows changed, so hashing the complete JSON of every catalog row
    on every page is unnecessary. Hashing remains a fallback for legacy rows.
    """
    explicit = _object_version_from_payload(payload)
    if explicit:
        return explicit
    for source in (payload, payload.get('_data') if isinstance(payload, dict) else None):
        if not isinstance(source, dict):
            continue
        for key in ('_last_change_date', '_updated_at', 'updated_at'):
            value = source.get(key)
            if value:
                return str(value)
    return _contract_payload_hash(payload)


def _contract_ref_priority(ref: dict) -> tuple:
    """Put operational WMS classes before large reference catalogs.

    Contract semantics are unchanged; this only controls which changed objects are
    returned first. A newly created batch/operation should reach a terminal before
    a 100k-item catalog is considered.
    """
    name = str((ref or {}).get('class_name') or '').strip().lower()
    priorities = {
        'wmsoperationbatch': 0,
        'wmsoperation': 1,
        'wmsexternaldocument': 2,
        'wmsoperationtype': 3,
        'wmslocation': 10,
        'wmslot': 11,
        'wmswarehouse': 12,
        'wmszone': 13,
        'wmsitem': 50,
    }
    return (priorities.get(name, 20), name)


def _contract_refs_signature(refs) -> str:
    value = '|'.join(_contract_class_ref_string(ref) for ref in (refs or []))
    return hashlib.sha256(value.encode('utf-8')).hexdigest()[:20]


def _contract_delta_cursor_decode(value: str, refs) -> dict:
    refs = list(refs or [])
    signature = _contract_refs_signature(refs)
    default = {
        'v': 2,
        'sig': signature,
        'initialized': False,
        'phase': 'unacked',
        'ref': 0,
        'key': '',
        'seqs': [0 for _ in refs],
        'page': 0,
    }
    text_value = str(value or '').strip()
    if not text_value:
        return default
    try:
        padded = text_value + ('=' * ((4 - len(text_value) % 4) % 4))
        state = json.loads(base64.urlsafe_b64decode(padded.encode('ascii')).decode('utf-8'))
        if not isinstance(state, dict) or int(state.get('v') or 0) != 2:
            return default
        if str(state.get('sig') or '') != signature:
            return default
        phase = str(state.get('phase') or '').strip().lower()
        if phase not in {'unacked', 'changes', 'push', 'done'}:
            phase = 'changes' if bool(state.get('initialized')) else 'unacked'
        seqs = list(state.get('seqs') or [])
        seqs = [max(0, int(seqs[i] or 0)) if i < len(seqs) else 0 for i in range(len(refs))]
        return {
            'v': 2,
            'sig': signature,
            'initialized': bool(state.get('initialized')),
            'phase': phase,
            'ref': max(0, int(state.get('ref') or 0)),
            'key': str(state.get('key') or ''),
            'seqs': seqs,
            'page': max(0, int(state.get('page') or 0)),
        }
    except Exception:
        return default


def _contract_storage_info(ref: dict):
    cfg_uid = str((ref or {}).get('config_uid') or '').strip()
    class_name = str((ref or {}).get('class_name') or '').strip()
    if not cfg_uid or not class_name:
        return None
    base_path = str(getattr(_nodes_mod, 'STORAGE_BASE_PATH', 'node_storage') or 'node_storage')
    db_path = os.path.join(base_path, f'{class_name}_{cfg_uid}.sqlite')
    if not os.path.isfile(db_path):
        return None
    conn = sqlite3.connect(db_path, timeout=15.0)
    try:
        table = _nodes_mod.Node._atomic_sqlite_table(conn)
    finally:
        conn.close()
    return db_path, table


def _contract_app_sqlite_path() -> str:
    try:
        database = str(getattr(db.engine.url, 'database', '') or '').strip()
        if not database:
            return ''
        if not os.path.isabs(database):
            database = os.path.abspath(database)
        return database if os.path.isfile(database) else ''
    except Exception:
        return ''


def _contract_ensure_change_tracking(ref: dict) -> int:
    """Install storage-side change tracking once per process/ref.

    The old implementation opened BEGIN IMMEDIATE and re-ran DDL on every GET,
    briefly taking a writer lock in every class database. That was visible in the
    web UI during continuous mobile downloads.
    """
    info = _contract_storage_info(ref)
    if not info:
        return 0
    db_path, table = info
    ready_key = (os.path.abspath(db_path), str(table))
    if ready_key in _CONTRACT_CHANGE_TRACKING_READY:
        return 0
    with _CONTRACT_CHANGE_TRACKING_LOCK:
        if ready_key in _CONTRACT_CHANGE_TRACKING_READY:
            return 0
        qtable = '"' + str(table).replace('"', '""') + '"'
        change_table = '"__noda_contract_changes_v2"'
        conn = sqlite3.connect(db_path, timeout=15.0, isolation_level=None)
        try:
            conn.execute('PRAGMA busy_timeout=15000')
            conn.execute(
                f'CREATE TABLE IF NOT EXISTS {change_table} ('
                'seq INTEGER PRIMARY KEY AUTOINCREMENT,'
                'node_key TEXT NOT NULL,'
                "op TEXT NOT NULL DEFAULT 'upsert',"
                'changed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)'
            )
            conn.execute(
                f'CREATE INDEX IF NOT EXISTS "idx_noda_contract_changes_v2_key" '
                f'ON {change_table}(node_key)'
            )
            conn.execute(
                f'CREATE TRIGGER IF NOT EXISTS "trg_noda_contract_changes_v2_insert" '
                f'AFTER INSERT ON {qtable} BEGIN '
                f"INSERT INTO {change_table}(node_key,op) VALUES(NEW.key,'upsert'); END"
            )
            conn.execute(
                f'CREATE TRIGGER IF NOT EXISTS "trg_noda_contract_changes_v2_update" '
                f'AFTER UPDATE ON {qtable} BEGIN '
                f"INSERT INTO {change_table}(node_key,op) VALUES(NEW.key,'upsert'); END"
            )
            conn.execute(
                f'CREATE TRIGGER IF NOT EXISTS "trg_noda_contract_changes_v2_delete" '
                f'AFTER DELETE ON {qtable} BEGIN '
                f"INSERT INTO {change_table}(node_key,op) VALUES(OLD.key,'delete'); END"
            )
            _CONTRACT_CHANGE_TRACKING_READY.add(ready_key)
            return 0
        except Exception:
            current_app.logger.exception(
                'Contract change tracking setup failed for %s',
                _contract_class_ref_string(ref),
            )
            return 0
        finally:
            conn.close()


def _contract_storage_row_count(ref: dict) -> int:
    info = _contract_storage_info(ref)
    if not info:
        return 0
    db_path, table = info
    qtable = '"' + str(table).replace('"', '""') + '"'
    conn = sqlite3.connect(db_path, timeout=15.0)
    try:
        conn.execute('PRAGMA query_only=ON')
        return int(conn.execute(f'SELECT COUNT(*) FROM {qtable}').fetchone()[0] or 0)
    finally:
        conn.close()


def _contract_ack_count_for_ref(contract_id: int, device_id: str, ref: dict) -> int:
    if not device_id:
        return 0
    prefix = _contract_ref_prefix(ref)
    return int(db.session.execute(
        select(sa.func.count(ContractAck.id)).where(
            ContractAck.contract_id == int(contract_id),
            ContractAck.device_id == str(device_id),
            ContractAck.object_id.like(prefix + '%'),
        )
    ).scalar() or 0)


def _contract_unacked_storage_page(contract: Contract, device_id: str, ref: dict, after_key: str, row_limit: int):
    """Return never-ACKed live rows with an indexed anti-join.

    This avoids walking every acknowledged product just to discover one new batch.
    Both databases are SQLite, so the ACK table is attached read-only to the class
    storage connection and its unique composite index is used directly.
    """
    info = _contract_storage_info(ref)
    app_db_path = _contract_app_sqlite_path()
    if not info or not app_db_path or row_limit <= 0:
        return []
    db_path, table = info
    qtable = '"' + str(table).replace('"', '""') + '"'
    prefix = _contract_ref_prefix(ref)
    conn = sqlite3.connect(db_path, timeout=15.0)
    try:
        conn.execute('PRAGMA busy_timeout=15000')
        conn.execute('ATTACH DATABASE ? AS nodadb', (app_db_path,))
        rows = conn.execute(
            f'SELECT s.key, s.value FROM {qtable} AS s '
            'WHERE s.key > ? '
            'AND NOT EXISTS ('
            ' SELECT 1 FROM nodadb.contract_ack AS a '
            ' WHERE a.contract_id=? AND a.device_id=? AND a.object_id=(? || s.key)'
            ') '
            'AND NOT EXISTS ('
            ' SELECT 1 FROM nodadb.contract_object AS o '
            ' WHERE o.contract_id=? AND o.object_id=(? || s.key)'
            ') '
            'ORDER BY s.key LIMIT ?',
            (str(after_key or ''), int(contract.id), str(device_id), prefix,
             int(contract.id), prefix, int(row_limit)),
        ).fetchall()
        out = []
        for key, raw in rows:
            if isinstance(raw, memoryview):
                raw = raw.tobytes()
            try:
                record = pickle.loads(raw)
            except Exception:
                continue
            if not isinstance(record, dict):
                continue
            payload = _normalize_contract_object_for_class(record, ref)
            object_id = _object_id_from_payload(payload)
            if object_id:
                out.append({
                    'scan_key': str(key),
                    'object_id': str(object_id),
                    'payload': payload,
                    'version': _contract_live_object_version(payload),
                })
                if len(out) % 100 == 0:
                    _contract_cooperate()
        return out
    finally:
        try:
            conn.execute('DETACH DATABASE nodadb')
        except Exception:
            pass
        conn.close()


def _contract_changed_storage_page(ref: dict, after_seq: int, row_limit: int):
    info = _contract_storage_info(ref)
    if not info or row_limit <= 0:
        return [], int(after_seq or 0), 0
    db_path, table = info
    qtable = '"' + str(table).replace('"', '""') + '"'
    change_table = '"__noda_contract_changes_v2"'
    conn = sqlite3.connect(db_path, timeout=15.0)
    try:
        conn.execute('PRAGMA busy_timeout=15000')
        rows = conn.execute(
            f'SELECT seq,node_key,op FROM {change_table} WHERE seq>? ORDER BY seq LIMIT ?',
            (int(after_seq or 0), int(row_limit)),
        ).fetchall()
        if not rows:
            max_seq = int(conn.execute(f'SELECT COALESCE(MAX(seq),0) FROM {change_table}').fetchone()[0] or 0)
            return [], max(int(after_seq or 0), max_seq), 0

        last_seq = int(rows[-1][0] or after_seq or 0)
        # Keep the latest occurrence of a key in this bounded window.
        latest = {}
        order = []
        for seq, key, op in rows:
            key = str(key or '')
            if not key:
                continue
            if key not in latest:
                order.append(key)
            latest[key] = (int(seq or 0), str(op or 'upsert'))
        keys = [key for key in order if latest[key][1] != 'delete']
        raw_map = {}
        for part in _contract_chunked(keys, size=700):
            if not part:
                continue
            marks = ','.join('?' for _ in part)
            for key, raw in conn.execute(
                f'SELECT key,value FROM {qtable} WHERE key IN ({marks})', part
            ).fetchall():
                if isinstance(raw, memoryview):
                    raw = raw.tobytes()
                try:
                    record = pickle.loads(raw)
                except Exception:
                    continue
                if isinstance(record, dict):
                    raw_map[str(key)] = record

        out = []
        for key in order:
            record = raw_map.get(key)
            if not record:
                continue
            payload = _normalize_contract_object_for_class(record, ref)
            object_id = _object_id_from_payload(payload)
            if object_id:
                out.append({
                    'seq': latest[key][0],
                    'object_id': str(object_id),
                    'payload': payload,
                    'version': _contract_live_object_version(payload),
                })
                if len(out) % 100 == 0:
                    _contract_cooperate()
        return out, last_seq, len(rows)
    finally:
        conn.close()


def _contract_pushed_mismatch_page(contract: Contract, device_id: str, limit: int):
    if limit <= 0:
        return []
    ids = [int(row[0]) for row in db.session.execute(text(
        'SELECT co.id FROM contract_object AS co '
        'LEFT JOIN contract_ack AS ca ON '
        ' ca.contract_id=co.contract_id AND ca.device_id=:device_id AND ca.object_id=co.object_id '
        'WHERE co.contract_id=:contract_id '
        'AND (ca.id IS NULL OR COALESCE(ca.object_version,\'\') <> COALESCE(co.object_version,\'\')) '
        'ORDER BY co.id LIMIT :row_limit'
    ), {'device_id': str(device_id), 'contract_id': int(contract.id), 'row_limit': int(limit)}).all()]
    if not ids:
        return []
    rows = db.session.execute(
        select(ContractObject).where(ContractObject.id.in_(ids)).order_by(ContractObject.id)
    ).scalars().all()
    out = []
    source_type = _normalize_contract_source_type(getattr(contract, 'source_type', 'class'))
    for row in rows:
        payload = row.payload_json if isinstance(row.payload_json, dict) else {}
        if source_type == 'class':
            ref = _contract_payload_target_ref(payload)
            payload = _contract_ensure_full_refs(_contract_flatten_payload(payload), ref) if ref else _contract_flatten_payload(payload)
        object_id = _object_id_from_payload(payload) or str(row.object_id or '').strip()
        if not object_id:
            continue
        out.append({
            'object_id': str(object_id),
            'payload': payload,
            'version': _contract_object_version(payload) or str(row.object_version or ''),
        })
    return out


def _contract_build_delivery_page(contract: Contract, device_id: str = '', limit: int = 1000, cursor: str = ''):
    """Build one bounded, index-driven delta page.

    v2 first resolves never-ACKed IDs with an indexed anti-join, then consumes a
    storage-side change log maintained by SQLite triggers. After the initial pass,
    the client persists ``resume_cursor`` and later requests no longer rescan the
    100k-item catalog.
    """
    started = time.perf_counter()
    source_type = _normalize_contract_source_type(getattr(contract, 'source_type', 'class'))
    limit = max(1, min(2000, int(limit or 1000)))

    if source_type != 'class':
        # Non-class contracts are normally small. Keep the legacy payload but page it.
        legacy_state = _contract_cursor_decode(cursor, source_type=source_type)
        legacy = _build_contract_delivery(contract, device_id=device_id)
        all_objects = list(legacy.get('_data_objects') or [])
        offset = max(0, int(legacy_state.get('push_id') or 0))
        objects = all_objects[offset:offset + limit]
        next_offset = offset + len(objects)
        has_more = next_offset < len(all_objects)
        next_cursor = _contract_cursor_encode({'phase': 'push', 'ref': 0, 'key': '', 'push_id': next_offset}) if has_more else ''
        acks = [{'_id': _object_id_from_payload(x), 'version': _contract_object_version(x)} for x in objects if _object_id_from_payload(x)]
        return dict(legacy, _data_objects=objects, _acks=acks, protocol='paged_ack_v1', returned=len(objects), page_size=limit, scanned=len(objects), has_more=has_more, next_cursor=next_cursor, server_ms=round((time.perf_counter()-started)*1000, 2))

    refs = sorted(_contract_class_refs(contract), key=_contract_ref_priority)
    class_refs = [_contract_class_ref_string(ref) for ref in refs if _contract_class_ref_string(ref)]
    class_json = class_refs[0] if len(class_refs) == 1 else ''
    state = _contract_delta_cursor_decode(cursor, refs)
    out = []
    ack_meta = []
    scanned = 0

    # Install triggers lazily. This is a tiny DDL operation and does not scan rows.
    for ref in refs:
        _contract_ensure_change_tracking(ref)

    # Priority preflight: every page checks never-ACKed operational objects before
    # continuing a large catalog cursor. This is intentionally independent from
    # ``state['ref']``. While a terminal is receiving 100k products, a newly
    # generated batch/operation must be delivered on the very next HTTP request,
    # not after the product cursor reaches the end. The bulk cursor itself is kept
    # unchanged and resumes immediately after this mini-page is ACKed.
    priority_out = []
    priority_ack = []
    priority_scanned = 0
    for priority_ref in refs:
        if _contract_ref_priority(priority_ref)[0] >= 10:
            break
        remaining = limit - len(priority_out)
        if remaining <= 0:
            break
        priority_rows = _contract_unacked_storage_page(
            contract, device_id, priority_ref, '', min(remaining, 1000)
        )
        priority_scanned += len(priority_rows)
        for row in priority_rows:
            priority_out.append(row['payload'])
            priority_ack.append({
                '_id': row['object_id'],
                'version': str(row.get('version') or ''),
            })
            if len(priority_out) >= limit:
                break
        _contract_cooperate()

    if priority_out:
        resume_state = {
            'v': 2,
            'sig': _contract_refs_signature(refs),
            'initialized': True,
            'phase': 'changes',
            'ref': 0,
            'key': '',
            'seqs': list(state.get('seqs') or [0 for _ in refs]),
        }
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        current_app.logger.info(
            'CONTRACT_DELTA_PRIORITY uid=%s device=%s returned=%s scanned=%s bulk_phase=%s bulk_ref=%s ms=%s',
            contract.uid, device_id, len(priority_out), priority_scanned,
            state.get('phase'), state.get('ref'), elapsed_ms,
        )
        next_state = dict(state)
        next_state['page'] = max(0, int(state.get('page') or 0)) + 1
        resume_state['page'] = next_state['page']
        return {
            '_class': class_json or {},
            '_data_objects': priority_out,
            '_acks': priority_ack,
            'protocol': 'paged_ack_v2',
            'returned': len(priority_out),
            'page_size': limit,
            'scanned': priority_scanned,
            # The bulk position is unchanged, but page is incremented so even
            # older clients that guard against repeated opaque cursors can
            # continue after ACKing a priority mini-page.
            'has_more': True,
            'next_cursor': _contract_cursor_encode(next_state),
            'resume_cursor': _contract_cursor_encode(resume_state),
            'priority_page': True,
            'page_seq': next_state['page'],
            'server_ms': elapsed_ms,
        }

    while len(out) < limit and state.get('phase') != 'done':
        phase = str(state.get('phase') or '')
        ref_index = int(state.get('ref') or 0)

        # Do not make a new WMS task wait while the same HTTP response is filled
        # with hundreds of catalog rows. Return the operational mini-page first;
        # the next cursor continues with catalogs immediately after its ACK.
        if out and phase in ('unacked', 'changes') and ref_index < len(refs):
            if _contract_ref_priority(refs[ref_index])[0] >= 10:
                break

        if phase == 'unacked':
            if ref_index >= len(refs):
                state.update({'initialized': True, 'phase': 'changes', 'ref': 0, 'key': ''})
                continue
            ref = refs[ref_index]
            # A fully acknowledged class is skipped with two COUNTs; no 100k row walk.
            if not state.get('key'):
                storage_count = _contract_storage_row_count(ref)
                ack_count = _contract_ack_count_for_ref(contract.id, device_id, ref)
                if storage_count > 0 and ack_count >= storage_count:
                    state.update({'ref': ref_index + 1, 'key': ''})
                    continue
            remaining = limit - len(out)
            rows = _contract_unacked_storage_page(
                contract, device_id, ref, str(state.get('key') or ''), min(remaining, 1000)
            )
            scanned += len(rows)
            if not rows:
                state.update({'ref': ref_index + 1, 'key': ''})
                continue
            for row in rows:
                state['key'] = row['scan_key']
                out.append(row['payload'])
                ack_meta.append({'_id': row['object_id'], 'version': str(row.get('version') or '')})
                if len(out) >= limit:
                    break
            if len(rows) < min(remaining, 1000) and len(out) < limit:
                state.update({'ref': ref_index + 1, 'key': ''})
            continue

        if phase == 'changes':
            if ref_index >= len(refs):
                state.update({'phase': 'push', 'ref': 0, 'key': ''})
                continue
            ref = refs[ref_index]
            current_seq = int((state.get('seqs') or [0 for _ in refs])[ref_index] or 0)
            remaining = max(1, limit - len(out))
            # Never read beyond the remaining output capacity: advancing past a
            # larger change window could otherwise skip rows when the page fills.
            query_limit = min(1000, remaining)
            rows, last_seq, scanned_rows = _contract_changed_storage_page(
                ref, current_seq, query_limit
            )
            state['seqs'][ref_index] = max(current_seq, int(last_seq or 0))
            scanned += int(scanned_rows or 0)
            if not rows:
                if scanned_rows < query_limit:
                    state.update({'ref': ref_index + 1})
                _contract_cooperate()
                continue
            ids = [row['object_id'] for row in rows]
            ack_map = _contract_ack_map_for_ids(contract.id, device_id, ids)
            overrides = _contract_pushed_override_ids(contract.id, ids)
            for row in rows:
                object_id = row['object_id']
                version = str(row.get('version') or '')
                if object_id in overrides or ack_map.get(object_id) == version:
                    continue
                out.append(row['payload'])
                ack_meta.append({'_id': object_id, 'version': version})
            if scanned_rows < query_limit and len(out) < limit:
                state.update({'ref': ref_index + 1})
            _contract_cooperate()
            continue

        if phase == 'push':
            pushed = _contract_pushed_mismatch_page(contract, device_id, limit - len(out))
            scanned += len(pushed)
            if not pushed:
                state['phase'] = 'done'
                continue
            for row in pushed:
                out.append(row['payload'])
                ack_meta.append({'_id': row['object_id'], 'version': str(row.get('version') or '')})
            # The same query will return the next mismatches after this page is ACKed.
            break

        state['phase'] = 'done'

    has_more = state.get('phase') != 'done'
    if has_more:
        state['page'] = max(0, int(state.get('page') or 0)) + 1
    next_cursor = _contract_cursor_encode(state) if has_more else ''
    resume_state = {
        'v': 2,
        'sig': _contract_refs_signature(refs),
        'initialized': True,
        'phase': 'changes',
        'ref': 0,
        'key': '',
        'seqs': list(state.get('seqs') or [0 for _ in refs]),
        'page': max(0, int(state.get('page') or 0)),
    }
    resume_cursor = _contract_cursor_encode(resume_state)
    elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
    current_app.logger.info(
        'CONTRACT_DELTA uid=%s device=%s phase=%s returned=%s scanned=%s has_more=%s ms=%s',
        contract.uid, device_id, state.get('phase'), len(out), scanned, has_more, elapsed_ms,
    )
    return {
        '_class': class_json or {},
        '_data_objects': out,
        '_acks': ack_meta,
        'protocol': 'paged_ack_v2',
        'returned': len(out),
        'page_size': limit,
        'scanned': scanned,
        'has_more': bool(has_more),
        'next_cursor': next_cursor,
        'resume_cursor': resume_cursor,
        'page_seq': max(0, int(state.get('page') or 0)),
        'server_ms': elapsed_ms,
    }


def _contract_target_versions(contract: Contract, object_ids) -> dict:
    """Resolve versions only for the IDs in a legacy ACK, never for the whole contract."""
    ids = list(dict.fromkeys(str(x).strip() for x in (object_ids or []) if str(x).strip()))
    versions = {}
    if not ids:
        return versions

    for part in _contract_chunked(ids):
        rows = db.session.execute(
            select(ContractObject).where(
                ContractObject.contract_id == contract.id,
                ContractObject.object_id.in_(part),
            )
        ).scalars().all()
        for row in rows:
            payload = row.payload_json if isinstance(row.payload_json, dict) else {}
            if _normalize_contract_source_type(getattr(contract, 'source_type', 'class')) == 'class':
                ref = _contract_payload_target_ref(payload)
                payload = _contract_ensure_full_refs(_contract_flatten_payload(payload), ref) if ref else _contract_flatten_payload(payload)
            versions[str(row.object_id)] = _contract_object_version(payload) or str(row.object_version or '')

    remaining = [x for x in ids if x not in versions]
    if remaining and _normalize_contract_source_type(getattr(contract, 'source_type', 'class')) == 'class':
        refs = _contract_class_refs(contract)
        for ref in refs:
            prefix = _contract_ref_prefix(ref)
            ref_ids = [x for x in remaining if x.startswith(prefix)]
            if not ref_ids:
                continue
            internal_ids = [_raw_id_part_for_contract(x) for x in ref_ids]
            cfg_uid = str(ref.get('config_uid') or '').strip()
            class_name = str(ref.get('class_name') or '').strip()
            base_path = str(getattr(_nodes_mod, 'STORAGE_BASE_PATH', 'node_storage') or 'node_storage')
            db_path = os.path.join(base_path, f'{class_name}_{cfg_uid}.sqlite')
            if not os.path.isfile(db_path):
                continue
            conn = sqlite3.connect(db_path, timeout=15.0)
            try:
                table = _nodes_mod.Node._atomic_sqlite_table(conn)
                qtable = '"' + str(table).replace('"', '""') + '"'
                for part in _contract_chunked(internal_ids):
                    marks = ','.join('?' for _ in part)
                    for key, raw in conn.execute(f'SELECT key, value FROM {qtable} WHERE key IN ({marks})', part).fetchall():
                        if isinstance(raw, memoryview):
                            raw = raw.tobytes()
                        try:
                            record = pickle.loads(raw)
                        except Exception:
                            continue
                        payload = _normalize_contract_object_for_class(record, ref)
                        oid = _object_id_from_payload(payload)
                        if oid:
                            versions[str(oid)] = _contract_live_object_version(payload)
            finally:
                conn.close()
    return versions


def _upsert_contract_pushed_objects(contract: Contract, payload, external_class_json=None):
    if isinstance(payload, dict) and '_data_objects' in payload:
        objects = payload.get('_data_objects') or []
        external_class_json = payload.get('_class') if '_class' in payload else external_class_json
    elif isinstance(payload, dict):
        objects = [payload]
    elif isinstance(payload, list):
        objects = payload
    else:
        objects = []

    source_type = _normalize_contract_source_type(getattr(contract, 'source_type', 'class'))
    if source_type == 'external_only' and external_class_json is not None:
        contract.external_class_json = external_class_json if isinstance(external_class_json, dict) else None

    expanded_objects = []
    if source_type == 'class':
        refs = _contract_class_refs(contract)
        for raw in (objects or []):
            if not isinstance(raw, dict):
                continue
            raw_id = _object_id_from_payload(raw)
            if not raw_id:
                continue
            for ref in refs:
                normalized = _normalize_contract_object_for_class(raw, ref)
                if _object_id_from_payload(normalized):
                    expanded_objects.append(normalized)
    else:
        expanded_objects = [raw for raw in (objects or []) if isinstance(raw, dict)]

    upserted = []
    materialize_payloads = []
    now_version = datetime.now(timezone.utc).isoformat()

    for raw in expanded_objects:
        object_id = _object_id_from_payload(raw)
        if not object_id:
            continue
        object_version = _contract_object_version(raw) or now_version
        row = db.session.execute(
            select(ContractObject).where(ContractObject.contract_id == contract.id, ContractObject.object_id == object_id)
        ).scalar_one_or_none()
        if row is None:
            row = ContractObject(
                contract_id=contract.id,
                object_id=object_id,
                payload_json=raw,
                object_version=object_version,
            )
            db.session.add(row)
        else:
            row.payload_json = raw
            row.object_version = object_version
            row.updated_at = datetime.now(timezone.utc)
        upserted.append(object_id)
        if source_type == 'class':
            materialize_payloads.append(raw)

    if materialize_payloads:
        contract._last_materialize_stats = _contract_materialize_class_payloads(contract, materialize_payloads)
    else:
        contract._last_materialize_stats = {'created': 0, 'updated': 0, 'skipped': 0, 'errors': []}

    contract.updated_at = datetime.now(timezone.utc)
    return upserted


def _contract_to_dict(contract: Contract) -> dict:
    return {
        'uid': contract.uid,
        'name': contract.name,
        'display_name': contract.display_name or '',
        'source_type': contract.source_type,
        'source_config_uid': contract.source_config_uid or '',
        'class_name': contract.class_name or '',
        'source_classes': _contract_class_refs(contract),
        'global_index_name': contract.global_index_name or '',
        'global_index_value': contract.global_index_value or '',
        'download_url': _contract_public_url(contract),
        'ack_url': _contract_ack_url(contract),
        'add_url': _contract_add_url(contract),
        'created_at': contract.created_at.isoformat() if contract.created_at else None,
        'updated_at': contract.updated_at.isoformat() if contract.updated_at else None,
    }


def list_contracts_api():
    actor = _request_actor_for_contract_write()
    if actor is None:
        return jsonify({'error': 'Unauthorized'}), 401

    contracts = db.session.execute(
        select(Contract)
        .where(Contract.user_id == actor.id)
        .order_by(Contract.updated_at.desc(), Contract.created_at.desc())
    ).scalars().all()

    return jsonify({
        'ok': True,
        'contracts': [_contract_to_dict(contract) for contract in contracts],
        'count': len(contracts),
    })


def create_contract_api():
    actor = _request_actor_for_contract_write()
    if actor is None:
        return jsonify({'error': 'Unauthorized'}), 401

    data = request.get_json(silent=True) or {}
    contract = Contract(user_id=actor.id)
    try:
        _contract_update_from_data(contract, data, actor)
    except ValueError as e:
        return jsonify({'error': str(e)}), 400
    except PermissionError:
        return jsonify({'error': 'Forbidden'}), 403

    db.session.add(contract)
    db.session.commit()
    return jsonify({'ok': True, 'contract': _contract_to_dict(contract)}), 201


def delete_contract_api(contract_uid):
    contract = _get_owned_contract_or_404(contract_uid)
    db.session.delete(contract)
    db.session.commit()
    return jsonify({'ok': True, 'uid': contract_uid})


def update_contract_api(contract_uid):
    actor = _request_actor_for_contract_write()
    contract = _get_owned_contract_or_404(contract_uid, actor=actor)
    data = request.get_json(silent=True) or {}
    try:
        _contract_update_from_data(contract, data, actor)
    except ValueError as e:
        return jsonify({'error': str(e)}), 400
    except PermissionError:
        return jsonify({'error': 'Forbidden'}), 403

    db.session.commit()
    return jsonify({'ok': True, 'contract': _contract_to_dict(contract)})


def contract_download(contract_uid):
    request_started = time.perf_counter()
    contract = _get_owned_contract_or_404(contract_uid)

    device_id = str(request.args.get('device_id') or '').strip()
    try:
        limit = int(request.args.get('limit') or 1000)
    except Exception:
        limit = 1000
    cursor = str(request.args.get('cursor') or '').strip()
    payload = _contract_build_delivery_page(contract, device_id=device_id, limit=limit, cursor=cursor)
    current_app.logger.info(
        'CONTRACT_HTTP uid=%s device=%s returned=%s has_more=%s total_ms=%.2f',
        contract_uid, device_id, payload.get('returned', 0), payload.get('has_more', False),
        (time.perf_counter() - request_started) * 1000.0,
    )
    return jsonify(payload)


def contract_add_info(contract_uid):
    contract = _get_owned_contract_or_404(contract_uid)

    return jsonify(_contract_add_payload(contract))


def contract_ack(contract_uid):
    contract = _get_owned_contract_or_404(contract_uid)

    data = request.get_json(silent=True) or {}
    device_id = str(data.get('device_id') or request.args.get('device_id') or '').strip()
    if not device_id:
        return jsonify({'error': 'device_id is required'}), 400

    supplied = {}
    raw_acks = data.get('_acks', data.get('acks', []))
    if isinstance(raw_acks, dict):
        raw_acks = [raw_acks]
    for item in (raw_acks or []):
        if not isinstance(item, dict):
            continue
        object_id = str(item.get('_id') or item.get('id') or '').strip()
        if object_id:
            supplied[object_id] = str(item.get('version') or item.get('_version') or '')

    raw_ids = data.get('_ids', data.get('ids', []))
    if isinstance(raw_ids, str):
        object_ids = [raw_ids]
    else:
        object_ids = [str(x).strip() for x in (raw_ids or []) if str(x).strip()]
    for object_id in object_ids:
        supplied.setdefault(object_id, None)

    if not supplied:
        return jsonify({'ok': True, 'device_id': device_id, 'acked_ids': [], 'count': 0})

    unresolved = [object_id for object_id, version in supplied.items() if version is None]
    if unresolved:
        resolved = _contract_target_versions(contract, unresolved)
        for object_id in unresolved:
            supplied[object_id] = str(resolved.get(object_id) or '')

    existing = {}
    ids = list(supplied.keys())
    for part in _contract_chunked(ids):
        rows = db.session.execute(
            select(ContractAck).where(
                ContractAck.contract_id == contract.id,
                ContractAck.device_id == device_id,
                ContractAck.object_id.in_(part),
            )
        ).scalars().all()
        for row in rows:
            existing[str(row.object_id)] = row

    now = datetime.now(timezone.utc)
    for object_id, version in supplied.items():
        row = existing.get(object_id)
        if row is None:
            row = ContractAck(contract_id=contract.id, device_id=device_id, object_id=object_id)
            db.session.add(row)
        row.object_version = str(version or '')
        row.acked_at = now

    db.session.commit()
    return jsonify({'ok': True, 'device_id': device_id, 'acked_ids': ids, 'count': len(ids)})


def contract_push(contract_uid):
    contract = _get_owned_contract_or_404(contract_uid)

    payload = request.get_json(silent=True)
    if payload is None:
        return jsonify({'error': 'JSON body is required'}), 400

    upserted = _upsert_contract_pushed_objects(contract, payload)
    materialize_stats = getattr(contract, '_last_materialize_stats', None) or {'created': 0, 'updated': 0, 'skipped': 0, 'errors': []}
    db.session.commit()
    return jsonify({'ok': True, 'updated_ids': upserted, 'count': len(upserted), 'materialized': materialize_stats})


def contract_recreate_nodes_api(contract_uid):
    contract = _get_owned_contract_or_404(contract_uid)
    if _normalize_contract_source_type(getattr(contract, 'source_type', 'class')) != 'class':
        return jsonify({'ok': False, 'error': 'Only source_type=class contracts can recreate nodes'}), 400
    stats = _contract_recreate_nodes_for_contract(contract)
    db.session.commit()
    return jsonify({'ok': True, 'materialized': stats})


def _prepare_configuration_contract_nmaker(config, actor):
    selected = [
        {'config_uid': str(config.uid), 'class_name': str(class_obj.name)}
        for class_obj in list(config.classes or [])
        if bool(getattr(class_obj, 'include_in_contract', False))
        and str(getattr(class_obj, 'name', '') or '').strip()
    ]
    if not selected:
        raise ValueError('No classes are marked for inclusion in the contract')

    stable_name = 'config-' + str(config.uid)
    contracts = db.session.execute(
        select(Contract).where(
            Contract.user_id == actor.id,
            Contract.source_type == 'class',
        ).order_by(Contract.updated_at.desc(), Contract.created_at.desc())
    ).scalars().all()

    contract = next((row for row in contracts if str(row.name or '') == stable_name), None)
    if contract is None:
        for row in contracts:
            refs = list(row.source_classes_json or [])
            if not refs and row.source_config_uid and row.class_name:
                refs = [{
                    'config_uid': row.source_config_uid,
                    'class_name': row.class_name,
                }]
            if any(
                str(ref.get('config_uid') or '') == str(config.uid)
                for ref in refs
                if isinstance(ref, dict)
            ):
                contract = row
                break

    if contract is None:
        contract = Contract(user_id=actor.id)
        db.session.add(contract)
        existing_refs = []
    else:
        existing_refs = list(contract.source_classes_json or [])
        if not existing_refs and contract.source_config_uid and contract.class_name:
            existing_refs = [{
                'config_uid': contract.source_config_uid,
                'class_name': contract.class_name,
            }]

    preserved_other_configs = [
        ref for ref in existing_refs
        if isinstance(ref, dict)
        and str(ref.get('config_uid') or '') != str(config.uid)
    ]
    merged_refs = preserved_other_configs + selected
    source_text = '\n'.join(
        str(ref['config_uid']) + '$' + str(ref['class_name'])
        for ref in merged_refs
    )

    _contract_update_from_data(contract, {
        'name': contract.name or stable_name,
        'display_name': contract.display_name or (
            (config.name or stable_name) + ' В· Mobile data'
        ),
        'source_type': 'class',
        'source_classes_text': source_text,
    }, actor)

    db.session.flush()
    stats = _contract_recreate_nodes_for_contract(contract)
    db.session.commit()
    return contract, selected, stats


def contracts_prepare_config_nmaker(config_uid):
    config = db.session.execute(
        select(Configuration).where(Configuration.uid == str(config_uid))
    ).scalar_one_or_none()

    # Do not require Configuration.user_id == current_user.id.  Shared configs
    # and configs owned by a child account are valid when ACL grants access.
    if config is None or not user_can_access_config(current_user, str(config_uid)):
        abort(404)

    try:
        contract, selected, stats = _prepare_configuration_contract_nmaker(
            config, current_user
        )
    except ValueError as exc:
        db.session.rollback()
        flash(str(exc), 'error')
        try:
            return redirect(url_for('edit_config', uid=config.uid, tab='classes'))
        except Exception:
            return jsonify({'ok': False, 'error': str(exc)}), 400
    except Exception:
        db.session.rollback()
        current_app.logger.exception(
            'Contract preparation failed for config %s', config_uid
        )
        raise

    payload = json.dumps(_contract_add_payload(contract), ensure_ascii=False, indent=2)
    return render_template(
        'contract_ready.html',
        config=config,
        contract=contract,
        selected=selected,
        stats=stats,
        payload=payload,
        public_base_url=PUBLIC_API_BASE_URL,
    )


def register(app, api_auth_required, login_required, dependencies):
    """Bind existing runtime services and register the original endpoints."""
    global PUBLIC_API_BASE_URL, check_api_auth, user_can_access_config
    global _build_runtime_parsed_config, _load_server_handlers_ns, _runtime_system_user_payload_for_request
    PUBLIC_API_BASE_URL = dependencies["PUBLIC_API_BASE_URL"]
    check_api_auth = dependencies["check_api_auth"]
    user_can_access_config = dependencies["user_can_access_config"]
    _build_runtime_parsed_config = dependencies["_build_runtime_parsed_config"]
    _load_server_handlers_ns = dependencies["_load_server_handlers_ns"]
    _runtime_system_user_payload_for_request = dependencies["_runtime_system_user_payload_for_request"]
    globals()["list_contracts_api"] = api_auth_required(globals()["list_contracts_api"])
    app.route('/api/contracts', methods=['GET'])(globals()["list_contracts_api"])
    globals()["create_contract_api"] = api_auth_required(globals()["create_contract_api"])
    app.route('/api/contracts', methods=['POST'])(globals()["create_contract_api"])
    globals()["delete_contract_api"] = api_auth_required(globals()["delete_contract_api"])
    app.route('/api/contracts/<contract_uid>', methods=['DELETE'])(globals()["delete_contract_api"])
    globals()["update_contract_api"] = api_auth_required(globals()["update_contract_api"])
    app.route('/api/contracts/<contract_uid>', methods=['PUT', 'PATCH'])(globals()["update_contract_api"])
    globals()["contract_download"] = api_auth_required(globals()["contract_download"])
    app.route('/api/contracts/<contract_uid>', methods=['GET'])(globals()["contract_download"])
    globals()["contract_add_info"] = api_auth_required(globals()["contract_add_info"])
    app.route('/api/contracts/<contract_uid>/add', methods=['GET'])(globals()["contract_add_info"])
    globals()["contract_ack"] = api_auth_required(globals()["contract_ack"])
    app.route('/api/contracts/<contract_uid>/ack', methods=['POST'])(globals()["contract_ack"])
    globals()["contract_push"] = api_auth_required(globals()["contract_push"])
    app.route('/api/contracts/<contract_uid>/push', methods=['POST'])(globals()["contract_push"])
    globals()["contract_recreate_nodes_api"] = api_auth_required(globals()["contract_recreate_nodes_api"])
    app.route('/api/contracts/<contract_uid>/recreate-nodes', methods=['POST'])(globals()["contract_recreate_nodes_api"])
    globals()["contracts_prepare_config_nmaker"] = login_required(globals()["contracts_prepare_config_nmaker"])
    app.route(     '/contracts/config/<config_uid>/prepare',     methods=['GET', 'POST'],     strict_slashes=False, )(globals()["contracts_prepare_config_nmaker"])
    return {name: globals()[name] for name in ['_contract_raw_storage_count', '_contract_total_object_count', '_normalize_contract_source_type', '_object_id_from_payload', '_object_version_from_payload', '_contract_payload_for_hash', '_contract_payload_hash', '_contract_object_version', '_contract_public_url', '_contract_ack_url', '_contract_add_url', '_contract_add_payload', '_contract_accessible_configs', '_parse_contract_class_refs_value', '_contract_class_refs_from_data', '_contract_class_refs', '_assert_contract_class_refs_accessible', '_contract_ref_prefix', '_contract_class_ref_string', '_contract_class_ref_json', '_raw_id_part_for_contract', '_contract_flatten_payload', '_contract_ensure_full_refs', '_normalize_contract_object_for_class', '_contract_update_from_data', '_request_actor_for_contract_write', '_get_owned_contract_or_404', '_load_live_contract_snapshot', '_load_pushed_contract_snapshot', '_contract_payload_data_for_node', '_contract_payload_target_ref', '_contract_materialize_class_payloads', '_contract_recreate_nodes_for_contract', '_build_contract_delivery', '_contract_cursor_encode', '_contract_cursor_decode', '_contract_chunked', '_contract_ack_map_for_ids', '_contract_pushed_override_ids', '_contract_raw_storage_page', '_contract_live_candidates', '_contract_cooperate', '_contract_live_object_version', '_contract_ref_priority', '_contract_refs_signature', '_contract_delta_cursor_decode', '_contract_storage_info', '_contract_app_sqlite_path', '_contract_ensure_change_tracking', '_contract_storage_row_count', '_contract_ack_count_for_ref', '_contract_unacked_storage_page', '_contract_changed_storage_page', '_contract_pushed_mismatch_page', '_contract_build_delivery_page', '_contract_target_versions', '_upsert_contract_pushed_objects', '_contract_to_dict', 'list_contracts_api', 'create_contract_api', 'delete_contract_api', 'update_contract_api', 'contract_download', 'contract_add_info', 'contract_ack', 'contract_push', 'contract_recreate_nodes_api', '_prepare_configuration_contract_nmaker', 'contracts_prepare_config_nmaker', '_CONTRACT_VOLATILE_VERSION_KEYS', '_CONTRACT_CHANGE_TRACKING_READY', '_CONTRACT_CHANGE_TRACKING_LOCK']}
