"""Configuration-local, SQL-backed application views of the tenant's _User nodes."""
from __future__ import annotations

import copy
import sys
from collections import defaultdict

from flask import g, has_request_context
from sqlalchemy import or_, select
from sqlalchemy.orm import load_only

from extensions import db
from models import Configuration, ConfigClass, SystemUserExtensionValue, User, UserConfigAccess
from client_app.data_structure import parse_data_structure

BASE_FIELDS = {'name', 'login', 'email', 'user_id', 'full_access', 'full_data_access',
               'is_system_owner', 'android_authorization', 'offer_pin', 'access_policy', 'system_user_id'}
SECRET_FIELDS = ('password', 'secret', 'token', 'credential', 'pin', 'hash', 'policy')


def _host():
    return sys.modules.get('app') or sys.modules.get('__main__')


def source_for(config_uid, class_name=None):
    if class_name not in (None, '_User'):
        return None
    key = (str(config_uid), class_name)
    cache = None
    if has_request_context():
        cache = g.setdefault('_system_user_sources', {})
        if key in cache:
            return cache[key]
    query = select(ConfigClass).join(Configuration).where(
        Configuration.uid == str(config_uid), ConfigClass.system_user_source.is_(True))
    if class_name is not None:
        query = query.where(ConfigClass.name == class_name)
    source = db.session.execute(query.order_by(ConfigClass.id).limit(1)).scalar_one_or_none()
    if cache is not None:
        cache[key] = source
    return source


def _actor(actor=None):
    if actor is not None:
        return actor
    resolver = getattr(_host(), '_resolve_request_user_optional', None)
    return resolver() if callable(resolver) and has_request_context() else None


def owner_id(source):
    return _host()._system_owner_id_for_user(source.config.user)


def selectable_fields(source):
    fields = parse_data_structure(source.data_structure or '').get('fields') or []
    return {f['name']: f for f in fields if f.get('name') and not f['name'].startswith('_')
            and f['name'].casefold() not in BASE_FIELDS
            and not any(word in f['name'].casefold() for word in SECRET_FIELDS)}


def validate_schema(data_structure):
    fields = parse_data_structure(data_structure or '').get('fields') or []
    for field in fields:
        name = str(field.get('name') or '').casefold()
        if name.startswith('_') or name in BASE_FIELDS or any(word in name for word in SECRET_FIELDS):
            raise ValueError(f'System or restricted field: {field.get("name")}')


def selection_indexes(source):
    allowed = selectable_fields(source)
    return {str(index.get('name')): str(index.get('keys'))
            for index in (source.indexes_json or [])
            if isinstance(index, dict) and index.get('name')
            and isinstance(index.get('keys'), str) and index.get('keys') in allowed
            and index.get('kind') == 'hash_index'}


def can_select(source, actor=None):
    actor = _actor(actor)
    host = _host()
    return bool(actor and host._user_in_owner_scope(actor, owner_id(source))
                and host.user_can_access_config(actor, source.config.uid))


def can_read(source, actor=None):
    actor = _actor(actor)
    return bool(can_select(source, actor) and _host().user_can_access_class(actor, source.config.uid, source.name))


def can_edit(source, actor=None):
    actor = _actor(actor)
    if not can_read(source, actor):
        return False
    host = _host()
    if host._user_is_config_scope_owner(actor, source.config) or bool(getattr(actor, 'full_data_access', False)):
        return True
    return any(row.visible and row.system_user_edit for row in host._assigned_profile_rows(actor, source.config_id, source.name))


def _eligible_users(source):
    owner = owner_id(source)
    config_id = source.config_id
    grants = select(UserConfigAccess.user_id).where(UserConfigAccess.config_id == config_id)
    return select(User).options(load_only(
        User.id, User.email, User.config_display_name, User.parent_user_id,
        User.system_node_id, User.system_identity_uid,
    )).where(or_(User.id == owner, User.parent_user_id == owner),
             or_(User.id.in_((owner, source.config.user_id)), User.id.in_(grants)))


def _rows(source):
    owner = owner_id(source)
    return db.session.execute(_eligible_users(source).add_columns(SystemUserExtensionValue).outerjoin(
        SystemUserExtensionValue, (SystemUserExtensionValue.owner_user_id == owner)
        & (SystemUserExtensionValue.config_id == source.config_id)
        & (SystemUserExtensionValue.identity_uid == User.system_identity_uid),
    ).order_by(User.email)).all()


def _record_data(source, user, extension):
    host = _host()
    uid = host._system_user_full_id(host._system_config_uid_for_owner(owner_id(source)), user)
    stored = extension.values_json if extension is not None else {}
    allowed = selectable_fields(source)
    data = {field: copy.deepcopy(stored[field]) for field in allowed if field in stored}
    data.update(_id=uid, system_user_id=uid, _class=source.name, name=user.config_display_name or user.email or '', login=user.email or '')
    fallback = str(data.get('full_name') or data['name'] or data['login'] or uid)
    if source.record_view and data.get('full_name', fallback):
        try:
            view = str(source.record_view).format_map(defaultdict(str, data)).strip()
        except (ValueError, KeyError, AttributeError, IndexError):
            view = ''
    else:
        view = ''
    data['_view'] = view or fallback
    return data


def _envelope(source, data):
    return {'_id': data['_id'].split('$')[-1], '_class': source.name,
            '_config_uid': source.config.uid, '_data': data}


def list_nodes(source, actor=None, *, select_only=False, q='', index_name='', index_value=None):
    actor = _actor(actor)
    if not (can_select(source, actor) if select_only else can_read(source, actor)):
        return []
    host = _host()
    needle = str(q or '').strip().casefold()
    if select_only and index_name:
        index_name = selection_indexes(source).get(index_name)
        if not index_name:
            return []
    out = []
    for user, extension in _rows(source):
        data = _record_data(source, user, extension)
        if index_name and index_value is not None and str(data.get(index_name.removeprefix('by_')) or '') != str(index_value):
            continue
        if not select_only and not host.user_can_access_node(actor, source.config.uid, source.name, data['_id'], data):
            continue
        if needle and needle not in ' '.join((str(data.get('_view') or ''), str(data.get('login') or ''))).casefold():
            continue
        if select_only:
            data = {k: data[k] for k in ('_id', '_class', '_view', 'system_user_id')}
        out.append(_envelope(source, data))
    out.sort(key=lambda row: row['_data']['_view'].casefold())
    return out


def _local_id(source, uid):
    raw = str(uid or '').strip()
    parts = raw.split('$')
    if len(parts) == 1:
        return raw
    if len(parts) == 3 and ((parts[0] == source.config.uid and parts[1] == source.name)
                            or (parts[0] == _host()._system_config_uid_for_owner(owner_id(source)) and parts[1] == '_User')):
        return parts[2]
    return ''


def get_node(source, uid, actor=None, *, select_only=False):
    local_id = _local_id(source, uid)
    if not local_id:
        return None
    return next((row for row in list_nodes(source, actor, select_only=select_only) if row['_id'] == local_id), None)


def _value(field, value):
    kind = str(field.get('type') or 'string').lower()
    if value is None:
        return '' if kind in ('string', 'str', 'text') else None
    if kind in ('string', 'str', 'text', 'date', 'datetime', 'node'):
        if not isinstance(value, str):
            raise ValueError(f"Invalid string for {field['name']}")
    elif kind in ('number', 'int', 'integer', 'float', 'decimal'):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"Invalid number for {field['name']}")
    elif kind in ('boolean', 'bool') and not isinstance(value, bool):
        raise ValueError(f"Invalid boolean for {field['name']}")
    elif kind in ('array', 'list') and not isinstance(value, list):
        raise ValueError(f"Invalid list for {field['name']}")
    elif kind in ('object', 'dict') and not isinstance(value, dict):
        raise ValueError(f"Invalid object for {field['name']}")
    return copy.deepcopy(value)


def save_node(source, uid, values, actor=None, *, commit=True):
    actor = _actor(actor)
    if not can_edit(source, actor):
        raise PermissionError('Forbidden')
    local_id = _local_id(source, uid)
    found = next(((u, v) for u, v in _rows(source) if _host()._system_user_local_id(u) == local_id), None)
    if not found:
        raise LookupError('Employee unavailable')
    user, extension = found
    _host()._ensure_system_user_identity(user)
    data = _record_data(source, user, extension)
    if not _host().user_can_access_node(actor, source.config.uid, source.name, data['_id'], data):
        raise PermissionError('Forbidden')
    allowed = selectable_fields(source)
    if not isinstance(values, dict):
        raise ValueError('Expected node data')
    if isinstance(values.get('_data'), dict):
        values = values['_data']
    updated = dict(extension.values_json or {}) if extension is not None else {}
    for key, value in values.items():
        if key in allowed:
            updated[key] = _value(allowed[key], value)
        elif key in ('_id', '_class', '_view', 'system_user_id') or key.startswith(('_created', '_updated')):
            continue
        elif key in ('name', 'login', 'system_user_id') and value == data.get(key):
            continue
        else:
            raise PermissionError(f'Field {key} is read-only or unavailable')
    prospective = dict(data, **updated)
    cache = _host()._acl_request_cache()
    cache.pop(('node_access', actor.id, str(source.config.uid), source.name, data['_id']), None)
    if not _host().user_can_access_node(actor, source.config.uid, source.name, data['_id'], prospective):
        raise PermissionError('Forbidden')
    if extension is None:
        extension = SystemUserExtensionValue(owner_user_id=owner_id(source), config_id=source.config_id,
                                             identity_uid=user.system_identity_uid)
        db.session.add(extension)
    extension.values_json = updated
    if commit:
        db.session.commit()
    else:
        db.session.flush()
    return get_node(source, data['_id'], actor)


def current_user_fields(config_uid, actor=None):
    actor = _actor(actor)
    source = source_for(config_uid)
    if not source or not can_select(source, actor):
        return {}
    found = next(((u, v) for u, v in _rows(source) if u.id == actor.id), None)
    return _record_data(source, *found) if found else {}


def mobile_snapshot(source, actor=None):
    actor = _actor(actor)
    if not can_select(source, actor):
        return {}
    indexes = {}
    for name, field in selection_indexes(source).items():
        values = defaultdict(list)
        for user, extension in _rows(source):
            data = _record_data(source, user, extension)
            values[str(data.get(field) or '')].append(data['_id'])
        indexes[name] = dict(values)
    return {
        'actor_id': _host()._system_user_full_id(_host()._system_config_uid_for_owner(owner_id(source)), actor),
        'can_edit': can_edit(source, actor),
        'fields': list(selectable_fields(source)),
        'options': list_nodes(source, actor, select_only=True),
        'records': list_nodes(source, actor),
        'option_indexes': indexes,
    }


def projection_classes(namespace, configuration):
    """Install the same _User source as a normal handler-facing Node class."""
    if configuration is None or configuration.is_system:
        return namespace
    source = next((cls for cls in configuration.classes if cls.name == '_User' and cls.system_user_source), None)
    if source:
        namespace['_User'] = projection_node_class(configuration.uid)
    return namespace


def projection_node_class(config_uid):
    from nodes import Node, AcceptRejected

    class _User(Node):
        _projection_config_uid = config_uid

        def __init__(self, node_id=None, config_uid=None):
            self._source = source_for(config_uid or self._projection_config_uid, '_User')
            row = get_node(self._source, node_id) if self._source else None
            if not row:
                raise AcceptRejected({'error': 'System user unavailable'}, status_code=403)
            self._set_row(row)

        def _set_row(self, row):
            self._id = row['_id']
            self._config_uid = row['_config_uid']
            self._schema_class_name = '_User'
            self._row = copy.deepcopy(row)

        @property
        def _data(self):
            return self._row['_data']

        @_data.setter
        def _data(self, values):
            self.update_data(values)

        def get_data(self):
            return copy.deepcopy(self._data)

        def to_dict(self):
            return copy.deepcopy(self._row)

        def get_view(self, default=''):
            return self._data.get('_view') or default

        def update_data(self, values, *, event_context=None):
            try:
                row = save_node(self._source, self._data['_id'], values)
                self._set_row(row)
            except (PermissionError, LookupError, ValueError) as exc:
                raise AcceptRejected({'error': str(exc)}, status_code=403) from exc

        def delete(self):
            raise AcceptRejected({'error': 'System users are managed in administration'}, status_code=403)

        @classmethod
        def get(cls, node_id, config_uid=None):
            try:
                return cls(node_id, config_uid)
            except AcceptRejected:
                return None

        @classmethod
        def get_all(cls, config_uid=None):
            source = source_for(config_uid or cls._projection_config_uid, '_User')
            result = {}
            if source:
                for row in list_nodes(source):
                    node = object.__new__(cls)
                    node._source = source
                    node._set_row(row)
                    result[node._data['_id']] = node
            return result

        @classmethod
        def get_all_data(cls, config_uid=None, limit=None):
            source = source_for(config_uid or cls._projection_config_uid, '_User')
            rows = list_nodes(source) if source else []
            return {row['_data']['_id']: row['_data'] for row in rows[:limit]}

        @classmethod
        def count(cls, config_uid=None):
            return len(cls.get_all_data(config_uid))

        @classmethod
        def find_ids_by_index(cls, index_name, value, config_uid=None, limit=None):
            source = source_for(config_uid or cls._projection_config_uid, '_User')
            rows = list_nodes(source, index_name=index_name, index_value=value) if source else []
            return [row['_data']['_id'] for row in rows[:limit]]

    return _User
