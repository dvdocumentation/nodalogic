"""Server-wide runtime settings shared by the web and mobile clients."""

import json
import os
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path
from urllib.parse import urlparse, urlunparse

from flask import current_app, g, has_app_context
from sqlalchemy.dialects.sqlite import insert

from extensions import db
from models import ServerSetting


# Key, Russian/English label, default, minimum, maximum. A zero AI limit
# delegates the choice to the selected model, as before.
NUMBER_SETTINGS = {
    'performance': [
        ('NODA_API_PAGE_MAX', 'Максимальный размер страницы API и старого API', 'Maximum API page and legacy list size', 2000, 1, 200000),
        ('NODA_API_SEARCH_SCAN_MAX', 'Лимит неиндексированного поиска и произвольных условий', 'Maximum unindexed and condition scan', 10000, 100, 1000000),
        ('NODA_API_ASYNC_BULK_THRESHOLD', 'Порог фонового импорта, узлов', 'Background import threshold, nodes', 2000, 100, 1000000),
        ('NODA_WEB_SECTION_PAGE_SIZE', 'Размер страницы веб-клиента', 'Web client page size', 50, 1, 2000),
    ],
    'semantic': [
        ('NODE_SEMANTIC_SCAN_ALL_LIMIT', 'Лимит полного пересчёта (0 — отключён)', 'Full rescoring limit (0 — disabled)', 0, 0, 200000),
        ('NODE_SEMANTIC_EXACT_SCAN_MAX_ITEMS', 'Лимит точного поиска по векторам', 'Exact vector scan limit', 5000, 0, 200000),
    ],
    'jobs': [
        ('NODA_BACKGROUND_WORKERS', 'Параллельные фоновые задачи', 'Concurrent background jobs', 2, 1, 8),
        ('NODA_BACKGROUND_QUEUE_MAX', 'Длина очереди', 'Queue size', 32, 1, 10000),
        ('NODA_JOB_MEMORY_MB', 'Память задачи, МБ (0 — без ограничения)', 'Job memory, MB (0 — unlimited)', 1024, 0, 1048576),
        ('NODA_JOB_TIMEOUT_SECONDS', 'Время выполнения, с (0 — без ограничения)', 'Job timeout, s (0 — unlimited)', 7200, 0, 604800),
        ('NODA_BACKGROUND_JOB_TTL', 'Время хранения результата, с', 'Job result retention, s', 86400, 300, 2592000),
        ('NODA_JOB_RESULT_MAX_BYTES', 'Максимальный размер результата, байт', 'Maximum result size, bytes', 2097152, 65536, 1073741824),
        ('NODA_JOB_CANCEL_GRACE_SECONDS', 'Ожидание отмены, с', 'Cancellation grace, s', 10, 1, 3600),
        ('NODA_JOB_TRACE_AFTER_SECONDS', 'Диагностика долгой задачи, с (0 — выключена)', 'Long job tracing, s (0 — disabled)', 0, 0, 604800),
        ('NODA_REACTIVE_WORKERS', 'Потоки Reactive', 'Reactive workers', 2, 1, 4),
        ('NODA_SWARM_WORKERS', 'Потоки Swarm (0 — автоматически)', 'Swarm workers (0 — automatic)', 0, 0, 256),
    ],
    'ai': [
        ('NODA_AI_CONTEXT_TOKENS', 'Контекст локальной модели (0 — автоматически)', 'Local model context (0 — automatic)', 0, 0, 262144),
        ('NODA_AI_MAX_OUTPUT_TOKENS', 'Максимум токенов ответа (0 — автоматически)', 'Maximum output tokens (0 — automatic)', 0, 0, 262144),
        ('NGENIE_RESOLVE_CANDIDATE_LIMIT', 'Лимит кандидатов nGenie', 'nGenie candidate limit', 10, 1, 50),
        ('NODA_AI_UPLOAD_MAX_BYTES', 'Максимальный размер файла модели, байт', 'Maximum model file size, bytes', 12 * 1024**3, 1048576, 100 * 1024**3),
    ],
}
NUMBER_DEFINITIONS = {field[0]: field for fields in NUMBER_SETTINGS.values() for field in fields}
ALIASES = {'NODA_LEGACY_GET_ALL_MAX_ROWS': 'NODA_API_PAGE_MAX',
           'NODA_API_CONDITION_SCAN_MAX_ROWS': 'NODA_API_SEARCH_SCAN_MAX'}
S3_KEYS = ('NODA_S3_ENDPOINT', 'NODA_S3_BUCKET', 'AWS_REGION', 'NODA_S3_ADDRESSING_STYLE')
S3_DEFAULTS = dict(zip(S3_KEYS, ('', '', 'ru1', 'auto')))
AI_TEXT_KEYS = ('NGENIE_VISION_API_URL', 'NGENIE_VISION_MODEL')
STARTUP_KEYS = set(S3_KEYS) | {f[0] for f in NUMBER_SETTINGS['jobs']} | {
    'NODA_BACKGROUND_MODE', 'NODE_SEMANTIC_MODEL_PRELOAD'}
_STARTUP_VALUES = {}
_ORIGINAL_STARTUP_ENV = {}
_RUNTIME_DB_PATH = None


def _stored_values():
    if not has_app_context() or 'sqlalchemy' not in current_app.extensions:
        if _RUNTIME_DB_PATH is not None and _RUNTIME_DB_PATH.is_file():
            try:
                with closing(sqlite3.connect(_RUNTIME_DB_PATH.as_uri() + '?mode=ro', uri=True)) as conn:
                    return dict(conn.execute('SELECT key,value FROM server_setting'))
            except sqlite3.OperationalError as exc:
                if 'no such table' not in str(exc):
                    raise
        return _STARTUP_VALUES
    if '_server_runtime_settings' not in g:
        g._server_runtime_settings = dict(db.session.query(ServerSetting.key, ServerSetting.value).all())
    return g._server_runtime_settings


def setting(key, default=''):
    key = ALIASES.get(key, key)
    stored = _stored_values()
    if key in stored:
        return stored[key]
    env_value = _ORIGINAL_STARTUP_ENV.get(key, os.environ.get(key))
    if env_value not in (None, ''):
        return env_value
    for alias, canonical in ALIASES.items():
        if canonical == key and os.environ.get(alias):
            return os.environ[alias]
    return default


def number_setting(key):
    key = ALIASES.get(key, key)
    _, _, _, default, low, high = NUMBER_DEFINITIONS[key]
    try:
        value = int(setting(key, default))
    except (ValueError, TypeError):
        value = default
    return max(low, min(high, value))


def save_settings(values):
    for key, value in values.items():
        if value is None:
            db.session.query(ServerSetting).filter_by(key=key).delete()
            continue
        stmt = insert(ServerSetting).values(key=key, value=str(value))
        db.session.execute(stmt.on_conflict_do_update(index_elements=['key'], set_={'value': str(value)}))
    db.session.commit()
    g.pop('_server_runtime_settings', None)


def validate_numbers(tab, form):
    values = {}
    for key, ru, en, _, low, high in NUMBER_SETTINGS[tab]:
        raw = str(form.get(key, '')).strip()
        if not raw:
            values[key] = None
            continue
        try:
            value = int(raw)
        except (ValueError, TypeError):
            raise ValueError(f'{ru}: требуется целое число') from None
        if not low <= value <= high or (key == 'NODA_AI_CONTEXT_TOKENS' and 0 < value < 256):
            raise ValueError(f'{ru}: допустимый диапазон {low}–{high}')
        values[key] = value
    return values


def startup_settings():
    """Load persisted startup options before the S3 client and pools exist."""
    global _RUNTIME_DB_PATH
    path = Path(__file__).resolve().parent / 'instance' / 'db.sqlite'
    _RUNTIME_DB_PATH = path
    if path.is_file():
        try:
            with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as conn:
                _STARTUP_VALUES.update(conn.execute('SELECT key,value FROM server_setting'))
        except sqlite3.OperationalError as exc:
            if 'no such table' not in str(exc):
                raise
    _STARTUP_VALUES.update(s3_profile().get("settings", {}))
    for key in STARTUP_KEYS:
        if key in _STARTUP_VALUES:
            _ORIGINAL_STARTUP_ENV.setdefault(key, os.environ.get(key))
            os.environ[key] = _STARTUP_VALUES[key]


def _s3_secret_path():
    root = Path(current_app.instance_path) if has_app_context() else Path(__file__).resolve().parent / 'instance'
    return root / 'server_s3_credentials.json'


def s3_profile():
    path = _s3_secret_path()
    if not path.is_file():
        return {}
    return json.loads(path.read_text(encoding='utf-8'))


def s3_credentials():
    return s3_profile().get('credentials', {})


def s3_settings():
    profile = s3_profile().get('settings', {})
    return {key: profile.get(key, os.environ.get(key, default)) for key, default in S3_DEFAULTS.items()}


def save_s3_profile(values, access, secret, token, clear=False):
    path = _s3_secret_path()
    credentials = s3_credentials()
    if clear:
        credentials = {}
    elif access or secret or token:
        if not access or not secret:
            raise ValueError('Укажите Access Key ID и Secret Access Key вместе')
        credentials = dict(aws_access_key_id=access, aws_secret_access_key=secret,
                           **({'aws_session_token': token} if token else {}))
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix='.s3-', dir=path.parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as file:
            json.dump(dict(settings=values, credentials=credentials), file)
            file.flush()
            os.fsync(file.fileno())
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def validate_s3(form):
    values = {key: str(form.get(key, '')).strip() for key in S3_KEYS}
    endpoint = values['NODA_S3_ENDPOINT'].rstrip('/')
    if endpoint:
        url = urlparse(endpoint)
        if url.scheme not in ('http', 'https') or not url.netloc or url.username or url.password or url.query or url.fragment:
            raise ValueError('Укажите корректный HTTP(S) endpoint S3')
    values['NODA_S3_ENDPOINT'] = endpoint
    if bool(endpoint) != bool(values['NODA_S3_BUCKET']):
        raise ValueError('Endpoint и имя бакета задаются вместе')
    values['AWS_REGION'] = values['AWS_REGION'] or 'ru1'
    values['NODA_S3_ADDRESSING_STYLE'] = values['NODA_S3_ADDRESSING_STYLE'] or 'auto'
    if values['NODA_S3_ADDRESSING_STYLE'] not in ('auto', 'path', 'virtual'):
        raise ValueError('Укажите регион и способ адресации')
    return values


def s3_public_url(endpoint, bucket, object_key):
    if os.environ.get('NODA_S3_ADDRESSING_STYLE') == 'virtual':
        url = urlparse(endpoint)
        return urlunparse(url._replace(netloc=bucket + '.' + url.netloc,
                                      path=url.path.rstrip('/') + '/' + str(object_key).lstrip('/')))
    return f"{endpoint.rstrip('/')}/{bucket.strip('/')}/{str(object_key).lstrip('/')}"


def client_extensions_enabled():
    if not has_app_context() or 'sqlalchemy' not in current_app.extensions:
        return True
    return _stored_values().get('client_extensions_enabled', '1') == '1'


def set_client_extensions_enabled(enabled):
    save_settings({'client_extensions_enabled': '1' if enabled else '0'})


def extension_data(payload):
    if not isinstance(payload, dict):
        return {}
    return payload['_data'] if isinstance(payload.get('_data'), dict) else payload


def extension_metadata(payload):
    return {key: value for key, value in extension_data(payload).items()
            if isinstance(key, str) and key.startswith('_extension_')}


def extension_metadata_changed(payload, stored):
    previous = extension_metadata(stored)
    return any(key not in previous or previous[key] != value
               for key, value in extension_metadata(payload).items())
