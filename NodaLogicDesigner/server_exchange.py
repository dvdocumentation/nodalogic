"""Durable node exchange. The change journal and inbox share the node database."""

import copy
import hashlib
import hmac
from ipaddress import ip_address, ip_network
import json
import pickle
import re
import secrets
import sqlite3
import threading
import time
from contextlib import closing, contextmanager, nullcontext
from pathlib import Path
from urllib.parse import urlsplit

import requests

import nodes


RECEIVE_PATH = '/api/server-exchange/v1/messages'
MAX_MESSAGE = 2 * 1024 * 1024
ID_PATTERN = re.compile(r'[A-Za-z0-9_-]{1,128}\Z')
CLASS_PATTERN = re.compile(r'[A-Za-z_][A-Za-z0-9_]{0,127}\Z')
RESERVED = {'_exchange', '_version', '_exchange_owner', '_id', '_class', '_config_uid'}
LAN_NETWORKS = tuple(ip_network(cidr) for cidr in ('10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16', 'fc00::/7'))


class ExchangeError(ValueError):
    pass


class ConcurrentWrite(RuntimeError):
    pass


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(',', ':'), sort_keys=True)


def object_data(raw):
    record = pickle.loads(raw) if raw is not None else {}
    return {key: value for key, value in (record.get('_data') or {}).items() if key not in RESERVED}


@contextmanager
def transaction(conn):
    conn.execute('BEGIN IMMEDIATE')
    try:
        yield
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def connect(path):
    conn = sqlite3.connect(path, timeout=15, isolation_level=None)
    conn.row_factory = sqlite3.Row
    return conn


def node_table(conn):
    return '"' + nodes.Node._atomic_sqlite_table(conn).replace('"', '""') + '"'


def signed(key, sender, target, body):
    prefix = f'noda-exchange-v1\n{sender}\n{target}\n'.encode('ascii')
    return hmac.new(key.encode('utf-8'), prefix + body, hashlib.sha256).hexdigest()


def permits_plain_http(host):
    if host == 'localhost':
        return True
    try:
        address = ip_address(host)
    except ValueError:
        return False
    address = getattr(address, 'ipv4_mapped', None) or address
    return address.is_loopback or any(address in network for network in LAN_NETWORKS)


def peer_url(value):
    value = value.strip().rstrip('/')
    parts = urlsplit(value)
    if (parts.scheme not in {'http', 'https'} or not parts.hostname or parts.path
            or parts.username is not None or parts.query or parts.fragment or any(c.isspace() for c in value)):
        raise ExchangeError('Укажите адрес сервера с http:// или https://, без пути и параметров.')
    if parts.scheme == 'http' and not permits_plain_http(parts.hostname):
        raise ExchangeError('HTTP доступен для localhost и IP-адресов локальной сети. Для других адресов укажите HTTPS.')
    try:
        parts.port
    except ValueError as exc:
        raise ExchangeError('Некорректный порт сервера.') from exc
    return value


def make_handler(rules):
    return '# Условия регистрации. Используются те же функции, что и в RLS.\nresult = _rls_matches(data, ' + repr(rules) + ')\n'


def run_registration_handler(code, cfg, cls, node, data, evaluate, helpers):
    data = copy.deepcopy(data)
    scope = dict(data=data, _data=data, config_uid=cfg, class_name=cls,
                 node_id=node, _id=node, profile='', _system_user=None,
                 result=None, allow=None, deny=None)
    scope.update(helpers, _rls_matches=evaluate)
    scope['__builtins__'] = {fn.__name__: fn for fn in (str, int, float, bool, len, any, all, min, max, sum)}
    exec(compile(code, '<registration>', 'exec') if isinstance(code, str) else code, scope)
    if scope['deny'] is True:
        return False
    if scope['allow'] is True:
        return True
    if scope['result'] is None:
        raise ExchangeError('Обработчик регистрации должен установить result.')
    return bool(scope['result'])


SETTINGS = """
CREATE TABLE IF NOT EXISTS identity (id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS peer (
    id TEXT PRIMARY KEY, label TEXT NOT NULL, url TEXT NOT NULL, secret TEXT NOT NULL,
    enabled INTEGER NOT NULL, last_ok REAL, last_error TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS route (
    peer TEXT NOT NULL, cfg TEXT NOT NULL, cls TEXT NOT NULL, remote_cfg TEXT NOT NULL, outgoing INTEGER NOT NULL,
    incoming INTEGER NOT NULL, proposals INTEGER NOT NULL, mode TEXT NOT NULL,
    rules TEXT NOT NULL, handler TEXT NOT NULL, scan TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (peer,cfg,cls), UNIQUE (peer,remote_cfg,cls)
);
CREATE TABLE IF NOT EXISTS peer_options (
    id TEXT PRIMARY KEY, receive INTEGER NOT NULL DEFAULT 0,
    proposals INTEGER NOT NULL DEFAULT 0, removed INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS incoming_binding (
    peer TEXT NOT NULL, cfg TEXT NOT NULL, cls TEXT NOT NULL, remote_cfg TEXT NOT NULL,
    PRIMARY KEY (peer,cfg,cls), UNIQUE (peer,remote_cfg,cls)
);
CREATE TABLE IF NOT EXISTS retired_class (
    cfg TEXT NOT NULL, cls TEXT NOT NULL, PRIMARY KEY (cfg,cls)
);
CREATE TABLE IF NOT EXISTS contract_route (
    contract TEXT NOT NULL, cfg TEXT NOT NULL, cls TEXT NOT NULL,
    signature TEXT NOT NULL, ref TEXT NOT NULL, scan TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (contract,cfg,cls)
);
"""

QUEUE_TABLES = {'registration': 'exchange_changes', 'delivery': 'exchange_delivery'}

PEER_INFO = '''SELECT p.*, COALESCE(o.receive,0) AS receive, COALESCE(o.proposals,0) AS proposals,
    COALESCE(o.removed,0) AS removed FROM peer p LEFT JOIN peer_options o ON p.id=o.id'''

JOURNAL = """
CREATE TABLE IF NOT EXISTS exchange_settings (id TEXT PRIMARY KEY, applying INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS exchange_state (
    node TEXT PRIMARY KEY, owner TEXT NOT NULL, version INTEGER NOT NULL,
    status TEXT NOT NULL, canonical BLOB, last_sequence INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS exchange_changes (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, node TEXT NOT NULL, owner TEXT NOT NULL,
    version INTEGER NOT NULL, op TEXT NOT NULL, raw BLOB, target TEXT,
    attempts INTEGER NOT NULL DEFAULT 0, due REAL NOT NULL DEFAULT 0, error TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS exchange_changes_node ON exchange_changes(node,seq);
CREATE TABLE IF NOT EXISTS exchange_membership (
    peer TEXT NOT NULL, node TEXT NOT NULL, present INTEGER NOT NULL, PRIMARY KEY (peer,node)
);
CREATE INDEX IF NOT EXISTS exchange_membership_node ON exchange_membership(node,peer);
CREATE TABLE IF NOT EXISTS exchange_delivery (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, peer TEXT NOT NULL,
    node TEXT NOT NULL, body TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
    due REAL NOT NULL DEFAULT 0, error TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS exchange_delivery_node ON exchange_delivery(peer,node,seq);
CREATE TABLE IF NOT EXISTS exchange_contract_ready (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, contract TEXT NOT NULL, node TEXT NOT NULL,
    signature TEXT NOT NULL, object_id TEXT NOT NULL, version TEXT NOT NULL, body TEXT NOT NULL,
    UNIQUE (contract,node)
);
CREATE INDEX IF NOT EXISTS exchange_contract_ready_page ON exchange_contract_ready(contract,signature,seq);
CREATE TABLE IF NOT EXISTS exchange_inbox (
    peer TEXT NOT NULL, id TEXT NOT NULL, digest TEXT NOT NULL, outcome TEXT NOT NULL,
    PRIMARY KEY (peer,id)
);
CREATE TABLE IF NOT EXISTS exchange_conflict (
    id TEXT PRIMARY KEY, peer TEXT NOT NULL, node TEXT NOT NULL, reason TEXT NOT NULL,
    proposed TEXT NOT NULL, current TEXT NOT NULL, created REAL NOT NULL,
    resolved TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS exchange_conflict_node ON exchange_conflict(node,resolved);
CREATE TABLE IF NOT EXISTS exchange_proposal_chain (
    node TEXT PRIMARY KEY, peer TEXT NOT NULL, base INTEGER NOT NULL,
    accepted_version INTEGER NOT NULL, last_sequence INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS exchange_return_registered (
    peer TEXT NOT NULL, node TEXT NOT NULL, base INTEGER NOT NULL, fingerprint TEXT NOT NULL,
    PRIMARY KEY (peer,node)
);
"""


def install(conn, server_id):
    table = node_table(conn)
    conn.executescript(JOURNAL)
    with transaction(conn):
        conn.execute('INSERT OR IGNORE INTO exchange_settings(id) VALUES (?)', (server_id,))
        if conn.execute('SELECT id FROM exchange_settings').fetchone()[0] != server_id:
            raise ExchangeError('Хранилище обмена принадлежит другому серверу.')
        for action in ('INSERT', 'UPDATE', 'DELETE'):
            deleted = action == 'DELETE'
            row = 'OLD' if deleted else 'NEW'
            status = 'delete' if deleted else 'upsert'
            raw = 'NULL' if deleted else 'NEW.value'
            conn.execute(f"""
                CREATE TRIGGER IF NOT EXISTS exchange_capture_{action.lower()}
                AFTER {action} ON {table}
                WHEN (SELECT applying FROM exchange_settings) = 0
                BEGIN
                    INSERT INTO exchange_state(node,owner,version,status,canonical)
                    VALUES ({row}.key,(SELECT id FROM exchange_settings),1,'{status}',{raw})
                    ON CONFLICT(node) DO UPDATE SET
                        version=version+1,status=excluded.status,canonical=excluded.canonical
                        WHERE owner=(SELECT id FROM exchange_settings);
                    INSERT INTO exchange_changes(node,owner,version,op,raw)
                    SELECT node,owner,version,'{status}',{raw} FROM exchange_state WHERE node={row}.key;
                END
            """)


class Exchange:
    def __init__(self, path, resolve, evaluate, helpers, generate=make_handler, contract_specs=None, contract_payload=None):
        self.path = Path(path)
        self.resolve = resolve
        self.evaluate = evaluate
        self.helpers = helpers
        self.generate = generate
        self.contract_specs = contract_specs
        self.contract_payload = contract_payload
        self.tracked = set()
        self.refresh_at = 0
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(connect(self.path)) as conn:
            conn.executescript(SETTINGS)
            with transaction(conn):
                row = conn.execute('SELECT id FROM identity').fetchone()
                self.id = row[0] if row else secrets.token_hex(16)
                if row is None:
                    conn.execute('INSERT INTO identity VALUES (?)', (self.id,))

    def save_peer(self, peer, label, url, key, enabled, *, creating=None, receive=False, proposals=False):
        if peer == self.id:
            raise ExchangeError('Введён ID этого сервера. Скопируйте ID со страницы «Серверный обмен» на другом сервере.')
        if not ID_PATTERN.fullmatch(peer) or (creating is True and not re.fullmatch(r'[0-9a-f]{32}', peer)):
            raise ExchangeError('Скопируйте ID другого сервера с его страницы «Серверный обмен».')
        url = peer_url(url)
        with closing(connect(self.path)) as conn, transaction(conn):
            old = conn.execute(PEER_INFO + ' WHERE p.id=?', (peer,)).fetchone()
            if old and old['removed']:
                raise ExchangeError('Это подключение в списке удалённых. Сначала восстановите его.')
            if creating is True and old:
                raise ExchangeError('Сервер с этим ID уже есть в списке. Откройте его и нажмите «Сохранить сервер».')
            if creating is False and not old:
                raise ExchangeError('Сервер не найден. Добавьте его заново.')
            key = key.strip() or (old['secret'] if old else '')
            if not re.fullmatch(r'[A-Za-z0-9_-]{43,128}', key):
                raise ExchangeError('Сгенерируйте общий ключ на одном сервере и вставьте тот же ключ на втором.')
            if old and old['url'] != url and key == old['secret']:
                raise ExchangeError('При смене адреса задайте новый общий ключ на обоих серверах.')
            conn.execute('''INSERT INTO peer(id,label,url,secret,enabled) VALUES (?,?,?,?,?)
                ON CONFLICT(id) DO UPDATE SET label=excluded.label,url=excluded.url,
                secret=excluded.secret,enabled=excluded.enabled''', (peer, label[:100], url, key, int(enabled)))
            conn.execute('INSERT OR REPLACE INTO peer_options VALUES (?,?,?,0)', (peer, int(receive), int(proposals)))

    def remove_peer(self, peer, removed):
        # Keep the pairing, rules and messages for restoration, with transport paused.
        with closing(connect(self.path)) as conn, transaction(conn):
            if not conn.execute('UPDATE peer SET enabled=0 WHERE id=?', (peer,)).rowcount:
                raise ExchangeError('Сервер не найден.')
            conn.execute('''INSERT INTO peer_options(id,removed) VALUES (?,?)
                ON CONFLICT(id) DO UPDATE SET removed=excluded.removed''', (peer, int(removed)))

    def peer(self, peer):
        with closing(connect(self.path)) as conn:
            return conn.execute(PEER_INFO + ' WHERE p.id=?', (peer,)).fetchone()

    def rule(self, peer, cfg, cls):
        with closing(connect(self.path)) as conn:
            return conn.execute('SELECT * FROM route WHERE peer=? AND cfg=? AND cls=?', (peer, cfg, cls)).fetchone()

    def classes(self, include_retired=False, include_contracts=True):
        sql = 'SELECT cfg,cls FROM route UNION SELECT cfg,cls FROM incoming_binding'
        if include_contracts:
            sql += ' UNION SELECT cfg,cls FROM contract_route'
        if include_retired:
            sql += ' UNION SELECT cfg,cls FROM retired_class'
        with closing(connect(self.path)) as conn:
            return [tuple(row) for row in conn.execute(sql + ' ORDER BY cfg,cls')]

    @staticmethod
    def ensure_mapping(conn, peer, cfg, remote_cfg):
        for table in ('route', 'incoming_binding'):
            collision = conn.execute(f'''SELECT 1 FROM {table} WHERE peer=? AND
                ((cfg=? AND remote_cfg<>?) OR (cfg<>? AND remote_cfg=?))''',
                                     (peer, cfg, remote_cfg, cfg, remote_cfg)).fetchone()
            if collision:
                raise ExchangeError('У этой пары серверов уже настроено другое сопоставление UID конфигураций.')

    def location(self, cfg, cls):
        if not ID_PATTERN.fullmatch(cfg) or not CLASS_PATTERN.fullmatch(cls):
            raise ExchangeError('Некорректный идентификатор конфигурации или класса.')
        return Path(nodes.STORAGE_BASE_PATH) / f'{cls}_{cfg}.sqlite'

    def save_rule(self, peer, cfg, cls, outgoing, incoming, proposals, mode, rules, handler, remote_cfg=''):
        item = self.peer(peer)
        if item is None or item['removed']:
            raise ExchangeError('Сначала добавьте сервер.')
        if mode not in {'all', 'table', 'python'}:
            raise ExchangeError('Неизвестный режим регистрации.')
        if mode == 'all':
            rules = []
        if not isinstance(rules, list) or len(rules) > 100:
            raise ExchangeError('Условия должны быть списком строк таблицы.')
        if mode == 'table' and not rules:
            mode = 'all'
        for row in rules:
            if (not isinstance(row, dict) or not isinstance(row.get('field'), str) or not row['field'].strip()
                    or row.get('op', 'in') not in {'=', '!=', 'in', 'not_in'}
                    or row.get('value_type', 'string') not in {'string', 'number', 'boolean', 'date', 'node'}
                    or not isinstance(row.get('values'), list) or not row['values']):
                raise ExchangeError('Для каждого условия задайте поле, оператор, тип и значения.')
        if mode == 'python':
            handler = handler.strip() or self.generate(rules)
            compile(handler, '<exchange registration>', 'exec')
        path = self.location(cfg, cls)
        if not remote_cfg:
            with closing(connect(self.path)) as settings:
                mapping = settings.execute('''SELECT remote_cfg FROM route WHERE peer=? AND cfg=?
                    UNION SELECT remote_cfg FROM incoming_binding WHERE peer=? AND cfg=? LIMIT 1''',
                                           (peer, cfg, peer, cfg)).fetchone()
            remote_cfg = mapping[0] if mapping else cfg
        self.location(remote_cfg, cls)
        with self.resolve(cfg, cls) as node_class:
            node_class._bulk_ensure_storage(cfg)
        with closing(connect(path)) as conn:
            install(conn, self.id)
        with closing(connect(self.path)) as conn, transaction(conn):
            self.ensure_mapping(conn, peer, cfg, remote_cfg)
            conn.execute('''INSERT INTO route VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(peer,cfg,cls) DO UPDATE SET
                outgoing=excluded.outgoing,incoming=excluded.incoming,proposals=excluded.proposals,
                mode=excluded.mode,rules=excluded.rules,handler=excluded.handler,scan=excluded.scan''', (
                peer, cfg, cls, remote_cfg, int(outgoing), int(incoming), int(proposals), mode, encode(rules), handler,
                secrets.token_hex(16)))
        self.tracked.add((cfg, cls))

    def clear_handler(self, peer, cfg, cls):
        with closing(connect(self.path)) as conn, transaction(conn):
            rule = conn.execute('SELECT mode,rules FROM route WHERE peer=? AND cfg=? AND cls=?', (peer, cfg, cls)).fetchone()
            if rule is None:
                raise ExchangeError('Правило не найдено.')
            mode = rule['mode']
            if mode == 'python':
                mode = 'table' if json.loads(rule['rules']) else 'all'
            conn.execute('UPDATE route SET handler=?,mode=?,scan=? WHERE peer=? AND cfg=? AND cls=?',
                         ('', mode, secrets.token_hex(16), peer, cfg, cls))

    def remove_rule(self, peer, cfg, cls):
        path = self.location(cfg, cls)
        guard = self.delivery_gate(path) if path.is_file() else nullcontext()
        with guard:
            with closing(connect(self.path)) as settings, transaction(settings):
                if not settings.execute('DELETE FROM route WHERE peer=? AND cfg=? AND cls=?', (peer, cfg, cls)).rowcount:
                    raise ExchangeError('Правило не найдено.')
                # The class still has capture triggers and version history. Drain its journal.
                if path.is_file():
                    settings.execute('INSERT OR IGNORE INTO retired_class VALUES (?,?)', (cfg, cls))
            if not path.is_file():
                return
            with closing(connect(path)) as conn, transaction(conn):
                conn.execute('DELETE FROM exchange_changes WHERE target=?', (peer,))
                conn.execute('DELETE FROM exchange_delivery WHERE peer=?', (peer,))
                # Preserve history, but force reconciliation if this rule is added again.
                conn.execute('UPDATE exchange_membership SET present=2 WHERE peer=?', (peer,))

    def metadata(self, cfg, cls, node):
        now = time.monotonic()
        if now >= self.refresh_at:
            self.tracked = set(self.classes(include_contracts=False))
            self.refresh_at = now + 5
        if (cfg, cls) not in self.tracked:
            return {}
        path = self.location(cfg, cls)
        if not path.is_file():
            return {}
        with closing(connect(path)) as conn:
            row = conn.execute('SELECT owner,version FROM exchange_state WHERE node=?', (node,)).fetchone()
            return {'_exchange_owner': row['owner'], '_version': row['version']} if row else {}

    def sync_contract_rules(self, log):
        if not self.contract_specs:
            return
        desired = self.contract_specs()
        with closing(connect(self.path)) as settings:
            existing = {(row['contract'], row['cfg'], row['cls']): row['signature']
                        for row in settings.execute('SELECT * FROM contract_route')}
        ready = set()
        for key, (signature, ref) in desired.items():
            contract, cfg, cls = key
            if existing.get(key) == signature:
                continue
            try:
                path = self.location(cfg, cls)
                if not path.is_file():
                    continue
                if (cfg, cls) not in ready:
                    with closing(connect(path)) as conn:
                        install(conn, self.id)
                        with transaction(conn):
                            for action in ('insert', 'update', 'delete'):
                                conn.execute(f'DROP TRIGGER IF EXISTS trg_noda_contract_changes_v2_{action}')
                    ready.add((cfg, cls))
            except (ExchangeError, sqlite3.Error):
                log.exception('Could not prepare registration for contract %s (%s / %s)', contract, cfg, cls)
                continue
            with closing(connect(self.path)) as settings, transaction(settings):
                settings.execute('INSERT OR REPLACE INTO contract_route VALUES (?,?,?,?,?,?)',
                                 (contract, cfg, cls, signature, encode(ref), secrets.token_hex(16)))
        for contract, cfg, cls in existing.keys() - desired.keys():
            path = self.location(cfg, cls)
            with closing(connect(self.path)) as settings, transaction(settings):
                settings.execute('DELETE FROM contract_route WHERE contract=? AND cfg=? AND cls=?', (contract, cfg, cls))
                if path.is_file():
                    settings.execute('INSERT OR IGNORE INTO retired_class VALUES (?,?)', (cfg, cls))
            if path.is_file():
                with closing(connect(path)) as conn:
                    conn.execute('DELETE FROM exchange_contract_ready WHERE contract=?', (contract,))

    def rescan_contracts(self, conn, cfg, cls):
        with closing(connect(self.path)) as settings:
            scans = settings.execute("SELECT contract,scan FROM contract_route WHERE cfg=? AND cls=? AND scan<>''", (cfg, cls)).fetchall()
        if not scans:
            return
        table = node_table(conn)
        advanced = []
        for uid, scan in scans:
            token, _, after = scan.partition(':')
            with transaction(conn):
                rows = conn.execute(f'SELECT key FROM {table} WHERE key>? ORDER BY key LIMIT 500', (after,)).fetchall()
                last = rows[-1][0] if rows else after
                if rows:
                    conn.execute(f'''INSERT INTO exchange_changes(node,owner,version,op,raw,target)
                        SELECT n.key,COALESCE(s.owner,?),COALESCE(s.version,1),'upsert',n.value,?
                        FROM {table} n LEFT JOIN exchange_state s ON s.node=n.key
                        WHERE n.key>? AND n.key<=? ORDER BY n.key''', (self.id, '@contract:' + uid, after, last))
            advanced.append((f'{token}:{last}' if len(rows) == 500 else '', cfg, cls, uid, scan))
        with closing(connect(self.path)) as settings, transaction(settings):
            settings.executemany('UPDATE contract_route SET scan=? WHERE cfg=? AND cls=? AND contract=? AND scan=?', advanced)

    def plan_contracts(self, cfg, cls, change):
        target = change['target']
        if not self.contract_payload or (target and target != '@contracts' and not target.startswith('@contract:')):
            return []
        with closing(connect(self.path)) as settings:
            query = 'SELECT contract,signature,ref FROM contract_route WHERE cfg=? AND cls=?'
            values = [cfg, cls]
            if target and target.startswith('@contract:'):
                query += ' AND contract=?'
                values.append(target[len('@contract:'):])
            routes = settings.execute(query, values).fetchall()
        if not routes:
            return []
        record = pickle.loads(change['raw']) if change['raw'] is not None and change['op'] == 'upsert' else None
        return [(uid, sig, self.contract_payload(record, json.loads(ref)) if record is not None else None)
                for uid, sig, ref in routes]

    @staticmethod
    def register_contract_items(conn, node, plan):
        for uid, signature, item in plan:
            if item is None:
                conn.execute('DELETE FROM exchange_contract_ready WHERE contract=? AND node=?', (uid, node))
                continue
            object_id, version, body = item
            existing = conn.execute('SELECT signature,version FROM exchange_contract_ready WHERE contract=? AND node=?',
                                    (uid, node)).fetchone()
            if not existing or tuple(existing) != (signature, version):
                conn.execute('''INSERT OR REPLACE INTO exchange_contract_ready(contract,node,signature,object_id,version,body)
                    VALUES (?,?,?,?,?,?)''', (uid, node, signature, object_id, version, body))

    def rescan(self, conn, cfg, cls):
        # A saved rule requests a durable scan. If the worker exits between the two
        # commits it repeats the scan. A scan only sends changes in membership.
        with closing(connect(self.path)) as settings:
            scans = settings.execute("SELECT peer,scan,outgoing FROM route WHERE cfg=? AND cls=? AND scan<>''", (cfg, cls)).fetchall()
        if not scans:
            return
        with transaction(conn):
            table = node_table(conn)
            conn.execute(f'''INSERT OR IGNORE INTO exchange_state(node,owner,version,status,canonical)
                SELECT key,?,1,'upsert',value FROM {table}''', (self.id,))
            conn.executemany('''INSERT INTO exchange_changes(node,owner,version,op,raw,target)
                SELECT s.node,s.owner,s.version,s.status,s.canonical,? FROM exchange_state s
                WHERE s.owner=? AND (s.status='upsert' OR (? AND s.status='delete' AND EXISTS (
                    SELECT 1 FROM exchange_membership m WHERE m.peer=? AND m.node=s.node AND m.present=2
                )))''', [(peer, self.id, outgoing, peer) for peer, _, outgoing in scans])
            conn.executemany(f'''INSERT INTO exchange_changes(node,owner,version,op,raw,target)
                SELECT s.node,s.owner,s.version,'upsert',n.value,?
                FROM exchange_state s JOIN {table} n ON n.key=s.node
                WHERE ? AND s.owner=? AND s.status='upsert' AND n.value<>s.canonical
                  AND NOT EXISTS (SELECT 1 FROM exchange_changes c WHERE c.node=s.node AND c.raw=n.value)''',
                             [(peer, outgoing, peer) for peer, _, outgoing in scans])
        with closing(connect(self.path)) as settings, transaction(settings):
            settings.executemany("UPDATE route SET scan='' WHERE cfg=? AND cls=? AND peer=? AND scan=?",
                                 [(cfg, cls, peer, scan) for peer, scan, _ in scans])

    def matches(self, route, cfg, cls, node, data):
        if route['mode'] == 'all':
            return True
        if route['mode'] == 'table':
            return self.evaluate(data, json.loads(route['rules']))
        return run_registration_handler(route['handler'], cfg, cls, node, data, self.evaluate, self.helpers)

    def stage(self, conn, cfg, cls, change):
        node, op = change['node'], change['op']
        owner = change['owner']
        version = change['version']
        data = None

        def snapshot():
            nonlocal data
            if data is None:
                data = object_data(change['raw'])
            return data

        contract_plan = self.plan_contracts(cfg, cls, change)
        messages = []
        used_routes = {}
        if change['target'] and change['target'].startswith('@contract'):
            pass
        elif owner == self.id:
            with closing(connect(self.path)) as settings:
                routes = settings.execute('SELECT * FROM route WHERE cfg=? AND cls=?', (cfg, cls)).fetchall()
            members = dict(conn.execute('SELECT peer,present FROM exchange_membership WHERE node=?', (node,))) if routes else {}
            fields = None
            for route in routes:
                peer = route['peer']
                if change['target'] and change['target'] != peer:
                    continue
                eligible = op == 'upsert' and route['outgoing']
                unconditional = route['mode'] == 'all' or (route['mode'] == 'table' and route['rules'] == '[]')
                if eligible and not unconditional:
                    if fields is None:
                        fields = dict(snapshot(), _id=nodes.normalize_own_uid(cfg, cls, node), _class=cls,
                                      _version=version, _exchange_owner=owner)
                    eligible = self.matches(route, cfg, cls, node, fields)
                if eligible:
                    if not change['target'] or members.get(peer) != 1:
                        messages.append((peer, route['remote_cfg'], 'upsert', snapshot()))
                        used_routes[peer] = route
                elif members.get(peer) or (op == 'delete' and peer in members):
                    messages.append((peer, route['remote_cfg'], 'delete' if op == 'delete' else 'withdraw', None))
                    used_routes[peer] = route
        elif not change['target'] or change['target'] == owner:
            route = self.rule(owner, cfg, cls)
            if route and route['outgoing'] and op == 'upsert':
                eligible = route['mode'] == 'all' or (route['mode'] == 'table' and route['rules'] == '[]')
                if not eligible:
                    fields = dict(snapshot(), _id=nodes.normalize_own_uid(cfg, cls, node), _class=cls,
                                  _version=version, _exchange_owner=owner)
                    eligible = self.matches(route, cfg, cls, node, fields)
                if eligible:
                    messages.append((owner, route['remote_cfg'], 'proposal', snapshot()))
                    used_routes[owner] = route

        with transaction(conn):
            if not conn.execute('SELECT 1 FROM exchange_changes WHERE seq=?', (change['seq'],)).fetchone():
                return
            if used_routes:
                with closing(connect(self.path)) as settings:
                    current = {row['peer']: row for row in settings.execute('SELECT * FROM route WHERE cfg=? AND cls=?', (cfg, cls))}
                # The admin may have edited a rule while a condition was running.
                # Reuse the journal on the next pass instead of sending stale selections.
                if any(current.get(peer) != rule for peer, rule in used_routes.items()):
                    return
            for peer, target_cfg, kind, payload in messages:
                if kind == 'proposal':
                    fingerprint = hashlib.sha256(change['raw']).hexdigest()
                    previous = conn.execute('SELECT base,fingerprint FROM exchange_return_registered WHERE peer=? AND node=?',
                                            (peer, node)).fetchone()
                    if previous and tuple(previous) == (version, fingerprint):
                        continue
                    conn.execute('INSERT OR REPLACE INTO exchange_return_registered VALUES (?,?,?,?)',
                                 (peer, node, version, fingerprint))
                self.enqueue(conn, peer, cfg, target_cfg, cls, node, owner, version, change['seq'], kind, payload)
                if kind == 'upsert':
                    conn.execute('INSERT OR REPLACE INTO exchange_membership VALUES (?,?,1)', (peer, node))
                elif kind in {'delete', 'withdraw'}:
                    conn.execute('UPDATE exchange_membership SET present=0 WHERE peer=? AND node=?', (peer, node))
            self.register_contract_items(conn, node, contract_plan)
            conn.execute('DELETE FROM exchange_changes WHERE seq=?', (change['seq'],))

    def enqueue(self, conn, peer, cfg, target_cfg, cls, node, owner, version, sequence, kind, data):
        msg_id = secrets.token_hex(16)
        body = encode(dict(id=msg_id, cfg=cfg, cls=cls, node=node, owner=owner,
                           _version=version, sequence=sequence, kind=kind, data=data, target_cfg=target_cfg))
        if len(body.encode('utf-8')) > MAX_MESSAGE:
            raise ExchangeError('Размер узла превышает предел серверного обмена.')
        conn.execute('INSERT INTO exchange_delivery(id,peer,node,body) VALUES (?,?,?,?)', (msg_id, peer, node, body))

    @staticmethod
    def defer(conn, table, row, error):
        delay = min(900, 2 ** min(10, row['attempts'] + 1))
        conn.execute(f'UPDATE {table} SET attempts=attempts+1,due=?,error=? WHERE seq=?',
                     (time.time() + delay, str(error)[:400], row['seq']))

    def register_changes(self, conn, cfg, cls):
        rows = conn.execute('''SELECT c.* FROM exchange_changes c WHERE c.due<=?
            AND NOT EXISTS (SELECT 1 FROM exchange_changes p WHERE p.node=c.node AND p.seq<c.seq)
            ORDER BY c.seq LIMIT 100''', (time.time(),)).fetchall()
        for row in rows:
            try:
                self.stage(conn, cfg, cls, row)
            except Exception as exc:
                self.defer(conn, 'exchange_changes', row, exc)

    @contextmanager
    def delivery_gate(self, path):
        # A separate database coordinates cancellation with HTTP delivery without
        # holding the node storage write lock while the network is in use.
        gate = path.with_suffix('.delivery-lock.sqlite')
        with closing(sqlite3.connect(gate, timeout=0, isolation_level=None)) as lock:
            try:
                lock.execute('BEGIN IMMEDIATE')
            except sqlite3.OperationalError as exc:
                if getattr(exc, 'sqlite_errorcode', 0) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    raise
                raise ConcurrentWrite('Сейчас идёт отправка этого класса. Повторите действие через несколько секунд.') from exc
            yield

    def deliver(self, conn, path, send):
        with closing(connect(self.path)) as settings:
            peers = {row['id']: row for row in settings.execute(PEER_INFO + ' WHERE p.enabled=1')}
        if not peers:
            return
        slots = ','.join('?' for _ in peers)
        rows = conn.execute(f'''SELECT d.* FROM exchange_delivery d WHERE d.due<=? AND d.peer IN ({slots})
            AND NOT EXISTS (SELECT 1 FROM exchange_delivery p WHERE p.peer=d.peer AND p.node=d.node AND p.seq<d.seq)
            ORDER BY d.seq LIMIT 100''', (time.time(), *peers)).fetchall()
        failed = set()
        for row in rows:
            if row['peer'] in failed:
                continue
            try:
                with self.delivery_gate(path):
                    if not self.deliver_one(conn, row, send):
                        failed.add(row['peer'])
            except ConcurrentWrite:
                break

    def deliver_one(self, conn, row, send):
        if not conn.execute('SELECT 1 FROM exchange_delivery WHERE seq=?', (row['seq'],)).fetchone():
            return True
        peer = self.peer(row['peer'])
        if not peer or not peer['enabled']:
            return True
        msg = json.loads(row['body'])
        kind = msg['kind']
        route = self.rule(peer['id'], msg['cfg'], msg['cls'])
        if not route or ((kind == 'upsert' or kind.startswith('proposal')) and not route['outgoing']):
            conn.execute('DELETE FROM exchange_delivery WHERE seq=?', (row['seq'],))
            return True
        try:
            send(peer, row['id'], row['body'].encode('utf-8'))
        except (requests.RequestException, ExchangeError, ValueError) as exc:
            # Do not log request headers, response contents, or credentials.
            error = str(exc) if isinstance(exc, ExchangeError) else type(exc).__name__
            self.defer(conn, 'exchange_delivery', row, error)
            with closing(connect(self.path)) as settings:
                settings.execute('UPDATE peer SET last_error=? WHERE id=?', (error[:400], peer['id']))
            return False
        conn.execute('DELETE FROM exchange_delivery WHERE seq=?', (row['seq'],))
        with closing(connect(self.path)) as settings:
            settings.execute('UPDATE peer SET last_ok=?,last_error=? WHERE id=?', (time.time(), '', peer['id']))
        return True

    def send(self, peer, msg_id, body):
        signature = signed(peer['secret'], self.id, peer['id'], body)
        url = peer_url(peer['url'])
        with requests.Session() as session:
            if urlsplit(url).scheme == 'http':
                # Local HTTP traffic goes directly to the configured endpoint.
                session.trust_env = False
            with session.post(url + RECEIVE_PATH, data=body, timeout=(3, 10), allow_redirects=False,
                              stream=True, headers={'Content-Type': 'application/json', 'X-Noda-Server': self.id,
                                                    'X-Noda-Signature': signature}) as response:
                if response.status_code != 200:
                    raise ExchangeError(f'Ответ сервера HTTP {response.status_code}')
                result = response.raw.read(2049, decode_content=True)
                expected = signed(peer['secret'], peer['id'], self.id, result)
                if len(result) > 2048 or not hmac.compare_digest(response.headers.get('X-Noda-Signature', ''), expected):
                    raise ExchangeError('Подтверждение доставки имеет неверную подпись.')
                ack = json.loads(result)
                if not isinstance(ack, dict) or ack.get('id') != msg_id or ack.get('outcome') not in {'applied', 'ignored', 'conflict'}:
                    raise ExchangeError('Неверное подтверждение доставки.')

    def tick(self, log):
        try:
            self.sync_contract_rules(log)
        except Exception:
            log.exception('Could not update contract registration rules')
        active = set(self.classes())
        for cfg, cls in self.classes(include_retired=True):
            try:
                path = self.location(cfg, cls)
                if not path.is_file():
                    if (cfg, cls) in active:
                        raise ExchangeError('Хранилище класса отсутствует.')
                    continue
                with closing(connect(path)) as conn:
                    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='exchange_return_registered'").fetchone():
                        install(conn, self.id)
                    self.rescan(conn, cfg, cls)
                    self.rescan_contracts(conn, cfg, cls)
                    self.register_changes(conn, cfg, cls)
            except Exception:
                log.exception('Server exchange registration failed for %s / %s', cfg, cls)

    def send_pending(self, log, send=None):
        for cfg, cls in self.classes(include_retired=True, include_contracts=False):
            try:
                path = self.location(cfg, cls)
                if path.is_file():
                    with closing(connect(path)) as conn:
                        self.deliver(conn, path, send or self.send)
            except Exception:
                log.exception('Server exchange delivery failed for %s / %s', cfg, cls)

    def validate(self, sender, msg):
        if not isinstance(msg, dict):
            raise ExchangeError('Неверный формат сообщения.')
        for key in ('id', 'cfg', 'cls', 'node', 'owner', 'kind'):
            if not isinstance(msg.get(key), str):
                raise ExchangeError('Не заполнены поля сообщения.')
        kind, node, owner = msg['kind'], msg['node'], msg['owner']
        version = msg.get('_version')
        sequence = msg.get('sequence', 0)
        data = msg.get('data')
        if (not ID_PATTERN.fullmatch(msg['id']) or not node or node != node.strip() or '$' in node
                or any(ord(char) < 32 for char in node) or len(node) > 512
                or type(version) is not int or not 1 <= version <= 2**63 - 2
                or type(sequence) is not int or not 0 <= sequence <= 2**63 - 1
                or kind not in {'upsert', 'withdraw', 'delete', 'proposal', 'proposal_delete'}
                or (not isinstance(data, dict) if kind in {'upsert', 'proposal'} else data is not None)):
            raise ExchangeError('Некорректное сообщение обмена.')
        # Validates the local path independently of the route lookup.
        self.location(msg['cfg'], msg['cls'])
        if 'target_cfg' in msg:
            if not isinstance(msg['target_cfg'], str):
                raise ExchangeError('Некорректный UID конфигурации получателя.')
            self.location(msg['target_cfg'], msg['cls'])
        if owner != (self.id if kind.startswith('proposal') else sender):
            raise PermissionError('Владелец сообщения не соответствует маршруту.')
        if data is not None:
            encode(data)

    def receive(self, sender, msg, digest):
        self.validate(sender, msg)
        remote_cfg, cls = msg['cfg'], msg['cls']
        proposal = msg['kind'].startswith('proposal')
        peer = self.peer(sender)
        if not peer or not peer['enabled']:
            raise PermissionError('Подключение отключено.')
        with closing(connect(self.path)) as settings:
            route = settings.execute('SELECT * FROM route WHERE peer=? AND remote_cfg=? AND cls=?', (sender, remote_cfg, cls)).fetchone()
            bound = settings.execute('SELECT * FROM incoming_binding WHERE peer=? AND remote_cfg=? AND cls=?', (sender, remote_cfg, cls)).fetchone()
            mappings = dict(settings.execute('''SELECT remote_cfg,cfg FROM route WHERE peer=?
                UNION SELECT remote_cfg,cfg FROM incoming_binding WHERE peer=?''', (sender, sender)).fetchall())
        if route:
            cfg = route['cfg']
        elif bound:
            cfg = bound['cfg']
        else:
            cfg = msg.get('target_cfg') or mappings.get(remote_cfg, remote_cfg)
        if 'target_cfg' in msg and msg['target_cfg'] != cfg:
            raise ExchangeError('UID конфигурации получателя не совпадает с правилом отправки.')
        if not bound and not proposal:
            self.bind_incoming(sender, cfg, cls, remote_cfg)
        mappings[remote_cfg] = cfg
        msg = dict(msg, cfg=cfg, data=self.translate_references(msg['data'], mappings))
        path = self.location(cfg, cls)
        if not path.is_file():
            raise ExchangeError('Хранилище класса отсутствует.')
        with self.inbound_transaction(path) as conn:
            if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='exchange_proposal_chain'").fetchone():
                install(conn, self.id)
            return self.apply(conn, sender, msg, digest)

    def bind_incoming(self, peer, cfg, cls, remote_cfg):
        path = self.location(cfg, cls)
        with closing(connect(self.path)) as settings:
            self.ensure_mapping(settings, peer, cfg, remote_cfg)
        with self.resolve(cfg, cls) as node_class:
            node_class._bulk_ensure_storage(cfg)
        with closing(connect(path)) as conn:
            install(conn, self.id)
        with closing(connect(self.path)) as settings, transaction(settings):
            self.ensure_mapping(settings, peer, cfg, remote_cfg)
            settings.execute('INSERT OR IGNORE INTO incoming_binding VALUES (?,?,?,?)', (peer, cfg, cls, remote_cfg))
        self.tracked.add((cfg, cls))

    @contextmanager
    def inbound_transaction(self, path):
        # Serialize handlers across web workers without holding the node database
        # write lock while the handlers run. Ordinary local saves still use CAS.
        gate = path.with_suffix('.exchange-lock.sqlite')
        with closing(connect(gate)) as lock, transaction(lock), closing(connect(path)) as conn:
            yield conn

    @classmethod
    def translate_references(cls, value, mappings):
        if isinstance(value, dict):
            return {key: cls.translate_references(item, mappings) for key, item in value.items()}
        if isinstance(value, list):
            return [cls.translate_references(item, mappings) for item in value]
        if isinstance(value, str):
            parts = value.split('$', 2)
            if len(parts) == 3 and parts[0] in mappings and CLASS_PATTERN.fullmatch(parts[1]) and parts[2]:
                return '$'.join((mappings[parts[0]], parts[1], parts[2]))
        return value

    def apply(self, conn, sender, msg, digest, resolution=None, authorize=None):
        cfg, cls, node = msg['cfg'], msg['cls'], msg['node']
        kind, version = msg['kind'], msg['_version']
        proposal = kind.startswith('proposal')
        table = node_table(conn)

        def snapshot():
            seen = conn.execute('SELECT * FROM exchange_inbox WHERE peer=? AND id=?', (sender, msg['id'])).fetchone()
            state = conn.execute('SELECT * FROM exchange_state WHERE node=?', (node,)).fetchone()
            row = conn.execute(f'SELECT value FROM {table} WHERE key=?', (node,)).fetchone()
            return seen, state, row[0] if row else None

        seen, state, raw = snapshot()
        if authorize is not None and not authorize(object_data(raw), msg['data'] if resolution == 'apply' else None):
            raise PermissionError('Нет права разрешить этот конфликт.')
        if seen:
            if seen['digest'] != digest:
                raise ExchangeError('Идентификатор сообщения уже связан с другим содержимым.')
            return seen['outcome']

        owner = state['owner'] if state else (self.id if raw else msg['owner'])
        current_version = state['version'] if state else 0
        if resolution and msg.get('reviewed_version', current_version) != current_version:
            raise ConcurrentWrite('Версия владельца изменилась. Откройте конфликт снова и сравните данные.')
        reason = ''
        repeated_update = False
        if owner != msg['owner']:
            reason = 'Узел принадлежит другому серверу'
        elif resolution == 'apply' and (not state or state['status'] != 'upsert' or kind != 'proposal'):
            raise ExchangeError('Применить предложение можно только к существующему узлу владельца.')
        elif proposal and resolution is None:
            if kind == 'proposal_delete':
                reason = 'Удаление выполняет владелец'
            elif not state or state['status'] != 'upsert':
                reason = 'Исходная версия предложения устарела'
            elif current_version != version:
                chain = conn.execute('''SELECT last_sequence FROM exchange_proposal_chain
                    WHERE node=? AND peer=? AND base=? AND accepted_version=?''', (node, sender, version, current_version)).fetchone()
                sequence = msg.get('sequence', 0)
                if chain is None or not sequence:
                    reason = 'Узел одновременно изменили на двух серверах'
                else:
                    repeated_update = sequence <= chain['last_sequence']
        last_sequence = state['last_sequence'] if state else 0
        stale = version < current_version or (version == current_version and msg.get('sequence', 0) <= last_sequence)
        outcome = 'conflict' if reason else ('ignored' if repeated_update or (not proposal and stale) else 'applied')
        if resolution and reason:
            raise ExchangeError(reason)

        def persist(record):
            with transaction(conn):
                seen_now, state_now, raw_now = snapshot()
                if seen_now or state_now != state or raw_now != raw:
                    raise ConcurrentWrite('Узел изменился во время приёма.')
                if resolution:
                    updated = conn.execute("UPDATE exchange_conflict SET resolved=? WHERE id=? AND resolved=''",
                                           (resolution, msg['conflict_id'])).rowcount
                    if not updated:
                        raise ConcurrentWrite('Конфликт уже обработан.')
                if outcome == 'conflict':
                    current = dict(owner=owner, _version=current_version,
                                   status=state['status'] if state else ('upsert' if raw else 'missing'),
                                   data=object_data(state['canonical'] if state else raw))
                    conn.execute('INSERT INTO exchange_conflict VALUES (?,?,?,?,?,?,?,?)', (
                        secrets.token_hex(16), sender, node, reason, encode(msg), encode(current), time.time(), ''))
                elif outcome == 'applied':
                    if resolution == 'keep':
                        self.keep_current(conn, node, state, sender)
                    else:
                        self.write_received(conn, table, msg, record, current_version, proposal)
                        if proposal and not resolution:
                            conn.execute('INSERT OR REPLACE INTO exchange_proposal_chain VALUES (?,?,?,?,?)',
                                         (node, sender, version, current_version + 1, msg.get('sequence', 0)))
                conn.execute('INSERT INTO exchange_inbox VALUES (?,?,?,?)', (sender, msg['id'], digest, outcome))

        if outcome != 'applied' or resolution == 'keep':
            persist(None)
        else:
            try:
                with self.resolve(cfg, cls) as node_class:
                    node_class._apply_exchange_record(cfg, node, raw, msg['data'], persist,
                                                      version=current_version + 1 if proposal else version, owner=owner)
            except nodes.AcceptRejected as exc:
                if not proposal or resolution:
                    raise ExchangeError('Обработчик записи отклонил изменение.') from exc
                reason = 'Обработчик записи отклонил предложение'
                outcome = 'conflict'
                persist(None)
        return outcome

    def write_received(self, conn, table, msg, record, previous_version, proposal):
        node, owner = msg['node'], msg['owner']
        version = previous_version + 1 if proposal else msg['_version']
        status = 'upsert' if proposal else msg['kind']
        blob = pickle.dumps(record, protocol=pickle.HIGHEST_PROTOCOL) if record is not None else None
        conn.execute('UPDATE exchange_settings SET applying=1')
        if blob is None:
            conn.execute(f'DELETE FROM {table} WHERE key=?', (node,))
        else:
            conn.execute(f'INSERT OR REPLACE INTO {table}(key,value) VALUES (?,?)', (node, blob))
        conn.execute('UPDATE exchange_settings SET applying=0')
        sequence = 0 if proposal else msg.get('sequence', 0)
        conn.execute('INSERT OR REPLACE INTO exchange_state VALUES (?,?,?,?,?,?)', (node, owner, version, status, blob, sequence))
        contract_capture = False
        if not proposal and self.contract_payload:
            with closing(connect(self.path)) as settings:
                contract_capture = bool(settings.execute('SELECT 1 FROM contract_route WHERE cfg=? AND cls=? LIMIT 1',
                                                         (msg['cfg'], msg['cls'])).fetchone())
        if proposal or contract_capture:
            conn.execute('INSERT INTO exchange_changes(node,owner,version,op,raw,target) VALUES (?,?,?,?,?,?)',
                         (node, owner, version, status if status == 'upsert' else 'delete', blob, None if proposal else '@contracts'))

    def keep_current(self, conn, node, state, peer):
        if state is None:
            return
        if state['owner'] != self.id:
            raise ExchangeError('Этот сервер не является владельцем узла.')
        version = state['version']
        conn.execute('INSERT INTO exchange_changes(node,owner,version,op,raw) VALUES (?,?,?,?,?)',
                     (node, self.id, version, state['status'], state['canonical']))
        # Send an authoritative answer even if the node was withdrawn or deleted since the proposal.
        conn.execute('UPDATE exchange_membership SET present=1 WHERE peer=? AND node=?', (peer, node))

    def resolve_conflict(self, cfg, cls, conflict_id, decision, reviewed_version=None, node_id=None, authorize=None):
        if decision not in {'keep', 'apply'}:
            raise ExchangeError('Неизвестный способ разрешения конфликта.')
        if (cfg, cls) not in self.classes(include_retired=True):
            raise ExchangeError('Класс не настроен для обмена.')
        path = self.location(cfg, cls)
        if not path.is_file():
            raise ExchangeError('Хранилище класса отсутствует.')
        with self.inbound_transaction(path) as conn:
            if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='exchange_proposal_chain'").fetchone():
                install(conn, self.id)
            row = conn.execute('SELECT * FROM exchange_conflict WHERE id=? AND resolved=?', (conflict_id, '')).fetchone()
            if row is None or (node_id is not None and row['node'] != node_id):
                raise ExchangeError('Открытый конфликт не найден.')
            msg = json.loads(row['proposed'])
            if not msg['kind'].startswith('proposal'):
                if decision == 'apply':
                    raise ExchangeError('Передать владение узлом через конфликт нельзя.')
                if authorize is not None:
                    raw = conn.execute(f'SELECT value FROM {node_table(conn)} WHERE key=?', (row['node'],)).fetchone()
                    if not raw or not authorize(object_data(raw[0]), None):
                        raise PermissionError('Нет права разрешить этот конфликт.')
                conn.execute('UPDATE exchange_conflict SET resolved=? WHERE id=? AND resolved=?', (decision, conflict_id, ''))
                return
            msg.update(id=secrets.token_hex(16), conflict_id=conflict_id)
            if reviewed_version is not None:
                msg['reviewed_version'] = reviewed_version
            return self.apply(conn, row['peer'], msg, '', resolution=decision, authorize=authorize)

    def open_conflict_nodes(self, cfg, cls):
        try:
            path = self.location(cfg, cls)
        except ExchangeError:
            return set()
        if not path.is_file():
            return set()
        with closing(connect(path)) as conn:
            if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='exchange_conflict'").fetchone():
                return set()
            return {row[0] for row in conn.execute("SELECT DISTINCT node FROM exchange_conflict WHERE resolved=''")}

    def node_conflicts(self, cfg, cls, node):
        path = self.location(cfg, cls)
        if not path.is_file():
            return []
        with closing(connect(path)) as conn:
            if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='exchange_conflict'").fetchone():
                return []
            rows = conn.execute('''SELECT c.*, s.version AS live_version, s.status AS live_status, s.canonical AS live_raw
                FROM exchange_conflict c LEFT JOIN exchange_state s ON s.node=c.node
                WHERE c.node=? AND c.resolved='' ORDER BY c.created DESC LIMIT 50''', (node,)).fetchall()
            return [dict({key: row[key] for key in row.keys() if key != 'live_raw'},
                         live_data=object_data(row['live_raw']) if row['live_version'] is not None else None)
                    for row in rows]

    def retry(self, cfg, cls):
        if (cfg, cls) not in self.classes():
            raise ExchangeError('Класс не настроен для обмена.')
        with closing(connect(self.location(cfg, cls))) as conn, transaction(conn):
            conn.execute('UPDATE exchange_changes SET due=0 WHERE error<>?', ('',))
            conn.execute('UPDATE exchange_delivery SET due=0 WHERE error<>?', ('',))

    def queue_storage(self, cfg, cls, kind):
        table = QUEUE_TABLES.get(kind)
        if table is None or (cfg, cls) not in self.classes():
            raise ExchangeError('Очередь этого класса не найдена.')
        path = self.location(cfg, cls)
        if not path.is_file():
            raise ExchangeError('Хранилище класса отсутствует.')
        return path, table

    def queue_page(self, cfg, cls, kind, before=None, selected=None):
        path, table = self.queue_storage(cfg, cls, kind)
        registration = kind == 'registration'
        columns = 'seq,node,attempts,due,error,' + ('target AS peer,version,op' if registration else 'peer,id')
        bound = 256 * 1024
        preview_column = 'raw' if registration else 'body'
        with closing(connect(path)) as conn:
            paging = ' WHERE seq<?' if before else ''
            entries = conn.execute(f'SELECT {columns} FROM {table}{paging} ORDER BY seq DESC LIMIT 51',
                                   (before,) if before else ()).fetchall()
            detail = None
            if selected:
                row = conn.execute(f'''SELECT {columns},length({preview_column}) AS size,
                    CASE WHEN length({preview_column})<=? THEN {preview_column} END AS preview
                    FROM {table} WHERE seq=?''', (bound, selected)).fetchone()
                if row:
                    detail = {key: row[key] for key in row.keys() if key != 'preview'}
                    detail['truncated'] = bool(row['size'] and row['size'] > bound)
                    detail['preview'] = ''
                    if not detail['truncated']:
                        try:
                            payload = object_data(row['preview']) if registration else json.loads(row['preview'])
                            preview = json.dumps(payload, ensure_ascii=False, default=str, indent=2)
                            detail['truncated'] = len(preview) > 32000
                            detail['preview'] = preview[:32000]
                        except Exception:
                            detail['preview_error'] = 'Снимок записи не удалось прочитать.'
        return entries[:50], (entries[49]['seq'] if len(entries) > 50 else None), detail

    def remove_queue_entry(self, cfg, cls, kind, seq):
        path, table = self.queue_storage(cfg, cls, kind)
        guard = self.delivery_gate(path) if kind == 'delivery' else nullcontext()
        with guard, closing(connect(path)) as conn, transaction(conn):
            if not conn.execute(f'DELETE FROM {table} WHERE seq=?', (seq,)).rowcount:
                raise ExchangeError('Запись уже обработана или удалена. Обновите список.')

    def dashboard(self, chosen=None):
        with closing(connect(self.path)) as conn:
            peers = [{key: row[key] for key in row.keys() if key != 'secret'}
                     for row in conn.execute(PEER_INFO + ' ORDER BY p.label,p.id')]
            removed = {peer['id'] for peer in peers if peer['removed']}
            routes = [dict(row) for row in conn.execute('SELECT * FROM route ORDER BY cfg,cls,peer') if row['peer'] not in removed]
            incoming = [dict(row) for row in conn.execute('SELECT * FROM incoming_binding ORDER BY cfg,cls,peer') if row['peer'] not in removed]
            contract_routes = [dict(row) for row in conn.execute('SELECT * FROM contract_route')]
        summary = []
        pairs = sorted({(route['cfg'], route['cls']) for route in routes + incoming + contract_routes})
        scheduled = {(route['cfg'], route['cls']) for route in routes + contract_routes if route['scan']}
        delivery_scope = f" WHERE peer NOT IN ({','.join('?' for _ in removed)})" if removed else ''
        for cfg, cls in pairs:
            item = dict(cfg=cfg, cls=cls, conflicts=[], errors=[], waiting=0, outgoing=0, open_conflicts=0,
                        scheduled=(cfg, cls) in scheduled, available=True)
            path = self.location(cfg, cls)
            if not path.is_file():
                item['errors'].append('Хранилище класса отсутствует.')
                item['available'] = False
            else:
                with closing(connect(path)) as conn:
                    item['waiting'] = conn.execute('SELECT COUNT(*) FROM exchange_changes').fetchone()[0]
                    item['outgoing'] = conn.execute('SELECT COUNT(*) FROM exchange_delivery' + delivery_scope, tuple(removed)).fetchone()[0]
                    item['open_conflicts'] = conn.execute("SELECT COUNT(*) FROM exchange_conflict WHERE resolved=''").fetchone()[0]
                    item['errors'] = [row[0] for row in conn.execute(f'''SELECT DISTINCT error FROM (
                        SELECT error FROM exchange_changes UNION ALL SELECT error FROM exchange_delivery{delivery_scope}
                        ) WHERE error<>'' LIMIT 20''', tuple(removed))]
                    if chosen and chosen[:2] == (cfg, cls):
                        conflicts = conn.execute('''SELECT c.*, s.version AS live_version, s.status AS live_status,
                            s.canonical AS live_raw FROM exchange_conflict c LEFT JOIN exchange_state s ON s.node=c.node
                            WHERE c.resolved='' AND (?='' OR c.id=?) ORDER BY c.created DESC LIMIT 50''',
                                                 (chosen[2], chosen[2])).fetchall()
                        for row in conflicts:
                            conflict = {key: row[key] for key in row.keys() if key != 'live_raw'}
                            if row['live_version'] is not None:
                                conflict['live_data'] = object_data(row['live_raw'])
                            item['conflicts'].append(conflict)
            summary.append(item)
        return peers, routes, summary, incoming


def register(app, login_required, *, is_admin, resolve, evaluate, helpers, catalog=None, options=None,
             generate=make_handler, contract_specs=None, contract_payload=None, start_workers=True):
    from flask import Response, abort, flash, jsonify, redirect, render_template, request, session, url_for

    exchange = Exchange(Path(app.instance_path) / 'server-exchange.sqlite', resolve, evaluate, helpers, generate,
                        contract_specs, contract_payload)
    app.extensions['server_exchange'] = exchange
    app.add_template_filter(json.loads, 'from_exchange_json')

    @app.context_processor
    def exchange_navigation():
        return {'can_administer_exchange': is_admin()}

    @app.route(RECEIVE_PATH, methods=['POST'])
    def server_exchange_receive():
        sender = request.headers.get('X-Noda-Server', '')
        signature = request.headers.get('X-Noda-Signature', '')
        if not ID_PATTERN.fullmatch(sender) or not re.fullmatch(r'[0-9a-f]{64}', signature):
            abort(401)
        peer = exchange.peer(sender)
        if not peer or not peer['enabled']:
            abort(401)
        body = request.stream.read(MAX_MESSAGE + 1)
        if len(body) > MAX_MESSAGE:
            abort(413)
        if not hmac.compare_digest(signature, signed(peer['secret'], sender, exchange.id, body)):
            abort(401)
        try:
            if not request.is_json:
                abort(415)
            msg = json.loads(body)
            outcome = exchange.receive(sender, msg, hashlib.sha256(body).hexdigest())
        except PermissionError:
            return jsonify(ok=False), 403
        except ConcurrentWrite:
            return jsonify(ok=False), 409
        except (ValueError, RecursionError):
            return jsonify(ok=False), 422
        ack = encode(dict(id=msg['id'], outcome=outcome)).encode('utf-8')
        return Response(ack, mimetype='application/json', headers={
            'X-Noda-Signature': signed(peer['secret'], exchange.id, sender, ack)})

    @app.get('/server-exchange/status')
    @login_required
    def server_exchange_status():
        if not is_admin():
            abort(403)
        peers, _, summary, _ = exchange.dashboard()
        response = jsonify(peers=[peer for peer in peers if not peer['removed']], queues=summary)
        response.headers['Cache-Control'] = 'no-store'
        return response

    @app.get('/server-exchange/value-options')
    @login_required
    def server_exchange_value_options():
        if not is_admin():
            abort(403)
        if options is None:
            abort(404)
        return jsonify(options(request.args))

    @app.route('/server-exchange/queue/<cfg>/<cls>/<kind>', methods=['GET', 'POST'])
    @login_required
    def server_exchange_queue(cfg, cls, kind):
        if not is_admin():
            abort(403)
        token = session.get('_server_exchange_csrf')
        if token is None:
            token = session['_server_exchange_csrf'] = secrets.token_urlsafe(32)

        def seq_arg(args, key):
            value = args.get(key, type=int)
            if value is not None and 1 <= value <= 2**63 - 1:
                return value
            return None

        before = seq_arg(request.args, 'before')
        selected = seq_arg(request.args, 'entry')
        if request.method == 'POST':
            if not hmac.compare_digest(token.encode(), request.form.get('csrf', '').encode()):
                abort(403)
            seq = seq_arg(request.form, 'seq')
            if seq is None:
                abort(400)
            try:
                exchange.remove_queue_entry(cfg, cls, kind, seq)
            except (ExchangeError, ConcurrentWrite) as exc:
                flash(str(exc), 'danger')
            else:
                flash('Запись удалена из очереди.', 'success')
            params = {'before': before} if before else {}
            return redirect(url_for('server_exchange_queue', cfg=cfg, cls=cls, kind=kind, **params))
        try:
            entries, next_before, detail = exchange.queue_page(cfg, cls, kind, before, selected)
        except ExchangeError:
            abort(404)
        return render_template('server_exchange_queue.html', cfg=cfg, cls=cls, kind=kind, entries=entries,
                               before=before, next_before=next_before, selected=selected, detail=detail, csrf=token), 200, {
                                   'Cache-Control': 'no-store',
                               }

    @app.route('/server-exchange', methods=['GET', 'POST'])
    @login_required
    def server_exchange_page():
        if not is_admin():
            abort(403)
        token = session.get('_server_exchange_csrf')
        peer_draft = None
        rule_draft = None
        form_error = ''
        status = 200
        chosen = tuple(request.args.get(key, '') for key in ('cfg', 'cls', 'conflict'))
        if request.method == 'POST':
            if not token or not hmac.compare_digest(token.encode(), request.form.get('csrf', '').encode()):
                abort(403)
            try:
                action = request.form.get('action')
                cfg = request.form.get('cfg', '').strip()
                cls = request.form.get('cls', '').strip()
                peer = request.form.get('peer', '').strip()
                intent = request.form.get('intent', 'create')
                if action == 'peer':
                    peer_draft = dict(id=peer, label=request.form.get('label', '').strip(), url=request.form.get('url', ''),
                                      enabled='enabled' in request.form, editing=intent == 'edit')
                    exchange.save_peer(peer, peer_draft['label'], peer_draft['url'], request.form.get('secret', ''),
                                       peer_draft['enabled'], creating=(intent != 'edit'))
                    flash('Сервер сохранён в списке «Другие серверы».', 'success')
                    return redirect(url_for('server_exchange_page', selected_peer=peer, _anchor='exchange-servers'))
                elif action == 'rule':
                    rule_draft = dict(peer=peer, cfg=cfg, cls=cls, outgoing='outgoing' in request.form,
                                      incoming=False, proposals=False,
                                      mode=request.form.get('mode', 'all'), rules='[]', handler=request.form.get('handler', ''),
                                      remote_cfg=request.form.get('remote_cfg', '').strip(), editing=intent == 'edit')
                    rules = json.loads(request.form.get('rules', '[]'))
                    if isinstance(rules, list):
                        rule_draft['rules'] = encode([row for row in rules if isinstance(row, dict)])
                    if intent != 'edit' and not rule_draft['outgoing']:
                        raise ExchangeError('Включите отправку для нового правила.')
                    if intent != 'edit' and exchange.rule(peer, cfg, cls):
                        raise ExchangeError('Для этого класса уже есть правило. Откройте его в списке правил.')
                    exchange.save_rule(peer, cfg, cls, rule_draft['outgoing'], rule_draft['incoming'], rule_draft['proposals'],
                                       rule_draft['mode'], rules, rule_draft['handler'], rule_draft['remote_cfg'])
                    flash('Правило сохранено. Состояние проверки и доставки видно в очереди.', 'success')
                    return redirect(url_for('server_exchange_page', cfg=cfg, cls=cls, _anchor='exchange-rules'))
                elif action == 'generate':
                    rules = json.loads(request.form.get('rules', '[]'))
                    if not isinstance(rules, list):
                        raise ExchangeError('Условия должны быть списком.')
                    return jsonify(handler=exchange.generate(rules))
                elif action == 'show_key':
                    record = exchange.peer(peer)
                    if not record or record['removed']:
                        abort(404)
                    return jsonify(secret=record['secret']), 200, {'Cache-Control': 'no-store'}
                elif action in {'remove_peer', 'restore_peer'}:
                    exchange.remove_peer(peer, action == 'remove_peer')
                    flash('Подключение убрано в удалённые.' if action == 'remove_peer' else
                          'Подключение восстановлено. Включите обмен в настройках сервера.', 'success')
                    return redirect(url_for('server_exchange_page', _anchor='exchange-servers'))
                elif action == 'retry':
                    exchange.retry(cfg, cls)
                elif action in {'remove_rule', 'clear_handler'}:
                    if action == 'remove_rule':
                        exchange.remove_rule(peer, cfg, cls)
                        flash('Правило удалено.', 'success')
                    else:
                        exchange.clear_handler(peer, cfg, cls)
                        flash('Python-обработчик удалён.', 'success')
                    return redirect(url_for('server_exchange_page', cfg=cfg, cls=cls, _anchor='exchange-rules'))
                elif action == 'resolve':
                    version = int(request.form.get('reviewed_version', '0'))
                    exchange.resolve_conflict(cfg, cls, request.form.get('conflict', ''), request.form.get('decision'), version)
                elif action == 'resolve_batch':
                    entries = list(dict.fromkeys(request.form.getlist('conflicts')))
                    decision = request.form.get('decision')
                    if not entries or len(entries) > 50 or decision not in {'apply', 'keep'}:
                        raise ExchangeError('Выберите от одного до 50 конфликтов и действие.')
                    completed = 0
                    for entry in entries:
                        conflict_id, separator, version = entry.partition(':')
                        try:
                            if not separator:
                                raise ExchangeError('Не указана версия конфликта.')
                            exchange.resolve_conflict(cfg, cls, conflict_id, decision, int(version))
                            completed += 1
                        except (ValueError, ConcurrentWrite) as exc:
                            flash(f'{conflict_id[:12]} · {exc}', 'danger')
                    flash(f'Разрешено {completed} из {len(entries)}.', 'success' if completed else 'warning')
                    return redirect(url_for('server_exchange_page', cfg=cfg, cls=cls, _anchor='exchange-queue'))
                else:
                    abort(400)
            except (ValueError, SyntaxError, ConcurrentWrite) as exc:
                if action == 'generate':
                    return jsonify(error=str(exc)), 400
                if action in {'peer', 'rule'}:
                    form_error, status = str(exc), 422
                else:
                    flash(str(exc), 'danger')
            else:
                flash('Действие выполнено.', 'success')
            if status == 200:
                return redirect(url_for('server_exchange_page', cfg=cfg, cls=cls, _anchor='exchange-queue'))

        if token is None:
            token = session['_server_exchange_csrf'] = secrets.token_urlsafe(32)
        all_peers, routes, summary, incoming = exchange.dashboard(chosen)
        peers = [peer for peer in all_peers if not peer['removed']]
        selected_peer = request.args.get('selected_peer', '')
        return render_template('server_exchange.html', exchange_id=exchange.id, peers=peers, routes=routes,
                               summary=summary, csrf=token, generated_secret=secrets.token_urlsafe(32),
                               configurations=catalog() if catalog and peers else None,
                               archived_peers=[peer for peer in all_peers if peer['removed']],
                               incoming=incoming, local_url=request.host_url.rstrip('/'),
                               selected_peer=selected_peer, peer_draft=peer_draft, rule_draft=rule_draft,
                               form_error=form_error), status

    if start_workers:
        nodes.Node._exchange_metadata_provider = exchange.metadata

        def worker(action, label):
            # A separate SQLite lease file for each worker role coordinates web processes.
            lease_path = exchange.path.with_name(f'server-exchange-{label}.lock.sqlite')
            while True:
                try:
                    with closing(sqlite3.connect(lease_path, timeout=0, isolation_level=None)) as lease:
                        try:
                            lease.execute('BEGIN IMMEDIATE')
                        except sqlite3.OperationalError as exc:
                            if getattr(exc, 'sqlite_errorcode', sqlite3.SQLITE_BUSY) != sqlite3.SQLITE_BUSY:
                                raise
                        else:
                            with app.app_context():
                                action(app.logger)
                except Exception:
                    app.logger.exception('Server exchange %s worker failed', label)
                time.sleep(2)

        for label, action in [('registration', exchange.tick), ('delivery', exchange.send_pending)]:
            threading.Thread(target=worker, args=(action, label), name=f'exchange-{label}', daemon=True).start()
    return exchange
