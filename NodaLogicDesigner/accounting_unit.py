"""One SQLite unit of work for ERP ledger, graph and posting journal.

Node/index writes are a read-your-writes overlay and a durable outbox. They
are never applied if accounting validation fails; committed outboxes replay
idempotently before the next accounting operation.
"""
import copy
import os
import pickle
import re
import uuid
from contextlib import contextmanager
from contextvars import ContextVar

_active = ContextVar('accounting_unit', default=None)
_deleted = object()


def current():
    return _active.get()


class Attached:
    def __init__(self, connection, alias, tables):
        self.connection, self.alias = connection, alias
        self.pattern = re.compile(r'\b(' + '|'.join(tables) + r')\b')

    def execute(self, sql, parameters=()):
        sql=self.pattern.sub(lambda m:self.alias+'.'+m[0],sql)
        sql=re.sub(r'(CREATE INDEX IF NOT EXISTS )([A-Za-z0-9_]+)( ON )'+re.escape(self.alias)+r'\.',r'\1'+self.alias+r'.\2\3',sql,flags=re.I)
        return self.connection.execute(sql,parameters)

    def executemany(self, sql, parameters):
        return self.connection.executemany(self.pattern.sub(lambda m: self.alias + '.' + m[0], sql), parameters)


def attached(path):
    unit = current()
    return unit.attached.get(os.path.abspath(path)) if unit else None


def query_connection():
    unit = current()
    return unit.tx._connection if unit else None


class JoinedLedger:
    def __init__(self, tx):
        self.tx = tx

    def __getattr__(self,name):
        return getattr(self.tx,name)

    def __enter__(self):
        return self.tx

    def __exit__(self, kind, value, tb):
        if kind:
            self.tx._failed, self.tx._failure = True, value
        return False


def join(scope):
    unit = current()
    if not unit:
        return None
    if scope != unit.tx.scope:
        raise ValueError('Accounting operation cannot cross configuration scopes')
    return JoinedLedger(unit.tx)


def _flush(connection, config):
    from sqlitedict import SqliteDict
    rows = connection.execute('SELECT id,body FROM nl_accounting_outbox WHERE config=? ORDER BY rowid', (config,)).fetchall()
    for key, body in rows:
        stores = {}
        try:
            batch=pickle.loads(body)
            writes=batch['writes'] if isinstance(batch,dict) else batch
            for path, table, item, value, deleted in writes:
                store = stores.setdefault((path, table), None)
                if store is None:
                    store = stores[(path, table)] = SqliteDict(path, tablename=table, autocommit=False)
                if deleted:
                    if item in store:
                        del store[item]
                else:
                    store[item] = value
            for store in stores.values():
                store.commit(blocking=True)
            if isinstance(batch,dict):
                import nodes
                for (class_name,cfg,index),keys in batch.get('sidecars',{}).items():
                    cls=nodes.Node._resolve_node_class(class_name)
                    if cls is None:raise ValueError('Cannot recover index for class '+class_name)
                    source=cls._defined_index_storage(index,cfg)
                    cls._sync_text_search_sidecar(index,cfg,keys,[key for key in keys if key in source])
        finally:
            for store in stores.values():
                if store is not None:
                    store.close()
        connection.execute('DELETE FROM nl_accounting_outbox WHERE id=?', (key,))
        connection.commit()


class Unit:
    def __init__(self, config, tx):
        self.config, self.tx = config, tx
        self.attached, self.writes, self.stores, self.notifications = {}, {}, {}, set()
        self.node_notifications = []
        self.sidecars = {}
        self.quantity_deltas = {}
        self.documents, self.touched_lots = {}, set()

    def connect(self, alias, path, tables):
        path = os.path.abspath(path)
        aliases={r[1]:r[2] for r in self.tx._connection.execute('PRAGMA database_list').fetchall()}
        if alias in aliases and os.path.abspath(aliases[alias])!=path:
            self.tx._connection.execute('DETACH DATABASE '+alias)
            aliases.pop(alias)
        if alias not in aliases:self.tx._connection.execute('ATTACH DATABASE ? AS '+alias,(path,))
        self.attached[path] = Attached(self.tx._connection, alias, tables)

    def before_operation(self, operation, checks):
        from quant_ledger import api
        rows = self.tx._connection.execute('SELECT space,quant_hash,quant,period,resource1 FROM ' + api.MOVEMENT_TABLE +
                                          ' WHERE scope=? AND operation_id=?', (self.config, operation)).fetchall()
        for space,hashed,quant,period,quantity in rows:
            self.remember(space,hashed,quant,checks)
            self.quantity_delta(space,hashed,quant,period,-api._from_scaled(quantity))

    def remember(self, space, hashed, quant, checks):
        self.tx._deferred_checks.setdefault((space, hashed, quant), set()).update(checks)

    def quantity_delta(self,space,hashed,quant,period,quantity):
        key=(space,hashed,quant,period)
        self.quantity_deltas[key]=self.quantity_deltas.get(key,0)+quantity

    def validate(self, quantities_only=False):
        from quant_ledger import api
        for (space, hashed, quant), checks in self.tx._deferred_checks.items():
            row = self.tx._connection.execute('SELECT ' + ','.join(api._resource_columns()) + ' FROM ' + api.BALANCE_TABLE +
                                             ' WHERE scope=? AND space=? AND quant_hash=?', (self.config, space, hashed)).fetchone()
            for idx in checks:
                if quantities_only and idx != 0:
                    continue
                if row and row[idx] < 0:
                    raise api.NegativeBalanceError(scope=self.config, space=space, quant_value=quant,
                                                   resource_index=idx, attempted=api._from_scaled(row[idx]))
            if 0 in checks:
                changed=[period for (s,h,q,period),delta in self.quantity_deltas.items() if s==space and h==hashed and delta]
                latest=self.tx._connection.execute('SELECT period FROM '+api.MOVEMENT_TABLE+' WHERE scope=? AND space=? AND quant_hash=? ORDER BY period DESC LIMIT 1',(self.config,space,hashed)).fetchone()
                if not changed or not latest or min(changed)>=latest[0]:continue
                # Check period totals, not insertion ids: reposting may replace
                # an earlier receipt after later same-period expense rows.
                minimum = self.tx._connection.execute('SELECT MIN(running) FROM (SELECT SUM(q) OVER (ORDER BY period) AS running FROM '
                    '(SELECT period,SUM(resource1) AS q FROM ' + api.MOVEMENT_TABLE +
                    ' WHERE scope=? AND space=? AND quant_hash=? GROUP BY period))', (self.config, space, hashed)).fetchone()[0]
                if minimum is not None and minimum < 0:
                    raise ValueError('Перепроведение создаёт отрицательный остаток в истории партии: ' + quant)

    def unpost(self, document, stock_space):
        from quant_ledger import api
        rows = self.tx._connection.execute('SELECT DISTINCT operation_id,space,quant FROM ' + api.MOVEMENT_TABLE +
            " WHERE scope=? AND json_extract(details_json,'$.doc_id')=?", (self.config, document)).fetchall()
        for operation, space, quant in rows:
            if space==stock_space:self.touched_lots.add(quant)
            self.tx._connection.execute('DELETE FROM nl_erp_use WHERE scope=? AND operation_id=?',(self.config,operation))
            self.tx.remove(operation, nonnegative_resources=[0, 1] if space == stock_space else [])


@contextmanager
def session(config, journal_path, graph_path):
    from quant_ledger import api
    existing = current()
    if existing:
        if existing.config != config:
            raise ValueError('Nested accounting configuration mismatch')
        yield existing
        return
    api.ensure_schema()
    raw = api._open_raw_connection()
    try:
        raw.execute('CREATE TABLE IF NOT EXISTS nl_accounting_outbox(id TEXT PRIMARY KEY,config TEXT NOT NULL,body BLOB NOT NULL)')
        raw.execute('CREATE TABLE IF NOT EXISTS nl_erp_use(scope TEXT,operation_id TEXT,target TEXT,PRIMARY KEY(scope,operation_id))')
        raw.execute('CREATE TABLE IF NOT EXISTS nl_erp_lot(scope TEXT,batch TEXT,quant TEXT,bucket TEXT,PRIMARY KEY(scope,batch))')
        raw.execute('CREATE INDEX IF NOT EXISTS nl_erp_lot_bucket ON nl_erp_lot(scope,bucket)')
        raw.execute('CREATE TABLE IF NOT EXISTS nl_erp_upgrade(scope TEXT PRIMARY KEY)')
        raw.execute('INSERT OR IGNORE INTO nl_ql_watch VALUES (?,?)',(config,'trade.stock'))
        raw.commit()
        _flush(raw, config)
    finally:
        raw.close()
    tx = api.LedgerTransaction(scope=config)
    unit = Unit(config, tx)
    # Attach before any writes, so QL, CostGraph and posting plans commit together.
    tx.__enter__()
    tx._deferred_checks = {}
    try:
        unit.connect('erp_plan',journal_path,['posting','posting_ref','posting_schema'])
        from cost_graph.incremental import TABLES
        unit.connect('erp_graph',graph_path,['cg_scope','cg_document','cg_snapshot']+TABLES)
    except BaseException as exc:
        tx.__exit__(type(exc),exc,exc.__traceback__)
        raise
    token = _active.set(unit)
    try:
        yield unit
        if tx._failed:
            raise ValueError('Accounting transaction failed') from tx._failure
        unit.validate()
        writes = [(path, table, key, value if value is not _deleted else None, value is _deleted)
                  for (path, table, key), value in unit.writes.items()]
        if writes or unit.sidecars:
            tx._connection.execute('INSERT INTO nl_accounting_outbox VALUES (?,?,?)',
                                   (uuid.uuid4().hex,config,pickle.dumps(dict(writes=writes,sidecars=unit.sidecars),protocol=pickle.HIGHEST_PROTOCOL)))
    except BaseException as exc:
        _active.reset(token)
        tx.__exit__(type(exc), exc, exc.__traceback__)
        raise
    else:
        _active.reset(token)
        tx.__exit__(None, None, None)
        raw = api._open_raw_connection()
        try:
            _flush(raw, config)
        finally:
            raw.close()
        import reactive
        for space in tx._changed_spaces:unit.notifications.add(("ql",config,space))
        for kind, cfg, key in unit.notifications:
            try:reactive.notify_external_change(kind,cfg,key)
            except Exception:pass
        import nodes
        for node, before, after in unit.node_notifications:
            nodes._notify_reactive_write(node, before, after)


def _storage_key(store, key):
    return (os.path.abspath(store.filename), store.tablename, str(key))


def install_storage_overlay():
    from sqlitedict import SqliteDict
    if getattr(SqliteDict, '_nl_accounting_overlay', False):
        return
    SqliteDict._nl_accounting_overlay = True
    original = {key: getattr(SqliteDict, key) for key in ('__getitem__', '__setitem__', '__delitem__', '__contains__', 'iteritems')}

    def get(store, key):
        unit = current()
        ident = _storage_key(store, key)
        if unit and ident in unit.writes:
            value = unit.writes[ident]
            if value is _deleted:
                raise KeyError(key)
            return copy.deepcopy(value)
        return original['__getitem__'](store, key)

    def put(store, key, value):
        unit = current()
        if unit:
            unit.writes[_storage_key(store, key)] = copy.deepcopy(value)
        else:
            original['__setitem__'](store, key, value)

    def delete(store, key):
        unit = current()
        if unit:
            if key not in store:
                raise KeyError(key)
            unit.writes[_storage_key(store, key)] = _deleted
        else:
            original['__delitem__'](store, key)

    def contains(store, key):
        unit = current()
        ident = _storage_key(store, key)
        if unit and ident in unit.writes:
            return unit.writes[ident] is not _deleted
        return original['__contains__'](store, key)

    def items(store):
        unit = current()
        changes = {key: value for (path, table, key), value in unit.writes.items()
                   if path == os.path.abspath(store.filename) and table == store.tablename} if unit else {}
        for key, value in original['iteritems'](store):
            if key not in changes:
                yield key, value
        for key, value in changes.items():
            if value is not _deleted:
                yield key, copy.deepcopy(value)

    SqliteDict.__getitem__, SqliteDict.__setitem__ = get, put
    SqliteDict.__delitem__, SqliteDict.__contains__ = delete, contains
    SqliteDict.iteritems = SqliteDict.items = items


def atomic_node(node, expected=None, values=None, increments=None, reject_payload=None,
                reject_status_code=409, timeout=30.0):
    import nodes
    from datetime import datetime, timezone
    if node._id not in node._storage:
        result = dict(ok=False, matched=False, reason='node_not_found')
    else:
        record = node._storage[node._id]
        before = copy.deepcopy(record.get('_data') or {})
        mismatch = node._atomic_expected_matches(before, expected or {})
        if mismatch:
            result = dict(ok=False, matched=False, reason='condition_failed', mismatches=mismatch, current=before)
        else:
            after = copy.deepcopy(before)
            for key, value in (values or {}).items():
                if key not in ('_id', '_class', '_user_modification'):
                    after[key] = value
            for key, delta in (increments or {}).items():
                if key not in ('_id', '_class', '_user_modification'):
                    after[key] = (after.get(key) or 0) + delta
            after = nodes._apply_node_audit(after, before)
            record['_data'] = after
            record['_updated_at'] = datetime.now(timezone.utc).isoformat()
            node._storage[node._id] = record
            node._data_cache = copy.deepcopy(after)
            node.__class__._update_defined_indexes(node._config_uid, node._id, before, after)
            node.__class__._update_global_indexes(nodes.normalize_own_uid(node._config_uid, node.__class__.__name__, node._id), before, after)
            nodes._notify_reactive_write(node, before, after)
            return dict(ok=True, matched=True, before=before, after=after)
    if reject_payload is not None:
        raise nodes.AcceptRejected(dict(reject_payload, reason=result['reason']), status_code=reject_status_code)
    return result


install_storage_overlay()
