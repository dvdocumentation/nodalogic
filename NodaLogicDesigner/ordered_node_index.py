"""SQLite range indexes for declared dates and the default creation order.

Derived data only. Rebuilding never constructs nodes or runs business handlers.
The legacy SqliteDict payload and its existing indexes are left unchanged.
"""
import json
import os
import pickle
import sqlite3
import threading
from contextlib import contextmanager, closing
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation

_locks = {}
_guard = threading.Lock()


def _after_fork():
    global _locks, _guard
    _locks = {}
    _guard = threading.Lock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork)


def date_key(value, *, required=False):
    raw = str(value or "").strip()
    try:
        if len(raw) >= 10 and raw[4] == "-" and raw[7] == "-":
            parsed = date.fromisoformat(raw[:10])
        elif len(raw) == 8 and raw.isascii() and raw.isdigit():
            parsed = date(int(raw[:4]), int(raw[4:6]), int(raw[6:8]))
        else:
            raise ValueError()
        return f"{parsed.year:04d}{parsed.month:02d}{parsed.day:02d}"
    except ValueError:
        if required and raw:
            raise ValueError("Invalid date; expected YYYY-MM-DD or YYYYMMDD")
        return None


def numeric_key(value):
    """Return an exact, lexically sortable decimal key, or None for invalid input."""
    if value is None or isinstance(value, bool) or isinstance(value, (dict, list, tuple, set)):
        return None
    raw = str(value).strip().replace(",", ".")
    if not raw or len(raw) > 2048:
        return None
    try:
        number = Decimal(raw)
        if not number.is_finite():
            return None
        sign, digits, exponent = number.as_tuple()
        if not any(digits):
            return "1"
        digits = list(digits)
        while digits[-1] == 0:
            digits.pop()
            exponent += 1
        adjusted = len(digits) + exponent - 1
        if not -999999 <= adjusted <= 999999:
            return None
        magnitude = ''.join(str(d) for d in digits)
        if sign:
            return '0' + f'{1000000-adjusted:07d}' + ''.join(str(9-int(d)) for d in magnitude) + ':'
        return '2' + f'{1000000+adjusted:07d}' + magnitude + '/'
    except (InvalidOperation, ValueError, OverflowError):
        return None


def numeric_signature(field):
    return 'number-v1:' + str(field)


def numeric_ready(conn, field):
    row = conn.execute('SELECT signature FROM ordered_meta WHERE id=1').fetchone()
    return bool(row and row[0] == numeric_signature(field))


def rebuild_numeric(path, source, field):
    """Build a derived numeric index in one SQLite transaction, with bounded RAM."""
    with locked(path) as target:
        target.execute('BEGIN IMMEDIATE')
        target.execute('DELETE FROM ordered_entries')
        count = written = 0
        if os.path.exists(source):
            with closing(sqlite3.connect(source, timeout=120)) as conn:
                for node_id, blob in conn.execute('SELECT key,value FROM "unnamed"'):
                    count += 1
                    try:
                        record = pickle.loads(blob)
                        data = record.get('_data') if isinstance(record, dict) else None
                        value = numeric_key(field_value(data, field))
                    except Exception:
                        continue
                    if value is not None:
                        target.execute('INSERT OR REPLACE INTO ordered_entries VALUES (?,?)', (str(node_id), value))
                        written += 1
        target.execute('INSERT OR REPLACE INTO ordered_meta VALUES (1,?)', (numeric_signature(field),))
    return {'ok': True, 'nodes': count, 'rows': written}


def invalidate_numeric(path):
    if not os.path.isfile(path):
        return
    with locked(path) as conn:
        conn.execute("INSERT OR REPLACE INTO ordered_meta VALUES (1,'')")


def update_numeric(path, field, node_id, value):
    if not os.path.isfile(path):
        return
    with locked(path) as conn:
        # An invalidated index must be rebuilt from source; never mark it ready
        # from a partial update.
        if not numeric_ready(conn, field):
            return
        key = numeric_key(value)
        if key is None:
            conn.execute('DELETE FROM ordered_entries WHERE node_id=?', (str(node_id),))
        else:
            conn.execute('INSERT OR REPLACE INTO ordered_entries VALUES (?,?)', (str(node_id), key))


def creation_key(record):
    data = record.get("_data") or {}
    if not isinstance(data, dict):
        data = {}
    raw = data.get("_created_date") or record.get("_created_at") or ""
    try:
        parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds")
    except (ValueError, TypeError):
        return ""  # unknown historical creation times sort last, stably by id


@contextmanager
def locked(path):
    with _guard:
        lock = _locks.setdefault(os.path.abspath(path), threading.RLock())
    with lock:
        conn = sqlite3.connect(path, timeout=120)
        try:
            conn.execute("CREATE TABLE IF NOT EXISTS ordered_entries (node_id TEXT PRIMARY KEY, value TEXT NOT NULL)")
            conn.execute("CREATE INDEX IF NOT EXISTS ordered_value ON ordered_entries(value,node_id)")
            conn.execute("CREATE TABLE IF NOT EXISTS ordered_meta (id INTEGER PRIMARY KEY CHECK(id=1), signature TEXT NOT NULL)")
            yield conn
            conn.commit()
        finally:
            conn.close()


def signature(field):
    return "creation-v1" if field is None else "date-v1:" + field


def ready(conn, field):
    row = conn.execute("SELECT signature FROM ordered_meta WHERE id=1").fetchone()
    return row is not None and row[0] == signature(field)


def field_value(data, field):
    for part in field.split("."):
        if not isinstance(data, dict):
            return None
        data = data.get(part)
    return data


def rebuild(path, source, field=None):
    """Publish a complete index in one SQLite transaction, with bounded memory."""
    with locked(path) as target:
        target.execute("BEGIN IMMEDIATE")
        target.execute("DELETE FROM ordered_entries")
        count = written = 0
        if os.path.exists(source):
            with closing(sqlite3.connect(source, timeout=120)) as conn:
                for node_id, blob in conn.execute('SELECT key,value FROM "unnamed"'):
                    count += 1
                    try:
                        record = pickle.loads(blob)
                    except Exception:
                        continue
                    if not isinstance(record, dict):
                        continue
                    value = creation_key(record) if field is None else date_key(field_value(record.get("_data") or {}, field))
                    if value is not None:
                        target.execute("INSERT OR REPLACE INTO ordered_entries VALUES (?,?)", (str(node_id), value))
                        written += 1
        target.execute("INSERT OR REPLACE INTO ordered_meta VALUES (1,?)", (signature(field),))
    return {"ok": True, "nodes": count, "rows": written}


def update(path, node_id, value):
    with locked(path) as conn:
        if value is None:
            conn.execute("DELETE FROM ordered_entries WHERE node_id=?", (str(node_id),))
        else:
            conn.execute("INSERT OR REPLACE INTO ordered_entries VALUES (?,?)", (str(node_id), value))


def creation_page(path, source, *, limit=100, offset=0, cursor=None, descending=True):
    if not os.path.exists(source):
        return {"items": [], "has_more": False, "next_cursor": None}
    page = select(path, source, limit=limit, offset=offset, cursor=cursor, descending=descending)
    page["items"] = read_records(source, page.pop("ids"))
    return page


def read_records(source, ids):
    """Fetch ordered index results without constructing Node instances."""
    return [record for _, record in read_records_with_keys(source, ids)]


def read_records_with_keys(source, ids):
    """Return storage keys alongside records, preserving index order."""
    if not ids or not os.path.exists(source):
        return []
    with closing(sqlite3.connect(source)) as conn:
        records = {}
        for start in range(0, len(ids), 500):
            batch = ids[start:start + 500]
            placeholders = ",".join("?" for _ in batch)
            for uid, blob in conn.execute(f'SELECT key,value FROM "unnamed" WHERE key IN ({placeholders})', batch):
                try:
                    record = pickle.loads(blob)
                    if isinstance(record, dict):
                        records[str(uid)] = record
                except Exception:
                    pass
        return [(uid, records[uid]) for uid in ids if uid in records]



def select(path, source, field=None, *, date_from=None, date_to=None,
           descending=True, limit=None, offset=0, cursor=None):
    low, high = date_key(date_from, required=True), date_key(date_to, required=True)
    if low and high and low > high:
        raise ValueError("Period start is after period end")
    with locked(path) as conn:
        if not ready(conn, field):
            if field is not None:
                raise RuntimeError("Date index is not built or its field changed; rebuild class indexes")
    # Creation order is a system index: upgrade old storage once on first use.
    if field is None:
        with locked(path) as conn:
            built = ready(conn, field)
        if not built:
            rebuild(path, source)
    with locked(path) as conn:
        where, params = [], []
        if low:
            where.append("value>=?")
            params.append(low)
        if high:
            where.append("value<=?")
            params.append(high)
        if cursor:
            try:
                token = json.loads(cursor)
                if token[:4] != [signature(field) + ":" + os.path.basename(path), low, high, bool(descending)] or len(token) != 6:
                    raise ValueError()
                where.append("(value,node_id) " + ("<" if descending else ">") + " (?,?)")
                params.extend(token[4:])
            except (ValueError, TypeError):
                raise ValueError("Invalid cursor for this date index/period/order")
        direction = "DESC" if descending else "ASC"
        sql = "SELECT node_id,value FROM ordered_entries"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY value " + direction + ",node_id " + direction
        if limit is not None:
            sql += " LIMIT ? OFFSET ?"
            params.extend([max(0, int(limit)) + 1, max(0, int(offset))])
        rows = conn.execute(sql, params).fetchall()
    has_more = limit is not None and len(rows) > max(0, int(limit))
    if limit is not None:
        rows = rows[:max(0, int(limit))]
    next_cursor = json.dumps([signature(field) + ":" + os.path.basename(path), low, high, bool(descending), rows[-1][1], rows[-1][0]], separators=(",", ":")) if rows and has_more else None
    return {"ids": [row[0] for row in rows], "has_more": has_more, "next_cursor": next_cursor}


def select_creation_date_filter(path, source, date_path, field, *, date_from=None,
                                date_to=None, limit=100, cursor=None):
    """Select creation-ordered IDs matching a declared date index.

    This intersects the indexes inside SQLite; no full set of matching IDs or
    node payloads is materialized. Sparse matches can require scanning many
    creation-index entries.
    """
    low, high = date_key(date_from, required=True), date_key(date_to, required=True)
    if low and high and low > high:
        raise ValueError("Period start is after period end")
    with locked(date_path) as date_conn:
        if not ready(date_conn, field):
            raise RuntimeError("Date index is not built or its field changed; rebuild class indexes")
    # Initialize the system index and validate any creation-order cursor.
    select(path, source, limit=1, cursor=cursor)
    pos = json.loads(cursor)[4:] if cursor else None
    conn = sqlite3.connect(path, timeout=120)
    try:
        conn.execute("ATTACH DATABASE ? AS date_db", (date_path,))
        clauses = ['d.node_id=o.node_id']
        params = []
        if low:
            clauses.append('d.value>=?')
            params.append(low)
        if high:
            clauses.append('d.value<=?')
            params.append(high)
        sql = ('SELECT o.node_id,o.value FROM ordered_entries o WHERE EXISTS '
               '(SELECT 1 FROM date_db.ordered_entries d WHERE ' + ' AND '.join(clauses) + ')')
        if pos:
            sql += ' AND (o.value,o.node_id)<(?,?)'
            params.extend(pos)
        sql += ' ORDER BY o.value DESC,o.node_id DESC LIMIT ?'
        size = max(1, int(limit))
        params.append(size + 1)
        rows = conn.execute(sql, params).fetchall()
    finally:
        conn.close()
    has_more = len(rows) > size
    rows = rows[:size]
    ids = [str(row[0]) for row in rows]
    next_cursor = json.dumps([signature(None) + ":" + os.path.basename(path), None, None,
                              True, str(rows[-1][1]), ids[-1]], separators=(",", ":")) if ids and has_more else None
    return {"ids": ids, "has_more": has_more, "next_cursor": next_cursor}


def select_creation_hash_filter(path, source, hash_path, delta_path, values, *, limit=100, cursor=None, negate=False, date_filter=None):
    """Creation-ordered IDs for exact hash values including the delta overlay."""
    values = list(dict.fromkeys(str(v) for v in values if str(v)))
    if not values and not negate:
        return {"ids": [], "has_more": False, "next_cursor": None}
    select(path, source, limit=1, cursor=cursor)
    pos = json.loads(cursor)[4:] if cursor else None
    if date_filter:
        date_path, field, date_from, date_to = date_filter
        low, high = date_key(date_from, required=True), date_key(date_to, required=True)
        if low and high and low > high:
            raise ValueError("Period start is after period end")
        with locked(date_path) as date_conn:
            if not ready(date_conn, field):
                raise RuntimeError("Date index is not built or its field changed; rebuild class indexes")
    conn = sqlite3.connect(path, timeout=120)
    try:
        conn.execute("ATTACH DATABASE ? AS hash_db", (hash_path,))
        if date_filter:
            conn.execute("ATTACH DATABASE ? AS date_db", (date_path,))
        delta_exists = False
        if os.path.isfile(delta_path):
            conn.execute("ATTACH DATABASE ? AS delta_db", (delta_path,))
            delta_exists = bool(conn.execute("SELECT 1 FROM delta_db.sqlite_master WHERE type='table' AND name='index_delta'").fetchone())
        clauses, params = [], []
        for value in values:
            if delta_exists:
                clauses.append('(EXISTS (SELECT 1 FROM hash_db.noda_hash_entries b WHERE b.value=? AND b.node_id=o.node_id) '
                               'AND NOT EXISTS (SELECT 1 FROM delta_db.index_delta d WHERE d.value=? AND d.node_id=o.node_id AND d.present=0) '
                               'OR EXISTS (SELECT 1 FROM delta_db.index_delta d WHERE d.value=? AND d.node_id=o.node_id AND d.present=1))')
                params.extend((value, value, value))
            else:
                clauses.append('EXISTS (SELECT 1 FROM hash_db.noda_hash_entries b WHERE b.value=? AND b.node_id=o.node_id)')
                params.append(value)
        expression = '(' + ' OR '.join(clauses) + ')' if clauses else '0'
        sql = 'SELECT o.node_id,o.value FROM ordered_entries o WHERE ' + ('NOT ' if negate else '') + expression
        if date_filter:
            date_clauses = ['d.node_id=o.node_id']
            if low:
                date_clauses.append('d.value>=?')
                params.append(low)
            if high:
                date_clauses.append('d.value<=?')
                params.append(high)
            sql += ' AND EXISTS (SELECT 1 FROM date_db.ordered_entries d WHERE ' + ' AND '.join(date_clauses) + ')'
        if pos:
            sql += ' AND (o.value,o.node_id)<(?,?)'
            params.extend(pos)
        sql += ' ORDER BY o.value DESC,o.node_id DESC LIMIT ?'
        size = max(1, int(limit))
        params.append(size + 1)
        rows = conn.execute(sql, params).fetchall()
    finally:
        conn.close()
    has_more = len(rows) > size
    rows = rows[:size]
    ids = [str(row[0]) for row in rows]
    next_cursor = json.dumps([signature(None) + ":" + os.path.basename(path), None, None,
                              True, str(rows[-1][1]), ids[-1]], separators=(",", ":")) if ids and has_more else None
    return {"ids": ids, "has_more": has_more, "next_cursor": next_cursor}


def select_date_sort(date_path, source, field, *, limit=100, cursor=None, descending=True,
                     date_filter=None, hash_filter=None, numeric=False):
    """Sort by a date or numeric index, including missing/invalid values.

    Empty dates sort before dates ascending and after dates descending. Equal
    dates are ordered by storage key. Both branches use SQLite indexes.
    """
    with locked(date_path) as date_conn:
        index_ready = numeric_ready(date_conn, field) if numeric else ready(date_conn, field)
        if not index_ready and not numeric:
            raise RuntimeError("Date index is not built or its field changed; rebuild class indexes")
    if numeric and not index_ready:
        rebuild_numeric(date_path, source, field)
    signature_value = ["number-sort-v1" if numeric else "date-sort-v1", os.path.basename(date_path), field, bool(descending)]
    position = None
    if cursor:
        try:
            token = json.loads(cursor)
            if (not isinstance(token, list) or len(token) != 6 or token[:4] != signature_value
                    or not all(isinstance(x, str) for x in token[4:])):
                raise ValueError()
            position = token[4:]
        except (TypeError, ValueError):
            raise ValueError("Invalid cursor for this date sort")
    if date_filter:
        filter_path, filter_field, date_from, date_to = date_filter
        low, high = date_key(date_from, required=True), date_key(date_to, required=True)
        if low and high and low > high:
            raise ValueError("Period start is after period end")
        with locked(filter_path) as date_conn:
            if not ready(date_conn, filter_field):
                raise RuntimeError("Date index is not built or its field changed; rebuild class indexes")
    conn = sqlite3.connect(source, timeout=120)
    try:
        conn.execute("ATTACH DATABASE ? AS date_db", (date_path,))
        if date_filter:
            conn.execute("ATTACH DATABASE ? AS filter_date_db", (filter_path,))
        delta_exists = False
        if hash_filter:
            hash_path, delta_path, values, negate = hash_filter
            conn.execute("ATTACH DATABASE ? AS hash_db", (hash_path,))
            if os.path.isfile(delta_path):
                conn.execute("ATTACH DATABASE ? AS delta_db", (delta_path,))
                delta_exists = bool(conn.execute("SELECT 1 FROM delta_db.sqlite_master WHERE type='table' AND name='index_delta'").fetchone())

        def filters_for(node_expr):
            clauses, args = [], []
            if date_filter:
                match = [f'f.node_id={node_expr}']
                if low:
                    match.append('f.value>=?')
                    args.append(low)
                if high:
                    match.append('f.value<=?')
                    args.append(high)
                clauses.append('(EXISTS (SELECT 1 FROM filter_date_db.ordered_entries f WHERE ' + ' AND '.join(match) + '))')
            if hash_filter:
                choices = []
                for value in dict.fromkeys(str(v) for v in values if str(v)):
                    if delta_exists:
                        choices.append(f'(EXISTS (SELECT 1 FROM hash_db.noda_hash_entries b WHERE b.value=? AND b.node_id={node_expr}) '
                                       f'AND NOT EXISTS (SELECT 1 FROM delta_db.index_delta x WHERE x.value=? AND x.node_id={node_expr} AND x.present=0) '
                                       f'OR EXISTS (SELECT 1 FROM delta_db.index_delta x WHERE x.value=? AND x.node_id={node_expr} AND x.present=1))')
                        args.extend((value, value, value))
                    else:
                        choices.append(f'EXISTS (SELECT 1 FROM hash_db.noda_hash_entries b WHERE b.value=? AND b.node_id={node_expr})')
                        args.append(value)
                expression = '(' + ' OR '.join(choices) + ')' if choices else '0'
                clauses.append(('NOT ' if negate else '') + expression)
            return clauses, args

        size = max(1, int(limit))
        direction = 'DESC' if descending else 'ASC'
        op = '<' if descending else '>'
        rows = []

        def read_dates():
            if position and not position[0]:
                # Descending has passed dates; ascending is still in blanks.
                if descending:
                    return
                date_position = None
            else:
                date_position = position
            sql = 'SELECT d.value,d.node_id FROM date_db.ordered_entries d'
            clauses, params = filters_for('d.node_id')
            if date_position:
                clauses.append(f'(d.value,d.node_id){op}(?,?)')
                params.extend(date_position)
            if clauses:
                sql += ' WHERE ' + ' AND '.join(clauses)
            sql += f' ORDER BY d.value {direction},d.node_id {direction} LIMIT ?'
            params.append(size + 1 - len(rows))
            rows.extend(conn.execute(sql, params).fetchall())

        def read_missing():
            if position and position[0]:
                # Ascending has passed blanks; descending has not reached them.
                if not descending:
                    return
                missing_id = None
            else:
                missing_id = position[1] if position else None
            sql = ("SELECT '',s.key FROM unnamed s WHERE NOT EXISTS "
                   "(SELECT 1 FROM date_db.ordered_entries d WHERE d.node_id=s.key)")
            clauses, params = filters_for('s.key')
            if clauses:
                sql += ' AND ' + ' AND '.join(clauses)
            if missing_id is not None:
                sql += f' AND s.key{op}?'
                params.append(missing_id)
            sql += f' ORDER BY s.key {direction} LIMIT ?'
            params.append(size + 1 - len(rows))
            rows.extend(conn.execute(sql, params).fetchall())

        readers = (read_dates, read_missing) if descending else (read_missing, read_dates)
        for reader in readers:
            if len(rows) >= size + 1:
                break
            reader()
    finally:
        conn.close()
    has_more = len(rows) > size
    rows = rows[:size]
    ids = [str(row[1]) for row in rows]
    next_cursor = json.dumps(signature_value + [str(rows[-1][0]), ids[-1]], separators=(",", ":")) if ids and has_more else None
    return {"ids": ids, "has_more": has_more, "next_cursor": next_cursor}


def select_hash_sort(hash_path, delta_path, source, *, limit=100, cursor=None, descending=True,
                     date_filter=None, hash_filter=None):
    """Sort by an effective scalar hash-index value, including absent values.

    Indexes must represent one scalar value per node. The cursor orders by the
    stored index key and node ID; callers must retain this same key for merges.
    """
    sig = ["hash-sort-v1", os.path.basename(hash_path), bool(descending)]
    position = None
    if cursor:
        try:
            token = json.loads(cursor)
            if (not isinstance(token, list) or len(token) != 5 or token[:3] != sig
                    or not all(isinstance(x, str) for x in token[3:])):
                raise ValueError()
            position = token[3:]
        except (TypeError, ValueError):
            raise ValueError("Invalid cursor for this hash sort")
    if date_filter:
        date_path, date_field, date_from, date_to = date_filter
        low, high = date_key(date_from, required=True), date_key(date_to, required=True)
        if low and high and low > high:
            raise ValueError("Period start is after period end")
        with locked(date_path) as date_conn:
            if not ready(date_conn, date_field):
                raise RuntimeError("Date index is not built or its field changed; rebuild class indexes")
    conn = sqlite3.connect(source, timeout=120)
    try:
        conn.execute("ATTACH DATABASE ? AS hash_db", (hash_path,))
        if date_filter:
            conn.execute("ATTACH DATABASE ? AS filter_date_db", (date_path,))
        filter_delta_exists = False
        if hash_filter:
            filter_hash_path, filter_delta_path, values, negate = hash_filter
            conn.execute("ATTACH DATABASE ? AS filter_hash_db", (filter_hash_path,))
            if os.path.isfile(filter_delta_path):
                conn.execute("ATTACH DATABASE ? AS filter_delta_db", (filter_delta_path,))
                filter_delta_exists = bool(conn.execute("SELECT 1 FROM filter_delta_db.sqlite_master WHERE type='table' AND name='index_delta'").fetchone())
        delta_exists = False
        if os.path.isfile(delta_path):
            conn.execute("ATTACH DATABASE ? AS delta_db", (delta_path,))
            delta_exists = bool(conn.execute("SELECT 1 FROM delta_db.sqlite_master WHERE type='table' AND name='index_delta'").fetchone())
            if delta_exists and not conn.execute("SELECT 1 FROM delta_db.sqlite_master WHERE type='index' AND name='idx_index_delta_node'").fetchone():
                # Missing-value detection probes the delta by node ID. Older
                # sidecars only index by value; create this secondary index once.
                conn.execute("CREATE INDEX IF NOT EXISTS delta_db.idx_index_delta_node ON index_delta(node_id,present,value)")
                conn.commit()
        def filters_for(node_expr):
            clauses, args = [], []
            if date_filter:
                match = [f'f.node_id={node_expr}']
                if low:
                    match.append('f.value>=?')
                    args.append(low)
                if high:
                    match.append('f.value<=?')
                    args.append(high)
                clauses.append('(EXISTS (SELECT 1 FROM filter_date_db.ordered_entries f WHERE ' + ' AND '.join(match) + '))')
            if hash_filter:
                choices = []
                for value in dict.fromkeys(str(v) for v in values if str(v)):
                    if filter_delta_exists:
                        choices.append(f'(EXISTS (SELECT 1 FROM filter_hash_db.noda_hash_entries h WHERE h.value=? AND h.node_id={node_expr}) '
                                       f'AND NOT EXISTS (SELECT 1 FROM filter_delta_db.index_delta x WHERE x.value=? AND x.node_id={node_expr} AND x.present=0) '
                                       f'OR EXISTS (SELECT 1 FROM filter_delta_db.index_delta x WHERE x.value=? AND x.node_id={node_expr} AND x.present=1))')
                        args.extend((value, value, value))
                    else:
                        choices.append(f'EXISTS (SELECT 1 FROM filter_hash_db.noda_hash_entries h WHERE h.value=? AND h.node_id={node_expr})')
                        args.append(value)
                expression = '(' + ' OR '.join(choices) + ')' if choices else '0'
                clauses.append(('NOT ' if negate else '') + expression)
            return clauses, args

        base_active = ('NOT EXISTS (SELECT 1 FROM delta_db.index_delta d WHERE d.value=b.value AND d.node_id=b.node_id AND d.present=0)' if delta_exists else '1')
        direction = 'DESC' if descending else 'ASC'
        op = '<' if descending else '>'
        size = max(1, int(limit))
        rows = []

        def read_values():
            if position and not position[0]:
                if descending:
                    return
                value_pos = None
            else:
                value_pos = position
            branches = [f'SELECT b.value AS value,b.node_id AS node_id FROM hash_db.noda_hash_entries b WHERE {base_active}']
            if delta_exists:
                branches.append('SELECT d.value AS value,d.node_id AS node_id FROM delta_db.index_delta d '
                                'WHERE d.present=1 AND NOT EXISTS (SELECT 1 FROM hash_db.noda_hash_entries b WHERE b.value=d.value AND b.node_id=d.node_id)')
            params = []
            for i, (prefix, node_expr) in enumerate((('b.value,b.node_id', 'b.node_id'), ('d.value,d.node_id', 'd.node_id')) if delta_exists else (('b.value,b.node_id', 'b.node_id'),)):
                clauses, filter_args = filters_for(node_expr)
                if clauses:
                    branches[i] += ' AND ' + ' AND '.join(clauses)
                    params.extend(filter_args)
                if value_pos:
                    branches[i] += f' AND ({prefix}){op}(?,?)'
                    params.extend(value_pos)
            sql = ' UNION ALL '.join(branches) + f' ORDER BY value {direction},node_id {direction} LIMIT ?'
            params.append(size + 1 - len(rows))
            rows.extend(conn.execute(sql, params).fetchall())

        def read_missing():
            if position and position[0]:
                if not descending:
                    return
                missing_id = None
            else:
                missing_id = position[1] if position else None
            sql = ("SELECT '',s.key FROM unnamed s WHERE NOT EXISTS "
                   f'(SELECT 1 FROM hash_db.noda_hash_entries b WHERE b.node_id=s.key AND {base_active})')
            if delta_exists:
                sql += ' AND NOT EXISTS (SELECT 1 FROM delta_db.index_delta d WHERE d.node_id=s.key AND d.present=1)'
            clauses, params = filters_for('s.key')
            if clauses:
                sql += ' AND ' + ' AND '.join(clauses)
            if missing_id is not None:
                sql += f' AND s.key{op}?'
                params.append(missing_id)
            sql += f' ORDER BY s.key {direction} LIMIT ?'
            params.append(size + 1 - len(rows))
            rows.extend(conn.execute(sql, params).fetchall())

        readers = (read_values, read_missing) if descending else (read_missing, read_values)
        for reader in readers:
            if len(rows) >= size + 1:
                break
            reader()
    finally:
        conn.close()
    has_more = len(rows) > size
    rows = rows[:size]
    next_cursor = json.dumps(sig + [str(rows[-1][0]), str(rows[-1][1])], separators=(",", ":")) if rows and has_more else None
    return {"entries": [(str(value), str(uid)) for value, uid in rows],
            "has_more": has_more, "next_cursor": next_cursor}
