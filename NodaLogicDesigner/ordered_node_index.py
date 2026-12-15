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


def creation_page(path, source, *, limit=100, offset=0, cursor=None):
    if not os.path.exists(source):
        return {"items": [], "has_more": False, "next_cursor": None}
    page = select(path, source, limit=limit, offset=offset, cursor=cursor)
    with closing(sqlite3.connect(source)) as conn:
        items = []
        for uid in page.pop("ids"):
            row = conn.execute('SELECT value FROM "unnamed" WHERE key=?', (uid,)).fetchone()
            if row:
                try:
                    record = pickle.loads(row[0])
                    if isinstance(record, dict):
                        items.append(record)
                except Exception:
                    pass
    page["items"] = items
    return page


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
