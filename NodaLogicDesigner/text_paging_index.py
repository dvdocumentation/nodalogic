"""Persistent per-node projection for paging legacy text indexes.

The projection lives in the same SQLite file as the original buckets.  Its
initial build streams source nodes; subsequent bucket and projection changes
are committed together.  The original index remains available to old callers.
"""
import json
import os
import pickle
import sqlite3


def signature(definition):
    keys = definition.get('keys') or definition.get('field') or definition.get('key') or definition.get('fields') or ''
    return json.dumps(['text-paging-v1', keys], ensure_ascii=False, sort_keys=True, default=str)


def ready(conn, definition):
    try:
        row = conn.execute('SELECT signature FROM noda_text_paging_meta WHERE id=1').fetchone()
        return bool(row and row[0] == signature(definition))
    except sqlite3.OperationalError:
        return False


def invalidate(conn):
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='noda_text_paging_meta'").fetchone():
        conn.execute('DELETE FROM noda_text_paging_meta')


def ensure(cls, cfg, name, definition):
    path = cls._text_search_db_path(name, cfg)
    # Create the ordinary index table using the existing storage convention.
    cls._defined_index_storage(name, cfg)
    conn = sqlite3.connect(path, timeout=120, isolation_level=None)
    try:
        if ready(conn, definition):
            return
        conn.execute('BEGIN IMMEDIATE')
        if ready(conn, definition):
            conn.commit()
            return
        conn.execute('CREATE TABLE IF NOT EXISTS noda_text_paging (node_id TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY(node_id,value)) WITHOUT ROWID')
        conn.execute('CREATE TABLE IF NOT EXISTS noda_text_paging_meta (id INTEGER PRIMARY KEY CHECK(id=1), signature TEXT NOT NULL)')
        conn.execute('DELETE FROM noda_text_paging')
        source_path = cls._bulk_storage_path(cfg)
        if os.path.isfile(source_path):
            source = sqlite3.connect(source_path, timeout=120)
            try:
                table = cls._atomic_sqlite_table(source)
                quoted = '"' + table.replace('"', '""') + '"'
                keys = definition.get('keys') or definition.get('field') or definition.get('key') or definition.get('fields') or ''
                batch = []
                for uid, payload in source.execute(f'SELECT key,value FROM {quoted}'):
                    try:
                        record = pickle.loads(payload)
                        data = record.get('_data') if isinstance(record, dict) else None
                    except Exception:
                        continue
                    if not isinstance(data, dict):
                        continue
                    for value in cls._extract_index_values(data, keys):
                        if value:
                            batch.append((str(uid), str(value)))
                    if len(batch) >= 1000:
                        conn.executemany('INSERT OR IGNORE INTO noda_text_paging VALUES (?,?)', batch)
                        batch.clear()
                if batch:
                    conn.executemany('INSERT OR IGNORE INTO noda_text_paging VALUES (?,?)', batch)
            finally:
                source.close()
        conn.execute('INSERT OR REPLACE INTO noda_text_paging_meta VALUES (1,?)', (signature(definition),))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def update(cls, cfg, name, definition, node_id, removed, added):
    path = cls._text_search_db_path(name, cfg)
    conn = sqlite3.connect(path, timeout=120, isolation_level=None)
    try:
        conn.execute('BEGIN IMMEDIATE')
        table = cls._atomic_sqlite_table(conn)
        quoted = '"' + table.replace('"', '""') + '"'
        uid = str(node_id)
        for value in removed | added:
            row = conn.execute(f'SELECT value FROM {quoted} WHERE key=?', (value,)).fetchone()
            bucket = list(pickle.loads(row[0]) or []) if row else []
            if value in removed:
                bucket = [item for item in bucket if str(item) != uid]
            if value in added and not any(str(item) == uid for item in bucket):
                bucket.append(uid)
            if bucket:
                conn.execute(f'INSERT OR REPLACE INTO {quoted}(key,value) VALUES (?,?)',
                             (value, sqlite3.Binary(pickle.dumps(bucket, protocol=pickle.HIGHEST_PROTOCOL))))
            else:
                conn.execute(f'DELETE FROM {quoted} WHERE key=?', (value,))
        if ready(conn, definition):
            conn.executemany('DELETE FROM noda_text_paging WHERE node_id=? AND value=?', ((uid, str(v)) for v in removed))
            conn.executemany('INSERT OR IGNORE INTO noda_text_paging VALUES (?,?)', ((uid, str(v)) for v in added))
        else:
            invalidate(conn)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
