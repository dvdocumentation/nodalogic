"""Bounded, local diagnostics for synchronous node saves (outside node JSON)."""
import json
import logging
import os
import sqlite3
import time
from contextlib import contextmanager, closing
from contextvars import ContextVar
from datetime import datetime, timezone
from functools import wraps

_active = ContextVar('node_save_metrics', default=None)


@contextmanager
def span(name):
    state = _active.get()
    if state is None:
        yield
        return
    stack = state['stack']
    path = tuple(frame[0] for frame in stack) + (str(name),)
    frame = [str(name), time.perf_counter(), 0.0]
    stack.append(frame)
    try:
        yield
    finally:
        elapsed = (time.perf_counter() - frame[1]) * 1000
        stack.pop()
        if stack:
            stack[-1][2] += elapsed
        row = state['spans'].setdefault(path, {'path': list(path), 'calls': 0, 'ms': 0.0, 'self_ms': 0.0})
        row['calls'] += 1
        row['ms'] += elapsed
        row['self_ms'] += max(0, elapsed - frame[2])


def timed(name):
    def decorate(fn):
        @wraps(fn)
        def run(*args, **kwargs):
            with span(name):
                return fn(*args, **kwargs)
        return run
    return decorate


def _path():
    # Follow the same storage root as Node, including isolated test instances.
    from nodes import STORAGE_BASE_PATH
    return os.path.join(STORAGE_BASE_PATH, 'save_metrics.sqlite')


def _store(identity, result):
    with closing(sqlite3.connect(_path(), timeout=0.25)) as db, db:
        db.execute('CREATE TABLE IF NOT EXISTS save_metrics (config TEXT, class TEXT, node TEXT, body TEXT, PRIMARY KEY(config,class,node))')
        db.execute('INSERT OR REPLACE INTO save_metrics VALUES (?,?,?,?)', (*identity, json.dumps(result)))
        # Diagnostics must not grow with the lifetime of the installation.
        db.execute('DELETE FROM save_metrics WHERE rowid NOT IN (SELECT rowid FROM save_metrics ORDER BY rowid DESC LIMIT 2000)')


def latest(config, class_name, node_id):
    from nodes import extract_internal_id
    if not os.path.exists(_path()):
        return None
    try:
        with closing(sqlite3.connect(_path(), timeout=0.25)) as db, db:
            row = db.execute('SELECT body FROM save_metrics WHERE config=? AND class=? AND node=?',
                             (str(config), str(class_name), extract_internal_id(node_id))).fetchone()
        return json.loads(row[0]) if row else None
    except (sqlite3.Error, ValueError):
        return None


def node_save(fn):
    @wraps(fn)
    def run(node, *args, **kwargs):
        if _active.get() is not None:
            with span('nested save: ' + fn.__name__):
                return fn(node, *args, **kwargs)
        state = {'stack': [], 'spans': {}}
        token = _active.set(state)
        started = time.perf_counter()
        result = {'at': datetime.now(timezone.utc).isoformat(), 'ok': False, 'operation': fn.__name__}
        try:
            with span('save'):
                value = fn(node, *args, **kwargs)
            result['ok'] = value is not False
            return value
        finally:
            result['total_ms'] = round((time.perf_counter() - started) * 1000, 3)
            result['spans'] = list(state['spans'].values())
            for row in result['spans']:
                for key in ('ms', 'self_ms'):
                    row[key] = round(row[key], 3)
            _active.reset(token)
            try:
                from nodes import extract_internal_id
                identity = (str(node._config_uid), str(getattr(node, '_schema_class_name', None) or node.__class__.__name__), extract_internal_id(node._id))
                _store(identity, result)
            except Exception:
                logging.getLogger(__name__).debug('Could not store save metrics', exc_info=True)
    return run
