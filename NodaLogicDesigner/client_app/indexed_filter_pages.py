"""Bounded, per-page membership checks against existing node indexes.

Each hash/date index is read only for candidate IDs from the current page; no
full match set or complement of a million-node class is materialized.
"""
import math
import os
import re
import sqlite3

import nodes
import ordered_node_index as ordered
import text_paging_index


class UnsupportedFilter(ValueError):
    def __init__(self, message, *, index_name='', reason=''):
        super().__init__(message)
        self.index_name = index_name
        self.reason = reason


def _reference(value):
    try:
        _, cls, uid = nodes.parse_uid_any(str(value).strip())
    except Exception:
        return None
    return (str(cls), str(uid)) if cls and uid else None


def _variants(cls, cfg, value):
    raw = str(value or '').strip()
    if not raw:
        return set()
    result = {raw}
    try:
        _, target, internal = nodes.parse_uid_any(raw)
    except Exception:
        target = internal = None
    if internal:
        result.add(str(internal))
        if target:
            result.add(f'{target}${internal}')
            if cfg:
                result.add(f'{cfg}${target}${internal}')
        elif cfg:
            result.add(f'{cls.__name__}${internal}')
            result.add(f'{cfg}${cls.__name__}${internal}')
    return result


def _finite_number(value):
    try:
        value = float(str(value).strip().replace(',', '.'))
        return value if math.isfinite(value) else None
    except (ValueError, TypeError, OverflowError):
        return None


class IndexedFilterMatcher:
    """Check AND-combined filters using bounded candidate batches."""
    def __init__(self, cls, cfg, filters, *, validate_only=False):
        self.cls, self.cfg, self.plans, self.connections = cls, str(cfg or ''), [], []
        self.validate_only = validate_only
        try:
            for raw in filters:
                self.plans.append(self._prepare(raw))
        except Exception:
            self.close()
            raise

    def close(self):
        for conn in self.connections:
            conn.close()
        self.connections.clear()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def _open(self, path):
        conn = sqlite3.connect(path, timeout=30)
        self.connections.append(conn)
        return conn

    def _prepare_text(self, name, kind, op, value, typ, definition):
        if typ != 'string' or op not in ('eq', 'ne', 'in', 'not_in', 'contains', 'not_contains', 'legacy', 'match'):
            raise UnsupportedFilter('Unsupported text index filter')
        negative = op in ('ne', 'not_in', 'not_contains')
        values = self.cls._filter_values_list(value) if op in ('in', 'not_in', 'legacy', 'match') else [value]
        needles = [str(x if x is not None else '').strip() for x in values if str(x if x is not None else '').strip()]
        if op in ('contains', 'not_contains') and not needles:
            return {'kind':'idset', 'ids':set()}
        def matches(key):
            if op in ('eq', 'ne', 'in', 'not_in'):
                return key in needles
            if op in ('contains', 'not_contains'):
                return needles[0].casefold() in key.casefold()
            if kind == 'trigram_index':
                def normalize(text):
                    return re.sub(r'\s+', ' ', str(text or '').strip().lower())
                def grams(text):
                    text = normalize(text)
                    if not text:
                        return set()
                    if len(text) < 3:
                        return {text}
                    padded = '  ' + text + '  '
                    return {padded[i:i+3] for i in range(len(padded)-2)}
                try:
                    threshold = float(definition.get('threshold', definition.get('min_similarity', definition.get('similarity', 0.28))))
                except (TypeError, ValueError):
                    threshold = 0.28
                threshold = max(0.05, min(1.0, threshold))
                normalized = normalize(key)
                key_grams = grams(normalized)
                if not key_grams:
                    return False
                for needle in needles:
                    needle = normalize(needle)
                    needle_grams = grams(needle)
                    if not needle_grams:
                        continue
                    score = len(needle_grams & key_grams) / max(len(needle_grams), len(key_grams))
                    if needle in normalized or normalized in needle:
                        score = max(score, 0.95)
                    if score >= threshold:
                        return True
                return False
            folded = key.strip().lower()
            return bool(folded) and any(n.lower() in folded or (kind == 'text_index_full' and folded in n.lower()) for n in needles)
        if self.validate_only:
            return {'kind':'idset', 'ids':set()}
        text_paging_index.ensure(self.cls, self.cfg, name, definition)
        target = self._open(self.cls._text_search_db_path(name, self.cfg))
        return {'kind':'text', 'conn':target, 'negative':negative, 'matches':matches}

    def _prepare(self, raw):
        name = str(raw.get('name') or raw.get('index_name') or '').strip()
        idx = self.cls._defined_index_def(name, self.cfg)
        if not idx:
            return {'missing': True}
        kind = self.cls._defined_index_kind(idx)
        op = str(raw.get('op') or raw.get('operator') or 'eq').strip().lower()
        op = {'=':'eq', '==':'eq', 'equals':'eq', '!=':'ne', '<>':'ne',
              'not_equal':'ne', 'notin':'not_in', 'nin':'not_in',
              'notcontains':'not_contains', 'does_not_contain':'not_contains',
              'has':'contains', '=>':'gte', '=<':'lte'}.get(op, op)
        value = raw.get('value')
        typ = str(raw.get('filter_type') or idx.get('filter_type') or 'string').strip().lower()
        if kind in ('text_index', 'text_index_full', 'trigram_index'):
            return self._prepare_text(name, kind, op, value, typ, idx)
        if self.cls._is_semantic_index_kind(kind):
            # Semantic retrieval is a bounded top-k (at most 1000).  Preserve
            # the existing filter's default/configured limit, and use it only
            # for membership: the outer cursor still controls result order.
            matches = set()
            if op in ('legacy', 'match') and not self.validate_only:
                try:
                    matches = {str(uid) for uid in self.cls.find_ids_by_index(name, value, self.cfg)}
                except Exception:
                    pass
            return {'kind':'idset', 'ids':matches}
        if kind == 'date_index':
            if op in ('between', 'range'):
                if isinstance(value, dict):
                    low, high = value.get('from'), value.get('to')
                elif isinstance(value, (list, tuple)) and len(value) == 2:
                    low, high = value
                else:
                    raise ValueError('Date range requires [from, to]')
            elif op == 'eq':
                low = high = value
            elif op == 'gte':
                low, high = value, None
            elif op == 'lte':
                low, high = None, value
            else:
                raise UnsupportedFilter('Unsupported date filter')
            low, high = ordered.date_key(low, required=True), ordered.date_key(high, required=True)
            if low and high and low > high:
                raise ValueError('Period start is after period end')
            path = self.cls._ordered_index_path(self.cfg, name)
            field = self.cls._date_index_field(idx)
            with ordered.locked(path) as check:
                if not ordered.ready(check, field):
                    raise RuntimeError('Date index is not built or its field changed; rebuild class indexes')
            return {'kind':'date', 'conn':self._open(path), 'low':low, 'high':high,
                    'empty':op == 'eq' and value in (None, '')}
        if kind == 'hash_index' and not self.cls._hash_index_v2_exists(name, self.cfg):
            raise UnsupportedFilter('Hash index requires rebuilding', index_name=name, reason='legacy_hash')
        if kind != 'hash_index':
            raise UnsupportedFilter('Filter requires a normalized hash or date index')
        if typ == 'boolean':
            if op not in ('eq', 'ne'):
                raise UnsupportedFilter('Unsupported boolean operator')
        elif typ == 'number':
            if op not in ('eq', 'ne', 'gt', 'gte', 'lt', 'lte', 'in', 'not_in'):
                raise UnsupportedFilter('Unsupported numeric operator')
        elif re.match(r'^(node|dataset)\(.+\)$', typ, flags=re.I):
            if op not in ('eq', 'ne', 'in', 'not_in'):
                raise UnsupportedFilter('Unsupported reference operator')
        elif op not in ('eq', 'ne', 'in', 'not_in', 'contains', 'not_contains', 'legacy', 'match'):
            raise UnsupportedFilter('Unsupported string operator')
        base = self._open(self.cls._text_search_db_path(name, self.cfg))
        delta = None
        delta_path = self.cls._defined_index_delta_path(name, self.cfg)
        if os.path.isfile(delta_path):
            delta = self._open(delta_path)
            exists = delta.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='index_delta'").fetchone()
            if not exists:
                delta.close()
                self.connections.remove(delta)
                delta = None
            else:
                delta.execute('CREATE INDEX IF NOT EXISTS idx_index_delta_node ON index_delta(node_id,present,value)')
                delta.commit()
        values = self.cls._filter_values_list(value) if op in ('in', 'not_in') else [value]
        variants, refs = set(), set()
        for item in values:
            item_variants = _variants(self.cls, self.cfg, item)
            variants.update(item_variants)
            ref = _reference(item)
            if ref and not any(self.cls._hash_index_effective_bucket(name, self.cfg, None, v, limit=1) for v in item_variants):
                refs.add(ref)
        numeric_direct = None
        if typ == 'number' and op in ('eq', 'ne'):
            expected = _finite_number(value)
            if expected is not None:
                raw_number = str(value).strip().replace(',', '.')
                probes = {raw_number, str(expected), format(expected, '.15g')}
                if expected.is_integer():
                    probes.add(str(int(expected)))
                if any(self.cls._hash_index_effective_bucket(name, self.cfg, None, v, limit=1) for v in probes if v):
                    numeric_direct = probes
        return {'kind':'hash', 'base':base, 'delta':delta, 'op':op, 'value':value,
                'type':typ, 'values':values, 'variants':variants, 'refs':refs,
                'numeric_direct':numeric_direct}

    def filter_ids(self, ids):
        """Return matching IDs in input order; call with at most a few hundred IDs."""
        current = [str(x) for x in ids]
        for plan in self.plans:
            if not current or plan.get('missing'):
                return []
            if plan['kind'] == 'idset':
                current = [uid for uid in current if uid in plan['ids']]
                continue
            if plan['kind'] == 'text':
                found = set()
                for start in range(0, len(current), 300):
                    batch = current[start:start+300]
                    marks = ','.join('?' for _ in batch)
                    found.update(str(uid) for uid, value in plan['conn'].execute('SELECT node_id,value FROM noda_text_paging WHERE node_id IN (' + marks + ')', batch) if plan['matches'](str(value)))
                current = [uid for uid in current if (uid not in found if plan['negative'] else uid in found)]
                continue
            if plan['kind'] == 'date':
                keys = {}
                for start in range(0, len(current), 300):
                    batch = current[start:start+300]
                    sql = 'SELECT node_id,value FROM ordered_entries WHERE node_id IN (' + ','.join('?' for _ in batch) + ')'
                    keys.update((str(uid), str(value)) for uid, value in plan['conn'].execute(sql, batch))
                current = [uid for uid in current if not plan['empty'] and uid in keys and
                           (not plan['low'] or keys[uid] >= plan['low']) and
                           (not plan['high'] or keys[uid] <= plan['high'])]
                continue
            values = {uid:set() for uid in current}
            for start in range(0, len(current), 300):
                batch = current[start:start+300]
                marks = ','.join('?' for _ in batch)
                for uid, key in plan['base'].execute('SELECT node_id,value FROM noda_hash_entries WHERE node_id IN (' + marks + ')', batch):
                    if str(uid) in values:
                        values[str(uid)].add(str(key))
                if plan['delta'] is not None:
                    for uid, key, present in plan['delta'].execute('SELECT node_id,value,present FROM index_delta WHERE node_id IN (' + marks + ')', batch):
                        uid, key = str(uid), str(key)
                        if uid in values:
                            (values[uid].add if present else values[uid].discard)(key)
            current = [uid for uid in current if self._matches(plan, values[uid])]
        return current

    def _matches(self, plan, keys):
        typ, op, value = plan['type'], plan['op'], plan['value']
        if typ == 'boolean':
            wanted = self.cls._filter_bool(value)
            found = any(str(key).strip().casefold() == 'true' for key in keys)
            return (found if wanted is True else not found) if op == 'eq' else (found if wanted is False else not found)
        if typ == 'number':
            expected = [_finite_number(v) for v in plan['values']]
            expected = [n for n in expected if n is not None]
            if not expected:
                return False
            numbers = [n for n in (_finite_number(key) for key in keys) if n is not None]
            if op in ('eq', 'ne', 'in', 'not_in'):
                if op in ('eq', 'ne') and plan['numeric_direct'] is not None:
                    found = bool(keys.intersection(plan['numeric_direct']))
                else:
                    found = any(n in expected for n in numbers)
                return not found if op in ('ne', 'not_in') else found
            target = expected[0]
            return any({'gt':n > target, 'gte':n >= target, 'lt':n < target, 'lte':n <= target}[op] for n in numbers)
        if op in ('contains', 'not_contains'):
            needle = str(value or '').strip().casefold()
            if not needle:
                return False
            found = any(needle in str(key).casefold() for key in keys)
            return not found if op == 'not_contains' else found
        found = any(key in plan['variants'] or (_reference(key) in plan['refs'] if plan['refs'] else False) for key in keys)
        return not found if op in ('ne', 'not_in') else found
