"""Indexed section reads preserve index order when fetching SQLite rows in batches."""
import os
import pickle
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from contextlib import closing, nullcontext
from types import SimpleNamespace

from client_app import routes


def routes_os_with_join(join):
    class PathProxy:
        def __getattr__(self, name):
            return getattr(os.path, name)
    path_proxy = PathProxy()
    path_proxy.join = join
    class OsProxy:
        path = path_proxy
        def __getattr__(self, name):
            return getattr(os, name)
    return OsProxy()


class SectionIndexedPageTests(unittest.TestCase):
    def test_indexed_page_preserves_order_and_offset(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'Thing_cfg.sqlite')
            with closing(sqlite3.connect(path)) as conn:
                conn.execute('CREATE TABLE unnamed (key TEXT PRIMARY KEY, value BLOB)')
                conn.executemany('INSERT INTO unnamed VALUES (?, ?)', [
                    (str(i), pickle.dumps({'_id': str(i), '_data': {'value': i}}))
                    for i in range(600)
                ])
                conn.commit()
            class Node:
                @staticmethod
                def find_ids_by_index_filters(filters, config_uid, limit=None):
                    return ['missing'] + [str(i) for i in range(599, -1, -1)]
            original_join = os.path.join
            def storage_join(*parts):
                return path if parts[0] == 'node_storage' else original_join(*parts)
            with patch.object(routes, 'os', routes_os_with_join(storage_join)), \
                 patch.object(routes, '_load_server_node_class', return_value=Node):
                rows = routes._nodes_storage_page('cfg', 'Thing', offset=1, limit=550,
                                                  index_filters=[{'name': 'status'}])
            self.assertEqual([x['_id'] for x in rows], [str(i) for i in range(599, 49, -1)])

    def test_picker_cover_reuses_fetched_data_and_metadata(self):
        data = {"name": "Node title"}
        parsed = {"classes": {"Thing": {}}}
        with patch.object(routes, "_fetch_node_data_for_repo", side_effect=AssertionError("second read")), \
             patch.object(routes, "get_parsed_config", side_effect=AssertionError("second config lookup")), \
             patch.object(routes, "_userfiles_dir_for_repo", return_value=""), \
             patch.object(routes, "_nl_context", return_value={}):
            html = routes._node_cover_html(object(), "Thing", "1", mode="table", data=data, parsed=parsed)
        self.assertIn("Node title", html)

    def test_picker_paging_fills_after_acl_and_hierarchy_filtering(self):
        rows = [{"_id": str(i), "_data": {}} for i in range(13)]
        calls = []
        def storage(cfg, cls, *, offset, limit, q):
            calls.append((offset, limit))
            return rows[offset:offset + limit]
        def acl(cfg, cls, batch, user):
            return [x for x in batch if int(x["_id"]) % 3 != 0]
        repo = SimpleNamespace(config_uid="cfg")
        cursor = None
        all_ids = []
        with patch.object(routes, "_ngenie_effective_user", return_value=object()), \
             patch.object(routes, "_client_user_can_access_class", return_value=True), \
             patch.object(routes, "_client_filter_nodes_for_acl", side_effect=acl), \
             patch.object(routes, "_nodes_config_context", return_value=nullcontext()), \
             patch.object(routes, "_nodes_storage_page", side_effect=storage):
            while True:
                visible, state = [], {}
                for row in routes._client_local_picker_pages(repo, "Thing", "query", {}, 3, cursor, visible, state):
                    if int(row["_id"]) % 2:  # hierarchy predicate after ACL
                        visible.append(row)
                all_ids.extend(x["_id"] for x in visible)
                cursor = state["next_cursor"]
                if not state["has_more"]:
                    break
        self.assertEqual(all_ids, ["1", "5", "7", "11"])
        self.assertTrue(all(size <= 4 for _, size in calls))

    def test_picker_creation_cursor_pages_without_skipping_filtered_rows(self):
        from ordered_node_index import rebuild
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, 'Thing_cfg.sqlite')
            order = os.path.join(folder, 'Thing_cfg__creation_order.sqlite')
            with closing(sqlite3.connect(source)) as conn:
                conn.execute('CREATE TABLE unnamed (key TEXT PRIMARY KEY, value BLOB)')
                conn.executemany('INSERT INTO unnamed VALUES (?,?)', [(str(i), pickle.dumps({
                    '_id': str(i), '_data': {'_created_date': f'2026-01-0{i+1}T00:00:00Z'}
                })) for i in range(7)])
                conn.commit()
            rebuild(order, source)
            original_join = os.path.join
            def storage_join(*parts):
                if parts[0] == 'node_storage':
                    return original_join(folder, parts[-1])
                return original_join(*parts)
            repo = SimpleNamespace(config_uid='cfg')
            with patch.object(routes, 'os', routes_os_with_join(storage_join)), \
                 patch.object(routes, '_ngenie_effective_user', return_value=None), \
                 patch.object(routes, '_nodes_config_context', return_value=nullcontext()):
                for descending in (True, False):
                    cursor, seen = None, []
                    while True:
                        visible, state = [], {}
                        for row in routes._client_local_picker_pages(repo, 'Thing', '', {}, 2, cursor, visible, state, descending=descending):
                            if int(row['_id']) % 2:  # emulate hierarchy filtering
                                visible.append(row)
                        seen.extend(row['_id'] for row in visible)
                        cursor = state['next_cursor']
                        if not state['has_more']:
                            break
                    self.assertEqual(seen, ['5', '3', '1'] if descending else ['1', '3', '5'])

    def test_section_creation_pages_merge_classes_with_equal_timestamps(self):
        with tempfile.TemporaryDirectory() as folder:
            repo = SimpleNamespace(config_uid="cfg", id=1)
            for cls in ("Alpha", "Beta"):
                path = os.path.join(folder, f"{cls}_cfg.sqlite")
                with closing(sqlite3.connect(path)) as conn:
                    conn.execute('CREATE TABLE unnamed (key TEXT PRIMARY KEY, value BLOB)')
                    conn.executemany('INSERT INTO unnamed VALUES (?,?)', [
                        (f"{i:03d}", pickle.dumps({'_id': f"{i:03d}", '_data': {
                            '_created_date': '2026-01-01T00:00:00Z', '_hidden': i == 2}}))
                        for i in range(75)
                    ])
                    conn.commit()
            original_join = os.path.join
            def storage_join(*parts):
                if parts[0] == 'node_storage':
                    return original_join(folder, parts[-1])
                return original_join(*parts)
            boundary, seen = None, []
            with patch.object(routes, 'os', routes_os_with_join(storage_join)), \
                 patch.object(routes, '_client_user_can_access_node', side_effect=lambda cfg, cls, nid, data: nid != '003'):
                while True:
                    combined = []
                    for cls in ('Alpha', 'Beta'):
                        accepted = []
                        for record in routes._section_creation_candidates(repo, cls, boundary, '', lambda: len(accepted), 51):
                            accepted.append((routes._nodes_mod._ordered_index.creation_key(record), 'cfg', '1', cls, record['_section_storage_id']))
                        combined.extend(accepted)
                    combined.sort(reverse=True)
                    has_more = len(combined) > 50
                    page = combined[:50]
                    seen.extend((x[3], x[4]) for x in page)
                    if not has_more:
                        break
                    boundary = page[-1]
            expected = [(cls, f"{i:03d}") for cls in ('Beta', 'Alpha') for i in range(74, -1, -1) if i not in (2, 3)]
            self.assertEqual(seen, expected)
            self.assertEqual(len(seen), len(set(seen)))

    def test_section_date_filter_pages_merge_without_skips(self):
        from ordered_node_index import rebuild, creation_key
        with tempfile.TemporaryDirectory() as folder:
            repo = SimpleNamespace(config_uid="cfg", id=1)
            paths = {}
            for cls in ("Alpha", "Beta"):
                source = os.path.join(folder, f"{cls}_cfg.sqlite")
                order = os.path.join(folder, f"{cls}_cfg__creation_order.sqlite")
                date_path = os.path.join(folder, f"{cls}_cfg__idx__date.sqlite")
                with closing(sqlite3.connect(source)) as conn:
                    conn.execute('CREATE TABLE unnamed (key TEXT PRIMARY KEY, value BLOB)')
                    conn.executemany('INSERT INTO unnamed VALUES (?,?)', [
                        (f"{i:03d}", pickle.dumps({'_id': f"{i:03d}", '_data': {
                            '_created_date': '2026-01-01T00:00:00Z',
                            'date': '2026-11-15' if i % 2 else '2026-12-15'}}))
                        for i in range(75)
                    ])
                    conn.commit()
                rebuild(order, source)
                rebuild(date_path, source, field='date')
                paths[cls] = date_path
            original_join = os.path.join
            def storage_join(*parts):
                return original_join(folder, parts[-1]) if parts[0] == 'node_storage' else original_join(*parts)
            boundary, seen = None, []
            with patch.object(routes, 'os', routes_os_with_join(storage_join)), \
                 patch.object(routes, '_client_user_can_access_node', side_effect=lambda cfg, cls, nid, data: nid != '003'):
                while True:
                    combined = []
                    for cls in ('Alpha', 'Beta'):
                        accepted = []
                        for record in routes._section_creation_candidates(repo, cls, boundary, '', lambda: len(accepted), 51,
                                date_filter=(paths[cls], 'date', '2026-11-01', '2026-11-30')):
                            accepted.append((creation_key(record), 'cfg', '1', cls, record['_section_storage_id']))
                        combined.extend(accepted)
                    combined.sort(reverse=True)
                    has_more = len(combined) > 50
                    page = combined[:50]
                    seen.extend((x[3], x[4]) for x in page)
                    if not has_more:
                        break
                    boundary = page[-1]
            expected = [(cls, f"{i:03d}") for cls in ('Beta', 'Alpha') for i in range(74, -1, -1) if i % 2 and i != 3]
            self.assertEqual(seen, expected)
            self.assertEqual(len(seen), len(set(seen)))

    def test_section_date_sort_merges_multiple_classes_and_missing_dates(self):
        from ordered_node_index import rebuild, date_key
        with tempfile.TemporaryDirectory() as folder:
            repo, paths = SimpleNamespace(config_uid="cfg", id=1), {}
            for cls in ('Alpha', 'Beta'):
                source = os.path.join(folder, f'{cls}_cfg.sqlite')
                index = os.path.join(folder, f'{cls}_cfg__idx__date.sqlite')
                with closing(sqlite3.connect(source)) as conn:
                    conn.execute('CREATE TABLE unnamed (key TEXT PRIMARY KEY, value BLOB)')
                    conn.executemany('INSERT INTO unnamed VALUES (?,?)', [
                        (f'{i:03d}', pickle.dumps({'_id': f'{i:03d}', '_data': {
                            'date': '' if i % 4 == 0 else ('2026-11-15' if i % 2 else '2026-12-15')}}))
                        for i in range(65)])
                    conn.commit()
                rebuild(index, source, field='date')
                paths[cls] = index
            original_join = os.path.join
            def storage_join(*parts):
                return original_join(folder, parts[-1]) if parts[0] == 'node_storage' else original_join(*parts)
            with patch.object(routes, 'os', routes_os_with_join(storage_join)), \
                 patch.object(routes, '_client_user_can_access_node', side_effect=lambda cfg, cls, nid, data: nid != '003'):
                for descending in (False, True):
                    boundary, seen = None, []
                    while True:
                        combined = []
                        for cls in ('Alpha', 'Beta'):
                            accepted = []
                            for record in routes._section_date_sort_candidates(repo, cls, boundary, '', lambda: len(accepted), 51,
                                    paths[cls], 'date', descending):
                                accepted.append((date_key(record['_data']['date']) or '', 'cfg', '1', cls, record['_section_storage_id']))
                            combined.extend(accepted)
                        combined = [x for x in combined if boundary is None or (x < boundary if descending else x > boundary)]
                        combined.sort(reverse=descending)
                        has_more, page = len(combined) > 50, combined[:50]
                        seen.extend(page)
                        if not has_more:
                            break
                        boundary = page[-1]
                    expected = [(date_key('' if i % 4 == 0 else ('2026-11-15' if i % 2 else '2026-12-15')) or '',
                                 'cfg', '1', cls, f'{i:03d}') for cls in ('Alpha', 'Beta') for i in range(65) if i != 3]
                    self.assertEqual(seen, sorted(expected, reverse=descending))
                    self.assertEqual(len(seen), len(set(seen)))

    def test_section_hash_sort_merges_classes_with_delta_and_missing(self):
        with tempfile.TemporaryDirectory() as folder:
            repo, paths = SimpleNamespace(config_uid="cfg", id=1), {}
            for cls in ('Alpha', 'Beta'):
                source = os.path.join(folder, f'{cls}_cfg.sqlite')
                index = os.path.join(folder, f'{cls}_cfg__idx__status.sqlite')
                delta = os.path.join(folder, f'{cls}_cfg__idx__status__delta.sqlite')
                with closing(sqlite3.connect(source)) as conn:
                    conn.execute('CREATE TABLE unnamed (key TEXT PRIMARY KEY, value BLOB)')
                    conn.executemany('INSERT INTO unnamed VALUES (?,?)', [
                        (f'{i:03d}', pickle.dumps({'_id': f'{i:03d}', '_data': {
                            'status': ('z' if cls == 'Beta' and i == 1 else ('' if i % 4 == 0 else ('a' if i % 2 else 'b')))}}))
                        for i in range(65)])
                    conn.commit()
                with closing(sqlite3.connect(index)) as conn:
                    conn.execute('CREATE TABLE noda_hash_entries (value TEXT, node_id TEXT, PRIMARY KEY(value,node_id)) WITHOUT ROWID')
                    conn.execute('CREATE INDEX hash_node ON noda_hash_entries(node_id)')
                    conn.executemany('INSERT INTO noda_hash_entries VALUES (?,?)', [
                        (('a' if i % 2 else 'b'), f'{i:03d}') for i in range(65) if i % 4])
                    conn.commit()
                if cls == 'Beta':
                    with closing(sqlite3.connect(delta)) as conn:
                        conn.execute('CREATE TABLE index_delta (value TEXT, node_id TEXT, present INTEGER, PRIMARY KEY(value,node_id))')
                        conn.executemany('INSERT INTO index_delta VALUES (?,?,?)', [('a','001',0),('z','001',1)])
                        conn.commit()
                paths[cls] = (index, delta)
            original_join = os.path.join
            def storage_join(*parts):
                return original_join(folder, parts[-1]) if parts[0] == 'node_storage' else original_join(*parts)
            with patch.object(routes, 'os', routes_os_with_join(storage_join)), \
                 patch.object(routes, '_client_user_can_access_node', side_effect=lambda cfg, cls, nid, data: nid != '003'):
                for descending in (False, True):
                    boundary, seen = None, []
                    while True:
                        combined = []
                        for cls in ('Alpha', 'Beta'):
                            accepted = []
                            for record in routes._section_hash_sort_candidates(repo, cls, boundary, '', lambda: len(accepted), 51,
                                    paths[cls][0], paths[cls][1], descending):
                                accepted.append((record['_section_sort_value'], 'cfg', '1', cls, record['_section_storage_id']))
                            combined.extend(accepted)
                        combined = [x for x in combined if boundary is None or (x < boundary if descending else x > boundary)]
                        combined.sort(reverse=descending)
                        has_more, page = len(combined) > 50, combined[:50]
                        seen.extend(page)
                        if not has_more:
                            break
                        boundary = page[-1]
                    expected = [('z' if cls == 'Beta' and i == 1 else ('' if i % 4 == 0 else ('a' if i % 2 else 'b')),
                                 'cfg', '1', cls, f'{i:03d}') for cls in ('Alpha', 'Beta') for i in range(65) if i != 3]
                    self.assertEqual(seen, sorted(expected, reverse=descending))
                    self.assertEqual(len(seen), len(set(seen)))

    def test_section_numeric_sort_merges_classes_exactly(self):
        from ordered_node_index import numeric_key
        with tempfile.TemporaryDirectory() as folder:
            repo, paths = SimpleNamespace(config_uid="cfg", id=1), {}
            for cls in ('Alpha', 'Beta'):
                source = os.path.join(folder, f'{cls}_cfg.sqlite')
                index = os.path.join(folder, f'{cls}_cfg__numeric_sort__amount.sqlite')
                with closing(sqlite3.connect(source)) as conn:
                    conn.execute('CREATE TABLE unnamed (key TEXT PRIMARY KEY, value BLOB)')
                    conn.executemany('INSERT INTO unnamed VALUES (?,?)', [
                        (f'{i:03d}', pickle.dumps({'_id': f'{i:03d}', '_data': {
                            'amount': '' if i % 4 == 0 else ('-10' if i % 2 else '2,5')}}))
                        for i in range(65)])
                    conn.commit()
                paths[cls] = index
            original_join = os.path.join
            def storage_join(*parts):
                return original_join(folder, parts[-1]) if parts[0] == 'node_storage' else original_join(*parts)
            with patch.object(routes, 'os', routes_os_with_join(storage_join)), \
                 patch.object(routes, '_client_user_can_access_node', side_effect=lambda cfg, cls, nid, data: nid != '003'):
                for descending in (False, True):
                    boundary, seen = None, []
                    while True:
                        combined = []
                        for cls in ('Alpha', 'Beta'):
                            accepted = []
                            for record in routes._section_date_sort_candidates(repo, cls, boundary, '', lambda: len(accepted), 51,
                                    paths[cls], 'amount', descending, numeric=True):
                                accepted.append((numeric_key(record['_data']['amount']) or '', 'cfg', '1', cls, record['_section_storage_id']))
                            combined.extend(accepted)
                        combined = [x for x in combined if boundary is None or (x < boundary if descending else x > boundary)]
                        combined.sort(reverse=descending)
                        has_more, page = len(combined) > 50, combined[:50]
                        seen.extend(page)
                        if not has_more:
                            break
                        boundary = page[-1]
                    expected = [(numeric_key('' if i % 4 == 0 else ('-10' if i % 2 else '2,5')) or '',
                                 'cfg', '1', cls, f'{i:03d}') for cls in ('Alpha', 'Beta') for i in range(65) if i != 3]
                    self.assertEqual(seen, sorted(expected, reverse=descending))
                    self.assertEqual(len(seen), len(set(seen)))

    def test_unindexed_search_keeps_sort_order_and_stable_ties(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'Thing_cfg.sqlite')
            records = [{'_id': str(i), '_data': {'text':'match' if i % 3 else 'other',
                                                  '_sort_string':str(i % 7)}} for i in range(120)]
            with closing(sqlite3.connect(path)) as conn:
                conn.execute('CREATE TABLE unnamed (key TEXT PRIMARY KEY, value BLOB)')
                conn.executemany('INSERT INTO unnamed VALUES (?,?)', [(r['_id'], pickle.dumps(r)) for r in records])
                conn.commit()
            original_join = os.path.join
            def storage_join(*parts):
                return original_join(folder, parts[-1]) if parts[0] == 'node_storage' else original_join(*parts)
            with patch.object(routes, 'os', routes_os_with_join(storage_join)), \
                 patch.object(routes, '_text_like_index_ids_for_class', return_value=None):
                for reverse in (False, True):
                    if reverse:
                        records[-1]['_data']['_sort_string_desc'] = '3'
                        with closing(sqlite3.connect(path)) as conn:
                            conn.execute('UPDATE unnamed SET value=? WHERE key=?', (pickle.dumps(records[-1]), records[-1]['_id']))
                            conn.commit()
                    matches = [r for r in records if 'match' in r['_data']['text']]
                    matches.sort(key=lambda r: str(r['_data'].get('_sort_string_desc', r['_data']['_sort_string'])), reverse=reverse)
                    expected = [r['_id'] for r in matches[9:26]]
                    page = routes._nodes_storage_page('cfg', 'Thing', offset=9, limit=17, q='match')
                    self.assertEqual([r['_id'] for r in page], expected)

    def test_section_unindexed_search_pages_sparse_matches_across_batches(self):
        from ordered_node_index import creation_key
        with tempfile.TemporaryDirectory() as folder:
            repo = SimpleNamespace(config_uid='cfg', id=1)
            path = os.path.join(folder, 'Thing_cfg.sqlite')
            with closing(sqlite3.connect(path)) as conn:
                conn.execute('CREATE TABLE unnamed (key TEXT PRIMARY KEY, value BLOB)')
                conn.executemany('INSERT INTO unnamed VALUES (?,?)', [
                    (f'{i:04d}', pickle.dumps({'_id': f'{i:04d}', '_data': {
                        '_created_date':'2026-01-01T00:00:00Z', 'text':'needle' if i % 113 == 0 else 'other'}}))
                    for i in range(1000)])
                conn.commit()
            original_join = os.path.join
            def storage_join(*parts):
                return original_join(folder, parts[-1]) if parts[0] == 'node_storage' else original_join(*parts)
            boundary, seen = None, []
            with patch.object(routes, 'os', routes_os_with_join(storage_join)), \
                 patch.object(routes, '_client_user_can_access_node', side_effect=lambda cfg, cls, nid, data: nid != '0452'):
                while True:
                    accepted = []
                    for record in routes._section_creation_candidates(repo, 'Thing', boundary, '', lambda: len(accepted), 4, query='needle'):
                        accepted.append((creation_key(record), 'cfg', '1', 'Thing', record['_section_storage_id']))
                    page, has_more = accepted[:3], len(accepted) > 3
                    seen.extend(x[-1] for x in page)
                    if not has_more:
                        break
                    boundary = page[-1]
            self.assertEqual(seen, [f'{i:04d}' for i in range(999, -1, -1) if i % 113 == 0 and i != 452])

    def test_ranked_pages_merge_per_class_without_losing_order(self):
        with tempfile.TemporaryDirectory() as folder:
            repo, ranked = SimpleNamespace(config_uid='cfg', id=1), {}
            for cls in ('Alpha', 'Beta'):
                path = os.path.join(folder, f'{cls}_cfg.sqlite')
                ranked[cls] = [f'{i:03d}' for i in (range(125) if cls == 'Alpha' else range(124, -1, -1))]
                with closing(sqlite3.connect(path)) as conn:
                    conn.execute('CREATE TABLE unnamed (key TEXT PRIMARY KEY, value BLOB)')
                    conn.executemany('INSERT INTO unnamed VALUES (?,?)', [
                        (uid, pickle.dumps({'_id':uid, '_data':{'value':'match'}})) for uid in ranked[cls]])
                    conn.commit()
            original_join = os.path.join
            def storage_join(*parts):
                return original_join(folder, parts[-1]) if parts[0] == 'node_storage' else original_join(*parts)
            def search(cfg, cls, q, limit=None, **kwargs):
                return ranked[cls][:limit]
            with patch.object(routes, 'os', routes_os_with_join(storage_join)), \
                 patch.object(routes, '_nodes_config_context', return_value=nullcontext()), \
                 patch.object(routes, '_text_like_index_ids_for_class', side_effect=search), \
                 patch.object(routes, '_client_user_can_access_node', side_effect=lambda cfg, cls, nid, data: nid != '003'):
                boundary, found = None, []
                while True:
                    combined = []
                    for cls in ('Alpha', 'Beta'):
                        accepted = []
                        for row in routes._section_ranked_candidates(repo, cls, boundary, '', lambda:len(accepted), 51, 'match', {}):
                            accepted.append((f"{row['_section_rank']:012d}", 'cfg', '1', cls, row['_section_storage_id']))
                        combined.extend(accepted)
                    combined = [x for x in combined if boundary is None or x > boundary]
                    combined.sort()
                    more, page = len(combined) > 50, combined[:50]
                    found.extend(page)
                    if not more:
                        break
                    boundary = page[-1]
                expected = sorted((f'{rank:012d}', 'cfg', '1', cls, uid)
                                  for cls in ('Alpha', 'Beta') for rank, uid in enumerate(ranked[cls]) if uid != '003')
                self.assertEqual(found, expected)
                self.assertEqual(len(found), len(set(found)))

    def test_ranked_prefix_cache_is_bounded_and_invalidated_by_index_change(self):
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'search.sqlite')
            with open(path, 'wb') as file:
                file.write(b'index')
            index = {'name':'search', 'kind':'text_index', 'keys':'value'}
            ids = [str(i) for i in range(1500)]
            finder = Mock(side_effect=lambda name, query, cfg, limit=None: ids[:limit])
            fake = SimpleNamespace(
                _get_defined_indexes=lambda cfg:[index],
                _defined_index_def=lambda name,cfg:index,
                _defined_index_kind=lambda idx:'text_index',
                _is_semantic_index_kind=lambda kind:False,
                _text_search_db_path=lambda name,cfg:path,
                _defined_index_has_rows=lambda name,cfg:True,
                find_ids_by_index=finder)
            routes._ranked_prefix_cache.clear()
            with patch.object(routes, '_load_server_node_class', return_value=fake):
                first = routes._text_like_index_ids_for_class('cfg','Thing','pump',limit=51,ranked_paging=True)
                second = routes._text_like_index_ids_for_class('cfg','Thing','pump',limit=101,ranked_paging=True)
                self.assertEqual(first, ids[:51])
                self.assertEqual(second, ids[:101])
                self.assertEqual(finder.call_count, 1)
                with open(path, 'ab') as file:
                    file.write(b'change')
                routes._text_like_index_ids_for_class('cfg','Thing','pump',limit=51,ranked_paging=True)
                self.assertEqual(finder.call_count, 2)
            routes._ranked_prefix_cache.clear()

    def test_section_view_default_is_backward_compatible(self):
        sections = routes.normalize_sections({'sections': [
            {'code': 'old'}, {'code': 'new', 'web_list_view': 'table'}]})
        self.assertEqual([s['web_list_view'] for s in sections], ['grid', 'table'])


if __name__ == '__main__':
    unittest.main()
