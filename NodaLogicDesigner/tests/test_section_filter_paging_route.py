"""Exercise the complete section route with real SQLite indexes and cursors."""
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import ExitStack, closing
from types import SimpleNamespace
from unittest.mock import patch

from flask import Flask
import nodes
from client_app import routes


class SectionRouteDocument(nodes.Node):
    @classmethod
    def _get_defined_indexes(cls, config_uid=None):
        return [
            {'name': 'by_date', 'kind': 'date_index', 'keys': 'doc_date', 'filter_type': 'date'},
            {'name': 'by_status', 'kind': 'hash_index', 'keys': 'status', 'filter_type': 'string'},
            {'name': 'by_done', 'kind': 'hash_index', 'keys': 'done', 'filter_type': 'boolean'},
            {'name': 'by_amount', 'kind': 'hash_index', 'keys': 'amount', 'filter_type': 'number'},
            {'name': 'by_warehouse', 'kind': 'hash_index', 'keys': 'warehouse', 'filter_type': 'string'},
            {'name': 'by_text', 'kind': 'text_index', 'keys': 'status', 'filter_type': 'string'},
        ]


class SectionFilterPagingRouteTests(unittest.TestCase):
    def test_date_and_hash_filter_page_entire_result(self):
        old_storage = nodes.STORAGE_BASE_PATH
        with tempfile.TemporaryDirectory() as folder:
            os.mkdir(os.path.join(folder, 'node_storage'))
            nodes.STORAGE_BASE_PATH = os.path.join(folder, 'node_storage')
            reactive_patch = patch.object(nodes, '_reactive_module', return_value=None)
            reactive_patch.start()
            try:
                rows = [{'_id': f'{i:03d}', 'status': 'open' if i < 110 else 'closed', 'done': i % 3 == 0,
                         'doc_date': '2026-11-15' if i < 110 else '2026-12-15',
                         'amount': '1,5' if i == 0 else str(120 - i), 'warehouse': 'north' if i % 2 else 'south',
                         '_created_date': '2026-01-01T00:00:00Z'} for i in range(120)]
                rows += [{'_id': '120', 'status': 'closed'}, {'_id': '121', 'status': 'closed', 'doc_date': 'invalid'}]
                SectionRouteDocument.bulk_upsert(rows, 'cfg', run_handlers=False)
                SectionRouteDocument.rebuild_plain_indexes_fast('cfg')
                cls_meta = {'name': 'SectionRouteDocument', 'class_type': 'data_node',
                            'indexes': SectionRouteDocument._get_defined_indexes('cfg'),
                            'display_image_table': 'Date|@doc_date,Status|@status,Amount|@amount',
                            'data_structure': 'Status|status:string\nDate|doc_date:date\nAmount|amount:number'}
                parsed = {'classes_by_section': {'orders': [cls_meta]}, 'sections': [],
                          'cfg': {'sections': [{'code':'orders'}], 'classes':[cls_meta]},
                          'classes': {'SectionRouteDocument': cls_meta}}
                repo = SimpleNamespace(id=1, config_uid='cfg', name='Repo', base_url='')
                query = SimpleNamespace(filter_by=lambda **kwargs: SimpleNamespace(all=lambda: [repo]))
                app = Flask(__name__)
                original_join = os.path.join
                def storage_join(*parts):
                    if parts[0] == 'node_storage':
                        return original_join(folder, *parts)
                    return original_join(*parts)
                class PathProxy:
                    def __getattr__(self, name):
                        return getattr(os.path, name)
                    join = staticmethod(storage_join)
                class OsProxy:
                    path = PathProxy()
                    def __getattr__(self, name):
                        return getattr(os, name)
                with ExitStack() as stack:
                    stack.enter_context(patch.object(routes, 'os', OsProxy()))
                    for target, name, value in [
                        (routes.models, 'Repo', SimpleNamespace(query=query)),
                        (routes, '_ngenie_effective_user_id', lambda: 1),
                        (routes, 'get_parsed_config', lambda *args, **kwargs: parsed),
                        (routes, '_client_extension_load_state', lambda: {'classes': [], 'sections': []}),
                        (routes, '_client_extension_config_section_meta_with_repo', lambda *args: ({}, repo)),
                        (routes, '_client_db_section_form_ref', lambda *args: ''),
                        (routes, '_with_received_nodes_section', lambda *args: []),
                        (routes, 'build_global_sections', lambda *args: []),
                        (routes, '_client_user_can_access_class', lambda *args, **kwargs: True),
                        (routes, '_client_user_can_access_node', lambda *args, **kwargs: True),
                        (routes, '_client_extension_items_for_section', lambda *args, **kwargs: ([], [], {})),
                        (routes, '_load_server_node_class', lambda *args: SectionRouteDocument),
                    ]:
                        stack.enter_context(patch.object(target, name, value))
                    original_indexes = SectionRouteDocument._get_defined_indexes
                    def indexes_in_repo_context(config_uid):
                        self.assertIs(nodes.CURRENT_PARSED_CONFIG.get(), parsed)
                        return original_indexes(config_uid)
                    with patch.object(SectionRouteDocument, '_get_defined_indexes', side_effect=indexes_in_repo_context) as get_indexes:
                        with app.test_request_context('/client/api/section_data', query_string={
                                'section_code':'orders', 'view':'table', 'paging':'1'}):
                            payload = routes.api_section_data.__wrapped__().get_json()
                        self.assertTrue(payload['meta']['page']['enabled'])
                        self.assertIn('Date', payload['meta']['sort_headers'])
                        self.assertEqual(get_indexes.call_count, 1)
                    with patch.object(SectionRouteDocument, '_hash_index_v2_exists', return_value=False), \
                         patch.object(routes, '_fetch_nodes_for_class', return_value=[]):
                        with app.test_request_context('/client/api/section_data', query_string={
                                'section_code':'orders', 'view':'table', 'paging':'1'}):
                            payload = routes.api_section_data.__wrapped__().get_json()
                        self.assertTrue(payload['meta']['page']['enabled'])
                        self.assertEqual(payload['meta']['page']['sort_rebuild_index'],
                                         {'class':'SectionRouteDocument', 'index':'by_status'})
                        for filters in ([{'name':'by_status', 'op':'eq', 'value':'open', 'filter_type':'string'}],
                                        [{'name':'by_status', 'op':'contains', 'value':'op', 'filter_type':'string'},
                                         {'name':'by_done', 'op':'eq', 'value':'false', 'filter_type':'boolean'}]):
                            with app.test_request_context('/client/api/section_data', query_string={
                                    'section_code':'orders', 'view':'table', 'paging':'1',
                                    'index_filters':json.dumps(filters)}):
                                payload = routes.api_section_data.__wrapped__().get_json()
                            self.assertFalse(payload['meta']['page']['enabled'])
                            self.assertEqual(payload['meta']['page']['rebuild_index'],
                                             {'class':'SectionRouteDocument', 'index':'by_status'})
                    for flt in (
                        {'name':'by_date', 'op':'between', 'value':['2026-11-01','2026-11-30'], 'filter_type':'date'},
                        {'name':'by_status', 'op':'eq', 'value':'open', 'filter_type':'string'},
                        {'name':'by_done', 'op':'eq', 'value':'false', 'filter_type':'boolean'},
                        {'name':'by_done', 'op':'eq', 'value':'true', 'filter_type':'boolean'},
                        {'name':'by_done', 'op':'ne', 'value':'true', 'filter_type':'boolean'},
                    ):
                        cursor, found = None, []
                        while True:
                            args = {'section_code':'orders', 'view':'table', 'paging':'1',
                                    'index_name':flt['name'], 'index_filters':json.dumps([flt])}
                            if cursor:
                                args['cursor'] = cursor
                            with app.test_request_context('/client/api/section_data', query_string=args):
                                response = routes.api_section_data.__wrapped__()
                                self.assertFalse(isinstance(response, tuple), response)
                                payload = response.get_json()
                            self.assertTrue(payload['ok'], payload)
                            self.assertTrue(payload['meta']['page']['enabled'], payload)
                            found.extend(item['id'] for item in payload['items'])
                            cursor = payload['meta']['page']['next_cursor']
                            if not cursor:
                                break
                        if flt['name'] == 'by_done':
                            expected = [f'{i:03d}' for i in range(121, -1, -1) if (i < 120 and i % 3 == 0) == ((flt['value'] == 'true') != (flt['op'] == 'ne'))]
                        else:
                            expected = [f'{i:03d}' for i in range(109, -1, -1)]
                        self.assertEqual(found, expected)
                    for op, value in [('contains','OPEN'), ('eq','open'), ('match','pen'), ('not_contains','closed')]:
                        cursor, found = None, []
                        while True:
                            args = {'section_code':'orders', 'view':'table', 'paging':'1',
                                    'index_filters':json.dumps([{'name':'by_text', 'op':op, 'value':value, 'filter_type':'string'}])}
                            if cursor:
                                args['cursor'] = cursor
                            with app.test_request_context('/client/api/section_data', query_string=args):
                                response = routes.api_section_data.__wrapped__()
                                self.assertFalse(isinstance(response, tuple), response)
                                payload = response.get_json()
                            self.assertTrue(payload['meta']['page']['enabled'], payload)
                            found.extend(item['id'] for item in payload['items'])
                            cursor = payload['meta']['page']['next_cursor']
                            if not cursor:
                                break
                        self.assertEqual(found, [f'{i:03d}' for i in range(109, -1, -1)])
                    definitions = SectionRouteDocument._get_defined_indexes('cfg')
                    trigram_definitions = [dict(idx, kind='trigram_index') if idx['name'] == 'by_text' else idx for idx in definitions]
                    with patch.object(SectionRouteDocument, '_get_defined_indexes', return_value=trigram_definitions):
                        cls_meta['indexes'] = trigram_definitions
                        try:
                            expected_ids = set(SectionRouteDocument.find_ids_by_index_filter('by_text', 'match', 'opn', 'cfg', filter_type='string'))
                            cursor, found = None, []
                            while True:
                                args = {'section_code':'orders', 'view':'table', 'paging':'1',
                                        'index_filters':json.dumps([{'name':'by_text', 'op':'match', 'value':'opn', 'filter_type':'string'}])}
                                if cursor:
                                    args['cursor'] = cursor
                                with app.test_request_context('/client/api/section_data', query_string=args):
                                    response = routes.api_section_data.__wrapped__()
                                    self.assertFalse(isinstance(response, tuple), response)
                                    payload = response.get_json()
                                self.assertTrue(payload['meta']['page']['enabled'], payload)
                                found.extend(item['id'] for item in payload['items'])
                                cursor = payload['meta']['page']['next_cursor']
                                if not cursor:
                                    break
                            self.assertEqual(set(found), expected_ids)
                            self.assertEqual(len(found), len(set(found)))
                        finally:
                            cls_meta['indexes'] = definitions
                    cursor, found = None, []
                    filters = [{'name':'by_text', 'op':'contains', 'value':'pen', 'filter_type':'string'},
                               {'name':'by_done', 'op':'eq', 'value':'false', 'filter_type':'boolean'}]
                    while True:
                        args = {'section_code':'orders', 'view':'table', 'paging':'1', 'sort_header':'Date',
                                'sort_direction':'asc', 'index_filters':json.dumps(filters)}
                        if cursor:
                            args['cursor'] = cursor
                        with app.test_request_context('/client/api/section_data', query_string=args):
                            response = routes.api_section_data.__wrapped__()
                            self.assertFalse(isinstance(response, tuple), response)
                            payload = response.get_json()
                        self.assertTrue(payload['meta']['page']['enabled'], payload)
                        found.extend(item['id'] for item in payload['items'])
                        cursor = payload['meta']['page']['next_cursor']
                        if not cursor:
                            break
                    self.assertEqual(found, [f'{i:03d}' for i in range(110) if i % 3 != 0])
                    with patch.object(routes, '_nl_context', return_value={}), \
                         patch.object(routes, '_userfiles_dir_for_repo', return_value=folder), \
                         patch.object(routes, 'render_nodalayout_html', return_value='card'):
                        for filters in ([], [
                            {'name':'by_status', 'op':'eq', 'value':'open', 'filter_type':'string'},
                            {'name':'by_done', 'op':'eq', 'value':'false', 'filter_type':'boolean'},
                        ]):
                            cursor, found = None, []
                            while True:
                                args = {'section_code':'orders', 'view':'grid', 'paging':'1',
                                        'index_filters':json.dumps(filters), 'omit_grid_table_values':'1'}
                                if cursor:
                                    args['cursor'] = cursor
                                with app.test_request_context('/client/api/section_data', query_string=args):
                                    response = routes.api_section_data.__wrapped__()
                                    self.assertFalse(isinstance(response, tuple), response)
                                    payload = response.get_json()
                                self.assertTrue(payload['meta']['page']['enabled'], payload)
                                self.assertIn('Date', payload['meta']['table_headers'])
                                self.assertTrue(all(item['table_values'] == {} for item in payload['items']))
                                found.extend(item['id'] for item in payload['items'])
                                cursor = payload['meta']['page']['next_cursor']
                                if not cursor:
                                    break
                            expected = ([f'{i:03d}' for i in range(109, -1, -1) if i % 3 != 0] if filters
                                        else [f'{i:03d}' for i in range(121, -1, -1)])
                            self.assertEqual(found, expected)
                        with app.test_request_context('/client/api/section_data', query_string={
                                'section_code':'orders', 'view':'grid', 'paging':'1'}):
                            payload = routes.api_section_data.__wrapped__().get_json()
                        self.assertIn('Date', payload['items'][0]['table_values'])
                    cursor, found = None, []
                    while True:
                        args = {'section_code':'orders', 'view':'table', 'paging':'1', 'q':'open'}
                        if cursor:
                            args['cursor'] = cursor
                        with app.test_request_context('/client/api/section_data', query_string=args):
                            without_text = [idx for idx in SectionRouteDocument._get_defined_indexes('cfg') if idx['name'] != 'by_text']
                            with patch.object(SectionRouteDocument, '_get_defined_indexes', return_value=without_text):
                                response = routes.api_section_data.__wrapped__()
                            self.assertFalse(isinstance(response, tuple), response)
                            payload = response.get_json()
                        self.assertTrue(payload['meta']['page']['search_scan'])
                        found.extend(item['id'] for item in payload['items'])
                        cursor = payload['meta']['page']['next_cursor']
                        if not cursor:
                            break
                    self.assertEqual(found, [f'{i:03d}' for i in range(109, -1, -1)])
                    many = [{'name':'by_status', 'op':'eq', 'value':'open', 'filter_type':'string'}] * 16
                    many += [{'name':'by_status', 'op':'eq', 'value':'closed', 'filter_type':'string'}]
                    with app.test_request_context('/client/api/section_data', query_string={
                            'section_code':'orders', 'view':'table', 'paging':'1', 'index_filters':json.dumps(many)}):
                        response = routes.api_section_data.__wrapped__()
                        self.assertFalse(isinstance(response, tuple), response)
                        self.assertEqual(response.get_json()['items'], [])
                    for raw in ('not-json', '{}', json.dumps(many * 2)):
                        with app.test_request_context('/client/api/section_data', query_string={
                                'section_code':'orders', 'view':'table', 'paging':'1', 'index_filters':raw}):
                            response, code = routes.api_section_data.__wrapped__()
                        self.assertEqual(code, 400)
                        self.assertFalse(response.get_json()['ok'])
                    ranked_ids = [f'{i:03d}' for i in range(1, 120, 2)] + [f'{i:03d}' for i in range(118, -1, -2)]
                    indexes_with_search = SectionRouteDocument._get_defined_indexes('cfg') + [
                        {'name':'search', 'kind':'text_index', 'keys':'status'}]
                    def indexed_search(cfg, cls, query, limit=None, **kwargs):
                        return ranked_ids[:limit] if limit is not None else list(ranked_ids)
                    with patch.object(SectionRouteDocument, '_get_defined_indexes', return_value=indexes_with_search), \
                         patch.object(routes, '_text_like_index_ids_for_class', side_effect=indexed_search):
                        for apply_filter in (False, True):
                            cursor, found = None, []
                            while True:
                                args = {'section_code':'orders', 'view':'table', 'paging':'1', 'q':'open'}
                                if apply_filter:
                                    args.update(index_name='by_done', index_filters=json.dumps([
                                        {'name':'by_done', 'op':'eq', 'value':'false', 'filter_type':'boolean'}]))
                                if cursor:
                                    args['cursor'] = cursor
                                with app.test_request_context('/client/api/section_data', query_string=args):
                                    response = routes.api_section_data.__wrapped__()
                                    self.assertFalse(isinstance(response, tuple), response)
                                    payload = response.get_json()
                                self.assertTrue(payload['meta']['page']['enabled'], payload)
                                self.assertTrue(payload['meta']['page']['ranked_search'], payload)
                                found.extend(item['id'] for item in payload['items'])
                                cursor = payload['meta']['page']['next_cursor']
                                if not cursor:
                                    break
                            expected = [uid for uid in ranked_ids if not apply_filter or int(uid) % 3 != 0]
                            self.assertEqual(found, expected)
                    semantic_path = os.path.join(folder, 'semantic-test.sqlite')
                    with closing(sqlite3.connect(semantic_path)) as db:
                        db.execute('CREATE TABLE items(node_id TEXT PRIMARY KEY, model TEXT, embedding BLOB, text_value TEXT)')
                        db.execute('CREATE TABLE bands(node_id TEXT, band INTEGER, bucket TEXT)')
                        db.executemany('INSERT INTO items VALUES (?,?,?,?)', [
                            (f'{i:03d}', 'model', str(i / 200).encode(), 'search') for i in range(120)])
                        db.commit()
                    semantic_defs = SectionRouteDocument._get_defined_indexes('cfg') + [
                        {'name':'semantic_search', 'kind':'semantic_index', 'keys':'status'}]
                    with ExitStack() as sem_stack:
                        for name, value in [
                            ('_get_defined_indexes', lambda *args: semantic_defs),
                            ('_semantic_index_model', lambda *args: 'model'),
                            ('_semantic_index_threshold', lambda *args: 0.0),
                            ('_semantic_index_limit', lambda *args: 10),
                            ('_semantic_index_embedding_weight', lambda *args: 1.0),
                            ('_semantic_index_token_weight', lambda *args: 0.0),
                            ('_semantic_embed', lambda *args, **kwargs: [1.0]),
                            ('_semantic_index_conn', lambda *args: sqlite3.connect(semantic_path)),
                            ('_semantic_blob_to_vec', lambda blob: float(blob)),
                            ('_semantic_dot', lambda q, v: v),
                            ('_semantic_mix_score', lambda score, tokens, idx: score),
                            ('_semantic_index_scan_all_limit', lambda *args: 120),
                        ]:
                            sem_stack.enter_context(patch.object(SectionRouteDocument, name, side_effect=value))
                        cursor, found = None, []
                        while True:
                            args = {'section_code':'orders', 'view':'table', 'paging':'1', 'q':'search'}
                            if cursor:
                                args['cursor'] = cursor
                            with app.test_request_context('/client/api/section_data', query_string=args):
                                response = routes.api_section_data.__wrapped__()
                                self.assertFalse(isinstance(response, tuple), response)
                                payload = response.get_json()
                            self.assertTrue(payload['meta']['page']['semantic_limit'])
                            found.extend(item['id'] for item in payload['items'])
                            cursor = payload['meta']['page']['next_cursor']
                            if not cursor:
                                break
                        self.assertEqual(found, [f'{i:03d}' for i in range(119, -1, -1)])
                        filters = [
                            {'name':'semantic_search', 'op':'match', 'value':'search', 'filter_type':'string'},
                            {'name':'by_done', 'op':'eq', 'value':'false', 'filter_type':'boolean'},
                        ]
                        with app.test_request_context('/client/api/section_data', query_string={
                                'section_code':'orders', 'view':'table', 'paging':'1',
                                'index_filters':json.dumps(filters)}):
                            response = routes.api_section_data.__wrapped__()
                            self.assertFalse(isinstance(response, tuple), response)
                            payload = response.get_json()
                        self.assertTrue(payload['meta']['page']['enabled'], payload)
                        self.assertEqual([item['id'] for item in payload['items']],
                                         [f'{i:03d}' for i in range(119, 109, -1) if i % 3 != 0])
                    filters = [
                        {'name':'by_date', 'op':'between', 'value':['2026-11-01','2026-11-30'], 'filter_type':'date'},
                        {'name':'by_done', 'op':'eq', 'value':'false', 'filter_type':'boolean'},
                    ]
                    cursor, found = None, []
                    while True:
                        args = {'section_code':'orders', 'view':'table', 'paging':'1',
                                'index_name':'by_date', 'index_filters':json.dumps(filters)}
                        if cursor:
                            args['cursor'] = cursor
                        with app.test_request_context('/client/api/section_data', query_string=args):
                            response = routes.api_section_data.__wrapped__()
                            self.assertFalse(isinstance(response, tuple), response)
                            payload = response.get_json()
                        self.assertTrue(payload['meta']['page']['enabled'], payload)
                        found.extend(item['id'] for item in payload['items'])
                        cursor = payload['meta']['page']['next_cursor']
                        if not cursor:
                            break
                    self.assertEqual(found, [f'{i:03d}' for i in range(109, -1, -1) if i % 3 != 0])
                    for direction in ('asc', 'desc'):
                        cursor, found = None, []
                        while True:
                            args = {'section_code':'orders', 'view':'table', 'paging':'1',
                                    'sort_header':'Date', 'sort_direction':direction,
                                    'index_name':'by_date', 'index_filters':json.dumps(filters)}
                            if cursor:
                                args['cursor'] = cursor
                            with app.test_request_context('/client/api/section_data', query_string=args):
                                response = routes.api_section_data.__wrapped__()
                                self.assertFalse(isinstance(response, tuple), response)
                                payload = response.get_json()
                            self.assertIn('Date', payload['meta']['sort_headers'])
                            found.extend(item['id'] for item in payload['items'])
                            cursor = payload['meta']['page']['next_cursor']
                            if not cursor:
                                break
                        expected = [f'{i:03d}' for i in range(110) if i % 3 != 0]
                        self.assertEqual(found, expected if direction == 'asc' else list(reversed(expected)))
                    bool_filter = {'name':'by_done', 'op':'eq', 'value':'false', 'filter_type':'boolean'}
                    for direction in ('asc', 'desc'):
                        cursor, found = None, []
                        while True:
                            args = {'section_code':'orders', 'view':'table', 'paging':'1',
                                    'sort_header':'Date', 'sort_direction':direction,
                                    'index_name':'by_done', 'index_filters':json.dumps([bool_filter])}
                            if cursor:
                                args['cursor'] = cursor
                            with app.test_request_context('/client/api/section_data', query_string=args):
                                response = routes.api_section_data.__wrapped__()
                                self.assertFalse(isinstance(response, tuple), response)
                                payload = response.get_json()
                            found.extend(item['id'] for item in payload['items'])
                            cursor = payload['meta']['page']['next_cursor']
                            if not cursor:
                                break
                        expected = ['120', '121'] + [f'{i:03d}' for i in range(120) if i % 3 != 0]
                        self.assertEqual(found, expected if direction == 'asc' else list(reversed(expected)))
                    for direction in ('asc', 'desc'):
                        cursor, found = None, []
                        while True:
                            args = {'section_code':'orders', 'view':'table', 'paging':'1',
                                    'sort_header':'Status', 'sort_direction':direction,
                                    'index_name':'by_date', 'index_filters':json.dumps(filters)}
                            if cursor:
                                args['cursor'] = cursor
                            with app.test_request_context('/client/api/section_data', query_string=args):
                                response = routes.api_section_data.__wrapped__()
                                self.assertFalse(isinstance(response, tuple), response)
                                payload = response.get_json()
                            self.assertIn('Status', payload['meta']['sort_headers'])
                            found.extend(item['id'] for item in payload['items'])
                            cursor = payload['meta']['page']['next_cursor']
                            if not cursor:
                                break
                        expected = [f'{i:03d}' for i in range(110) if i % 3 != 0]
                        self.assertEqual(found, expected if direction == 'asc' else list(reversed(expected)))
                    SectionRouteDocument._apply_hash_index_delta('by_status', 'cfg', '000', set(), {'open'})
                    status_filter = {'name':'by_status', 'op':'eq', 'value':'open', 'filter_type':'string'}
                    with app.test_request_context('/client/api/section_data', query_string={
                            'section_code':'orders', 'view':'table', 'paging':'1', 'sort_header':'Status',
                            'index_name':'by_status', 'index_filters':json.dumps([status_filter])}):
                        response = routes.api_section_data.__wrapped__()
                        self.assertFalse(isinstance(response, tuple), response)
                        self.assertEqual(len(response.get_json()['items']), 50)
                    many_filters = [
                        {'name':'by_date', 'op':'between', 'value':['2026-11-01','2026-11-30'], 'filter_type':'date'},
                        {'name':'by_done', 'op':'eq', 'value':'false', 'filter_type':'boolean'},
                        {'name':'by_status', 'op':'eq', 'value':'open', 'filter_type':'string'},
                        {'name':'by_warehouse', 'op':'in', 'value':['north','south'], 'filter_type':'string'},
                        {'name':'by_amount', 'op':'gte', 'value':'5', 'filter_type':'number'},
                    ]
                    for sort_header in ('', 'Amount', 'Status'):
                        cursor, found = None, []
                        while True:
                            args = {'section_code':'orders', 'view':'table', 'paging':'1',
                                    'index_name':'by_date', 'index_filters':json.dumps(many_filters)}
                            if sort_header:
                                args.update(sort_header=sort_header, sort_direction='asc')
                            if cursor:
                                args['cursor'] = cursor
                            with app.test_request_context('/client/api/section_data', query_string=args):
                                response = routes.api_section_data.__wrapped__()
                                self.assertFalse(isinstance(response, tuple), response)
                                payload = response.get_json()
                            self.assertTrue(payload['meta']['page']['enabled'], payload)
                            found.extend(item['id'] for item in payload['items'])
                            cursor = payload['meta']['page']['next_cursor']
                            if not cursor:
                                break
                        matching = [r for r in rows[:110] if not r['done'] and r['warehouse'] in ('north','south') and float(r['amount'].replace(',', '.')) >= 5]
                        if sort_header == 'Amount':
                            matching.sort(key=lambda r: (nodes._ordered_index.numeric_key(r['amount']), r['_id']))
                        elif sort_header == 'Status':
                            matching.sort(key=lambda r: (r['status'], r['_id']))
                        else:
                            matching.sort(key=lambda r: r['_id'], reverse=True)
                        self.assertEqual(found, [r['_id'] for r in matching])
                    for direction in ('asc', 'desc'):
                        cursor, found = None, []
                        while True:
                            args = {'section_code':'orders', 'view':'table', 'paging':'1',
                                    'sort_header':'Amount', 'sort_direction':direction,
                                    'index_name':'by_date', 'index_filters':json.dumps(filters)}
                            if cursor:
                                args['cursor'] = cursor
                            with app.test_request_context('/client/api/section_data', query_string=args):
                                response = routes.api_section_data.__wrapped__()
                                self.assertFalse(isinstance(response, tuple), response)
                                payload = response.get_json()
                            self.assertIn('Amount', payload['meta']['sort_headers'])
                            found.extend(item['id'] for item in payload['items'])
                            cursor = payload['meta']['page']['next_cursor']
                            if not cursor:
                                break
                        matching = [r for r in rows[:110] if r['done'] is False]
                        expected = [r['_id'] for r in sorted(matching,
                                    key=lambda r: (nodes._ordered_index.numeric_key(r['amount']), r['_id']),
                                    reverse=direction == 'desc')]
                        self.assertEqual(found, expected)
                    for direction in ('asc', 'desc'):
                        cursor, found = None, []
                        while True:
                            args = {'section_code':'orders', 'view':'table', 'paging':'1',
                                    'sort_header':'Amount', 'sort_direction':direction}
                            if cursor:
                                args['cursor'] = cursor
                            with app.test_request_context('/client/api/section_data', query_string=args):
                                response = routes.api_section_data.__wrapped__()
                                self.assertFalse(isinstance(response, tuple), response)
                                payload = response.get_json()
                            found.extend(item['id'] for item in payload['items'])
                            cursor = payload['meta']['page']['next_cursor']
                            if not cursor:
                                break
                        expected = [r['_id'] for r in sorted(rows,
                                    key=lambda r: (nodes._ordered_index.numeric_key(r.get('amount')) or '', r['_id']),
                                    reverse=direction == 'desc')]
                        self.assertEqual(found, expected)
                    for direction in ('asc', 'desc'):
                        cursor, found = None, []
                        while True:
                            args = {'section_code':'orders', 'view':'table', 'paging':'1',
                                    'sort_header':'Status', 'sort_direction':direction}
                            if cursor:
                                args['cursor'] = cursor
                            with app.test_request_context('/client/api/section_data', query_string=args):
                                response = routes.api_section_data.__wrapped__()
                                self.assertFalse(isinstance(response, tuple), response)
                                payload = response.get_json()
                            self.assertIn('Status', payload['meta']['sort_headers'])
                            found.extend(item['id'] for item in payload['items'])
                            cursor = payload['meta']['page']['next_cursor']
                            if not cursor:
                                break
                        expected = [f'{i:03d}' for i in range(110, 122)] + [f'{i:03d}' for i in range(110)]
                        self.assertEqual(found, expected if direction == 'asc' else list(reversed(expected)))
                    for direction in ('asc', 'desc'):
                        cursor, found = None, []
                        while True:
                            args = {'section_code':'orders', 'view':'table', 'paging':'1',
                                    'sort_header':'Date', 'sort_direction':direction}
                            if cursor:
                                args['cursor'] = cursor
                            with app.test_request_context('/client/api/section_data', query_string=args):
                                response = routes.api_section_data.__wrapped__()
                                self.assertFalse(isinstance(response, tuple), response)
                                payload = response.get_json()
                            self.assertIn('Date', payload['meta']['sort_headers'])
                            found.extend(item['id'] for item in payload['items'])
                            cursor = payload['meta']['page']['next_cursor']
                            if not cursor:
                                break
                        expected = ['120', '121'] + [f'{i:03d}' for i in range(120)]
                        self.assertEqual(found, expected if direction == 'asc' else list(reversed(expected)))

            finally:
                for mapping in (nodes.Node._class_storages, nodes.Node._defined_index_storages, nodes.Node._date_index_storages):
                    for key in list(mapping):
                        if str(key).startswith('SectionRouteDocument_'):
                            mapping.pop(key).close()
                reactive_patch.stop()
                nodes.STORAGE_BASE_PATH = old_storage
