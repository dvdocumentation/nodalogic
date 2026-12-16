"""Compare bounded index membership with existing filter semantics."""
import os
import pickle
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch

import nodes
from client_app.indexed_filter_pages import IndexedFilterMatcher


class FilterPageNode(nodes.Node):
    @classmethod
    def _get_defined_indexes(cls, config_uid=None):
        return [
            {'name':'status', 'kind':'hash_index', 'keys':'status'},
            {'name':'amount', 'kind':'hash_index', 'keys':'amount'},
            {'name':'done', 'kind':'hash_index', 'keys':'done'},
            {'name':'ref', 'kind':'hash_index', 'keys':'ref'},
            {'name':'date', 'kind':'date_index', 'keys':'date'},
            {'name':'text_status', 'kind':'text_index', 'keys':'status'},
            {'name':'text_full', 'kind':'text_index_full', 'keys':'status'},
            {'name':'text_fuzzy', 'kind':'trigram_index', 'keys':'status', 'threshold':0.28},
        ]


class IndexedFilterPagesTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.storage = patch.object(nodes, 'STORAGE_BASE_PATH', self.folder.name)
        self.storage.start()
        self.reactive = patch.object(nodes, '_reactive_module', return_value=None)
        self.reactive.start()
        rows = []
        for i in range(90):
            row = {'_id':f'{i:03d}', 'status':('Новый' if i % 2 else 'готово'),
                   'amount':('10.00' if i % 4 == 0 else str(i % 12)),
                   'ref':('cfg$Customer$one' if i % 2 else 'Customer$two'),
                   'date':('2026-01-15' if i % 2 else '2026-02-15')}
            if i % 3:
                row['done'] = i % 3 == 1
            rows.append(row)
        FilterPageNode.bulk_upsert(rows, 'cfg', run_handlers=False)
        FilterPageNode.rebuild_plain_indexes_fast('cfg')
        FilterPageNode._apply_hash_index_delta('status', 'cfg', '001', {'Новый'}, {'готово'})
        self.ids = [f'{i:03d}' for i in range(90)]

    def tearDown(self):
        for mapping in (nodes.Node._class_storages, nodes.Node._defined_index_storages, nodes.Node._date_index_storages):
            for key in list(mapping):
                if str(key).startswith('FilterPageNode_'):
                    mapping.pop(key).close()
        self.reactive.stop()
        self.storage.stop()
        self.folder.cleanup()

    def test_batch_results_match_existing_operators(self):
        cases = [
            ('status','eq','Новый','string'), ('status','ne','готово','string'),
            ('status','in',['Новый'],'string'), ('status','not_in',['Новый'],'string'),
            ('status','contains','НОВ','string'), ('status','not_contains','НОВ','string'),
            ('amount','eq','10','number'), ('amount','ne','10','number'),
            ('amount','gte','5','number'), ('amount','in',['3','10'],'number'),
            ('done','eq','false','boolean'), ('done','ne','true','boolean'),
            ('ref','eq','cfg$Customer$one','Node(Customer)'),
            ('ref','not_in',['Customer$two'],'Node(Customer)'),
            ('date','between',['2026-01-01','2026-01-31'],'date'),
        ]
        for name, op, value, typ in cases:
            with self.subTest(name=name, op=op, value=value):
                flt = {'name':name, 'op':op, 'value':value, 'filter_type':typ}
                expected = set(FilterPageNode.find_ids_by_index_filter(name, op, value, 'cfg', filter_type=typ))
                with IndexedFilterMatcher(FilterPageNode, 'cfg', [flt]) as matcher:
                    actual = []
                    for i in range(0, len(self.ids), 13):
                        actual.extend(matcher.filter_ids(self.ids[i:i+13]))
                self.assertEqual(set(actual), expected)

    def test_and_filters_stay_in_input_order(self):
        filters = [
            {'name':'status', 'op':'eq', 'value':'Новый', 'filter_type':'string'},
            {'name':'amount', 'op':'gte', 'value':'5', 'filter_type':'number'},
            {'name':'done', 'op':'eq', 'value':'false', 'filter_type':'boolean'},
            {'name':'date', 'op':'lte', 'value':'2026-01-31', 'filter_type':'date'},
        ]
        expected = set(FilterPageNode.find_ids_by_index_filters(filters, 'cfg'))
        with IndexedFilterMatcher(FilterPageNode, 'cfg', filters) as matcher:
            actual = matcher.filter_ids(list(reversed(self.ids)))
        self.assertEqual(actual, [uid for uid in reversed(self.ids) if uid in expected])

    def test_semantic_filter_combines_with_hash_and_is_checked_once(self):
        filters = [
            {'name':'meaning', 'op':'match', 'value':'тест', 'filter_type':'string'},
            {'name':'status', 'op':'eq', 'value':'Новый', 'filter_type':'string'},
        ]
        semantic_ids = ['001', '002', '003', '005']
        original_definition = FilterPageNode._defined_index_def
        def definition(name, cfg):
            return {'name':'meaning', 'kind':'semantic_index'} if name == 'meaning' else original_definition(name, cfg)
        with patch.object(FilterPageNode, '_defined_index_def', side_effect=definition), \
             patch.object(FilterPageNode, '_semantic_find_ids', return_value=semantic_ids) as search:
            with IndexedFilterMatcher(FilterPageNode, 'cfg', filters, validate_only=True):
                search.assert_not_called()
            with IndexedFilterMatcher(FilterPageNode, 'cfg', filters) as matcher:
                result = matcher.filter_ids(self.ids[:3]) + matcher.filter_ids(self.ids[3:8])
            search.assert_called_once()
        self.assertEqual(result, ['003', '005'])

    def test_text_filter_matches_existing_index_semantics(self):
        for name, op, value in [
            ('text_status', 'eq', 'Новый'), ('text_status', 'ne', 'готово'),
            ('text_status', 'contains', 'НОВ'), ('text_status', 'not_contains', 'НОВ'),
            ('text_status', 'in', ['Новый']), ('text_status', 'not_in', ['Новый']),
            ('text_status', 'match', 'нов'), ('text_full', 'match', 'совсем новый товар'),
            ('text_fuzzy', 'match', 'новы'), ('text_fuzzy', 'contains', 'ОВ'),
            ('text_fuzzy', 'not_contains', 'ОВ'), ('text_fuzzy', 'eq', 'Новый'),
        ]:
            with self.subTest(name=name, op=op, value=value):
                expected = set(FilterPageNode.find_ids_by_index_filter(name, op, value, 'cfg', filter_type='string'))
                with IndexedFilterMatcher(FilterPageNode, 'cfg', [{'name':name, 'op':op, 'value':value, 'filter_type':'string'}]) as matcher:
                    result = []
                    for start in range(0, len(self.ids), 13):
                        result.extend(matcher.filter_ids(self.ids[start:start+13]))
                self.assertEqual(set(result), expected)

    def test_text_filter_sees_index_updates_on_next_request(self):
        definition = FilterPageNode._defined_index_def('text_status', 'cfg')
        with IndexedFilterMatcher(FilterPageNode, 'cfg', [{'name':'text_status', 'op':'contains', 'value':'нов', 'filter_type':'string'}]) as initial:
            self.assertIn('001', initial.filter_ids(['001']))
        FilterPageNode._write_one_defined_index('cfg', '001', {'status':'Новый'}, {'status':'Закрыто'}, definition, strict=True)
        with IndexedFilterMatcher(FilterPageNode, 'cfg', [{'name':'text_status', 'op':'contains', 'value':'закр', 'filter_type':'string'}]) as matcher:
            self.assertEqual(matcher.filter_ids(['001','003']), ['001'])

    def test_text_pages_reuse_persistent_table_and_atomic_update(self):
        flt = {'name':'text_status', 'op':'contains', 'value':'нов', 'filter_type':'string'}
        with IndexedFilterMatcher(FilterPageNode, 'cfg', [flt]) as matcher:
            self.assertEqual(matcher.filter_ids(['001','003']), ['001','003'])
        with patch.object(FilterPageNode, '_extract_index_values', side_effect=AssertionError('unexpected full rebuild')):
            with IndexedFilterMatcher(FilterPageNode, 'cfg', [flt]) as matcher:
                self.assertEqual(matcher.filter_ids(['001','003']), ['001','003'])
        path = FilterPageNode._text_search_db_path('text_status', 'cfg')
        conn = sqlite3.connect(path)
        conn.execute("CREATE TRIGGER reject_test BEFORE INSERT ON noda_text_paging BEGIN SELECT RAISE(ABORT, 'test'); END")
        conn.commit()
        conn.close()
        definition = FilterPageNode._defined_index_def('text_status', 'cfg')
        with self.assertRaises(RuntimeError):
            FilterPageNode._write_one_defined_index('cfg', '001', {'status':'Новый'}, {'status':'Закрыто'}, definition, strict=True)
        self.assertIn('001', FilterPageNode.find_ids_by_index('text_status', 'Новый', 'cfg'))
        with IndexedFilterMatcher(FilterPageNode, 'cfg', [flt]) as matcher:
            self.assertIn('001', matcher.filter_ids(['001']))

    def test_write_during_initial_text_projection_is_preserved(self):
        source = FilterPageNode._bulk_storage_path('cfg')
        conn = sqlite3.connect(source)
        conn.execute('PRAGMA journal_mode=WAL')
        conn.close()
        building, written = threading.Event(), threading.Event()
        errors = []
        original_extract = FilterPageNode._extract_index_values
        def delayed_extract(data, keys):
            if threading.current_thread().name == 'projection-builder' and not building.is_set():
                building.set()
                if not written.wait(10):
                    raise RuntimeError('writer did not commit')
            return original_extract(data, keys)
        def build():
            try:
                with IndexedFilterMatcher(FilterPageNode, 'cfg', [{'name':'text_status', 'op':'contains', 'value':'нов', 'filter_type':'string'}]):
                    pass
            except Exception as exc:
                errors.append(exc)
        def write():
            try:
                if not building.wait(10):
                    raise RuntimeError('builder did not start')
                db = sqlite3.connect(source, timeout=10)
                row = db.execute('SELECT value FROM unnamed WHERE key=?', ('001',)).fetchone()
                record = pickle.loads(row[0])
                record['_data']['status'] = 'Закрыто'
                db.execute('UPDATE unnamed SET value=? WHERE key=?', (pickle.dumps(record, protocol=pickle.HIGHEST_PROTOCOL), '001'))
                db.commit()
                db.close()
                written.set()
                definition = FilterPageNode._defined_index_def('text_status', 'cfg')
                FilterPageNode._write_one_defined_index('cfg', '001', {'status':'Новый'}, {'status':'Закрыто'}, definition, strict=True)
            except Exception as exc:
                errors.append(exc)
                written.set()
        with patch.object(FilterPageNode, '_extract_index_values', side_effect=delayed_extract):
            builder = threading.Thread(target=build, name='projection-builder')
            writer = threading.Thread(target=write, name='projection-writer')
            builder.start(); writer.start()
            builder.join(20); writer.join(20)
        self.assertFalse(builder.is_alive() or writer.is_alive())
        self.assertEqual(errors, [])
        with IndexedFilterMatcher(FilterPageNode, 'cfg', [{'name':'text_status', 'op':'contains', 'value':'закр', 'filter_type':'string'}]) as matcher:
            self.assertEqual(matcher.filter_ids(['001']), ['001'])

    def test_rebuild_invalidates_text_projection(self):
        flt = {'name':'text_status', 'op':'contains', 'value':'закр', 'filter_type':'string'}
        with IndexedFilterMatcher(FilterPageNode, 'cfg', [flt]) as matcher:
            self.assertEqual(matcher.filter_ids(['001']), [])
        FilterPageNode.bulk_upsert([{'_id':'001', 'status':'Закрыто'}], 'cfg', run_handlers=False, rebuild_indexes=False)
        result = FilterPageNode.rebuild_plain_indexes_fast('cfg', ['text_status'])
        self.assertTrue(result['ok'], result)
        with IndexedFilterMatcher(FilterPageNode, 'cfg', [flt]) as matcher:
            self.assertEqual(matcher.filter_ids(['001']), ['001'])
