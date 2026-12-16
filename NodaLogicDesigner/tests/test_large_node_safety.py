import os
import sqlite3
import tempfile
import time
import unittest
from unittest import mock

import background_jobs
import nodes


class LargeItem(nodes.Node):
    @classmethod
    def _get_defined_indexes(cls, config_uid=None):
        return [
            {
                "name": "by_zone",
                "kind": "hash_index",
                "keys": "zone",
            }
        ]


class NumberItem(nodes.Node):
    @classmethod
    def _get_defined_indexes(cls, config_uid=None):
        return [{'name': 'by_amount', 'kind': 'hash_index', 'keys': 'amount', 'filter_type': 'number'}]


class LargeNodeSafetyTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory(dir=os.getcwd())
        self.old_storage = nodes.STORAGE_BASE_PATH
        self.old_get_all_limit = os.environ.get("NODA_GET_ALL_MAX_ROWS")
        nodes.STORAGE_BASE_PATH = self.temp_dir.name
        os.environ["NODA_GET_ALL_MAX_ROWS"] = "3"
        self._close_test_storages()

    def tearDown(self):
        self._close_test_storages()
        nodes.STORAGE_BASE_PATH = self.old_storage
        if self.old_get_all_limit is None:
            os.environ.pop("NODA_GET_ALL_MAX_ROWS", None)
        else:
            os.environ["NODA_GET_ALL_MAX_ROWS"] = self.old_get_all_limit
        self.temp_dir.cleanup()

    @staticmethod
    def _close_test_storages():
        for mapping_name in ("_class_storages", "_defined_index_storages", "_date_index_storages"):
            mapping = getattr(nodes.Node, mapping_name, {})
            for key in list(mapping):
                if str(key).startswith(("LargeItem_", "NumberItem_")):
                    store = mapping.pop(key, None)
                    try:
                        store.close()
                    except Exception:
                        pass

    def test_count_iterators_guard_and_normalized_hash_index(self):
        payload = [
            {"_id": f"item-{number:03d}", "zone": "a" if number % 2 else "b"}
            for number in range(10)
        ]
        result = LargeItem.bulk_upsert(
            payload,
            "cfg",
            chunk_size=4,
            rebuild_indexes=False,
            run_handlers=False,
        )
        self.assertEqual(result["count"], 10)
        self.assertEqual(LargeItem.count("cfg"), 10)

        pages = list(LargeItem.iter_data_pages("cfg", page_size=4))
        self.assertEqual([len(page) for page in pages], [4, 4, 2])
        self.assertEqual(len(list(LargeItem.iter_all_data("cfg", page_size=3))), 10)
        self.assertEqual(len(list(LargeItem.iter_all("cfg", page_size=3))), 10)
        with self.assertRaisesRegex(RuntimeError, "iter_all"):
            LargeItem.get_all("cfg")

        rebuilt = LargeItem.rebuild_plain_indexes_fast("cfg")
        self.assertTrue(rebuilt["ok"], rebuilt)
        self.assertEqual(rebuilt["nodes"], 10)

        index_path = LargeItem._text_search_db_path("by_zone", "cfg")
        conn = sqlite3.connect(index_path)
        try:
            count = conn.execute("SELECT COUNT(*) FROM noda_hash_entries").fetchone()[0]
            self.assertEqual(count, 10)
        finally:
            conn.close()

        self.assertEqual(len(LargeItem.find_ids_by_index("by_zone", "a", "cfg")), 5)
        self.assertEqual(
            len(LargeItem.find_ids_by_index("by_zone", "a", "cfg", limit=2)), 2
        )

        LargeItem._apply_hash_index_delta(
            "by_zone", "cfg", "item-000", {"b"}, {"a"}
        )
        self.assertIn("item-000", LargeItem.find_ids_by_index("by_zone", "a", "cfg"))
        self.assertNotIn("item-000", LargeItem.find_ids_by_index("by_zone", "b", "cfg"))

        rebuilt_again = LargeItem.rebuild_plain_indexes_fast("cfg")
        self.assertTrue(rebuilt_again["ok"], rebuilt_again)
        self.assertIn("item-000", LargeItem.find_ids_by_index("by_zone", "b", "cfg"))

    def test_streaming_find_and_first_index_match(self):
        LargeItem.bulk_upsert([{"_id": f"item-{i:03d}", "zone": "a" if i % 2 else "b"}
                               for i in range(10)], "cfg", run_handlers=False)
        LargeItem.rebuild_plain_indexes_fast("cfg")
        with self.assertRaises(RuntimeError):
            LargeItem.find(lambda node: True, "cfg")
        found = LargeItem.find(lambda node: node._data.get("zone") == "a", "cfg", limit=2, page_size=3)
        self.assertEqual(list(found), ["item-001", "item-003"])
        self.assertEqual(len(list(LargeItem.iter_find_data(lambda data: data.get("zone") == "a", "cfg", page_size=2))), 5)
        self.assertEqual(len(list(LargeItem.iter_find(lambda node: True, "cfg", limit=2, page_size=3))), 2)
        with self.assertRaises(ValueError):
            LargeItem.find(lambda node: True, "cfg", limit=4)
        with unittest.mock.patch.object(LargeItem, "get", wraps=LargeItem.get) as getter:
            self.assertEqual(LargeItem.get_by_index("by_zone", "a", "cfg")._id, "item-001")
            self.assertEqual(getter.call_count, 1)

    def test_index_delta_applied_before_limit(self):
        LargeItem.bulk_upsert([{"_id": f"item-{i:03d}", "zone": "a"} for i in range(5)],
                              "cfg", run_handlers=False)
        LargeItem.rebuild_plain_indexes_fast("cfg")
        LargeItem._apply_hash_index_delta("by_zone", "cfg", "item-000", {"a"}, set())
        self.assertEqual(LargeItem.find_ids_by_index("by_zone", "a", "cfg", limit=1), ["item-001"])
        self.assertEqual(LargeItem.get_by_index("by_zone", "a", "cfg")._id, "item-001")

    def test_hash_index_plain_pages_with_deltas(self):
        LargeItem.bulk_upsert([{"_id": f"item-{i:03d}", "zone": "a"} for i in range(8)] +
                              [{"_id": "added", "zone": "b"}], "cfg", run_handlers=False)
        LargeItem.rebuild_plain_indexes_fast("cfg")
        LargeItem._apply_hash_index_delta("by_zone", "cfg", "item-000", {"a"}, set())
        LargeItem._apply_hash_index_delta("by_zone", "cfg", "added", set(), {"a"})
        cursor, ids = None, []
        while True:
            page = LargeItem.page_by_hash_index_data("by_zone", "a", "cfg", limit=2, cursor=cursor)
            ids.extend(row["_id"] for row in page["items"])
            cursor = page["next_cursor"]
            if not cursor:
                break
        self.assertEqual(ids, ["added"] + [f"item-{i:03d}" for i in range(1, 8)])
        page = LargeItem.page_by_hash_index_data("by_zone", "a", "cfg", limit=2)
        with self.assertRaises(ValueError):
            LargeItem.page_by_hash_index_data("by_zone", "b", "cfg", cursor=page["next_cursor"])

    def test_section_hash_filter_pages_include_variants_and_deltas(self):
        LargeItem.bulk_upsert([{"_id": f"item-{i:03d}", "zone": "a" if i < 6 else "b",
                                "_created_date": f"2026-01-{i+1:02d}T00:00:00Z"}
                               for i in range(8)], "cfg", run_handlers=False)
        LargeItem.rebuild_plain_indexes_fast("cfg")
        LargeItem._apply_hash_index_delta("by_zone", "cfg", "item-005", {"a"}, set())
        LargeItem._apply_hash_index_delta("by_zone", "cfg", "item-006", set(), {"LargeItem$a"})
        source = LargeItem._bulk_storage_path("cfg")
        order = LargeItem._ordered_index_path("cfg")
        hash_path = LargeItem._text_search_db_path("by_zone", "cfg")
        delta = LargeItem._defined_index_delta_path("by_zone", "cfg")
        cursor, ids = None, []
        while True:
            page = nodes._ordered_index.select_creation_hash_filter(order, source, hash_path, delta,
                    ['a', 'LargeItem$a', 'cfg$LargeItem$a'], limit=2, cursor=cursor)
            ids.extend(page['ids'])
            cursor = page['next_cursor']
            if not cursor:
                break
        self.assertEqual(ids, ['item-006', 'item-004', 'item-003', 'item-002', 'item-001', 'item-000'])

    def test_bulk_index_lookup_respects_result_guard(self):
        LargeItem.bulk_upsert([{'_id': f'item-{i:03d}', 'zone':'a'} for i in range(10)], 'cfg', run_handlers=False)
        LargeItem.rebuild_plain_indexes_fast('cfg')
        with self.assertRaisesRegex(RuntimeError, 'safety limit'):
            LargeItem.find_by_index('by_zone', 'a', 'cfg')
        self.assertEqual(len(LargeItem.find_by_index('by_zone', 'a', 'cfg', limit=2)), 2)
        self.assertEqual(LargeItem.find_by_index('by_zone', 'a', 'cfg', limit=0), {})
        with self.assertRaises(ValueError):
            LargeItem.find_by_index('by_zone', 'a', 'cfg', limit=4)
        self.assertIsNotNone(LargeItem.get_by_index('by_zone', 'a', 'cfg'))
        with mock.patch.object(nodes.Node, '_global_index_storage', return_value={'v':['a','b','c','d']}), \
             mock.patch.object(nodes, '_resolve_node_by_global_uid', side_effect=lambda uid: uid):
            with self.assertRaisesRegex(RuntimeError, 'safety limit'):
                nodes.findByGlobalIndex('any', 'v')
            self.assertEqual(nodes.findByGlobalIndex('any', 'v', limit=2), {'a':'a','b':'b'})
            self.assertEqual(nodes.getByGlobalIndex('any', 'v'), 'a')

    def test_hash_sort_includes_missing_and_overlays_deltas(self):
        LargeItem.bulk_upsert([{'_id':'one', 'zone':'b'}, {'_id':'two', 'zone':'a'},
                               {'_id':'three'}, {'_id':'four', 'zone':'c'},
                               {'_id':'five', 'zone':'a'}], 'cfg', run_handlers=False)
        LargeItem.rebuild_plain_indexes_fast('cfg')
        LargeItem._apply_hash_index_delta('by_zone', 'cfg', 'one', {'b'}, {'z'})
        LargeItem._apply_hash_index_delta('by_zone', 'cfg', 'three', set(), {'a'})
        LargeItem._apply_hash_index_delta('by_zone', 'cfg', 'four', {'c'}, set())
        source = LargeItem._bulk_storage_path('cfg')
        path = LargeItem._text_search_db_path('by_zone', 'cfg')
        delta = LargeItem._defined_index_delta_path('by_zone', 'cfg')
        expected = [('', 'four'), ('a', 'five'), ('a', 'three'), ('a', 'two'), ('z', 'one')]
        for descending in (False, True):
            cursor, found = None, []
            while True:
                page = nodes._ordered_index.select_hash_sort(path, delta, source, limit=2,
                                                             cursor=cursor, descending=descending)
                found.extend(page['entries'])
                cursor = page['next_cursor']
                if not cursor:
                    break
            self.assertEqual(found, expected if not descending else list(reversed(expected)))

    def test_public_hash_sort_data_is_bounded_and_includes_missing(self):
        LargeItem.bulk_upsert([{'_id':'one', 'zone':'b'}, {'_id':'two', 'zone':'a'},
                               {'_id':'three'}], 'cfg', run_handlers=False)
        LargeItem.rebuild_plain_indexes_fast('cfg')
        cursor, ids = None, []
        while True:
            page = LargeItem.page_sorted_by_hash_data('by_zone', config_uid='cfg', limit=1,
                                                       cursor=cursor, descending=False)
            ids.extend(record['_id'] for record in page['items'])
            cursor = page['next_cursor']
            if not cursor:
                break
        self.assertEqual(ids, ['three', 'two', 'one'])

    def test_numeric_sort_pages_and_index_lifecycle(self):
        rows = [
            {'_id':'negative', 'amount':'-10'}, {'_id':'fraction', 'amount':'1,5'},
            {'_id':'small', 'amount':2}, {'_id':'big', 'amount':100},
            {'_id':'huge', 'amount':'9007199254740993'}, {'_id':'blank'},
            {'_id':'invalid', 'amount':'bad'}, {'_id':'zero', 'amount':'-0'},
        ]
        NumberItem.bulk_upsert(rows, 'cfg', run_handlers=False)
        path = NumberItem._numeric_sort_path('cfg', 'by_amount')
        self.assertFalse(os.path.exists(path))
        def read(desc=False):
            cursor, ids = None, []
            while True:
                page = NumberItem.page_sorted_by_number_data('by_amount', config_uid='cfg', limit=2,
                                                             cursor=cursor, descending=desc)
                ids.extend(item['_id'] for item in page['items'])
                cursor = page['next_cursor']
                if not cursor:
                    return ids
        expected = ['blank','invalid','negative','zero','fraction','small','big','huge']
        self.assertEqual(read(), expected)
        self.assertTrue(os.path.isfile(path))
        self.assertEqual(read(True), list(reversed(expected)))
        obj = NumberItem.get('small', 'cfg')
        obj._data['amount'] = '-20'
        with mock.patch.object(nodes._ordered_index, 'rebuild_numeric', side_effect=AssertionError('unexpected rebuild')):
            obj._save()
            self.assertEqual(read(), ['blank','invalid','small','negative','zero','fraction','big','huge'])
        obj.delete()
        self.assertNotIn('small', read())
        NumberItem.bulk_upsert([{'_id':'big', 'amount':'-30'}, {'_id':'new', 'amount':'3'}],
                               'cfg', run_handlers=False, rebuild_indexes=False)
        self.assertEqual(read(), ['blank','invalid','big','negative','zero','fraction','new','huge'])
        NumberItem.bulk_delete(['negative'], 'cfg', rebuild_indexes=False)
        self.assertEqual(read(), ['blank','invalid','big','zero','fraction','new','huge'])
        NumberItem.rebuild_plain_indexes_fast('cfg')
        with nodes._ordered_index.locked(path) as conn:
            self.assertFalse(nodes._ordered_index.numeric_ready(conn, 'amount'))
        self.assertEqual(read(), ['blank','invalid','big','zero','fraction','new','huge'])

    def test_numeric_sort_rebuilds_when_index_field_changes(self):
        NumberItem.bulk_upsert([{'_id':'one', 'amount':'1', 'other':'2'},
                                {'_id':'two', 'amount':'2', 'other':'1'}], 'cfg', run_handlers=False)
        first = NumberItem.page_sorted_by_number_data('by_amount', config_uid='cfg', descending=False)
        self.assertEqual([x['_id'] for x in first['items']], ['one', 'two'])
        changed = [{'name':'by_amount', 'kind':'hash_index', 'keys':'other', 'filter_type':'number'}]
        with mock.patch.object(NumberItem, '_get_defined_indexes', return_value=changed):
            second = NumberItem.page_sorted_by_number_data('by_amount', config_uid='cfg', descending=False)
            self.assertEqual([x['_id'] for x in second['items']], ['two', 'one'])
        original = NumberItem.page_sorted_by_number_data('by_amount', config_uid='cfg', descending=False)
        self.assertEqual([x['_id'] for x in original['items']], ['one', 'two'])

    def test_hash_filter_with_creation_order_and_delta(self):
        LargeItem.bulk_upsert([{"_id": f"item-{i:03d}", "zone": "a" if i < 6 else "b",
                                "_created_date": f"2026-01-{i+1:02d}T00:00:00Z"}
                               for i in range(8)], "cfg", run_handlers=False)
        LargeItem.rebuild_plain_indexes_fast("cfg")
        LargeItem._apply_hash_index_delta("by_zone", "cfg", "item-005", {"a"}, set())
        LargeItem._apply_hash_index_delta("by_zone", "cfg", "item-006", set(), {"a"})
        cursor, ids = None, []
        while True:
            page = LargeItem.page_by_hash_created_data("by_zone", "a", "cfg", limit=2, cursor=cursor)
            ids.extend(row["_id"] for row in page["items"])
            cursor = page["next_cursor"]
            if not cursor:
                break
        self.assertEqual(ids, ["item-006", "item-004", "item-003", "item-002", "item-001", "item-000"])
        page = LargeItem.page_by_hash_created_data("by_zone", "a", "cfg", limit=2, descending=False)
        self.assertEqual([x["_id"] for x in page["items"]], ["item-000", "item-001"])
        with self.assertRaises(ValueError):
            LargeItem.page_by_hash_created_data("by_zone", "a", "cfg", cursor=page["next_cursor"], descending=True)

    def test_global_index_first_result_does_not_hydrate_whole_bucket(self):
        with mock.patch.object(nodes.Node, "_global_index_storage", return_value={"value": ["stale", "match", "later"]}), \
             mock.patch.object(nodes, "_resolve_node_by_global_uid", side_effect=lambda uid: None if uid == "stale" else uid) as lookup:
            self.assertEqual(nodes.getByGlobalIndex("status", "value"), "match")
            self.assertEqual([call.args[0] for call in lookup.call_args_list], ["stale", "match"])

    def test_background_job_reports_isolation_and_progress(self):
        def work():
            background_jobs.update_progress(current=1, total=2, text="half")
            return {"ok": True}

        submitted = background_jobs.submit(work, owner="test", title="test job")
        deadline = time.time() + 5
        current = submitted
        while time.time() < deadline:
            current = background_jobs.get(submitted["id"], owner="test")
            if current and current["status"] in {"completed", "failed", "cancelled"}:
                break
            time.sleep(0.02)
        self.assertEqual(current["status"], "completed", current)
        self.assertEqual(current["result"], {"ok": True})
        self.assertIn(current["isolation"], {"thread", "process"})


if __name__ == "__main__":
    unittest.main()
