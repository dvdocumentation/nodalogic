import ast
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from flask import Flask, abort, g, jsonify, request

import nodes
import ordered_node_index as ordered


ROOT = Path(__file__).resolve().parents[1]


class DateIndexDocument(nodes.Node):
    @classmethod
    def _get_defined_indexes(cls, config_uid=None):
        return [
            {"name": "by_date", "kind": "date_index", "keys": "document_date", "filter_type": "date"},
            {"name": "by_group", "kind": "hash_index", "keys": "group"},
            {"name": "by_nested", "kind": "date_index", "keys": "details.date"},
        ]


def load_function(path, name, namespace):
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    func = next(item for item in tree.body if isinstance(item, ast.FunctionDef) and item.name == name)
    func.decorator_list = []
    if name == "nodes_api_page" and "os" in namespace:
        for statement in func.body:
            if isinstance(statement, ast.Import):
                statement.names = [alias for alias in statement.names if alias.name != "os"]
    exec(compile(ast.Module(body=[func], type_ignores=[]), str(path), "exec"), namespace)
    return namespace[name]


class DateIndexTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.storage_root = Path(self.folder.name) / "node_storage"
        self.storage_root.mkdir()
        self.storage_patch = patch.object(nodes, "STORAGE_BASE_PATH", str(self.storage_root))
        self.storage_patch.start()
        self.reactive_patch = patch.object(nodes, "_reactive_module", return_value=None)
        self.reactive_patch.start()
        self.token = nodes.CURRENT_CONFIG_UID.set("date-test")
        records = [
            {"_id": "z-old", "document_date": "2026-11-01", "group": "a", "_created_date": "2026-01-01T00:00:00Z"},
            {"_id": "a-new", "document_date": "2026-11-30T23:59:59Z", "group": "b", "_created_date": "2026-12-01T00:00:00Z"},
            {"_id": "b-new", "document_date": "20261130", "group": "a", "_created_date": "2026-12-01T00:00:00Z"},
            {"_id": "outside", "document_date": "2026-12-01", "group": "a", "_created_date": "2026-02-01T00:00:00Z"},
            {"_id": "invalid", "document_date": "2026-02-30", "group": "a"},
            {"_id": "missing", "group": "a"},
        ]
        self.assertTrue(DateIndexDocument.bulk_upsert(records, "date-test", run_handlers=False)["ok"])

    def tearDown(self):
        for attr in ("_class_storages", "_defined_index_storages", "_date_index_storages"):
            mapping = getattr(nodes.Node, attr)
            for key in list(mapping):
                if str(key).startswith("DateIndexDocument_"):
                    mapping.pop(key).close()
        nodes.CURRENT_CONFIG_UID.reset(self.token)
        self.reactive_patch.stop()
        self.storage_patch.stop()
        self.folder.cleanup()

    def ids(self, **kwargs):
        return DateIndexDocument.find_ids_by_date_index("by_date", config_uid="date-test", **kwargs)

    def test_range_boundaries_normalization_and_sql_plan(self):
        self.assertEqual(self.ids(date_from="2026-11-01", date_to="2026-11-30"), ["b-new", "a-new", "z-old"])
        self.assertEqual(self.ids(date_to="2026-11-01"), ["z-old"])
        self.assertEqual(self.ids(date_from="20261130", descending=False), ["a-new", "b-new", "outside"])
        self.assertEqual(DateIndexDocument.find_ids_by_index("by_date", "2026-11-30", "date-test"), ["b-new", "a-new"])
        with patch.object(ordered.pickle, "loads", side_effect=AssertionError("payload scan")):
            self.assertEqual(self.ids(date_to="20261101"), ["z-old"])
        with closing(sqlite3.connect(DateIndexDocument._ordered_index_path("date-test", "by_date"))) as conn:
            plan = str(conn.execute("EXPLAIN QUERY PLAN SELECT node_id FROM ordered_entries WHERE value>=? AND value<=? ORDER BY value DESC,node_id DESC LIMIT 10", ("20261101", "20261130")).fetchall())
        self.assertIn("SEARCH", plan)
        self.assertIn("ordered_value", plan)
        self.assertNotIn("TEMP B-TREE", plan)

    def test_updates_deletion_and_nested_fields(self):
        doc = DateIndexDocument.get("z-old", "date-test")
        doc._data["document_date"] = "2026-12-12"
        doc._data["details"] = {"date": "2026-10-10"}
        doc._save()
        self.assertEqual(self.ids(date_to="20261101"), [])
        self.assertEqual(DateIndexDocument.find_ids_by_date_index("by_nested", "2026-10-10", "2026-10-10", "date-test"), ["z-old"])
        doc._data["details"] = {"date": "2026-10-11"}
        doc._save()
        self.assertEqual(DateIndexDocument.find_ids_by_date_index("by_nested", "2026-10-10", "2026-10-10", "date-test"), [])
        doc.delete()
        self.assertNotIn("z-old", self.ids())

    def test_pages_cursor_and_combined_existing_filters(self):
        first = DateIndexDocument.page_by_index("by_date", date_to="20261130", limit=1)
        second = DateIndexDocument.page_by_index("by_date", date_to="20261130", limit=1, cursor=first["next_cursor"])
        self.assertEqual([first["items"][0]._id, second["items"][0]._id], ["b-new", "a-new"])
        with self.assertRaises(ValueError):
            DateIndexDocument.page_by_index("by_date", date_to="20261231", cursor=first["next_cursor"])
        filters = [{"name": "by_date", "op": "between", "value": ["20261101", "20261130"]},
                   {"name": "by_group", "op": "eq", "value": "a"}]
        self.assertEqual(DateIndexDocument.find_ids_by_index_filters(filters, "date-test"), ["b-new", "z-old"])
        self.assertEqual(DateIndexDocument.find_ids_by_index("by_group", "b", "date-test"), ["a-new"])
        with self.assertRaises(ValueError):
            self.ids(date_from="2026-11-31")
        with self.assertRaises(ValueError):
            self.ids(date_from="2026-12-01", date_to="2026-11-01")

    def test_plain_pages_preserve_cursor_order_without_constructing_nodes(self):
        with patch.object(DateIndexDocument, "get", side_effect=AssertionError("Node constructed")):
            first = DateIndexDocument.page_by_date_data("by_date", config_uid="date-test", limit=2)
            second = DateIndexDocument.page_by_date_data("by_date", config_uid="date-test", limit=2,
                                                        cursor=first["next_cursor"])
            self.assertEqual([x["_id"] for x in first["items"] + second["items"]],
                             ["outside", "b-new", "a-new", "z-old"])
            ascending = DateIndexDocument.creation_page_data("date-test", limit=20, descending=False)
            descending = DateIndexDocument.creation_page_data("date-test", limit=20, descending=True)
            self.assertEqual([x["_id"] for x in ascending["items"]],
                             list(reversed([x["_id"] for x in descending["items"]])))

    def test_creation_order_filtered_by_date_is_cursor_paged(self):
        source = DateIndexDocument._bulk_storage_path("date-test")
        order = DateIndexDocument._ordered_index_path("date-test")
        date_path = DateIndexDocument._ordered_index_path("date-test", "by_date")
        first = ordered.select_creation_date_filter(order, source, date_path, "document_date", date_from="2026-11-01", date_to="2026-11-30", limit=1)
        second = ordered.select_creation_date_filter(order, source, date_path, "document_date", date_from="2026-11-01", date_to="2026-11-30", limit=1, cursor=first["next_cursor"])
        third = ordered.select_creation_date_filter(order, source, date_path, "document_date", date_from="2026-11-01", date_to="2026-11-30", limit=1, cursor=second["next_cursor"])
        self.assertEqual(first["ids"] + second["ids"] + third["ids"], ["b-new", "a-new", "z-old"])
        self.assertFalse(third["has_more"])
        with self.assertRaises(ValueError):
            ordered.select_creation_date_filter(order, source, date_path, "document_date", date_from="2026-12-01", date_to="2026-11-01")
        with self.assertRaises(RuntimeError):
            ordered.select_creation_date_filter(order, source, date_path, "wrong_field")

    def test_date_column_sort_keeps_missing_dates_and_pages_both_directions(self):
        source = DateIndexDocument._bulk_storage_path("date-test")
        date_path = DateIndexDocument._ordered_index_path("date-test", "by_date")
        expected = ['invalid', 'missing', 'z-old', 'a-new', 'b-new', 'outside']
        for descending in (False, True):
            cursor, ids = None, []
            while True:
                page = ordered.select_date_sort(date_path, source, 'document_date', limit=2,
                                                cursor=cursor, descending=descending)
                ids.extend(page['ids'])
                cursor = page['next_cursor']
                if not cursor:
                    break
            self.assertEqual(ids, list(reversed(expected)) if descending else expected)
        first = ordered.select_date_sort(date_path, source, 'document_date', limit=1, descending=True)
        with self.assertRaises(ValueError):
            ordered.select_date_sort(date_path, source, 'document_date', cursor=first['next_cursor'], descending=False)

    def test_public_date_sort_data_includes_missing(self):
        cursor, ids = None, []
        while True:
            page = DateIndexDocument.page_sorted_by_date_data('by_date', config_uid='date-test', limit=2,
                                                               cursor=cursor, descending=False)
            ids.extend(record['_id'] for record in page['items'])
            cursor = page['next_cursor']
            if not cursor:
                break
        self.assertEqual(ids, ['invalid', 'missing', 'z-old', 'a-new', 'b-new', 'outside'])

    def test_programmatic_date_and_hash_page_in_creation_order(self):
        query = dict(date_index='by_date', date_from='2026-11-01', date_to='2026-11-30',
                     config_uid='date-test', limit=1)
        first = DateIndexDocument.page_by_hash_date_data('by_group', 'a', **query)
        second = DateIndexDocument.page_by_hash_date_data('by_group', 'a', cursor=first['next_cursor'], **query)
        self.assertEqual([first['items'][0]['_id'], second['items'][0]['_id']], ['b-new', 'z-old'])
        with self.assertRaises(ValueError):
            DateIndexDocument.page_by_hash_date_data('by_group', 'b', cursor=first['next_cursor'], **query)
        other = DateIndexDocument.page_by_hash_date_data('by_group', 'a', negate=True, **query)
        self.assertEqual([x['_id'] for x in other['items']], ['a-new'])

    def test_bulk_date_lookup_guard_and_limit(self):
        with patch.dict(os.environ, {'NODA_GET_ALL_MAX_ROWS': '2'}):
            with self.assertRaisesRegex(RuntimeError, 'safety limit'):
                DateIndexDocument.find_by_date_index('by_date', config_uid='date-test')
            self.assertEqual(len(DateIndexDocument.find_by_date_index('by_date', config_uid='date-test', limit=2)), 2)
            with self.assertRaises(ValueError):
                DateIndexDocument.find_by_date_index('by_date', config_uid='date-test', limit=3)

    def test_numeric_keys_sort_exactly_and_reject_invalid_values(self):
        from decimal import Decimal
        values = ['-1000', '-10', '-1.21', '-1.2', '-0.001', '-0', '0', '.001',
                  '1.2', '1.21', '20', '100', '9007199254740993', '1e100', '1,5']
        expected = sorted(values, key=lambda x: Decimal(x.replace(',', '.')))
        self.assertEqual(sorted(values, key=ordered.numeric_key), expected)
        self.assertEqual(ordered.numeric_key('1.20'), ordered.numeric_key('1.2'))
        for value in (None, '', 'not a number', 'NaN', 'Infinity', True):
            self.assertIsNone(ordered.numeric_key(value))

    def test_creation_order_new_nodes_and_unchanged_edit(self):
        page = DateIndexDocument.creation_page_data("date-test", limit=20)
        initial = [obj["_id"] for obj in page["items"]]
        self.assertLess(initial.index("b-new"), initial.index("a-new"))
        self.assertLess(initial.index("a-new"), initial.index("z-old"))
        old = DateIndexDocument.get("z-old", "date-test")
        old._data["description"] = "edited"
        old._save()
        self.assertEqual([obj["_id"] for obj in DateIndexDocument.creation_page_data("date-test", limit=20)["items"]], initial)
        new = DateIndexDocument("new", "date-test")
        self.assertEqual(DateIndexDocument.creation_page_data("date-test", limit=1)["items"][0]["_id"], "new")
        new.delete()
        self.assertEqual([obj["_id"] for obj in DateIndexDocument.creation_page_data("date-test", limit=20)["items"]], initial)

    def test_missing_index_and_changed_field_require_rebuild(self):
        path = DateIndexDocument._ordered_index_path("date-test", "by_date")
        os.remove(path)
        with self.assertRaisesRegex(RuntimeError, "rebuild"):
            self.ids()
        self.assertTrue(DateIndexDocument.rebuild_defined_indexes("date-test")["ok"])
        self.assertIn("a-new", self.ids())
        with patch.object(DateIndexDocument, "_date_index_field", return_value="another_date"):
            with self.assertRaises(RuntimeError):
                self.ids()

    def test_create_and_data_replacement_maintain_indexes(self):
        doc = DateIndexDocument.create("created-via-method", {"document_date": "2026-10-10", "group": "c"})
        self.assertIn("created-via-method", self.ids(date_to="20261010"))
        doc._data = {"document_date": "2026-10-11", "group": "d"}
        self.assertNotIn("created-via-method", self.ids(date_to="20261010"))
        self.assertEqual(self.ids(date_from="20261011", date_to="20261011"), ["created-via-method"])

    def test_bad_legacy_row_does_not_break_class_listing(self):
        with closing(sqlite3.connect(DateIndexDocument._bulk_storage_path("date-test"))) as conn:
            conn.execute('INSERT INTO unnamed(key,value) VALUES (?,?)', ("bad-legacy", b"not-a-pickle"))
            conn.commit()
        rebuilt = DateIndexDocument.rebuild_plain_indexes_fast("date-test", ["by_date"])
        self.assertTrue(rebuilt["ok"])
        self.assertEqual(self.ids(date_to="20261101"), ["z-old"])
        self.assertEqual(len(DateIndexDocument.creation_page_data("date-test", limit=20)["items"]), 6)

    def test_legacy_creation_time_survives_first_edit(self):
        store = DateIndexDocument._bulk_ensure_storage("date-test")
        record = store["z-old"]
        record["_data"].pop("_created_date", None)
        record["_created_at"] = "2025-01-01T00:00:00Z"
        store["z-old"] = record
        store.commit()
        self.assertEqual(DateIndexDocument.creation_page_data("date-test", limit=20)["items"][-1]["_id"], "z-old")
        doc = DateIndexDocument.get("z-old", "date-test")
        doc._data["description"] = "first edit of an old record"
        doc._save()
        self.assertEqual(doc._data["_created_date"], "2025-01-01T00:00:00Z")
        self.assertEqual(DateIndexDocument.creation_page_data("date-test", limit=20)["items"][-1]["_id"], "z-old")

    def test_http_and_web_local_pages_use_same_indexes(self):
        db = Mock()
        db.session.execute.return_value.scalar_one_or_none.return_value = object()
        cfg = Mock()
        cfg.uid = "uid"
        original_join = os.path.join
        folder = self.folder.name
        class PathProxy:
            def __getattr__(self, name):
                return getattr(os.path, name)
            @staticmethod
            def join(*parts):
                return original_join(folder, *parts) if parts[0] == "node_storage" else original_join(*parts)
        class OsProxy:
            path = PathProxy()
            def __getattr__(self, name):
                return getattr(os, name)
        os_proxy = OsProxy()
        namespace = {"os": os_proxy, "db": db, "Configuration": cfg, "select": Mock(), "request": request,
            "g": g, "jsonify": jsonify, "abort": abort, "json": json,
            "user_can_access_class": lambda *args: True, "user_can_access_node": lambda *args: True,
            "extract_internal_id": lambda value: str(value).split("$")[-1],
            "_load_server_handlers_ns": lambda *args: {"DateIndexDocument": DateIndexDocument}}
        endpoint = load_function(ROOT / "app.py", "nodes_api_page", namespace)
        app = Flask(__name__)
        def call(**params):
            with app.test_request_context(query_string=params):
                g.api_user = object()
                result = endpoint("date-test", "DateIndexDocument")
                return result
        page = call(index_name="by_date", date_from="2026-11-01", date_to="2026-11-30", limit=1)
        self.assertEqual(page.json["items"][0]["_id"], "b-new")
        self.assertTrue(page.json["has_more"])
        next_page = call(index_name="by_date", date_from="2026-11-01", date_to="2026-11-30", limit=1, cursor=page.json["next_cursor"])
        self.assertEqual(next_page.json["items"][0]["_id"], "a-new")
        filtered = call(index_filters=json.dumps([{"name": "by_date", "op": "between", "value": ["", "2026-11-01"]}]))
        self.assertEqual([x["_id"] for x in filtered.json["items"]], ["z-old"])
        legacy = call(limit=1)
        self.assertEqual(legacy.json["order"], "key")
        invalid, status = call(index_name="by_date", date_from="2026-11-31")
        self.assertEqual(status, 400)
        local_ns = {"Dict": dict, "List": list, "Any": object, "Optional": __import__("typing").Optional,
            "os": os_proxy, "sqlite3": sqlite3, "pickle": __import__("pickle"), "_nodes_mod": nodes,
            "_load_server_node_class": lambda *args: DateIndexDocument}
        local = load_function(ROOT / "client_app/routes.py", "_nodes_storage_page", local_ns)
        self.assertEqual([x["_id"] for x in local("date-test", "DateIndexDocument", offset=0, limit=2)],
                         [x["_id"] for x in DateIndexDocument.creation_page_data("date-test", limit=2)["items"]])


if __name__ == "__main__":
    unittest.main()
