import logging
from pathlib import Path
import pickle
import sqlite3
import tempfile
from contextlib import closing
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import contracts
from editor_routes import _build_rls_handler_from_rules
from server_exchange import run_registration_handler
from server_exchange import Exchange
import nodes


def build_handler(rules):
    return _build_rls_handler_from_rules(rules, registration=True)


def execute_handler(code, config_uid, class_name, node_id, data):
    helpers = {
        '_rls_get': lambda data, field: data.get(field),
        '_rls_list': lambda value: value if isinstance(value, list) else ([] if value is None else [value]),
        '_rls_norm': lambda value, kind: str(value).rsplit('$', 1)[-1] if kind == 'node' else str(value),
    }
    return run_registration_handler(code, config_uid, class_name, node_id, data, None, helpers)


class ContractRegistrationTests(unittest.TestCase):
    def test_download_reads_only_shared_worker_registrations_and_resumes(self):
        uid, cfg, cls = 'contract-one', 'registered-cfg', 'Request'
        ref = dict(config_uid=cfg, class_name=cls, rules=[dict(field='status', values=['ready'])])
        signature = contracts._contract_refs_signature([ref])
        specs = {(uid, cfg, cls): (signature, ref)}
        contract = SimpleNamespace(uid=uid, id=1, source_type='class', source_classes_json=[ref])
        evaluate = lambda data, rules: data['status'] in rules[0]['values']
        with tempfile.TemporaryDirectory() as folder, patch.object(nodes, 'STORAGE_BASE_PATH', folder), \
             patch.object(contracts, '_eval_rls_rules', side_effect=evaluate, create=True), \
             patch.object(contracts, '_contract_ack_map_for_ids', return_value={}):
            path = Path(folder) / f'{cls}_{cfg}.sqlite'
            log = logging.getLogger(__name__)

            def save(node, status):
                record = {'_id': node, '_data': {'status': status}}
                with closing(sqlite3.connect(path)) as conn, conn:
                    conn.execute('INSERT OR REPLACE INTO unnamed VALUES (?,?)', (node, pickle.dumps(record)))

            with closing(sqlite3.connect(path)) as conn, conn:
                conn.execute('CREATE TABLE unnamed(key TEXT PRIMARY KEY, value BLOB)')
                conn.execute('CREATE TRIGGER trg_noda_contract_changes_v2_insert AFTER INSERT ON unnamed BEGIN SELECT 1; END')
            save('existing', 'ready')
            engine = Exchange(Path(folder) / 'settings.sqlite', None, evaluate, {},
                              contract_specs=lambda: specs, contract_payload=contracts.registered_payload)
            self.assertEqual(contracts._contract_build_delivery_page(contract)['_data_objects'], [])
            engine.tick(log)
            first = contracts._contract_build_delivery_page(contract)
            self.assertEqual([x['_id'] for x in first['_data_objects']], [f'{cfg}${cls}$existing'])
            with closing(sqlite3.connect(path)) as conn:
                self.assertIsNone(conn.execute("SELECT 1 FROM sqlite_master WHERE name='trg_noda_contract_changes_v2_insert'").fetchone())
            save('skip', 'draft')
            save('queued', 'ready')
            self.assertEqual(contracts._contract_build_delivery_page(contract, cursor=first['resume_cursor'])['_data_objects'], [])
            engine.tick(log)
            with patch.object(contracts, '_eval_rls_rules', side_effect=AssertionError('evaluated on download')):
                page = contracts._contract_build_delivery_page(contract, cursor=first['resume_cursor'])
            self.assertEqual([x['_id'] for x in page['_data_objects']], [f'{cfg}${cls}$queued'])
            save('existing', 'draft')
            engine.tick(log)
            fresh = contracts._contract_build_delivery_page(contract)
            self.assertEqual([x['_id'] for x in fresh['_data_objects']], [f'{cfg}${cls}$queued'])

    def test_all_nodes_skips_condition_evaluation(self):
        payload = {'status': 'draft'}
        for ref in ({}, {'registration_mode': 'all', 'rules': [{'field': 'status', 'values': ['ready']}]}):
            with self.subTest(ref=ref), patch.object(contracts, '_eval_rls_rules', side_effect=AssertionError, create=True):
                self.assertTrue(contracts._contract_matches_ref(payload, ref))

    def test_handler_saved_on_class_reference_filters_links(self):
        fields = {'source_classes_json': [dict(config_uid='cfg', class_name='Request', registration_mode='python',
            rules=[dict(field='department', op='in', value_type='node', values=['cfg$Department$north'])])]}
        with patch.object(contracts, '_generate_registration_handler', build_handler, create=True), \
             patch.object(contracts, '_run_contract_registration', execute_handler, create=True):
            refs = contracts._contract_class_refs_from_data(fields)
            self.assertIn('_rls_norm', refs[0]['registration_handler'])
            self.assertTrue(contracts._contract_matches_ref(
                {'_id': 'cfg$Request$one', 'department': ['cfg$Department$south', 'cfg$Department$north']}, refs[0]))
            self.assertFalse(contracts._contract_matches_ref(
                {'_id': 'cfg$Request$two', 'department': ['cfg$Department$south']}, refs[0]))

    def test_ordinary_contract_rejects_access_outside_node_conditions(self):
        for source in ('import os\nresult = True', 'result = data.__class__', 'result = list(data)',
                       "result = data['x'] + data['x']"):
            with self.subTest(source=source), self.assertRaises(ValueError):
                contracts._compile_contract_registration(source)

    def test_legacy_references_keep_table_semantics(self):
        reference = {'config_uid': 'cfg', 'class_name': 'Request', 'rules': [{'field': 'status', 'values': ['ready']}]}
        self.assertEqual(contracts._contract_class_refs_from_data({'source_classes_json': [reference]}), [reference])
        with patch.object(contracts, '_eval_rls_rules', return_value=False, create=True) as evaluate:
            self.assertFalse(contracts._contract_matches_ref({'status': 'draft'}, reference))
            evaluate.assert_called_once()


if __name__ == '__main__':
    unittest.main()
