import unittest
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace
from unittest.mock import patch
from flask import Flask

from client_app.extension_reactive import ASYNC, FORMULAS, calculate
from client_app import routes


class ExtensionReactiveTests(unittest.TestCase):
    @unittest.skipUnless(shutil.which('node'), 'Node.js required')
    def test_browser_routes_only_extension_requests_to_new_api(self):
        source = (Path(__file__).resolve().parents[1] / 'templates/client/node_form.html').read_text(encoding='utf-8')
        start = source.index('  async function post(url,body){', source.index("const API_STATE = '/client/api/reactive/state'"))
        code = source[start:source.index('  function validContext(el)', start)]
        script = r'''
const assert=require('node:assert/strict');
let EXTENSION_MANAGED=false, DISCUSSION_NODE_ID='raw1', _data={}, calls=[];
const API_STATE='/state', API_STATES='/states', API_FORMULA='/formula', API_FIELDS='/fields', API_CLASSES='/classes';
async function fetch(url,opts){calls.push([url,JSON.parse(opts.body)]);return {ok:true,json:async()=>({ok:true,formulas:{amount:'@qty'},async_flags:{}})};}
CODE
(async()=>{
 await post(API_STATE,{repo_id:1});
 assert.deepEqual(calls[0],['/state',{repo_id:1}]);
 assert.equal(_data._extension_reactive_formulas,undefined);
 EXTENSION_MANAGED=true;
 await post(API_FORMULA,{field:'amount'});
 assert.deepEqual(calls[1],['/client/api/extensions/reactive',{field:'amount',raw_node_id:'raw1',action:'formula'}]);
 assert.equal(_data._extension_reactive_formulas.amount,'@qty');
})().catch(e=>{console.error(e);process.exit(1)});
'''.replace('CODE', code)
        result = subprocess.run([shutil.which('node'), '-e', script], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_local_and_cross_document_cascade(self):
        docs = {
            ('ext_class_a', 'one'): {'qty': 3, 'price': 5, FORMULAS: {'sum': '@qty * @price'}},
            ('ext_class_b', 'two'): {FORMULAS: {'total': '$ext_class_a$one@sum + 2'}, ASYNC: {'total': True}},
        }
        changed = calculate(docs)
        self.assertEqual(docs[('ext_class_a', 'one')]['sum'], 15)
        self.assertEqual(docs[('ext_class_b', 'two')]['total'], 17)
        self.assertEqual(len(changed), 2)
        docs[('ext_class_a', 'one')]['qty'] = 4
        calculate(docs)
        self.assertEqual(docs[('ext_class_b', 'two')]['total'], 22)

    def test_cycle_is_rejected(self):
        docs = {('ext_class_a', 'one'): {FORMULAS: {'a': '@b', 'b': '@a'}}}
        with self.assertRaisesRegex(ValueError, 'Circular'):
            calculate(docs)

    def test_missing_node_is_not_treated_as_zero(self):
        docs = {('ext_class_a', 'one'): {FORMULAS: {'a': '$ext_class_b$missing@x'}}}
        with self.assertRaisesRegex(ValueError, 'not available'):
            calculate(docs)

    def test_unrelated_broken_formula_does_not_block_a_save(self):
        docs = {
            ('ext_class_a', 'one'): {'qty': 3, FORMULAS: {'sum': '@qty * 5'}},
            ('ext_class_b', 'two'): {FORMULAS: {'bad': '$ext_class_missing$x@value'}},
        }
        calculate(docs, {('ext_class_a', 'one')})
        self.assertEqual(docs[('ext_class_a', 'one')]['sum'], 15)

    def test_api_saves_formula_and_propagates_only_owned_documents(self):
        rows = [
            SimpleNamespace(node_id='one', owner_user_id=7, payload_json={'_data': {
                '_id': 'one', '_extension_managed': True, '_extension_class_id': 'ext_class_a', 'qty': 3}}),
            SimpleNamespace(node_id='two', owner_user_id=7, payload_json={'_data': {
                '_id': 'two', '_extension_managed': True, '_extension_class_id': 'ext_class_b',
                FORMULAS: {'total': '$ext_class_a$one@sum + 2'}}}),
            SimpleNamespace(node_id='other', owner_user_id=8, payload_json={'_data': {
                '_id': 'other', '_extension_managed': True, '_extension_class_id': 'ext_class_b', 'total': 999}}),
        ]
        class Query:
            def __init__(self, matches): self.matches = matches
            def filter_by(self, **kw):
                return Query([r for r in self.matches if all(getattr(r, k) == v for k, v in kw.items())])
            def all(self): return self.matches
            def first(self): return next(iter(self.matches), None)
        model = SimpleNamespace(query=Query(rows))
        session = SimpleNamespace(commit=lambda: None, rollback=lambda: None)
        app = Flask(__name__)
        body = {'action': 'formula', 'raw_node_id': 'one', 'field': 'sum', 'formula': '@qty * 5'}
        with app.test_request_context(json=body), patch.object(routes, '_server_model', return_value=model), \
                patch.object(routes, '_ngenie_effective_user_id', return_value=7), \
                patch.object(routes.models.db, 'session', session):
            result = routes.api_extension_reactive.__wrapped__().get_json()
        self.assertTrue(result['ok'])
        self.assertEqual(result['value'], 15)
        self.assertEqual(rows[1].payload_json['_data']['total'], 17)
        self.assertEqual(rows[2].payload_json['_data']['total'], 999)

    def test_api_commits_and_rejects_cycles_with_real_sqlite(self):
        from models import RawNode
        db = routes.models.db
        app = Flask(__name__)
        app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite:///:memory:'
        db.init_app(app)
        with app.app_context():
            RawNode.__table__.create(db.engine)
            row = RawNode(node_id='one', owner_user_id=7, content_type='node', payload_json={'_data': {
                '_id': 'one', '_extension_managed': True, '_extension_class_id': 'ext_class_a', 'qty': 3}})
            db.session.add(row)
            db.session.commit()
            with patch.object(routes, '_server_model', return_value=RawNode), patch.object(routes, '_ngenie_effective_user_id', return_value=7):
                with app.test_request_context(json={'action': 'formula', 'raw_node_id': 'one', 'field': 'sum', 'formula': '@qty * 5'}):
                    result = routes.api_extension_reactive.__wrapped__()
                    self.assertTrue(result.get_json()['ok'])
                db.session.expire_all()
                self.assertEqual(RawNode.query.filter_by(node_id='one').first().payload_json['_data']['sum'], 15)
                with app.test_request_context(json={'action': 'formula', 'raw_node_id': 'one', 'field': 'sum', 'formula': '@sum + 1'}):
                    response, status = routes.api_extension_reactive.__wrapped__()
                    self.assertEqual(status, 400)
                    self.assertIn('Circular', response.get_json()['error'])
                db.session.expire_all()
                stored = RawNode.query.filter_by(node_id='one').first().payload_json['_data']
                self.assertEqual(stored[FORMULAS]['sum'], '@qty * 5')
                self.assertEqual(stored['sum'], 15)
                updated = dict(stored, qty=4)
                with patch.object(routes, '_client_extension_load_state', return_value={}), \
                        patch.object(routes, '_client_extension_class', return_value=None):
                    with app.test_request_context(json={'raw_node_id': 'one', 'data': updated}):
                        result = routes.api_extension_raw_node_save.__wrapped__()
                        self.assertTrue(result.get_json()['ok'])
                        self.assertEqual(result.get_json()['data']['sum'], 20)
                db.session.expire_all()
                self.assertEqual(RawNode.query.filter_by(node_id='one').first().payload_json['_data']['sum'], 20)
            db.session.remove()
