import unittest
from unittest.mock import patch
from time import perf_counter
from sqlalchemy import event

from flask import Flask, g
from extensions import db
from models import Configuration, ConfigClass, User, UserConfigAccess, UserProfile, UserProfileRole, UserProfileClassAccess, Contract


class DirectoryAndFullAccessTests(unittest.TestCase):
    def setUp(self):
        import app as host
        self.host = host
        self.app = Flask(__name__)
        self.app.config.update(SQLALCHEMY_DATABASE_URI='sqlite://', SQLALCHEMY_BINDS={'client': 'sqlite://'})
        db.init_app(self.app)
        self.ctx = self.app.test_request_context()
        self.ctx.push()
        db.create_all()
        self.owner = User(email='owner@example.test', password='hash')
        self.foreign = User(email='foreign@example.test', password='hash')
        db.session.add_all([self.owner, self.foreign])
        db.session.flush()
        self.worker = User(email='worker@example.test', password='secret-hash', parent_user_id=self.owner.id)
        self.dispatcher = User(email='dispatcher@example.test', password='secret-hash', parent_user_id=self.owner.id, full_data_access=True)
        db.session.add_all([self.worker, self.dispatcher])
        db.session.flush()
        self.cfg = Configuration(name='Service', uid='service', user_id=self.owner.id)
        self.other = Configuration(name='Other', uid='other', user_id=self.owner.id)
        db.session.add_all([self.cfg, self.other])
        db.session.flush()
        for user in [self.owner, self.worker, self.dispatcher]:
            host._ensure_system_user_identity(user)
        db.session.add_all([UserConfigAccess(user_id=x.id, config_id=self.cfg.id) for x in [self.worker,self.dispatcher]])
        self.source = ConfigClass(config_id=self.cfg.id, name='_User', system_user_source=True, class_type='data_node',
                                  record_view='{full_name}', data_structure='Full name|full_name: string\nPosition|service_role: string\nSecret|password_hash: string')
        db.session.add(self.source)
        profile = UserProfile(name='engineer', owner_user_id=self.owner.id)
        db.session.add(profile)
        db.session.flush()
        db.session.add(UserProfileRole(user_id=self.worker.id, profile_id=profile.id))
        db.session.add(UserProfileClassAccess(profile_id=profile.id, config_id=self.cfg.id, class_name='Request',
                                             visible=True, rls_enabled=True, rls_handler_code='result = False'))
        db.session.commit()

    def tearDown(self):
        db.session.remove()
        db.drop_all()
        self.ctx.pop()

    def test_full_data_access_bypasses_profiles_and_rls_only_in_granted_config(self):
        with patch.object(self.host, '_assigned_profile_rows', side_effect=AssertionError('profile evaluated')), \
                patch.object(self.host, '_eval_rls_handler', side_effect=AssertionError('RLS evaluated')):
            self.assertTrue(self.host.user_can_access_node(self.dispatcher, 'service', 'Request', 'one', {}))
            self.assertFalse(self.host.user_can_access_node(self.dispatcher, 'other', 'Request', 'one', {}))
            policy = self.host._android_access_policy_for_user(self.dispatcher)
            self.assertTrue(policy['full_data_access'])
            self.assertFalse(policy['full_access'])
            self.assertEqual(policy['allowed_configs'], ['service'])
            self.assertEqual(policy['rls'], [])
        self.assertFalse(self.host.user_can_access_node(self.worker, 'service', 'Request', 'one', {}))

    def test_projection_is_safe_and_uses_same_stable_identity(self):
        from system_user_directory import list_nodes, save_node, get_node, source_for
        options = list_nodes(self.source, self.dispatcher)
        self.assertEqual(len(options), 3)
        record = next(r for r in options if r['_data']['login'] == self.worker.email)
        uid = record['_data']['_id']
        self.assertTrue(uid.endswith('$_User$worker@example.test'))
        self.assertNotIn('password_hash', record['_data'])
        self.assertEqual(source_for('service', '_User').id, self.source.id)
        self.assertIsNone(source_for('other', '_User'))
        saved = save_node(self.source, uid, {'full_name': 'Test engineer', 'service_role': 'Engineer'}, self.dispatcher)
        self.assertEqual(saved['_data']['_view'], 'Test engineer')
        with self.assertRaises(PermissionError):
            save_node(self.source, uid, {'full_data_access': True}, self.dispatcher)
        with self.assertRaises(PermissionError):
            save_node(self.source, uid, {'full_name': 'changed'}, self.worker)
        self.assertEqual(list_nodes(self.source, self.foreign), [])
        self.assertEqual(list_nodes(self.source, self.worker), [])
        picker = list_nodes(self.source, self.worker, select_only=True)
        self.assertTrue(any(r['_data']['_id'] == uid for r in picker))
        self.assertFalse(any('service_role' in r['_data'] for r in picker))
        self.worker.email = 'renamed@example.test'
        db.session.commit()
        self.assertEqual(get_node(self.source, uid, self.dispatcher)['_data']['_view'], 'Test engineer')
        self.assertEqual(get_node(self.source, uid, self.dispatcher)['_data']['login'], self.worker.email)

    def test_assignment_rls_and_fast_path_measurement(self):
        engineer2 = User(email='second@example.test', password='hash', parent_user_id=self.owner.id)
        db.session.add(engineer2)
        db.session.flush()
        self.host._ensure_system_user_identity(engineer2)
        role = UserProfileRole.query.filter_by(user_id=self.worker.id).one()
        db.session.add(UserProfileRole(user_id=engineer2.id, profile_id=role.profile_id))
        db.session.add(UserConfigAccess(user_id=engineer2.id, config_id=self.cfg.id))
        access = UserProfileClassAccess.query.filter_by(profile_id=role.profile_id).one()
        access.rls_handler_code = "result = bool(_system_user.get('_id')) and (_system_user.get('_id') == data.get('engineer_id') or _system_user.get('_id') in (data.get('engineer_ids') or []))"
        db.session.commit()
        sys_uid = self.host._system_config_uid_for_owner(self.owner.id)
        a = self.host._system_user_full_id(sys_uid, self.worker)
        b = self.host._system_user_full_id(sys_uid, engineer2)
        rows = {key: {'_data': {'engineer_id': main, 'engineer_ids': extra}} for key, main, extra in
                [('A', a, []), ('B', b, []), ('C', a, [b])]}
        g.api_user = self.worker
        self.assertEqual(set(self.host.filter_nodes_for_authorized_user(self.worker, 'service', 'Request', rows)), {'A', 'C'})
        g.api_user = engineer2
        self.assertEqual(set(self.host.filter_nodes_for_authorized_user(engineer2, 'service', 'Request', rows)), {'B', 'C'})
        large = {str(i): rows['C'] for i in range(4000)}
        for actor in [self.owner, self.dispatcher]:
            queries = []
            def count(*args):
                queries.append(1)
            with self.app.test_request_context():
                event.listen(db.engine, 'before_cursor_execute', count)
                try:
                    with patch.object(self.host, '_eval_rls_handler', side_effect=AssertionError('RLS evaluated')):
                        start = perf_counter()
                        self.assertEqual(len(self.host.filter_nodes_for_authorized_user(actor, 'service', 'Request', large)), 4000)
                        elapsed = (perf_counter() - start) * 1000
                finally:
                    event.remove(db.engine, 'before_cursor_execute', count)
                print(f"4000 rows, actor={'owner' if actor is self.owner else 'full_data'}: {elapsed:.2f} ms, SQL statements={len(queries)}, RLS=0")

    def test_shared_contract_download_respects_selected_user_and_rls(self):
        import contracts
        import json
        from werkzeug.exceptions import Forbidden
        access = UserProfileClassAccess.query.filter_by(config_id=self.cfg.id).one()
        access.rls_handler_code = "result = _system_user.get('_id') == data.get('engineer_id')"
        contract = Contract(user_id=self.dispatcher.id, name='shared', source_type='class',
                            source_classes_json=[{'config_uid':'service','class_name':'Request'}])
        db.session.add(contract)
        db.session.commit()
        g.api_user = self.worker
        self.worker.can_api = True
        self.assertEqual(contracts._get_download_contract_or_404(contract.uid).id, contract.id)
        uid = self.host._system_user_full_id(self.host._system_config_uid_for_owner(self.owner.id), self.worker)
        records = [
            (1, 'service$Request$A', '1', json.dumps({'_id':'service$Request$A','engineer_id':uid})),
            (2, 'service$Request$B', '1', json.dumps({'_id':'service$Request$B','engineer_id':'another'})),
        ]
        with patch.object(contracts, '_registered_contract_rows', return_value=records), patch.object(contracts, '_contract_ack_map_for_ids', return_value={}):
            page = contracts._contract_build_delivery_page(contract, limit=10)
        self.assertEqual([x['_id'] for x in page['_data_objects']], ['service$Request$A'])
        self.assertEqual([x['_id'] for x in page['_acks']], ['service$Request$A'])
        self.foreign.can_api = True
        g.api_user = self.foreign
        with self.assertRaises(Forbidden):
            contracts._get_download_contract_or_404(contract.uid)

    def test_sibling_system_user_requires_verified_session(self):
        self.app.secret_key = 'test-secret'
        self.worker.android_authorization = True
        self.dispatcher.android_authorization = True
        db.session.commit()
        identifier = self.host._system_user_full_id(self.host._system_config_uid_for_owner(self.owner.id), self.dispatcher)
        with self.app.test_request_context(headers={'X-System-User-Id': identifier}):
            self.assertIsNone(self.host._system_user_sql_from_header(self.worker))
            proof = self.host._system_session_serializer().dumps(self.host._system_session_claims(self.worker, self.dispatcher))
        headers = {'X-System-User-Id': identifier, 'X-System-User-Session': proof}
        with self.app.test_request_context(headers=headers):
            self.assertEqual(self.host._system_user_sql_from_header(self.worker).id, self.dispatcher.id)
            self.assertIsNone(self.host._system_user_sql_from_header(self.foreign))
            self.dispatcher.password = 'new-password-hash'
            self.assertIsNone(self.host._system_user_sql_from_header(self.worker))


if __name__ == '__main__':
    unittest.main()
