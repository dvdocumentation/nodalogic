import json
import multiprocessing
import os
import re
import secrets
import sqlite3
import tempfile
import time
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import requests
from flask import Flask, jsonify, request
from werkzeug.serving import WSGIRequestHandler, make_server

import nodes
import server_exchange as exchange_module


ROOT = Path(__file__).resolve().parents[1]


class ExchangeDocument(nodes.Node):
    pass


class QuietRequests(WSGIRequestHandler):
    def log_request(self, *args, **kwargs):
        pass


def serve(folder, ready, workers):
    nodes.STORAGE_BASE_PATH = str(Path(folder) / 'nodes')
    app = Flask(__name__, instance_path=str(Path(folder) / 'instance'), template_folder=str(ROOT / 'templates'))
    app.config.update(SECRET_KEY='test-session', TESTING=True)
    calls = []
    checks = []

    @contextmanager
    def resolve(cfg, cls):
        assert cls == 'ExchangeDocument'
        yield ExchangeDocument

    def evaluate(data, rules):
        checks.append(data.get('_id'))
        return all(data.get(row['field']) in row['values'] for row in rules)

    def hooks(node, event, data):
        calls.append([event, data.get('_exchange'), node._id])
        if event == 'onAcceptServer' and data.get('_exchange'):
            node.set_data('accepted_on_import', True)
            node._save()
        return True, {}

    engine = exchange_module.register(app, lambda f: f, is_admin=lambda: request.headers.get('Test-Admin') == 'yes',
                                      resolve=resolve, evaluate=evaluate, helpers={}, start_workers=workers,
                                      catalog=lambda: [dict(uid='cfg-ui', name='Configuration UI', classes=[
                                          dict(name='ExchangeDocument', label='Document UI')])])
    nodes.Node._exchange_metadata_provider = engine.metadata

    @app.route('/_fixture', methods=['POST'])
    def fixture():
        payload = request.get_json()
        cfg = payload.get('cfg', 'cfg')
        node_id = payload.get('node', 'n1')
        op = payload['op']
        if op == 'peer':
            engine.save_peer(payload['peer'], 'Other server', payload['url'], payload['secret'], payload.get('enabled', True),
                             receive=payload.get('receive', False), proposals=payload.get('proposals', False))
        elif op == 'rule':
            engine.save_rule(payload['peer'], cfg, 'ExchangeDocument', payload['outgoing'], payload['incoming'], True,
                             payload.get('mode', 'all'), payload.get('rules', []), payload.get('handler', ''),
                             payload['remote_cfg'])
        elif op == 'step':
            engine.tick(app.logger)
            engine.send_pending(app.logger)
        elif op == 'stage':
            engine.tick(app.logger)
        elif op == 'retry':
            engine.retry(cfg, 'ExchangeDocument')
        elif op == 'checks':
            return jsonify(count=len(checks))
        elif op == 'write':
            node = ExchangeDocument(node_id, cfg)
            node.update_data(payload['data'])
        elif op == 'bulk':
            ExchangeDocument.bulk_upsert([dict(row) for row in payload['rows']], cfg, rebuild_indexes=False)
        elif op == 'delete':
            ExchangeDocument.bulk_delete([node_id], cfg, rebuild_indexes=False)
        elif op == 'read':
            node = ExchangeDocument.get(node_id, cfg)
            return jsonify(node=node.get_data() if node else None, calls=calls)
        elif op == 'state':
            with sqlite3.connect(engine.location(cfg, 'ExchangeDocument')) as conn:
                conn.row_factory = sqlite3.Row
                return jsonify(conflicts=[dict(row) for row in conn.execute('SELECT * FROM exchange_conflict')],
                               pending=[dict(row) for row in conn.execute('SELECT * FROM exchange_delivery')],
                               changes=[dict(row) for row in conn.execute('SELECT seq,node,error FROM exchange_changes')])
        elif op == 'resolve':
            engine.resolve_conflict(cfg, 'ExchangeDocument', payload['conflict'], payload['decision'])
        elif op == 'rollback':
            with sqlite3.connect(engine.location(cfg, 'ExchangeDocument')) as conn:
                table = nodes.Node._atomic_sqlite_table(conn)
                conn.execute(f'DELETE FROM "{table}" WHERE key=?', (node_id,))
                conn.rollback()
        return jsonify(ok=True)

    @app.route('/contracts')
    def contracts_page():
        return ''

    @app.route('/')
    def index():
        return ''

    app.jinja_env.globals.update(_=lambda text: text, current_user=type('Visitor', (), {'is_authenticated': False})(),
                                 get_locale=lambda: 'ru', asset_url=lambda url: url)
    # Render the whole feature page independently of unrelated navigation routes.
    original = app.jinja_loader
    from jinja2 import ChoiceLoader, DictLoader
    app.jinja_loader = ChoiceLoader([DictLoader({'base.html': '{% block content %}{% endblock %}'}), original])
    with patch.object(nodes, 'dispatch_node_class_event', side_effect=hooks), \
         patch.object(nodes, '_reactive_module', return_value=None):
        server = make_server('127.0.0.1', 0, app, threaded=True, request_handler=QuietRequests)
        ready.send((f'http://127.0.0.1:{server.server_port}', engine.id))
        server.serve_forever()


class ServerAddressTests(unittest.TestCase):
    def test_http_is_available_for_local_addresses(self):
        for url in ('http://192.168.1.133:5000', 'http://10.23.1.2:5000', 'http://172.31.0.2',
                    'http://[fd01::2]:5000', 'http://127.0.0.1:5000', 'http://localhost:5000',
                    'https://branch.example'):
            with self.subTest(url=url):
                self.assertEqual(exchange_module.peer_url(url + '/'), url)

    def test_http_rejects_addresses_outside_the_local_network_ranges(self):
        for url in ('http://192.0.2.1:5000', 'http://172.32.0.2', 'http://100.64.0.2', 'http://branch.example',
                    'http://192.168.1.133:5000/query', 'http://user@192.168.1.133:5000'):
            with self.subTest(url=url), self.assertRaises(exchange_module.ExchangeError):
                exchange_module.peer_url(url)


class ServerExchangeTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        proxies = patch.dict(os.environ, {'NO_PROXY': 'localhost,127.0.0.1,::1', 'no_proxy': 'localhost,127.0.0.1,::1'})
        proxies.start()
        self.addCleanup(proxies.stop)
        self.servers = {}
        self.a, self.a_id = self.start_server('a')
        self.b, self.b_id = self.start_server('b')
        self.secret = secrets.token_urlsafe(32)
        self.call(self.a, 'peer', peer=self.b_id, url=self.b, secret=self.secret)
        self.call(self.b, 'peer', peer=self.a_id, url=self.a, secret=self.secret)
        rules = [{'field': 'status', 'op': '=', 'value_type': 'string', 'values': ['share']}]
        self.rules = rules
        self.call(self.a, 'rule', cfg='cfg-a', remote_cfg='cfg-b', peer=self.b_id, outgoing=True,
                  incoming=False, mode='python', rules=rules, handler=exchange_module.make_handler(rules))
        self.call(self.b, 'rule', cfg='cfg-b', remote_cfg='cfg-a', peer=self.a_id, incoming=True, outgoing=False)

    def start_server(self, name, workers=False):
        ctx = multiprocessing.get_context('spawn')
        rx, tx = ctx.Pipe(duplex=False)
        child = ctx.Process(target=serve, args=(str(Path(self.folder.name) / name), tx, workers), daemon=True)
        child.start()
        tx.close()
        self.addCleanup(rx.close)
        self.servers[name] = child
        self.addCleanup(self.stop_server, name, child)
        self.assertTrue(rx.poll(10), 'local server failed to start')
        return rx.recv()

    def stop_server(self, name, child):
        if self.servers.get(name) is not child:
            return
        self.servers.pop(name)
        child.terminate()
        child.join(5)
        child.close()

    def call(self, server, op, **kwargs):
        response = requests.post(server + '/_fixture', json=dict(op=op, **kwargs), timeout=15)
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    def state(self, server):
        return self.call(server, 'state', cfg='cfg-a' if server == self.a else 'cfg-b')

    def step(self, server):
        # Multiple bounded rounds also exercise ordering of changes to the same node.
        for _ in range(3):
            self.call(server, 'step')

    def read(self, server, **kwargs):
        return self.call(server, 'read', cfg='cfg-a' if server == self.a else 'cfg-b', **kwargs)

    def signed_post(self, body, signature=None):
        return requests.post(self.b + exchange_module.RECEIVE_PATH, data=body,
                             headers={'Content-Type': 'application/json', 'X-Noda-Server': self.a_id,
                                      'X-Noda-Signature': signature or exchange_module.signed(self.secret, self.a_id, self.b_id, body)},
                             timeout=10)

    def test_delivery_retry_versions_rules_and_tombstones(self):
        self.call(self.a, 'bulk', cfg='cfg-a', rows=[
            {'_id': 'n1', 'status': 'share', 'ref': 'cfg-a$ExchangeDocument$n2', 'obsolete': 1},
            {'_id': 'n2', 'status': 'private'},
        ])
        self.assertEqual(len(self.state(self.a)['changes']), 2)
        self.call(self.a, 'rollback', cfg='cfg-a')
        self.assertEqual(len(self.state(self.a)['changes']), 2)
        self.call(self.b, 'peer', peer=self.a_id, url=self.a, secret=self.secret, enabled=False)
        self.call(self.a, 'step')
        queued = self.state(self.a)['pending']
        self.assertEqual(len(queued), 1)
        self.assertIn('401', queued[0]['error'])
        body = queued[0]['body'].encode()
        self.call(self.b, 'peer', peer=self.a_id, url=self.a, secret=self.secret)
        self.assertEqual(self.signed_post(body, '0' * 64).status_code, 401)
        self.call(self.a, 'retry', cfg='cfg-a')
        self.step(self.a)
        received = self.read(self.b)
        self.assertEqual(received['node']['ref'], 'cfg-b$ExchangeDocument$n2')
        self.assertEqual(received['node']['_exchange_owner'], self.a_id)
        self.assertGreater(received['node']['_version'], 0)
        self.assertTrue(received['node']['accepted_on_import'])
        self.assertNotIn('_exchange', received['node'])
        self.assertEqual(received['calls'], [['onAcceptServer', True, 'n1'], ['onAfterAcceptServer', True, 'n1']])
        self.assertIsNone(self.read(self.b, node='n2')['node'])
        self.assertEqual(self.state(self.b)['changes'], [])
        self.assertEqual(self.signed_post(body).status_code, 200)
        self.assertEqual(self.read(self.b)['calls'], received['calls'])

        self.call(self.a, 'write', cfg='cfg-a', data={'status': 'private'})
        self.step(self.a)
        self.assertIsNone(self.read(self.b)['node'])
        self.call(self.a, 'write', cfg='cfg-a', data={'status': 'share'})
        self.step(self.a)
        self.assertIsNotNone(self.read(self.b)['node'])
        self.call(self.a, 'delete', cfg='cfg-a')
        self.step(self.a)
        self.assertIsNone(self.read(self.b)['node'])
        self.assertEqual(self.signed_post(body).status_code, 200)
        self.assertIsNone(self.read(self.b)['node'])

    def test_proposal_and_conflict_resolution(self):
        self.call(self.b, 'rule', cfg='cfg-b', remote_cfg='cfg-a', peer=self.a_id, outgoing=True, incoming=False)
        self.call(self.a, 'bulk', cfg='cfg-a', rows=[{'_id': 'n1', 'status': 'share', 'value': 1}])
        self.step(self.a)
        original = self.read(self.a)['node']['_version']
        self.call(self.b, 'write', cfg='cfg-b', data={'value': 2})
        self.step(self.b)
        self.step(self.a)
        self.assertEqual(self.read(self.a)['node']['value'], 2)
        self.assertEqual(self.read(self.b)['node']['_version'], original + 1)

        self.call(self.b, 'write', cfg='cfg-b', data={'value': 3})
        self.call(self.a, 'write', cfg='cfg-a', data={'value': 4})
        self.step(self.b)
        conflicts = self.state(self.a)['conflicts']
        self.assertEqual(len(conflicts), 1)
        self.assertEqual(self.read(self.a)['node']['value'], 4)
        self.assertIn('"value":3', conflicts[0]['proposed'])
        self.assertIn('"value":4', conflicts[0]['current'])
        self.call(self.a, 'resolve', cfg='cfg-a', decision='apply', conflict=conflicts[0]['id'])
        self.step(self.a)
        self.assertEqual(self.read(self.a)['node']['value'], 3)
        self.assertEqual(self.read(self.b)['node']['value'], 3)
        self.assertEqual(self.state(self.a)['conflicts'][0]['resolved'], 'apply')

        self.call(self.b, 'delete', cfg='cfg-b')
        self.step(self.b)
        self.assertIsNotNone(self.read(self.a)['node'])
        self.assertFalse(any(not row['resolved'] for row in self.state(self.a)['conflicts']))
        self.call(self.a, 'write', cfg='cfg-a', data={'owner_update': True})
        self.step(self.a)
        self.assertEqual(self.read(self.b)['node']['value'], 3)

    def test_admin_requires_access_and_renders_rules(self):
        self.assertEqual(requests.get(self.a + '/server-exchange', timeout=10).status_code, 403)
        page = requests.get(self.a + '/server-exchange', headers={'Test-Admin': 'yes'}, timeout=10)
        self.assertEqual(page.status_code, 200, page.text)
        self.assertIn('ExchangeDocument', page.text)
        self.assertNotIn(self.secret, page.text)
        rejected = requests.post(self.a + '/server-exchange', headers={'Test-Admin': 'yes'},
                                 data={'action': 'retry', 'cfg': 'cfg-a', 'cls': 'ExchangeDocument'}, timeout=10)
        self.assertEqual(rejected.status_code, 403)

    def test_setup_shows_saved_servers_validation_and_initial_queue(self):
        ui, server_id = self.start_server('ui')
        page_url = ui + '/server-exchange'
        with requests.Session() as session:
            self.assertEqual(session.get(page_url + '/status', timeout=10).status_code, 403)
            session.headers['Test-Admin'] = 'yes'
            page = session.get(page_url, timeout=10)
            self.assertIn('Список пуст', page.text)
            self.assertIn('сначала', page.text)
            csrf = re.search(r'name="csrf" value="([^"]+)"', page.text)[1]
            form = dict(action='peer', csrf=csrf, peer=server_id, label='North branch', url='http://192.168.1.133:5000',
                        secret=self.secret, enabled='1', intent='create')
            invalid = session.post(page_url, data=form, timeout=10)
            self.assertEqual(invalid.status_code, 422)
            self.assertIn('Введён ID этого сервера', invalid.text)
            self.assertIn('North branch', invalid.text)
            self.assertNotIn(self.secret, invalid.text)
            nickname = session.post(page_url, data=dict(form, peer='dep1'), timeout=10)
            self.assertEqual(nickname.status_code, 422)
            self.assertIn('Скопируйте ID другого сервера', nickname.text)
            form['peer'] = self.a_id
            first = session.post(page_url, data=form, timeout=10)
            self.assertEqual(first.status_code, 200)
            self.assertIn('North branch', first.text)
            self.assertIn('Configuration UI', first.text)
            duplicate = session.post(page_url, data=dict(form, label='Changed unexpectedly'), timeout=10)
            self.assertEqual(duplicate.status_code, 422)
            self.assertIn('уже есть в списке', duplicate.text)
            second = session.post(page_url, data=dict(form, peer=self.b_id, url=self.b, label='South branch'), timeout=10)
            self.assertEqual(second.status_code, 200)
            self.assertIn('North branch', second.text)
            self.assertIn('South branch', second.text)
            rule = dict(action='rule', csrf=csrf, peer=self.a_id, cfg='cfg-ui', cls='ExchangeDocument',
                        remote_cfg='cfg-a', outgoing='1', mode='all')
            saved = session.post(page_url, data=rule, timeout=10)
            self.assertEqual(saved.status_code, 200)
            self.assertIn('Проверка существующих узлов запланирована', saved.text)
            status = session.get(page_url + '/status', timeout=10)
            self.assertEqual(status.status_code, 200)
            self.assertEqual({peer['label'] for peer in status.json()['peers']}, {'North branch', 'South branch'})
            self.assertIn('http://192.168.1.133:5000', {peer['url'] for peer in status.json()['peers']})
            self.assertNotIn(self.secret, status.text)
            self.assertTrue(status.json()['queues'][0]['scheduled'])
            self.call(ui, 'stage')
            self.assertFalse(session.get(page_url + '/status', timeout=10).json()['queues'][0]['scheduled'])

    def test_sender_rule_with_automatic_receiver_and_change_proposals(self):
        branch, branch_id = self.start_server('automatic')
        self.call(self.a, 'peer', peer=branch_id, url=branch, secret=self.secret)
        self.call(branch, 'peer', peer=self.a_id, url=self.a, secret=self.secret)
        self.call(self.a, 'rule', cfg='cfg-a', remote_cfg='cfg-auto', peer=branch_id,
                  outgoing=True, incoming=False, mode='table', rules=self.rules)
        self.call(self.a, 'bulk', cfg='cfg-a', rows=[{'_id': 'n1', 'status': 'share', 'ref': 'cfg-a$ExchangeDocument$n1'}])
        self.step(self.a)
        received = self.call(branch, 'read', cfg='cfg-auto')['node']
        self.assertEqual(received['ref'], 'cfg-auto$ExchangeDocument$n1')
        self.call(branch, 'write', cfg='cfg-auto', data={'status': 'share', 'note': 'Edited at branch'})
        self.step(branch)
        self.assertNotIn('note', self.read(self.a)['node'])
        self.call(branch, 'rule', cfg='cfg-auto', remote_cfg='cfg-a', peer=self.a_id,
                  outgoing=True, incoming=False, mode='all')
        self.step(branch)
        self.assertEqual(self.read(self.a)['node']['note'], 'Edited at branch')
        self.call(branch, 'write', cfg='cfg-auto', data={'note': 'Sequential 1'})
        self.call(branch, 'write', cfg='cfg-auto', data={'note': 'Sequential 2'})
        self.step(branch)
        self.assertEqual(self.read(self.a)['node']['note'], 'Sequential 2')
        self.assertEqual(self.state(self.a)['conflicts'], [])
        self.step(self.a)
        self.call(self.a, 'delete', cfg='cfg-a')
        self.step(self.a)
        self.assertIsNone(self.call(branch, 'read', cfg='cfg-auto')['node'])

    def test_remove_and_restore_pair_without_revealing_key_in_list(self):
        path = self.a + '/server-exchange'
        with requests.Session() as session:
            session.headers['Test-Admin'] = 'yes'
            response = session.get(path, timeout=10)
            csrf = re.search(r'name="csrf" value="([^"]+)"', response.text)[1]
            common = {'peer': self.b_id, 'csrf': csrf}
            key = session.post(path, data=dict(common, action='show_key'), timeout=10)
            self.assertEqual(key.json()['secret'], self.secret)
            self.assertIn('no-store', key.headers['Cache-Control'])
            page = session.post(path, data=dict(common, action='remove_peer'), timeout=10)
            self.assertIn('Удалённые подключения', page.text)
            self.assertNotIn(self.secret, page.text)
            self.assertEqual(session.get(path + '/status', timeout=10).json()['peers'], [])
            restored = session.post(path, data=dict(common, action='restore_peer'), timeout=10)
            self.assertIn('На паузе', restored.text)
            status = session.get(path + '/status', timeout=10).json()
            self.assertEqual(status['peers'][0]['enabled'], 0)
            self.assertEqual(status['queues'][0]['cls'], 'ExchangeDocument')

    def test_all_nodes_bypasses_conditions_and_the_operator_can_cancel_queue_items(self):
        self.call(self.a, 'rule', cfg='cfg-a', remote_cfg='cfg-b', peer=self.b_id,
                  outgoing=True, incoming=False, mode='all', rules=[{'field': 'unused'}])
        self.step(self.a)
        self.call(self.a, 'bulk', cfg='cfg-a', rows=[
            {'_id': 'cancel-check', 'message': 'Pending first'},
            {'_id': 'cancel-send', 'message': 'Pending second'},
        ])
        path = self.a + '/server-exchange/queue/cfg-a/ExchangeDocument/'
        self.assertEqual(requests.get(path + 'registration', timeout=10).status_code, 403)
        changes = {row['node']: row['seq'] for row in self.state(self.a)['changes']}
        with requests.Session() as session:
            session.headers['Test-Admin'] = 'yes'
            check = session.get(path + 'registration', params={'entry': changes['cancel-check']}, timeout=10)
            self.assertIn('Pending first', check.text)
            self.assertIn('cancel-send', check.text)
            csrf = re.search(r'name="csrf" value="([^"]+)"', check.text)[1]
            rejected = session.post(path + 'registration', data={'seq': changes['cancel-check']}, timeout=10)
            self.assertEqual(rejected.status_code, 403)
            cancelled = session.post(path + 'registration', data={'csrf': csrf, 'seq': changes['cancel-check']}, timeout=10)
            self.assertNotIn('cancel-check', cancelled.text)

            self.call(self.a, 'stage')
            queue = self.state(self.a)['pending']
            self.assertEqual([row['node'] for row in queue], ['cancel-send'])
            self.assertEqual(self.call(self.a, 'checks')['count'], 0)
            delivery = session.get(path + 'delivery', params={'entry': queue[0]['seq']}, timeout=10)
            self.assertIn('Pending second', delivery.text)
            response = session.post(path + 'delivery', data={'csrf': csrf, 'seq': queue[0]['seq']}, timeout=10)
            self.assertNotIn('cancel-send', response.text)
        self.step(self.a)
        self.assertIsNone(self.read(self.b, node='cancel-check')['node'])
        self.assertIsNone(self.read(self.b, node='cancel-send')['node'])
        self.assertEqual(self.read(self.a, node='cancel-send')['node']['message'], 'Pending second')

    def test_remove_rule_and_handler_preserves_nodes(self):
        page_url = self.a + '/server-exchange'
        with requests.Session() as session:
            session.headers['Test-Admin'] = 'yes'
            page = session.get(page_url, timeout=10)
            csrf = re.search(r'name="csrf" value="([^"]+)"', page.text)[1]
            rule = {'csrf': csrf, 'peer': self.b_id, 'cfg': 'cfg-a', 'cls': 'ExchangeDocument'}
            cleared = session.post(page_url, data=dict(rule, action='clear_handler'), timeout=10)
            self.assertEqual(cleared.status_code, 200)
            self.assertNotIn('Удалить сохранённый обработчик', cleared.text)
            self.call(self.a, 'bulk', cfg='cfg-a', rows=[{'_id': 'stays', 'status': 'share'}])
            self.call(self.a, 'stage')
            self.assertEqual(len(self.state(self.a)['pending']), 1)
            removed = session.post(page_url, data=dict(rule, action='remove_rule'), timeout=10)
            self.assertEqual(removed.status_code, 200)
            self.assertEqual(session.get(page_url + '/status', timeout=10).json()['queues'], [])
        self.step(self.a)
        self.assertEqual(self.state(self.a)['pending'], [])
        self.assertIsNotNone(self.read(self.a, node='stays')['node'])
        self.assertIsNone(self.read(self.b, node='stays')['node'])
        self.call(self.a, 'write', cfg='cfg-a', node='stays', data={'status': 'share', 'note': 'After rule removal'})
        self.step(self.a)
        self.assertEqual(self.state(self.a)['changes'], [])
        self.assertEqual(self.state(self.a)['pending'], [])

    def test_worker_resumes_staged_delivery_after_restart(self):
        self.call(self.a, 'bulk', cfg='cfg-a', rows=[{'_id': 'n1', 'status': 'share', 'value': 12}])
        self.call(self.a, 'stage')
        self.assertEqual(len(self.state(self.a)['pending']), 1)
        self.stop_server('a', self.servers['a'])
        self.a, restarted_id = self.start_server('a', workers=True)
        self.assertEqual(restarted_id, self.a_id)
        for _ in range(50):
            node = self.read(self.b)['node']
            if node and not self.state(self.a)['pending']:
                break
            time.sleep(0.1)
        self.assertEqual(self.read(self.b)['node']['value'], 12)
        self.assertEqual(self.state(self.a)['pending'], [])

    def test_owner_fans_out_to_route_with_its_own_condition(self):
        third, third_id = self.start_server('c')
        self.call(self.a, 'peer', peer=third_id, url=third, secret=self.secret)
        self.call(third, 'peer', peer=self.a_id, url=self.a, secret=self.secret)
        self.call(third, 'rule', cfg='cfg-c', remote_cfg='cfg-a', peer=self.a_id, incoming=True, outgoing=False)
        self.call(self.a, 'rule', cfg='cfg-a', remote_cfg='cfg-c', peer=third_id, outgoing=True,
                  incoming=False, mode='table', rules=[{'field': 'status', 'values': ['share', 'third-only']}])
        self.call(self.a, 'bulk', cfg='cfg-a', rows=[
            {'_id': 'n1', 'status': 'share', 'value': 1}, {'_id': 'n2', 'status': 'third-only'},
        ])
        self.step(self.a)
        self.assertIsNone(self.read(self.b, node='n2')['node'])
        self.assertEqual(self.call(third, 'read', cfg='cfg-c', node='n2')['node']['status'], 'third-only')
        self.call(self.b, 'rule', cfg='cfg-b', remote_cfg='cfg-a', peer=self.a_id, outgoing=True, incoming=False)
        self.call(self.b, 'write', cfg='cfg-b', data={'value': 7})
        self.step(self.b)
        self.step(self.a)
        self.assertEqual(self.call(third, 'read', cfg='cfg-c')['node']['value'], 7)

    def test_batch_accepts_selected_conflicts(self):
        self.call(self.b, 'rule', cfg='cfg-b', remote_cfg='cfg-a', peer=self.a_id, outgoing=True, incoming=False)
        self.call(self.a, 'bulk', cfg='cfg-a', rows=[{'_id': n, 'status': 'share', 'value': 1} for n in ('one', 'two')])
        self.step(self.a)
        self.call(self.b, 'bulk', cfg='cfg-b', rows=[{'_id': n, 'status': 'share', 'value': 2} for n in ('one', 'two')])
        self.call(self.a, 'bulk', cfg='cfg-a', rows=[{'_id': n, 'status': 'share', 'value': 3} for n in ('one', 'two')])
        self.step(self.b)
        conflicts = self.state(self.a)['conflicts']
        self.assertEqual(len(conflicts), 2)
        path = self.a + '/server-exchange'
        with requests.Session() as session:
            session.headers['Test-Admin'] = 'yes'
            page = session.get(path, params={'cfg': 'cfg-a', 'cls': 'ExchangeDocument'}, timeout=10)
            csrf = re.search(r'name="csrf" value="([^"]+)"', page.text)[1]
            self.assertIn('Принять выбранные', page.text)
            reviewed = ['{}:{}'.format(row['id'], json.loads(row['current'])['_version']) for row in conflicts]
            accepted = session.post(path, data=dict(action='resolve_batch', csrf=csrf, decision='apply', cfg='cfg-a',
                                                    cls='ExchangeDocument', conflicts=reviewed), timeout=10)
            self.assertEqual(accepted.status_code, 200)
        self.assertTrue(all(row['resolved'] == 'apply' for row in self.state(self.a)['conflicts']))
        self.assertEqual([self.read(self.a, node=n)['node']['value'] for n in ('one', 'two')], [2, 2])

    def test_rule_changes_withdraw_and_restore_without_editing_owner_version(self):
        self.call(self.a, 'bulk', cfg='cfg-a', rows=[{'_id': 'n1', 'status': 'share'}])
        self.step(self.a)
        before = self.read(self.b)['node']['_version']
        self.call(self.a, 'rule', cfg='cfg-a', remote_cfg='cfg-b', peer=self.b_id,
                  outgoing=False, incoming=False)
        self.step(self.a)
        self.assertIsNone(self.read(self.b)['node'])
        self.call(self.a, 'rule', cfg='cfg-a', remote_cfg='cfg-b', peer=self.b_id,
                  outgoing=True, incoming=False)
        self.step(self.a)
        self.assertEqual(self.read(self.b)['node']['_version'], before)
        self.assertEqual(self.read(self.a)['node']['_version'], before)
        calls = self.read(self.b)['calls']
        self.call(self.a, 'rule', cfg='cfg-a', remote_cfg='cfg-b', peer=self.b_id,
                  outgoing=True, incoming=False)
        self.step(self.a)
        self.assertEqual(self.read(self.b)['calls'], calls)


if __name__ == '__main__':
    unittest.main()
