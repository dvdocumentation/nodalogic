"""Card pages resolve linked nodes in batches without changing their captions."""
import unittest
import os
import pickle
import sqlite3
import tempfile
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import patch

from client_app import routes


class SectionCoverPrefetchTests(unittest.TestCase):
    def test_batch_prefers_same_storage_key_as_single_read(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'nodes.sqlite')
            with closing(sqlite3.connect(path)) as conn:
                conn.execute('CREATE TABLE unnamed (key TEXT PRIMARY KEY, value BLOB)')
                conn.executemany('INSERT INTO unnamed VALUES (?,?)', [
                    ('z', pickle.dumps({'_data':{'name':'internal'}})),
                    ('cfg$Order$z', pickle.dumps({'_data':{'name':'qualified'}})),
                ])
                conn.commit()
            connect = sqlite3.connect
            with patch.object(routes.os.path, 'exists', return_value=True), \
                 patch.object(routes.sqlite3, 'connect', side_effect=lambda *args, **kwargs: connect(path)):
                one = routes._node_storage_data_direct('cfg', 'Order', 'cfg$Order$z')
                batch = routes._node_storage_data_batch_direct('cfg', 'Order', ['cfg$Order$z'])
            self.assertEqual(one, {'name':'internal'})
            self.assertEqual(batch['cfg$Order$z'], one)

    def test_prefetch_groups_links_and_reuses_data_for_card_rendering(self):
        repo = SimpleNamespace(config_uid='cfg')
        layout = [[{'type':'NodeInput', 'id':'order', 'value':'@order', 'dataset':'Order'}]]
        rows = [{'_data':{'order':f'cfg$Order${i}'}} for i in range(50)]
        # An existing human-readable caption must not be overwritten.
        rows[0]['_data']['order_view'] = 'Custom caption'
        cache = {}

        def batch(cfg, cls, uids):
            self.assertEqual((cfg, cls), ('cfg', 'Order'))
            return {uid: {'name': uid.rsplit('$', 1)[-1]} for uid in uids}

        with patch.object(routes, '_node_storage_data_batch_direct', side_effect=batch) as read_many, \
             patch.object(routes, '_fill_virtual_node_views_batch'), \
             patch.object(routes, '_render_class_record_view', side_effect=lambda parsed, cls, uid, data: 'Order ' + data['name']), \
             patch.object(routes.sqlite3, 'connect', side_effect=AssertionError('unexpected per-card database connection')):
            routes._prefetch_section_nodeinput_data(repo, layout, rows, cache)
            for row in rows:
                routes._fill_nodeinput_views(repo, {}, layout, row['_data'], shared_cache=cache)

        self.assertEqual(read_many.call_count, 1)
        self.assertEqual(len(read_many.call_args.args[2]), 49)
        self.assertEqual(rows[0]['_data']['order_view'], 'Custom caption')
        self.assertEqual([row['_data']['order_view'] for row in rows[1:]],
                         [f'Order {i}' for i in range(1, 50)])
