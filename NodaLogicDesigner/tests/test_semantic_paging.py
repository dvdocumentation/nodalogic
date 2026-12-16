"""Semantic ranking stays bounded and stable for paginated lookups."""
import os
import sqlite3
import tempfile
import unittest
from contextlib import ExitStack, closing
from unittest.mock import patch

import nodes


class SemanticTestNode(nodes.Node):
    pass


class TrigramTestNode(nodes.Node):
    @classmethod
    def _get_defined_indexes(cls, config_uid=None):
        return [{'name':'search', 'kind':'trigram_index', 'keys':'name', 'threshold':0.05}]


class SemanticPagingTests(unittest.TestCase):
    def test_trigram_fetches_only_buckets_needed_for_ranked_prefix(self):
        with tempfile.TemporaryDirectory() as folder:
            with patch.object(nodes, 'STORAGE_BASE_PATH', folder):
                store = TrigramTestNode._defined_index_storage('search', 'cfg')
                try:
                    for i in range(500):
                        store[f'pump {i:03d}'] = [f'{i:03d}']
                    with patch.object(store, 'get', wraps=store.get) as read:
                        result = TrigramTestNode.find_ids_by_index('search', 'pump', 'cfg', limit=3)
                        self.assertEqual(result, ['000','001','002'])
                        self.assertEqual(read.call_count, 3)
                finally:
                    key = TrigramTestNode._defined_index_storage_key('search', 'cfg')
                    nodes.Node._defined_index_storages.pop(key, None)
                    store.close()

    def test_ranked_cache_reuses_results_and_invalidates_after_index_write(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'semantic.sqlite')
            with closing(sqlite3.connect(path)) as conn:
                conn.execute('CREATE TABLE items(node_id TEXT PRIMARY KEY, model TEXT, embedding BLOB, text_value TEXT)')
                conn.executemany('INSERT INTO items VALUES (?,?,?,?)', [(str(i),'model',str(i / 10).encode(),'node') for i in range(5)])
                conn.commit()
            cls = SemanticTestNode
            with closing(sqlite3.connect(path)) as conn:
                conn.execute('PRAGMA journal_mode=WAL')
            def connect_wal(*args):
                conn = sqlite3.connect(path)
                conn.execute('PRAGMA journal_mode=WAL')
                return conn
            nodes.Node._semantic_result_cache.clear()
            with ExitStack() as stack:
                for name, value in [
                    ('_defined_index_def', lambda *args: {}), ('_semantic_index_db_path', lambda *args: path),
                    ('_semantic_index_model', lambda *args: 'model'), ('_semantic_index_threshold', lambda *args: 0.0),
                    ('_semantic_index_limit', lambda *args: 10), ('_semantic_index_embedding_weight', lambda *args: 1.0),
                    ('_semantic_index_token_weight', lambda *args: 0.0), ('_semantic_index_conn', connect_wal),
                    ('_semantic_blob_to_vec', lambda blob: float(blob)), ('_semantic_dot', lambda q, v: v),
                    ('_semantic_mix_score', lambda score, tokens, idx: score),
                    ('_semantic_index_scan_all_limit', lambda *args: 100), ('_semantic_index_exact_scan_max_items', lambda *args: 0),
                ]:
                    stack.enter_context(patch.object(cls, name, side_effect=value))
                embed = stack.enter_context(patch.object(cls, '_semantic_embed', return_value=[1.0]))
                first = cls._semantic_find_ids('idx', 'query', 'cfg', page_limit=1000)
                self.assertEqual(first, cls._semantic_find_ids('idx', 'query', 'cfg', page_limit=1000))
                self.assertEqual(embed.call_count, 1)
                with closing(sqlite3.connect(path)) as conn:
                    conn.execute('INSERT INTO items VALUES (?,?,?,?)', ('new','model',b'0.9','node'))
                    conn.commit()
                stat = os.stat(path)
                os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 2_000_000_000))
                refreshed = cls._semantic_find_ids('idx', 'query', 'cfg', page_limit=1000)
                self.assertEqual(refreshed[0], 'new')
                self.assertEqual(embed.call_count, 2)
            nodes.Node._semantic_result_cache.clear()

    def test_exact_and_lsh_ranking_and_configured_limit(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'semantic.sqlite')
            with closing(sqlite3.connect(path)) as conn:
                conn.execute('CREATE TABLE items(node_id TEXT PRIMARY KEY, model TEXT, embedding BLOB, text_value TEXT)')
                conn.execute('CREATE TABLE bands(node_id TEXT, band INTEGER, bucket TEXT)')
                conn.executemany('INSERT INTO items VALUES (?,?,?,?)', [
                    (f'{i:03d}', 'model', str(i / 200).encode(), 'node') for i in range(120)])
                conn.executemany('INSERT INTO bands VALUES (?,?,?)', [
                    (f'{i:03d}', band, 'bucket') for i in range(120) for band in (0,1)])
                conn.commit()
            settings = {}
            cls = SemanticTestNode
            with ExitStack() as stack:
                for name, value in [
                    ('_defined_index_def', lambda *args: settings),
                    ('_semantic_index_model', lambda *args: 'model'),
                    ('_semantic_index_threshold', lambda *args: 0.0),
                    ('_semantic_index_limit', lambda *args: 5 if settings.get('limit') == 5 else 10),
                    ('_semantic_index_embedding_weight', lambda *args: 1.0),
                    ('_semantic_index_token_weight', lambda *args: 0.0),
                    ('_semantic_embed', lambda *args, **kwargs: [1.0]),
                    ('_semantic_index_conn', lambda *args: sqlite3.connect(path)),
                    ('_semantic_blob_to_vec', lambda blob: float(blob)),
                    ('_semantic_dot', lambda query, stored: stored),
                    ('_semantic_mix_score', lambda score, tokens, idx: score),
                    ('_semantic_lsh_buckets', lambda *args: [(0,'bucket'), (1,'bucket')]),
                ]:
                    stack.enter_context(patch.object(cls, name, side_effect=value))
                for scan in (120, 0):
                    with patch.object(cls, '_semantic_index_scan_all_limit', return_value=scan), \
                         patch.object(cls, '_semantic_index_exact_scan_max_items', return_value=0):
                        self.assertEqual(cls._semantic_find_ids('idx','query','cfg'), [f'{i:03d}' for i in range(119,109,-1)])
                        self.assertEqual(cls._semantic_find_ids('idx','query','cfg', page_limit=75), [f'{i:03d}' for i in range(119,44,-1)])
                        settings['limit'] = 5
                        self.assertEqual(cls._semantic_find_ids('idx','query','cfg', page_limit=75), [f'{i:03d}' for i in range(119,114,-1)])
                        settings.clear()
