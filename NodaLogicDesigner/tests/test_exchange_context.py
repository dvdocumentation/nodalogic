import tempfile
import unittest
from unittest.mock import patch

import nodes


class ExchangeContextNode(nodes.Node):
    pass


class ExchangeContextTests(unittest.TestCase):
    def test_context_is_visible_only_to_exchange_hooks(self):
        calls = []

        def dispatch(node, event, data):
            calls.append((event, dict(data)))
            return True, {}

        with tempfile.TemporaryDirectory() as folder, \
             patch.object(nodes, 'STORAGE_BASE_PATH', folder), \
             patch.object(nodes, 'dispatch_node_class_event', side_effect=dispatch), \
             patch.object(nodes, '_reactive_module', return_value=None):
            node = ExchangeContextNode('one', 'exchange-test')
            for context in ({'_exchange': True}, None):
                a = nodes.ACCEPT_GUARD.set(None)
                b = nodes.AFTER_ACCEPT_GUARD.set(None)
                try:
                    node.update_data({'value': 1}, event_context=context)
                finally:
                    nodes.ACCEPT_GUARD.reset(a)
                    nodes.AFTER_ACCEPT_GUARD.reset(b)
            self.assertEqual([x[1].get('_exchange') for x in calls], [True, True, None, None])
            self.assertNotIn('_exchange', node._storage['one']['_data'])
            for attr in ('_class_storages', '_defined_index_storages', '_date_index_storages'):
                mapping = getattr(nodes.Node, attr)
                for key in list(mapping):
                    if str(key).startswith('ExchangeContextNode_'):
                        mapping.pop(key).close()


if __name__ == '__main__':
    unittest.main()
