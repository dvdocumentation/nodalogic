import tempfile
import unittest
from unittest.mock import patch

from flask import Flask
import trackers


class TrackerDeleteTests(unittest.TestCase):
    def test_delete_is_tenant_scoped_and_removes_registration_and_receipts(self):
        with tempfile.TemporaryDirectory() as folder:
            app = Flask(__name__, instance_path=folder)
            app.config.update(SECRET_KEY='test-tracker-delete', LOGIN_DISABLED=True)
            app.register_blueprint(trackers.bp)
            with app.app_context(), trackers.store(True) as conn:
                for device, owner, config_uid in [('mine', 10, 'cfg'), ('foreign', 20, 'cfg'), ('denied', 10, 'other')]:
                    conn.execute(
                        """INSERT INTO devices(id,owner,name,config_uid,class_name,engineer,
                           start,end,zone,days,interval_s,timeout_s,accuracy)
                           VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (device, owner, device, config_uid, 'Event', owner, '08:00', '18:00',
                         'UTC', '1', 900, 120, 20))
                    conn.execute('INSERT INTO receipts VALUES(?,?,?,?)', (device, 'event', 'digest', 'node'))
            client = app.test_client()
            with client.session_transaction() as state:
                state['tracker_csrf'] = 'valid'
            with patch.object(trackers, '_owner', return_value=10), patch.object(trackers, '_host', return_value={'user_can_access_config': lambda user, uid: uid == 'cfg'}):
                self.assertEqual(client.post('/client/trackers', data={
                    'action':'delete', 'id':'mine', 'csrf':'wrong'}).status_code, 403)
                self.assertEqual(client.post('/client/trackers', data={
                    'action':'delete', 'id':'foreign', 'csrf':'valid'}).status_code, 404)
                self.assertEqual(client.post('/client/trackers', data={
                    'action':'delete', 'id':'denied', 'csrf':'valid'}).status_code, 404)
                self.assertEqual(client.post('/client/trackers', data={
                    'action':'create', 'target':'other|Event', 'engineer':'10', 'csrf':'valid'}).status_code, 403)
                self.assertEqual(client.post('/client/trackers', data={
                    'action':'delete', 'id':'mine', 'csrf':'valid'}).status_code, 302)
            with app.app_context(), trackers.store() as conn:
                self.assertEqual({r['id'] for r in conn.execute('SELECT id FROM devices')}, {'foreign', 'denied'})
                self.assertEqual({r['device_id'] for r in conn.execute('SELECT device_id FROM receipts')}, {'foreign', 'denied'})


if __name__ == '__main__':
    unittest.main()
