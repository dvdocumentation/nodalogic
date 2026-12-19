import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from flask import Flask
from extensions import db
from models import ServerSetting
import server_settings as settings


class ServerSettingsTests(unittest.TestCase):
    def test_paired_limits_defaults_override_and_reset(self):
        app = Flask(__name__)
        app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite://'
        db.init_app(app)
        with patch.dict(os.environ, {}, clear=True), app.app_context():
            ServerSetting.__table__.create(db.engine)
            self.assertEqual(settings.number_setting('NODA_API_PAGE_MAX'), 2000)
            self.assertEqual(settings.number_setting('NODA_LEGACY_GET_ALL_MAX_ROWS'), 2000)
            self.assertEqual(settings.number_setting('NODA_API_CONDITION_SCAN_MAX_ROWS'), 10000)
            settings.save_settings({'NODA_API_PAGE_MAX': 120, 'NODA_API_SEARCH_SCAN_MAX': 900})
            self.assertEqual(settings.number_setting('NODA_LEGACY_GET_ALL_MAX_ROWS'), 120)
            self.assertEqual(settings.number_setting('NODA_API_CONDITION_SCAN_MAX_ROWS'), 900)
            with patch.dict(os.environ, {'NODA_LEGACY_GET_ALL_MAX_ROWS': '390'}):
                settings.save_settings({'NODA_API_PAGE_MAX': None})
                self.assertEqual(settings.number_setting('NODA_API_PAGE_MAX'), 390)
                self.assertEqual(settings.number_setting('NODA_LEGACY_GET_ALL_MAX_ROWS'), 390)

    def test_s3_preserves_credentials_and_startup_preferences(self):
        with tempfile.TemporaryDirectory() as folder:
            instance = Path(folder) / 'instance'
            instance.mkdir()
            app = Flask(__name__, instance_path=str(instance))
            app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite:///db.sqlite'
            db.init_app(app)
            values = dict(NODA_S3_ENDPOINT='https://s3.example.test', NODA_S3_BUCKET='sample', AWS_REGION='ru1', NODA_S3_ADDRESSING_STYLE='virtual')
            with app.app_context():
                ServerSetting.__table__.create(db.engine)
                settings.save_settings({'NODA_BACKGROUND_WORKERS': 3, 'NODE_SEMANTIC_MODEL_PRELOAD': '1'})
                settings.save_s3_profile(values, 'test-access', 'test-secret', '')
                values['NODA_S3_BUCKET'] = 'other'
                settings.save_s3_profile(values, '', '', '')
                self.assertEqual(settings.s3_credentials()['aws_secret_access_key'], 'test-secret')
                db.session.remove()
                db.engine.dispose()
            with patch.object(settings, '__file__', str(Path(folder) / 'server_settings.py')), \
                    patch.object(settings, '_STARTUP_VALUES', {}), \
                    patch.object(settings, '_ORIGINAL_STARTUP_ENV', {}), \
                    patch.object(settings, '_RUNTIME_DB_PATH', None), \
                    patch.dict(os.environ, {}, clear=True):
                settings.startup_settings()
                self.assertEqual(os.environ['NODA_BACKGROUND_WORKERS'], '3')
                self.assertEqual(os.environ['NODE_SEMANTIC_MODEL_PRELOAD'], '1')
                self.assertEqual(os.environ['NODA_S3_BUCKET'], 'other')
                self.assertEqual(settings.s3_public_url(values['NODA_S3_ENDPOINT'], 'other', 'file'), 'https://other.s3.example.test/file')
                self.assertEqual(settings.s3_credentials()['aws_secret_access_key'], 'test-secret')


if __name__ == '__main__':
    unittest.main()
