"""Exercise the published source in an isolated copy with an empty database."""
import ast
import hashlib
import importlib
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

from jinja2 import meta
from werkzeug.security import check_password_hash

SOURCE = Path(__file__).resolve().parents[1]


class PublicDistributionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory(prefix="noda-public-smoke-")
        cls.addClassCleanup(cls.temporary.cleanup)
        cls.runtime = Path(cls.temporary.name) / "app"
        shutil.copytree(SOURCE, cls.runtime, ignore=shutil.ignore_patterns(
            "__pycache__", ".venv", "instance", "node_storage", "Handlers", "UserFiles", "tasks.db*"))
        previous_cwd = Path.cwd()
        os.chdir(cls.runtime)
        cls.addClassCleanup(os.chdir, previous_cwd)
        sys.path.insert(0, str(cls.runtime))
        cls.addClassCleanup(sys.path.remove, str(cls.runtime))
        cls.previous_env = {key: os.environ.get(key) for key in (
            "NODA_SELF_HOSTED", "NODA_ADMIN_EMAIL", "NODA_FLASK_SECRET", "NODA_PUBLIC_SITE_V2")}
        cls.addClassCleanup(cls.restore_environment)
        os.environ.update(NODA_SELF_HOSTED="1", NODA_ADMIN_EMAIL="admin@example.test",
                          NODA_FLASK_SECRET="isolated-test-session-key", NODA_PUBLIC_SITE_V2="0")
        cls.module = importlib.import_module("app")
        cls.app = cls.module.app
        cls.app.config.update(TESTING=True)
        from extensions import db
        from models import User
        cls.db, cls.User = db, User
        cls.password = "fresh-install-test-password"
        result = cls.app.test_cli_runner().invoke(args=["create-admin"], input=cls.password + "\n" + cls.password + "\n")
        if result.exit_code:
            raise AssertionError(result.output) from result.exception
        assert cls.password not in result.output
        with cls.app.app_context():
            cls.owner_id = User.query.filter_by(email="admin@example.test").one().id
        cls.addClassCleanup(cls.close_database)

    @classmethod
    def close_database(cls):
        import nodes
        nodes._SCHEMES_STORAGE.close()
        for attribute in ("_class_storages", "_date_index_storages", "_defined_index_storages", "_global_index_storages"):
            for storage in getattr(nodes.Node, attribute).values():
                storage.close()
        with cls.app.app_context():
            cls.db.session.remove()
            for engine in cls.db.engines.values():
                engine.dispose()

    @classmethod
    def restore_environment(cls):
        for key, value in cls.previous_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value

    def login(self):
        client = self.app.test_client()
        response = client.post("/", data={"form_type": "login", "email": "admin@example.test", "password": self.password})
        self.assertEqual(response.status_code, 302)
        return client

    def test_fresh_administrator_can_log_in(self):
        client = self.login()
        self.assertEqual(client.get("/choose-mode").status_code, 200)
        with self.app.app_context():
            owner = self.db.session.get(self.User, self.owner_id)
            self.assertTrue(check_password_hash(owner.password, self.password))
            self.assertEqual(owner.android_password_sha256, hashlib.sha256(self.password.encode()).hexdigest())
            self.assertTrue(owner.can_designer and owner.can_client and owner.can_api)

    def test_repeated_bootstrap_preserves_existing_account(self):
        with self.app.app_context():
            original = self.db.session.get(self.User, self.owner_id).password
        result = self.app.test_cli_runner().invoke(args=["create-admin"])
        self.assertEqual(result.exit_code, 0, result.output)
        with self.app.app_context():
            self.assertEqual(self.db.session.get(self.User, self.owner_id).password, original)

    def test_bootstrap_requires_self_hosted_mode(self):
        os.environ["NODA_SELF_HOSTED"] = "0"
        try:
            result = self.app.test_cli_runner().invoke(args=["create-admin"])
            self.assertNotEqual(result.exit_code, 0)
        finally:
            os.environ["NODA_SELF_HOSTED"] = "1"

    def test_public_registration_remains_closed(self):
        client = self.app.test_client()
        self.assertEqual(client.post("/", data={"form_type": "register", "email": "stranger@example.test", "password": self.password}).status_code, 403)
        self.assertEqual(client.post("/api/auth/register", json={"email": "stranger@example.test", "password": self.password}).status_code, 403)

    def test_bad_password_does_not_log_in(self):
        client = self.app.test_client()
        client.post("/", data={"form_type": "login", "email": "admin@example.test", "password": "wrong"})
        with client.session_transaction() as session:
            self.assertNotIn("_user_id", session)

    def test_public_pages_and_model_repository_render(self):
        client = self.login()
        for path in ["/", "/public-offer", "/forgot-password", "/ai-repository", "/client/"]:
            with self.subTest(path=path):
                response = client.get(path, follow_redirects=True)
                self.assertEqual(response.status_code, 200)

    def test_skill_catalog_has_no_proprietary_dependency(self):
        result = self.app.test_client().get("/api/ai/skills")
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.json["schema_version"], 1)
        self.assertEqual(result.json["skills"], [])
        self.assertEqual(result.json["revision"], hashlib.sha256(b"[]").hexdigest())

    def test_browser_assets_are_available_after_setup(self):
        client = self.app.test_client()
        for path in ["favicon.ico", "favicon-32x32.png", "landing.css", "landing-footer.css", "landing.js",
                     "landing_media/logo-half.png",
                     "vendor/cdn.jsdelivr.net/npm/bootstrap@5.3.0/dist/css/bootstrap.min.css",
                     "vendor/cdn.jsdelivr.net/npm/bootstrap-icons@1.11.0/font/bootstrap-icons.css",
                     "vendor/cdn.jsdelivr.net/npm/bootstrap-icons@1.11.0/font/fonts/bootstrap-icons.woff2"]:
            with self.subTest(asset=path):
                response = client.get("/static/" + path)
                self.assertEqual(response.status_code, 200)
                response.close()

    def test_dataset_and_method_edit_pages(self):
        from models import Configuration, ConfigClass, ClassMethod, Dataset
        with self.app.app_context():
            config = Configuration(name="Smoke", user_id=self.owner_id)
            self.db.session.add(config)
            self.db.session.flush()
            klass = ConfigClass(name="Product", config_id=config.id)
            dataset = Dataset(name="Products", config_id=config.id)
            self.db.session.add_all([klass, dataset])
            self.db.session.flush()
            method = ClassMethod(name="Run", code="run", engine="server_python", class_id=klass.id)
            self.db.session.add(method)
            self.db.session.commit()
            dataset_id, method_id = dataset.id, method.id
        client = self.login()
        for path in [f"/edit-dataset/{dataset_id}", f"/edit-method/{method_id}"]:
            self.assertEqual(client.get(path).status_code, 200)
        self.assertEqual(client.post(f"/edit-dataset/{dataset_id}", data={"name": "Renamed", "hash_indexes": "sku", "autoload": "on"}).status_code, 302)
        self.assertEqual(client.post(f"/edit-method/{method_id}", data={"name": "Renamed", "code": "run", "engine": "server_python", "source": "internal"}).status_code, 302)
        with self.app.app_context():
            self.assertEqual(self.db.session.get(Dataset, dataset_id).hash_indexes, "sku")
            self.assertEqual(self.db.session.get(ClassMethod, method_id).name, "Renamed")

    def test_all_literal_template_dependencies_are_shipped(self):
        environment = self.app.jinja_env
        for name in environment.list_templates():
            if not name.endswith(".html"):
                continue
            source, _, _ = environment.loader.get_source(environment, name)
            for dependency in meta.find_referenced_templates(environment.parse(source)):
                if dependency is not None:
                    with self.subTest(template=name, dependency=dependency):
                        environment.get_template(dependency)
        for path in self.runtime.rglob("*.py"):
            if "tests" in path.parts:
                continue
            tree = ast.parse(path.read_text(encoding="utf-8-sig"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "render_template" and node.args:
                    argument = node.args[0]
                    if isinstance(argument, ast.Constant) and isinstance(argument.value, str):
                        with self.subTest(file=path.name, template=argument.value):
                            environment.get_template(argument.value)


if __name__ == "__main__":
    unittest.main()
