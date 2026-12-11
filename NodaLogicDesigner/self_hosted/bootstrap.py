"""Create the initial administrator without opening public registration."""
import hashlib
import os

import click
from werkzeug.security import generate_password_hash


def register_bootstrap_command(app, admin_email):
    @app.cli.command("create-admin")
    def create_admin():
        """Create NODA_ADMIN_EMAIL; leave an existing account unchanged."""
        from extensions import db
        from models import User

        if os.environ.get("NODA_SELF_HOSTED") != "1":
            raise click.ClickException("Set NODA_SELF_HOSTED=1 before creating the administrator.")
        if not admin_email or "@" not in admin_email or len(admin_email) > 100:
            raise click.ClickException("Set NODA_ADMIN_EMAIL to a valid administrator email.")
        if db.session.execute(db.select(User).where(User.email == admin_email)).scalar_one_or_none():
            click.echo("Administrator account already exists; password and permissions unchanged.")
            return
        password = click.prompt("Administrator password", hide_input=True, confirmation_prompt=True)
        if len(password) < 12:
            raise click.ClickException("Use a password of at least 12 characters.")
        owner = User(
            email=admin_email,
            password=generate_password_hash(password),
            android_password_sha256=hashlib.sha256(password.encode("utf-8")).hexdigest(),
            can_designer=True, can_client=True, can_api=True,
        )
        db.session.add(owner)
        db.session.commit()
        click.echo("Administrator created. Sign in with NODA_ADMIN_EMAIL and the password you entered.")
