"""Server-to-server contract pull using the same paged ACK protocol as Android."""
import os
import threading
import time
from datetime import datetime
from types import SimpleNamespace
from urllib.parse import urlsplit

import requests
from flask import abort, current_app, flash, redirect, request, url_for
from flask_login import current_user
from sqlalchemy import select

from extensions import db
from models import ContractSubscription, User
import contracts
import nodes

_LOCK = threading.Lock()


def _url(value):
    value = str(value or '').strip()
    parsed = urlsplit(value)
    if parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError('Enter an HTTP(S) contract download URL without credentials or query parameters')
    return value.rstrip('/')


def _owned(uid):
    item = db.session.execute(select(ContractSubscription).where(
        ContractSubscription.uid == uid, ContractSubscription.user_id == current_user.id)).scalar_one_or_none()
    if item is None:
        abort(404)
    return item


def _token_from_form(url, form):
    token = (form.get('api_token') or '').strip()
    email = (form.get('source_email') or '').strip()
    password = form.get('source_password') or ''
    if email or password:
        if not email or not password or '/api/contracts/' not in url:
            raise ValueError('Enter source email and password and the contract download URL')
        auth_url = url.split('/api/contracts/', 1)[0] + '/api/auth/login'
        response = requests.post(auth_url, json={'email': email, 'password': password}, timeout=(10, 30), allow_redirects=False)
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError('Source login failed')
        token = str(response.json().get('access_token') or '').strip()
        if not token:
            raise ValueError('Source did not return an API token')
    return token


def _sync(item, app):
    """ACK a page only after every object was written; save cursor only after ACK."""
    actor = db.session.get(User, item.user_id)
    if actor is None:
        raise ValueError('Subscription owner no longer exists')
    headers = {'Authorization': 'Bearer ' + item.api_token} if item.api_token else {}
    cursor = item.resume_cursor or ''
    total = 0
    seen = set()
    seen_v1 = set()
    while True:
        params = {'device_id': item.device_id, 'limit': 500}
        if cursor:
            params['cursor'] = cursor
        response = requests.get(item.download_url, params=params, headers=headers, timeout=(10, 120), allow_redirects=False)
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError('Unexpected HTTP status %s' % response.status_code)
        page = response.json()
        if not isinstance(page, dict) or not isinstance(page.get('_data_objects'), list):
            raise ValueError('Invalid contract response')
        objects = page['_data_objects']
        refs = []
        for obj in objects:
            if not isinstance(obj, dict):
                raise ValueError('Invalid contract object')
            ref = contracts._contract_payload_target_ref(obj)
            if not ref or not contracts._object_id_from_payload(obj):
                raise ValueError('Only objects with an explicit configuration, class and ID can be imported')
            if not contracts.user_can_access_config(actor, ref['config_uid']):
                raise PermissionError('No access to configuration ' + ref['config_uid'])
            if ref not in refs:
                refs.append(ref)
        if objects:
            target = SimpleNamespace(source_type='class', source_classes_json=refs,
                                     source_config_uid='', class_name='')
            accept_token = nodes.ACCEPT_GUARD.set(None)
            after_token = nodes.AFTER_ACCEPT_GUARD.set(None)
            try:
                stats = contracts._contract_materialize_class_payloads(target, objects, exchange=True)
            finally:
                nodes.ACCEPT_GUARD.reset(accept_token)
                nodes.AFTER_ACCEPT_GUARD.reset(after_token)
            if stats['errors'] or stats['skipped'] or stats['created'] + stats['updated'] != len(objects):
                raise ValueError('Could not save contract objects: ' + str(stats))
            ids = [contracts._object_id_from_payload(x) for x in objects]
            ack = {'device_id': item.device_id, '_ids': ids, '_acks': page.get('_acks') or []}
            response = requests.post(item.download_url + '/ack', json=ack, headers=headers, timeout=(10, 120), allow_redirects=False)
            response.raise_for_status()
            if response.status_code != 200 or not response.json().get('ok'):
                raise ValueError('Contract acknowledgement failed')
            total += len(objects)
        more = bool(page.get('has_more'))
        next_cursor = str(page.get('next_cursor') or '')
        if more:
            if page.get('protocol') == 'paged_ack_v1':
                # The v1 offset is calculated before ACK removes delivered rows.
                # Restart at zero to avoid skipping the next slice after ACK.
                if not objects:
                    raise ValueError('Empty v1 page cannot make progress')
                signature = tuple((x.get('_id'), str(x.get('version') or '')) for x in page.get('_acks', []) if isinstance(x, dict)) or tuple(ids)
                if signature in seen_v1:
                    raise ValueError('Source repeated an acknowledged v1 page')
                seen_v1.add(signature)
                cursor = ''
                continue
            if not next_cursor or next_cursor in seen:
                raise ValueError('Invalid or repeated page cursor')
            seen.add(next_cursor)
            cursor = next_cursor
        else:
            item.resume_cursor = str(page.get('resume_cursor') or '')
            db.session.commit()
            return total


def _run(item, app):
    # The file lock covers simultaneous web workers and the scheduler, not just threads.
    if not _LOCK.acquire(blocking=False):
        raise RuntimeError('A contract download is already running')
    lock_file = None
    try:
        try:
            import fcntl
            lock_file = open(os.path.join(app.instance_path, 'contract-subscriptions.lock'), 'a+')
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError('A contract download is already running')
        item.last_attempt = datetime.utcnow()
        item.last_error = ''
        db.session.commit()
        count = _sync(item, app)
        item.last_success = datetime.utcnow()
        item.last_error = ''
        db.session.commit()
        return count
    except Exception as exc:
        db.session.rollback()
        item.last_error = str(exc)[:2000]
        db.session.commit()
        raise
    finally:
        if lock_file:
            lock_file.close()
        _LOCK.release()


def _loop(app):
    while True:
        time.sleep(20)
        try:
            with app.app_context():
                now = datetime.utcnow()
                items = db.session.execute(select(ContractSubscription).where(ContractSubscription.enabled == True)).scalars().all()
                for item in items:
                    if item.last_attempt and (now - item.last_attempt).total_seconds() < max(60, item.interval_seconds):
                        continue
                    try:
                        _run(item, app)
                    except Exception:
                        app.logger.exception('Contract subscription sync failed: %s', item.uid)
                db.session.remove()
        except Exception:
            app.logger.exception('Contract subscription scheduler failed')


def register(app, login_required):
    os.makedirs(app.instance_path, exist_ok=True)
    with app.app_context():
        ContractSubscription.__table__.create(bind=db.engine, checkfirst=True)

    @app.route('/contracts/subscriptions/create', methods=['POST'])
    @login_required
    def contract_subscription_create():
        try:
            name = (request.form.get('name') or '').strip()
            if not name:
                raise ValueError('Name is required')
            download_url = _url(request.form.get('download_url'))
            token = _token_from_form(download_url, request.form)
            if not token:
                raise ValueError('Enter source account credentials or an API token')
            item = ContractSubscription(user_id=current_user.id, name=name[:100],
                download_url=download_url,
                api_token=token,
                interval_seconds=max(60, int(request.form.get('interval_minutes') or 10) * 60),
                enabled=bool(request.form.get('enabled')))
            db.session.add(item)
            db.session.commit()
            flash('Contract subscription created', 'success')
        except (ValueError, TypeError, requests.RequestException) as exc:
            db.session.rollback()
            flash(str(exc), 'error')
        return redirect(url_for('contracts_page'))

    @app.route('/contracts/subscriptions/<uid>/update', methods=['POST'])
    @login_required
    def contract_subscription_update(uid):
        item = _owned(uid)
        try:
            new_url = _url(request.form.get('download_url'))
            token = _token_from_form(new_url, request.form)
            old_origin = urlsplit(item.download_url)
            new_origin = urlsplit(new_url)
            if (new_origin.scheme, new_origin.netloc) != (old_origin.scheme, old_origin.netloc) and not token:
                raise ValueError('Provide credentials for the new source server')
            if new_url != item.download_url:
                item.resume_cursor = ''
                import uuid
                item.device_id = 'server-' + str(uuid.uuid4())
            item.download_url = new_url
            item.name = (request.form.get('name') or '').strip()[:100]
            if not item.name:
                raise ValueError('Name is required')
            if token:
                item.api_token = token
            item.interval_seconds = max(60, int(request.form.get('interval_minutes') or 10) * 60)
            item.enabled = bool(request.form.get('enabled'))
            db.session.commit()
            flash('Contract subscription updated', 'success')
        except (ValueError, TypeError, requests.RequestException) as exc:
            db.session.rollback()
            flash(str(exc), 'error')
        return redirect(url_for('contracts_page'))

    @app.route('/contracts/subscriptions/<uid>/run', methods=['POST'])
    @login_required
    def contract_subscription_run(uid):
        item = _owned(uid)
        try:
            count = _run(item, app)
            flash('Contract downloaded: %s objects' % count, 'success')
        except Exception as exc:
            app.logger.exception('Manual contract download failed')
            flash('Contract download failed: ' + str(exc), 'error')
        return redirect(url_for('contracts_page'))

    @app.route('/contracts/subscriptions/<uid>/delete', methods=['POST'])
    @login_required
    def contract_subscription_delete(uid):
        db.session.delete(_owned(uid))
        db.session.commit()
        flash('Contract subscription deleted', 'success')
        return redirect(url_for('contracts_page'))

    # Gevent deployments and multiple workers are coordinated by the file lock.
    threading.Thread(target=_loop, args=(app,), name='contract-subscriptions', daemon=True).start()
