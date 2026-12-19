import hmac
import os
import secrets
from flask import Blueprint, abort, jsonify, render_template, request, send_file, session, redirect, url_for, flash
from flask_login import login_required, current_user
from flask_babel import _
from .repository import ModelRepository
from server_settings import number_setting
from .model_metadata import suggest_metadata
from .settings import load_settings, resolve_choice
from llm_credentials import load_credentials, DEFAULT_MODEL
from hashlib import sha256


def mobile_skill_bundle():
    """The public distribution does not bundle proprietary assistant skills."""
    return dict(schema_version=1, revision=sha256(b"[]").hexdigest(), skills=[])


def register(app, admin_email):
    bp = Blueprint('ai_engine', __name__)
    def require_admin():
        if not admin_email or getattr(current_user, 'email', '') != admin_email:
            abort(403)
    def check_csrf():
        token = session.get('ai_repository_csrf', '')
        if not token or not hmac.compare_digest(token.encode(), request.form.get('csrf', '').encode()):
            abort(403)

    @bp.get('/api/ai/models')
    def models():
        return jsonify(schema_version=1, models=[dict(m, download_path=url_for('ai_engine.download', model_id=m['id'], version=m['version'])) for m in ModelRepository().list() if m.get('published')])

    @bp.get('/api/ai/models/<model_id>/<version>/download')
    def download(model_id, version):
        repo = ModelRepository()
        try:
            model = repo.get(model_id, version)
            if not model.get('published'): abort(404)
            return send_file(repo.directory(model_id, version) / 'model.litertlm', mimetype='application/octet-stream', conditional=True, etag=model['sha256'], as_attachment=True, download_name=f'{model_id}-{version}.litertlm')
        except (ValueError, FileNotFoundError): abort(404)

    @bp.get('/api/ai/skills')
    def skills():
        return jsonify(mobile_skill_bundle())

    @bp.get('/ai-repository/suggest')
    @login_required
    def suggest():
        require_admin()
        try:
            return jsonify(suggest_metadata(request.args.get('filename', ''), ModelRepository(), request.args.get('id') or None))
        except ValueError as exc:
            return jsonify(error=str(exc)), 400

    @bp.post('/ai-repository/test')
    @login_required
    def test_model():
        require_admin()
        check_csrf()
        import time
        from .inference import chat_completion
        start = time.monotonic()
        try:
            repo = ModelRepository()
            ref = request.form.get('local_ref', '')
            mid, sep, ver = ref.partition('/')
            if not sep or not mid or not ver or '/' in ver:
                raise ValueError(_('Select a local model'))
            prompt = request.form.get('prompt', '').strip()
            if not prompt or len(prompt) > 16000:
                raise ValueError(_('Enter a test prompt (up to 16000 characters)'))
            answer = chat_completion([{'role': 'user', 'content': prompt}],
                                     max_tokens=256, require_json=request.form.get('json_mode') == '1',
                                     selection=dict(provider='litertlm', local_id=mid, local_version=ver),
                                     allow_unpublished=True)
            return jsonify(ok=True, answer=answer['choices'][0]['message']['content'],
                           elapsed=round(time.monotonic()-start, 3), **answer['diagnostics'])
        except Exception as exc:
            app.logger.exception('AI repository test failed')
            return jsonify(ok=False, error=f'{type(exc).__name__}: {exc}', elapsed=round(time.monotonic()-start, 3)), 400

    @bp.route('/ai-repository', methods=['GET', 'POST'])
    @login_required
    def admin():
        require_admin()
        repo = ModelRepository()
        if request.method == 'POST':
            # Flask 3.1 supports a route-local override; keep the 2 MiB limit elsewhere.
            request.max_content_length = number_setting("NODA_AI_UPLOAD_MAX_BYTES")
            check_csrf()
            wants_json = request.headers.get('X-Requested-With') == 'XMLHttpRequest'
            try:
                mid, ver = request.form.get('id', '').strip(), request.form.get('version', '').strip()
                action = request.form.get('action')
                message = _('AI repository updated')
                category = 'success'
                if action == 'upload':
                    upload = request.files.get('model')
                    if not upload or not upload.filename.lower().endswith('.litertlm'):
                        raise ValueError(_('Choose a .litertlm file'))
                    defaults = suggest_metadata(upload.filename, repo, mid or None)
                    mid, ver = mid or defaults['id'], ver or defaults['version']
                    name = request.form.get('name', '').strip() or defaults['name']
                    # A submitted empty license is intentional; never silently grant publishing rights.
                    license_name = request.form.get('license', '').strip()
                    source = request.form.get('source', '').strip()
                    published = request.form.get('visibility') != 'draft' and bool(license_name)
                    repo.publish(mid, ver, name, upload.stream, license_name, source,
                                 int(request.form.get('min_ram_mb') or 0), published=published, context_tokens=request.form.get("context_tokens", 0))
                    message = _('Model uploaded and published') if published else (_('Model uploaded as a draft, as requested.') if request.form.get('visibility') == 'draft' else _('Model uploaded but NOT published: add a license in the details and click Publish.'))
                    category = 'success' if published else 'warning'
                elif action == 'save_ngenie':
                    from .inference import save_settings_from_request
                    save_settings_from_request(request.form.get('default_provider'), request.form.get('local_ref', ''), request.form.get('remote_model', ''), repo)
                    message = _('Server nGenie settings saved')
                elif action == 'test_ngenie_local':
                    import time
                    from .inference import chat_completion
                    start = time.monotonic()
                    answer = chat_completion([{'role': 'user', 'content': 'What is 125 + 37? Answer briefly.'}], max_tokens=64, selection=resolve_choice('litertlm', repo))
                    message = _('Model test (%(seconds).1f s): ', seconds=time.monotonic()-start) + answer['choices'][0]['message']['content'][:500]
                elif action == 'unload_ngenie_local':
                    from .inference import unload_from_request
                    unload_from_request()
                    message = _('Model unloaded from the current server process memory')
                elif action in ('publish', 'unpublish'):
                    settings = load_settings(repo)
                    if action == 'unpublish' and (mid, ver) == (settings['local_id'], settings['local_version']):
                        raise ValueError(_('Select another local model in the nGenie settings first'))
                    repo.set_published(mid, ver, action == 'publish')
                elif action == 'delete':
                    from .inference import delete_from_request
                    deleted = delete_from_request(repo, mid, ver)
                    message = _('Model %(name)s (%(version)s) deleted from disk: %(size).1f MB', name=deleted['name'], version=ver, size=deleted['size'] / 1048576)
                elif action == 'edit':
                    repo.update_metadata(mid, ver, request.form.get('name', ''), request.form.get('license', ''),
                                         request.form.get('source', ''), int(request.form.get('min_ram_mb') or 0), request.form.get("context_tokens"))
                else:
                    abort(400)
                flash(message, category)
                if wants_json:
                    return jsonify(ok=True)
            except (ValueError, OSError, RuntimeError) as exc:
                message = _('This version already exists. Choose another version or clear the version field.') if isinstance(exc, FileExistsError) else str(exc)
                if wants_json:
                    return jsonify(error=message), 400
                flash(message, 'danger')
            return redirect(url_for('ai_engine.admin'))
        token = session.setdefault('ai_repository_csrf', secrets.token_urlsafe(32))
        return render_template('ai_repository.html', models=repo.list(), skills=mobile_skill_bundle()['skills'], csrf=token, ai_settings=load_settings(repo), external_default=load_credentials().get('model') or DEFAULT_MODEL)
    app.register_blueprint(bp)
