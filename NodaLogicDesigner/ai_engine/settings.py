"""Instance-wide nGenie preferences. No credentials in this file or client API."""
import json
import os
import tempfile
from .repository import ModelRepository


def load_settings(repo=None):
    repo = repo or ModelRepository()
    path = repo.root / 'ngenie_settings.json'
    if path.exists():
        data = json.loads(path.read_text(encoding='utf-8'))
    else:
        data = dict(default=os.getenv('NODA_NGENIE_BACKEND', 'remote'),
                    local_id=os.getenv('NODA_AI_MODEL_ID', ''),
                    local_version=os.getenv('NODA_AI_MODEL_VERSION', ''), remote_model='')
    if data.get('default') not in ('remote', 'litertlm'):
        raise ValueError('Некорректный провайдер nGenie')
    return dict(default=data['default'], local_id=data.get('local_id', ''),
                local_version=data.get('local_version', ''), remote_model=data.get('remote_model', ''))


def local_model(settings, repo=None):
    repo = repo or ModelRepository()
    if not settings['local_id'] or not settings['local_version']:
        raise ValueError('Локальная модель nGenie не выбрана в админке')
    model = repo.get(settings['local_id'], settings['local_version'])
    if not model.get('published'):
        raise ValueError('Локальная модель nGenie не опубликована')
    return model


def save_settings(default, local_ref, remote_model, repo=None):
    repo = repo or ModelRepository()
    if default not in ('remote', 'litertlm'):
        raise ValueError('Выберите провайдер по умолчанию')
    mid, ver = '', ''
    if local_ref:
        mid, sep, ver = local_ref.partition('/')
        if not sep or '/' in ver: raise ValueError('Некорректная модель')
    remote_model = remote_model.strip()
    if len(remote_model) > 200: raise ValueError('Слишком длинное название внешней модели')
    data = dict(default=default, local_id=mid, local_version=ver, remote_model=remote_model)
    if local_ref or default == 'litertlm': local_model(data, repo)
    repo.root.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=repo.root, prefix='.ngenie-settings-')
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False); f.flush(); os.fsync(f.fileno())
        os.replace(tmp, repo.root / 'ngenie_settings.json')
    finally:
        if os.path.exists(tmp): os.unlink(tmp)
    return data


def resolve_choice(choice=None, repo=None):
    repo = repo or ModelRepository()
    data = load_settings(repo)
    if choice is None or choice == 'default' or choice == '': choice = data['default']
    if choice not in ('remote', 'litertlm'): raise ValueError('Неизвестный провайдер nGenie')
    if choice == 'litertlm': local_model(data, repo)
    return dict(data, provider=choice)


def provider_options(repo=None):
    from llm_credentials import load_credentials, DEFAULT_MODEL
    repo = repo or ModelRepository()
    data = load_settings(repo)
    external = data['remote_model'] or str(load_credentials().get('model') or DEFAULT_MODEL)
    options = [dict(id='remote', name='Внешняя · ' + external)]
    try:
        model = local_model(data, repo)
        options.append(dict(id='litertlm', name='На сервере · ' + model['name'] + ' (' + model['version'] + ')'))
    except (ValueError, OSError): pass
    return dict(default=data['default'], options=options)
