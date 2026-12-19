"""Optional LiteRT-LM text backend for the shared server nGenie runtime."""
import json
import os
import threading
import atexit
import re
import time
from contextlib import ExitStack
from .repository import ModelRepository
from server_settings import number_setting

# Native lock: gevent may monkey-patch threading.Lock.
try:
    from gevent.monkey import get_original
    _LOCK = get_original('_thread', 'allocate_lock')()
except ImportError:
    _LOCK = threading.Lock()
_ENGINE = None
_ENGINE_KEY = None
_ENGINE_STACK = None


def _close_locked():
    global _ENGINE, _ENGINE_KEY, _ENGINE_STACK
    stack = _ENGINE_STACK
    _ENGINE = _ENGINE_KEY = _ENGINE_STACK = None
    if stack is not None: stack.close()


def unload():
    with _LOCK: _close_locked()


atexit.register(unload)


def _engine_locked(litert_lm, path, context):
    global _ENGINE, _ENGINE_KEY, _ENGINE_STACK
    key = (str(path), context)
    if _ENGINE is not None and _ENGINE_KEY == key: return _ENGINE
    _close_locked()
    stack = ExitStack()
    try:
        engine = stack.enter_context(litert_lm.Engine(str(path), max_num_tokens=context))
    except BaseException:
        stack.close(); raise
    _ENGINE, _ENGINE_KEY, _ENGINE_STACK = engine, key, stack
    return engine

class ContextBudgetError(ValueError):
    """Request cannot fit; this is not a native engine failure."""


def context_limit(model):
    # Repository names retain the exported KV size (e.g. ekv4096).
    # Unknown model: conservative default, not an actual runtime capability probe.
    match = re.search(r'(?:e?kv)[ _-]*(\d+)', str(model.get('id', '')) + ' ' + str(model.get('name', '')), re.I)
    return int(number_setting("NODA_AI_CONTEXT_TOKENS") or model.get("context_tokens") or (match.group(1) if match else 4096))


def _budget(engine, history, prompt, context, requested):
    texts = [m['content'][0]['text'] for m in history] + [prompt]
    tokenize = getattr(engine, 'tokenize', None)
    # If old SDK has no tokenizer, use conservative UTF-8 byte budget.
    count = sum(len(tokenize(t)) if callable(tokenize) else len(t.encode('utf-8')) for t in texts)
    reserve = 64 + 32 * len(texts)  # template, BOS/EOS margin
    available = context - count - reserve
    if available < min(requested, 128):
        raise ContextBudgetError(f'Контекст локальной модели: {context} токенов; вход: {count} '
                                 f'({"токенизатор" if callable(tokenize) else "верхняя оценка по байтам"}). '
                                 'Запрос не помещается. Нужен компактный навык nGenie или внешняя модель. '
                                 'Данные не обрезаны и не отправлены наружу.')
    return count, min(requested, available), 'tokenizer' if callable(tokenize) else 'utf8_estimate'


def _generate(messages, require_json, max_tokens, selection, allow_unpublished=False):
    # Import only on explicit selection; ordinary installs need no native package.
    try:
        import litert_lm
    except ImportError as exc:
        raise RuntimeError('Install the LiteRT-LM Python SDK in the AI worker environment') from exc
    repo = ModelRepository()
    mid, ver = selection['local_id'], selection['local_version']
    from .settings import local_model
    path = repo.directory(mid, ver) / 'model.litertlm'
    # Share weights, never conversation state. Serialize native generation.
    # No automatic fallback to an external provider.
    history = []
    for item in messages:
        role, content = item.get('role'), item.get('content')
        if role not in ('system', 'user', 'assistant') or not isinstance(content, str):
            raise ValueError('Local server AI currently accepts text-only messages')
        # Gemma chat templates may require alternating user/assistant turns.
        if history and history[-1]['role'] == role:
            history[-1]['content'][0]['text'] += '\n\n' + content
        else:
            history.append({'role': role, 'content': [{'type': 'text', 'text': content}]})
    if not history or history[-1]['role'] != 'user': raise ValueError('Expected final user message')
    prompt = history.pop()['content'][0]['text']
    if require_json: prompt += '\nReturn only one valid JSON object, without Markdown.'
    start = time.monotonic()
    with _LOCK:
        # Revalidate after queueing: an administrator may have removed the version.
        model = repo.get(mid, ver) if allow_unpublished else local_model(selection, repo)
        context = context_limit(model)
        if context < 256: raise ValueError("Invalid AI context limit")
        limit = max(1, min(int(max_tokens or 512), (number_setting("NODA_AI_MAX_OUTPUT_TOKENS") or min(4096, max(512, context // 8)))))
        reused = _ENGINE is not None and _ENGINE_KEY == (str(path), context)
        engine = _engine_locked(litert_lm, path, context)
        loaded = time.monotonic()
        count, limit, count_kind = _budget(engine, history, prompt, context, limit)
        try:
            with engine.create_conversation(messages=history) as conversation:
                response = conversation.send_message(prompt, max_output_tokens=limit)
                finished = time.monotonic()
        except Exception:
            _close_locked()
            raise
    parts = response.get('content', [])
    content = parts if isinstance(parts, str) else ''.join(c.get('text', '') for c in parts if isinstance(c, dict) and c.get('type') == 'text')
    if not content.strip(): raise RuntimeError('Local LLM returned no text')
    if require_json:
        try: parsed = json.loads(content)
        except ValueError as exc: raise RuntimeError('Local LLM returned invalid JSON') from exc
        if not isinstance(parsed, dict): raise RuntimeError('Local LLM returned non-object JSON')
    return {'choices': [{'message': {'content': content}}], 'model': mid, 'backend': 'litertlm', 'diagnostics': dict(context_tokens=context, input_tokens=count, count_kind=count_kind, max_output_tokens=limit, reused=reused, setup_seconds=round(loaded-start, 3), generation_seconds=round(finished-loaded, 3))}


def unload_from_request():
    try:
        from gevent import get_hub
    except ImportError:
        return unload()
    return get_hub().threadpool.apply(unload)


def chat_completion(messages, *, require_json=False, max_tokens=None, selection, allow_unpublished=False):
    args = (list(messages), require_json, max_tokens, dict(selection), allow_unpublished)
    try:
        from gevent import get_hub
    except ImportError:
        return _generate(*args)
    return get_hub().threadpool.apply(_generate, args=args)


def _delete_model(repo, mid, ver):
    from .settings import load_settings
    with _LOCK:
        settings = load_settings(repo)
        path = repo.directory(mid, ver) / 'model.litertlm'
        if settings['local_id'] and settings['local_version']:
            selected = repo.directory(settings['local_id'], settings['local_version']) / 'model.litertlm'
            if os.path.normcase(str(selected.resolve())) == os.path.normcase(str(path.resolve())):
                raise ValueError('Модель выбрана для серверного nGenie. Сначала сохраните другую модель или «Не выбрана» при внешнем провайдере.')
        if _ENGINE_KEY and os.path.normcase(str(path.resolve())) == os.path.normcase(str(os.path.realpath(_ENGINE_KEY[0]))):
            _close_locked()
        return repo.delete(mid, ver)


def delete_from_request(repo, mid, ver):
    try:
        from gevent import get_hub
    except ImportError:
        return _delete_model(repo, mid, ver)
    return get_hub().threadpool.apply(_delete_model, args=(repo, mid, ver))


def _save_ngenie_settings(default, local_ref, remote_model, repo):
    from .settings import save_settings
    # Serialize selection changes with deletion, preventing a dangling selection.
    with _LOCK:
        return save_settings(default, local_ref, remote_model, repo)


def save_settings_from_request(default, local_ref, remote_model, repo):
    args = (default, local_ref, remote_model, repo)
    try:
        from gevent import get_hub
    except ImportError:
        return _save_ngenie_settings(*args)
    return get_hub().threadpool.apply(_save_ngenie_settings, args=args)
