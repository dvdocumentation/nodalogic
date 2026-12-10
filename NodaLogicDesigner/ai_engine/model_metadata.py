"""Conservative metadata suggestions for uploaded LiteRT-LM artifacts."""
import hashlib
import re
import unicodedata
from .repository import valid_id

GEMMA_SOURCE = 'https://huggingface.co/litert-community/Gemma3-1B-IT'
GEMMA_FILE = 'Gemma3-1B-IT_multi-prefill-seq_q4_ekv4096.litertlm'


def suggest_metadata(filename, repo, model_id=None):
    filename = str(filename or '').replace('\\', '/').rsplit('/', 1)[-1]
    if not filename.lower().endswith('.litertlm'):
        raise ValueError('Выберите файл .litertlm')
    stem = filename[:-9]
    slug = re.sub(r'[^a-z0-9]+', '-', unicodedata.normalize('NFKD', stem).encode('ascii', 'ignore').decode().lower()).strip('-')
    if not slug or len(slug) > 80:
        slug = (slug[:64].rstrip('-') or 'model') + '-' + hashlib.sha256(stem.encode()).hexdigest()[:12]
    mid = valid_id(model_id or slug)
    versions = {m['version'] for m in repo.list() if m['id'] == mid}
    i = 1
    while f'v{i}' in versions or repo.directory(mid, f'v{i}').exists():
        i += 1
    result = dict(id=mid, version=f'v{i}', name=stem or mid, license='', source='', min_ram_mb=0, context_tokens=0)
    if filename.casefold() == GEMMA_FILE.casefold():
        result.update(name='Gemma 3 1B IT · Q4 · KV 4096', license='Gemma Terms of Use', source=GEMMA_SOURCE)
    elif filename.casefold() == 'gemma-4-e4b-it.litertlm':
        result.update(name='Gemma 4 E4B IT', license='Apache-2.0',
                      source='https://huggingface.co/litert-community/gemma-4-E4B-it-litert-lm',
                      context_tokens=32768)
    return result
