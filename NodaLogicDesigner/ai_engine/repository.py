"""Instance-wide immutable model files; no configuration/user ownership."""
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

_ID = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,79}\Z')
_MODEL_CACHE = re.compile(r'model\.litertlm_\d+_\d+\.xnnpack_cache\Z')

def valid_id(value):
    if not isinstance(value, str) or not _ID.fullmatch(value) or value in ('.', '..'):
        raise ValueError('Invalid model id/version')
    return value

def validate_context_tokens(value):
    n = int(value or 0)
    if n != 0 and not 256 <= n <= 262144:
        raise ValueError('Контекст: 0 (авто) или 256–262144 токенов, в пределах сборки модели')
    return n

class ModelRepository:
    def __init__(self, root=None):
        self.root = Path(root or os.environ.get('NODA_AI_REPOSITORY') or Path(os.environ.get('NODA_NODE_STORAGE_PATH', 'node_storage')) / 'ai_repository').resolve()

    def directory(self, model_id, version):
        return self.root / 'models' / valid_id(model_id) / valid_id(version)

    def get(self, model_id, version):
        directory = self.directory(model_id, version)
        with (directory / 'metadata.json').open(encoding='utf-8') as f:
            data = json.load(f)
        if not (directory / 'model.litertlm').is_file():
            raise FileNotFoundError('Model file missing')
        return data

    def list(self):
        rows = []
        for p in sorted((self.root / 'models').glob('*/*/metadata.json')):
            try:
                rows.append(self.get(p.parent.parent.name, p.parent.name))
            except (OSError, ValueError):
                continue
        return rows

    def publish(self, model_id, version, name, stream, license_name, source='', min_ram_mb=0, published=True, context_tokens=0):
        context_tokens = validate_context_tokens(context_tokens)
        directory = self.directory(model_id, version)
        if not name.strip() or (published and not license_name.strip()):
            raise ValueError('Для публикации необходимо указать название и лицензию')
        if min_ram_mb < 0:
            raise ValueError('RAM hint must be nonnegative')
        directory.parent.mkdir(parents=True, exist_ok=True)
        # Reserve a version atomically, even across gunicorn workers.
        directory.mkdir()
        digest = hashlib.sha256(); size = 0
        try:
            with (directory / 'model.litertlm').open('xb') as f:
                while True:
                    chunk = stream.read(1024 * 1024)
                    if not chunk: break
                    size += len(chunk); digest.update(chunk); f.write(chunk)
                f.flush(); os.fsync(f.fileno())
            if not size: raise ValueError('Empty model')
            data = dict(id=model_id, version=version, name=name.strip(), format='litertlm', size=size,
                        sha256=digest.hexdigest(), license=license_name.strip(), source=source.strip(),
                        min_ram_mb=min_ram_mb, published=bool(published), context_tokens=context_tokens)
            self._write_metadata(directory, data)
            return data
        except BaseException:
            for p in directory.iterdir(): p.unlink()
            directory.rmdir()
            raise

    @staticmethod
    def _write_metadata(directory, data):
        fd, tmp = tempfile.mkstemp(dir=directory, prefix='.metadata-')
        try:
            with os.fdopen(fd, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False); f.flush(); os.fsync(f.fileno())
            os.replace(tmp, directory / 'metadata.json')
        finally:
            if os.path.exists(tmp): os.unlink(tmp)

    def set_published(self, model_id, version, published):
        data = self.get(model_id, version)
        if published and not data.get('license', '').strip():
            raise ValueError('Сначала укажите лицензию модели')
        data['published'] = bool(published)
        self._write_metadata(self.directory(model_id, version), data)
        return data

    def update_metadata(self, model_id, version, name, license_name, source, min_ram_mb, context_tokens=None):
        data = self.get(model_id, version)
        if not name.strip() or min_ram_mb < 0 or (data.get('published') and not license_name.strip()):
            raise ValueError('Проверьте название, лицензию и RAM')
        data.update(name=name.strip(), license=license_name.strip(), source=source.strip(), min_ram_mb=min_ram_mb)
        if context_tokens is not None: data["context_tokens"] = validate_context_tokens(context_tokens)
        self._write_metadata(self.directory(model_id, version), data)
        return data

    def delete(self, model_id, version):
        """Remove exactly one stored version; no recursive removal of arbitrary paths."""
        directory = self.directory(model_id, version)
        models_root = self.root / 'models'
        if any(p.is_symlink() for p in (models_root, directory.parent, directory,
                                         directory / 'metadata.json', directory / 'model.litertlm')):
            raise ValueError('Удаление моделей через символические ссылки запрещено')
        if directory.resolve() != directory.absolute():
            raise ValueError('Некорректный путь к модели')
        # LiteRT may generate cache files alongside the model. Only remove the
        # known cache naming pattern; unrelated files must remain protected.
        entries = list(directory.iterdir())
        caches = [p for p in entries if _MODEL_CACHE.fullmatch(p.name)]
        if (any(p.is_symlink() or not p.is_file() for p in caches)
                or {p.name for p in entries} != {'metadata.json', 'model.litertlm'} | {p.name for p in caches}):
            raise ValueError('Каталог версии содержит неожиданные файлы; проверьте его вручную')
        data = self.get(model_id, version)
        for cache in caches:
            cache.unlink()
        # On Windows, unlink fails if another process still has the model mapped.
        # Keep metadata intact in this case so the administrator can retry.
        (directory / 'model.litertlm').unlink()
        (directory / 'metadata.json').unlink()
        directory.rmdir()
        try:
            directory.parent.rmdir()  # only when no other versions remain
        except OSError:
            pass
        return data
