import argparse
import json
from .repository import ModelRepository

p = argparse.ArgumentParser(description='Publish an AI model into the instance-wide repository')
p.add_argument('id'); p.add_argument('version'); p.add_argument('file'); p.add_argument('--name', required=True); p.add_argument('--license', required=True); p.add_argument('--source', default=''); p.add_argument('--min-ram-mb', type=int, default=0)
a = p.parse_args()
if not a.file.lower().endswith('.litertlm'): p.error('Model file must have .litertlm extension')
with open(a.file, 'rb') as f:
    print(json.dumps(ModelRepository().publish(a.id, a.version, a.name, f, a.license, a.source, a.min_ram_mb), ensure_ascii=False))
