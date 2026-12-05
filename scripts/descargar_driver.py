"""Descarga y verifica el controlador antes de ponerlo a disposición de Metabase."""
import hashlib
import json
from pathlib import Path

import requests

ROOT=Path(__file__).resolve().parents[1]
config=json.loads((ROOT/'config/driver.json').read_text())
dest=ROOT/'infra/plugins/duckdb.metabase-driver.jar'
dest.parent.mkdir(parents=True,exist_ok=True)
if dest.exists() and hashlib.sha256(dest.read_bytes()).hexdigest()==config['sha256']:
    print('Controlador ya verificado')
else:
    temp=dest.with_suffix('.jar.part')
    digest=hashlib.sha256()
    with requests.get(config['url'],stream=True,timeout=120) as response:
        response.raise_for_status()
        with temp.open('wb') as f:
            for block in response.iter_content(1024*1024):
                digest.update(block);f.write(block)
    if digest.hexdigest()!=config['sha256']:
        raise ValueError('La descarga no coincide con el SHA256 publicado')
    temp.replace(dest)
    print('Controlador descargado y verificado')
