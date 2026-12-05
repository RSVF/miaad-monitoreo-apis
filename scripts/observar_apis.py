"""Recoge respuestas públicas y mide cada solicitud; nunca usa tokens de GitHub."""
import argparse
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
ENDPOINTS = {
    'pokeapi': [
        'https://pokeapi.co/api/v2/pokemon?limit=10&offset=0',
        'https://pokeapi.co/api/v2/pokemon/pikachu',
        'https://pokeapi.co/api/v2/pokemon/bulbasaur',
        'https://pokeapi.co/api/v2/type/electric',
    ],
    'github': [
        'https://api.github.com/repos/airbytehq/airbyte',
        'https://api.github.com/repos/airbytehq/airbyte/commits?per_page=5',
        'https://api.github.com/repos/airbytehq/airbyte/issues?per_page=5&state=open',
        'https://api.github.com/repos/PokeAPI/pokeapi',
    ],
}


def observar(rounds=2):
    out = ROOT / 'data/raw'
    out.mkdir(parents=True, exist_ok=True)
    run_id = str(uuid.uuid4())
    rows = []
    session = requests.Session()
    session.headers.update({'User-Agent': 'MIAAD-RodolfoVergara-Practica', 'Accept': 'application/json'})
    for _ in range(rounds):
        for source, urls in ENDPOINTS.items():
            for endpoint in urls:
                observation_id = str(uuid.uuid4())
                observed_at = datetime.now(timezone.utc).isoformat()
                start = time.perf_counter()
                response = session.get(endpoint, timeout=45)
                latency_ms = round((time.perf_counter() - start) * 1000, 3)
                try:
                    payload = response.json()
                    valid_json = True
                    records = len(payload) if isinstance(payload, list) else (
                        len(payload['results']) if isinstance(payload, dict) and isinstance(payload.get('results'), list)
                        else 1)
                except ValueError:
                    payload, valid_json, records = response.text, False, 0
                # Guarda el cuerpo completo y únicamente encabezados de respuesta no sensibles.
                evidence = {'endpoint': endpoint, 'status': response.status_code,
                            'observed_at': observed_at, 'payload': payload,
                            'headers': {k: v for k, v in response.headers.items()
                                        if k.lower() in ('date', 'content-type', 'x-ratelimit-remaining', 'link')}}
                (out / f'{observation_id}.json').write_text(json.dumps(evidence, ensure_ascii=False, indent=2))
                rows.append(dict(observation_id=observation_id, run_id=run_id, source_code=source,
                                 endpoint=endpoint, observed_at=observed_at, http_status=response.status_code,
                                 latency_ms=latency_ms, payload_bytes=len(response.content),
                                 record_count=records, valid_json=valid_json))
                print(source, response.status_code, latency_ms, 'ms', flush=True)
                time.sleep(0.2)
    with (out / 'observaciones.jsonl').open('a') as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + '\n')
    return {'run_id': run_id, 'observaciones': len(rows)}


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--rounds', type=int, default=2)
    args = parser.parse_args()
    print(json.dumps(observar(args.rounds)))
