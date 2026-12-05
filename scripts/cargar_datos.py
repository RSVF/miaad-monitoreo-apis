"""Carga idempotente de las observaciones: DuckDB local o MySQL como fuente de Airbyte."""
import argparse
import json
import os
from pathlib import Path

import duckdb
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / '.env')
COLUMNS = ['observation_id', 'run_id', 'endpoint', 'observed_at', 'http_status',
           'latency_ms', 'payload_bytes', 'record_count', 'valid_json']


def rows():
    return [json.loads(line) for line in (ROOT / 'data/raw/observaciones.jsonl').read_text().splitlines() if line]


def cargar_local():
    path = ROOT / os.getenv('DUCKDB_PATH', 'data/monitoreo.duckdb')
    con = duckdb.connect(str(path))
    con.execute('create schema if not exists raw')
    for source in ('pokeapi', 'github'):
        table = f'raw.{source}_observaciones'
        con.execute(f'''create table if not exists {table} (
          observation_id varchar primary key, run_id varchar, endpoint varchar, observed_at timestamptz,
          http_status integer, latency_ms double, payload_bytes bigint, record_count bigint, valid_json boolean)''')
        values = [[r[c] for c in COLUMNS] for r in rows() if r['source_code'] == source]
        if values:
            con.executemany(f'insert or replace into {table} values (?, ?, ?, ?, ?, ?, ?, ?, ?)', values)
    counts = con.execute('select count(*) from raw.pokeapi_observaciones').fetchone()[0]
    counts += con.execute('select count(*) from raw.github_observaciones').fetchone()[0]
    con.close()
    return {'destino': 'DuckDB local', 'filas': counts}


def cargar_mysql():
    import pymysql
    con = pymysql.connect(host=os.getenv('MYSQL_HOST', '127.0.0.1'),
        port=int(os.getenv('MYSQL_PORT', '3307')), user=os.getenv('MYSQL_USER', 'curso'),
        password=os.environ['MYSQL_PASSWORD'], database=os.getenv('MYSQL_DATABASE', 'monitoreo'))
    with con.cursor() as cursor:
        for source in ('pokeapi', 'github'):
            table = f'{source}_observaciones'
            cursor.execute(f'''create table if not exists {table} (
                observation_id varchar(36) primary key, run_id varchar(36) not null,
                endpoint varchar(255) not null, observed_at varchar(40) not null,
                http_status int not null, latency_ms double not null, payload_bytes bigint not null,
                record_count bigint not null, valid_json boolean not null)''')
            values = [[r[c] for c in COLUMNS] for r in rows() if r['source_code'] == source]
            if values:
                cursor.executemany(f'insert ignore into {table} values (%s,%s,%s,%s,%s,%s,%s,%s,%s)', values)
    con.commit()
    con.close()
    return {'destino': 'MySQL', 'filas_en_archivo': len(rows())}


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--mysql', action='store_true')
    args = parser.parse_args()
    print(json.dumps(cargar_mysql() if args.mysql else cargar_local()))
