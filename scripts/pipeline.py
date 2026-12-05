"""Prefect: observación -> MySQL -> Airbyte -> MotherDuck -> dbt -> documentación.

El modo local usa carga directa a DuckDB y se identifica explícitamente como tal.
"""
import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import requests
from dotenv import load_dotenv
from prefect import flow, task

from cargar_datos import cargar_local, cargar_mysql
from observar_apis import observar
from airbyte import session as airbyte_session

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / '.env')
os.environ.setdefault('PREFECT_SERVER_ANALYTICS_ENABLED', 'false')


@task(retries=2, retry_delay_seconds=5)
def extraer():
    return observar(1)


@task(retries=2, retry_delay_seconds=5)
def cargar(mode):
    return cargar_local() if mode == 'local' else cargar_mysql()


@task(retries=1, retry_delay_seconds=10)
def sincronizar_airbyte():
    connection_ids = [s.strip() for s in os.getenv('AIRBYTE_CONNECTION_IDS', '').split(',') if s.strip()]
    if not connection_ids:
        raise ValueError('Faltan conexiones Airbyte: no se puede declarar una sincronización exitosa.')
    session, api_root = airbyte_session()
    base = api_root + '/public/v1'
    completed = []
    for connection_id in connection_ids:
        r = session.get(base + '/jobs', params={'connectionId':connection_id,'limit':100},timeout=30)
        r.raise_for_status()
        running=[j for j in r.json()['data'] if j['connectionId']==connection_id and j['status'] in ('running','pending')]
        if running:
            job_id=running[-1]['jobId']
        else:
            r = session.post(base + '/jobs', json={'connectionId': connection_id, 'jobType': 'sync'}, timeout=30)
            r.raise_for_status()
            job_id = r.json()['jobId']
        deadline = time.monotonic() + 1800
        while time.monotonic() < deadline:
            r = session.get(base + f'/jobs/{job_id}', timeout=30)
            r.raise_for_status()
            status = r.json()['status']
            if status == 'succeeded':
                completed.append({'jobId': job_id, 'status': status})
                break
            if status in ('failed', 'cancelled', 'canceled'):
                raise RuntimeError(f'Falló el job {job_id}: {status}')
            time.sleep(5)
        else:
            raise TimeoutError(f'El job {job_id} no finalizó a tiempo')
    (ROOT / 'evidencias/airbyte_jobs.json').write_text(json.dumps(completed, indent=2))
    return completed


@task
def validar_ingesta():
    import duckdb
    import pymysql
    mysql=pymysql.connect(host=os.getenv('MYSQL_HOST','127.0.0.1'),port=int(os.getenv('MYSQL_PORT','3307')),
        user=os.getenv('MYSQL_USER','curso'),password=os.environ['MYSQL_PASSWORD'],
        database=os.getenv('MYSQL_DATABASE','monitoreo'))
    con=duckdb.connect('md:'+os.getenv('MOTHERDUCK_DATABASE','monitoreo_apis'),
        config={'motherduck_token':os.environ['DBT_ENV_SECRET_MOTHERDUCK_TOKEN']})
    report=[]
    try:
        for source in ('pokeapi','github'):
            table=source+'_observaciones'
            with mysql.cursor() as cur:
                cur.execute('select observation_id from '+table)
                expected={x[0] for x in cur.fetchall()}
            actual={x[0] for x in con.execute('select observation_id from raw.'+table).fetchall()}
            if not expected or actual!=expected:
                raise ValueError(f'Ingesta incompleta en {table}: MySQL={len(expected)}, MotherDuck={len(actual)}')
            report.append({'tabla':table,'mysql':len(expected),'motherduck':len(actual),'ids_coinciden':True})
    finally:
        mysql.close();con.close()
    (ROOT/'evidencias/ingesta_validacion.json').write_text(json.dumps(report,indent=2))
    return report


@task
def ejecutar_dbt(command, mode):
    environment = dict(os.environ, DBT_TARGET='local' if mode == 'local' else 'motherduck', DBT_SEND_ANONYMOUS_USAGE_STATS='false')
    result = subprocess.run([str(Path(sys.executable).with_name('dbt')), command, '--profiles-dir', 'config'],
                            cwd=ROOT, env=environment, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (ROOT / f'evidencias/dbt_{command}_{mode}.txt').write_text(result.stdout)
    if result.returncode:
        raise RuntimeError(f'dbt {command} falló; revisar evidencias/dbt_{command}_{mode}.txt')
    return {'comando': command, 'estado': 'correcto', 'destino': mode}


@task
def documentar(mode):
    environment = dict(os.environ, DBT_TARGET='local' if mode == 'local' else 'motherduck', DBT_SEND_ANONYMOUS_USAGE_STATS='false')
    subprocess.run([str(Path(sys.executable).with_name('dbt')), 'docs', 'generate', '--profiles-dir', 'config'],
                   cwd=ROOT, env=environment, check=True)


@flow(name='Monitoreo de APIs', log_prints=True)
def pipeline(mode='local', refresh=False):
    if mode not in ('local', 'motherduck'):
        raise ValueError('Modo válido: local o motherduck')
    if refresh:
        extraer()
    cargar(mode)
    if mode == 'motherduck':
        sincronizar_airbyte()
        validar_ingesta()
    ejecutar_dbt('build', mode)
    documentar(mode)
    return {'modo': mode, 'estado': 'completado'}


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--mode', choices=['local', 'motherduck'], default='local')
    p.add_argument('--refresh', action='store_true')
    args = p.parse_args()
    pipeline(args.mode, args.refresh)
