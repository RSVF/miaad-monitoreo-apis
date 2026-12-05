"""Guarda resultados verificables de MotherDuck, Airbyte y Prefect sin credenciales."""
import json
import os
from pathlib import Path

import duckdb
import requests
from dotenv import load_dotenv

from airbyte import session

ROOT=Path(__file__).resolve().parents[1]
load_dotenv(ROOT/'.env')
c=duckdb.connect('md:'+os.getenv('MOTHERDUCK_DATABASE','monitoreo_apis'),
    config={'motherduck_token':os.environ['DBT_ENV_SECRET_MOTHERDUCK_TOKEN']})
counts=c.execute("select 'PokeAPI',count(*) from raw.pokeapi_observaciones union all select 'GitHub',count(*) from raw.github_observaciones").fetchall()
sample=c.execute('select observation_id,http_status,latency_ms from raw.pokeapi_observaciones order by observation_id limit 3').fetchall()
a=c.execute('select s.source_name,count(*),round(avg(f.latency_ms),2),sum(f.payload_bytes),sum(f.record_count) from main_marts.fct_consulta f join main_marts.dim_fuente s using(source_key) group by 1 order by 1').fetchall()
b=c.execute('select source_name,count(*),round(avg(latency_ms),2),sum(payload_bytes),sum(record_count) from main_marts.obt_consultas group by 1 order by 1').fetchall()
assert a==b and all(r[1]>0 for r in counts)
(ROOT/'evidencias/motherduck_validacion.json').write_text(json.dumps({'base':'monitoreo_apis','conteos_raw':counts,'muestra_pokeapi':sample,'star_igual_obt':True,'resultados_analiticos':a},indent=2,default=float))
(ROOT/'evidencias/comparacion_modelos.json').write_text(json.dumps({'columnas':['fuente','consultas','latencia_media_ms','bytes','registros_observados'],'filas':a,'star_igual_obt':True},indent=2,default=float))
c.close()
s,base=session();jobs=json.loads((ROOT/'evidencias/airbyte_jobs.json').read_text());details=[]
for job in jobs:
    r=s.get(base+f"/public/v1/jobs/{job['jobId']}",timeout=30);r.raise_for_status();j=r.json()
    assert j['status']=='succeeded' and j.get('rowsSynced',0)>0
    details.append({k:j.get(k) for k in ['jobId','connectionId','status','rowsSynced','bytesSynced','startTime','lastUpdatedAt']})
(ROOT/'evidencias/airbyte_resultados.json').write_text(json.dumps(details,indent=2,default=float))
r=requests.post(os.getenv('PREFECT_API_URL','http://127.0.0.1:4200/api')+'/flow_runs/filter',json={'limit':15},timeout=30);r.raise_for_status();runs=[]
for x in r.json():
    row={k:x.get(k) for k in ['id','name','state_type','start_time','end_time']}
    row['modo']=x.get('parameters',{}).get('mode','local');runs.append(row)
runs.sort(key=lambda x:x['start_time'] or '',reverse=True)
(ROOT/'evidencias/prefect_runs.json').write_text(json.dumps(runs,indent=2,default=float))
print('Filas raw:',counts,'Star Schema y OBT iguales:',a==b)
print('Jobs:',[(j['jobId'],j['rowsSynced'],j['status']) for j in details])
print('Último flujo:',runs[0]['name'],runs[0]['state_type'])
