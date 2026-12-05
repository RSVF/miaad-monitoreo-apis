"""Crea el tablero del curso en Metabase local usando la API documentada."""
import json
import os
import secrets
import uuid
from pathlib import Path

import requests
from dotenv import load_dotenv, set_key

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / '.env')
BASE = os.getenv('METABASE_URL', 'http://localhost:3000').rstrip('/')


def session():
    s = requests.Session()
    properties = s.get(BASE + '/api/session/properties', timeout=30).json()
    email = os.getenv('METABASE_EMAIL', 'rodolfo@curso.local')
    password = os.getenv('METABASE_PASSWORD')
    if properties.get('setup-token') and not properties.get('has-user-setup'):
        password = secrets.token_urlsafe(28) + 'aA1!'
        set_key(ROOT / '.env', 'METABASE_EMAIL', email)
        set_key(ROOT / '.env', 'METABASE_PASSWORD', password)
        r = s.post(BASE + '/api/setup', json={
            'token': properties['setup-token'],
            'user': {'first_name':'Rodolfo','last_name':'Vergara','email':email,'password':password},
            'prefs': {'site_name':'MIAAD Monitoreo de APIs','allow_tracking':False}}, timeout=120)
    else:
        if not password:
            raise ValueError('Falta METABASE_PASSWORD para la cuenta local del curso')
        r = s.post(BASE + '/api/session', json={'username':email,'password':password}, timeout=30)
    r.raise_for_status()
    s.headers['X-Metabase-Session'] = r.json()['id']
    return s


def crear_base(s):
    existing = s.get(BASE + '/api/database', timeout=30).json()['data']
    for db in existing:
        if db['name'] == 'MIAAD MotherDuck':
            return db['id']
    r = s.post(BASE + '/api/database', json={
        'name':'MIAAD MotherDuck', 'engine':'duckdb', 'is_full_sync':True,
        'details': {'database_file':'md:'+os.getenv('MOTHERDUCK_DATABASE','monitoreo_apis'),
                    'motherduck_token-value':os.environ['DBT_ENV_SECRET_MOTHERDUCK_TOKEN'],
                    'read_only':True,'old_implicit_casting':True,'memory_limit':'512MB'}}, timeout=180)
    if not r.ok:
        # No registrar el cuerpo completo: puede contener detalles de conexión.
        raise RuntimeError(f'Metabase no pudo conectar con MotherDuck: HTTP {r.status_code}')
    return r.json()['id']


def crear_dashboard(s, database_id):
    evidence = ROOT / 'evidencias/metabase_ids.json'
    if evidence.exists():
        ids = json.loads(evidence.read_text())
        r=s.get(BASE+f"/api/dashboard/{ids['dashboard_id']}",timeout=30)
        if r.ok:
            return ids
    collection = s.post(BASE+'/api/collection', json={'name':'MIAAD Monitoreo de APIs','color':'#286B77'},timeout=30)
    collection.raise_for_status()
    collection_id=collection.json()['id']
    tags={
        'fuente':{'id':str(uuid.uuid4()),'name':'fuente','display-name':'Fuente','type':'text','required':False},
        'fecha':{'id':str(uuid.uuid4()),'name':'fecha','display-name':'Fecha UTC','type':'date','required':False},
    }
    where=' FROM main_marts.obt_consultas WHERE 1=1 [[AND source_name = {{fuente}}]] [[AND calendar_date = {{fecha}}]] '
    specs=[
        ('Consultas observadas','scalar','SELECT count(*) AS consultas'+where,{}),
        ('Respuestas HTTP 2xx (%)','scalar','SELECT round(100.0*avg(cast(succeeded as integer)),2) AS porcentaje_2xx'+where,{}),
        ('Latencia p95 (ms)','scalar','SELECT round(quantile_cont(latency_ms,0.95),2) AS latencia_p95_ms'+where,{}),
        ('Latencia media por API (ms)','bar','SELECT source_name, round(avg(latency_ms),2) AS latencia_media_ms'+where+' GROUP BY 1 ORDER BY 1',{'graph.dimensions':['source_name'],'graph.metrics':['latencia_media_ms']}),
        ('Cuerpo recibido por API (KiB)','bar','SELECT source_name, round(sum(payload_bytes)/1024.0,2) AS volumen_kib'+where+' GROUP BY 1 ORDER BY 1',{'graph.dimensions':['source_name'],'graph.metrics':['volumen_kib']}),
        ('Detalle por endpoint','table','SELECT source_name, endpoint, count(*) AS consultas, round(avg(latency_ms),2) AS latencia_media_ms, min(http_status) AS http_min, max(http_status) AS http_max'+where+' GROUP BY 1,2 ORDER BY 1,2',{}),
    ]
    cards=[]
    for name,display,sql,settings in specs:
        r=s.post(BASE+'/api/card',json={'name':name,'collection_id':collection_id,
            'display':display,'visualization_settings':settings,
            'dataset_query':{'database':database_id,'type':'native','native':{'query':sql,'template-tags':tags}}},timeout=60)
        r.raise_for_status();cards.append(r.json()['id'])
    r=s.post(BASE+'/api/dashboard',json={'name':'Monitoreo de APIs públicas','collection_id':collection_id,
        'description':'Muestra de solicitudes reales de PokeAPI y GitHub. Latencia observada por el cliente; no representa un SLA. Los bytes corresponden al cuerpo descomprimido.'},timeout=30)
    r.raise_for_status();dashboard_id=r.json()['id']
    parameters=[{'id':'filtro_fuente','name':'Fuente','slug':'fuente','type':'string/='},
                {'id':'filtro_fecha','name':'Fecha UTC','slug':'fecha','type':'date/single'}]
    dashcards=[]
    for i,card in enumerate(cards):
        row,col,w,h=(0,i*8,8,4) if i<3 else ((4,(i-3)*12,12,7) if i<5 else (11,0,24,8))
        dashcards.append({'id':-(i+1),'card_id':card,'row':row,'col':col,'size_x':w,'size_y':h,
            'parameter_mappings':[
                {'parameter_id':'filtro_fuente','card_id':card,'target':['variable',['template-tag','fuente']]},
                {'parameter_id':'filtro_fecha','card_id':card,'target':['variable',['template-tag','fecha']]}]})
    r=s.put(BASE+f'/api/dashboard/{dashboard_id}',json={'parameters':parameters,'dashcards':dashcards},timeout=30)
    r.raise_for_status()
    ids={'database_id':database_id,'collection_id':collection_id,'dashboard_id':dashboard_id,
         'card_ids':cards,'url':BASE+f'/dashboard/{dashboard_id}'}
    evidence.write_text(json.dumps(ids,indent=2))
    return ids


def verificar(s, ids):
    resultados=[]
    for card_id in ids['card_ids']:
        r=s.post(BASE+f'/api/card/{card_id}/query',json={'parameters':[]},timeout=120)
        r.raise_for_status();j=r.json()
        if j.get('status') != 'completed':
            raise RuntimeError(f'La tarjeta {card_id} no pudo consultarse')
        resultados.append({'card_id':card_id,'estado':j['status'],'filas':j['data']['rows']})
    # Verifica que el filtro modifica de verdad el conteo y no sólo aparece en pantalla.
    rows=[json.loads(line) for line in (ROOT/'data/raw/observaciones.jsonl').read_text().splitlines() if line]
    latest=max(r['observed_at'][:10] for r in rows)
    expected=sum(r['source_code']=='pokeapi' and r['observed_at'][:10]==latest for r in rows)
    r=s.post(BASE+f"/api/card/{ids['card_ids'][0]}/query",json={'parameters':[
        {'type':'category','target':['variable',['template-tag','fuente']],'value':'PokeAPI'},
        {'type':'date/single','target':['variable',['template-tag','fecha']],'value':latest}]},timeout=120)
    r.raise_for_status();j=r.json()
    if j.get('status')!='completed' or j['data']['rows'] != [[expected]]:
        raise AssertionError('Los filtros no devolvieron las observaciones esperadas de PokeAPI')
    resultados.append({'filtros':'PokeAPI y '+latest,'filas':j['data']['rows']})
    r=s.post(BASE+f"/api/card/{ids['card_ids'][0]}/query",json={'parameters':[{'type':'date/single','target':['variable',['template-tag','fecha']],'value':'2099-01-01'}]},timeout=120)
    r.raise_for_status();empty=r.json()
    assert empty.get('status')=='completed' and empty['data']['rows']==[[0]]
    resultados.append({'filtro_fecha_sin_datos':'2099-01-01','filas':empty['data']['rows']})
    (ROOT/'evidencias/metabase_validacion.json').write_text(json.dumps(resultados,indent=2,ensure_ascii=False))
    return resultados


if __name__=='__main__':
    s=session();database_id=crear_base(s);ids=crear_dashboard(s,database_id);verificar(s,ids)
    print(json.dumps(ids,indent=2))
