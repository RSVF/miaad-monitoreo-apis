"""Configura fuentes y destino del curso sin registrar sus credenciales."""
import json
import os
from pathlib import Path

import requests
from dotenv import load_dotenv, set_key

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / '.env')


class AirbyteSession(requests.Session):
    """Renueva el token corto de Airbyte cuando el servidor responde HTTP 401."""
    def __init__(self, base):
        super().__init__()
        self.base=base
        self.autenticar()

    def autenticar(self):
        r=super().request('POST',self.base+'/public/v1/applications/token',json={
            'client_id':os.environ['AIRBYTE_CLIENT_ID'],
            'client_secret':os.environ['AIRBYTE_CLIENT_SECRET']},timeout=30)
        r.raise_for_status()
        self.headers['Authorization']='Bearer '+r.json()['access_token']

    def request(self, method, url, **kwargs):
        r=super().request(method,url,**kwargs)
        if r.status_code==401:
            self.autenticar()
            r=super().request(method,url,**kwargs)
        return r


def session():
    base = os.getenv('AIRBYTE_BASE_URL','http://localhost:8000/api/public/v1').removesuffix('/public/v1')
    return AirbyteSession(base),base


def post(s,base,endpoint,payload,timeout=600):
    r=s.post(base+'/v1/'+endpoint,json=payload,timeout=timeout)
    if not r.ok:
        message=r.text
        for key in ['MYSQL_PASSWORD','AIRBYTE_CLIENT_SECRET','DBT_ENV_SECRET_MOTHERDUCK_TOKEN']:
            if os.getenv(key):message=message.replace(os.environ[key],'[OCULTO]')
        raise RuntimeError(f'{endpoint}: HTTP {r.status_code}: {message[:1500]}')
    return r.json()


def configurar():
    s,base=session()
    workspace=s.get(base+'/public/v1/workspaces',timeout=30).json()['data'][0]['workspaceId']
    sources=post(s,base,'sources/list',{'workspaceId':workspace})['sources']
    destinations=post(s,base,'destinations/list',{'workspaceId':workspace})['destinations']
    source_defs=post(s,base,'source_definitions/list',{})['sourceDefinitions']
    dest_defs=post(s,base,'destination_definitions/list',{})['destinationDefinitions']
    source_definition=next(x['sourceDefinitionId'] for x in source_defs if x['name']=='MySQL')
    destination_definition=next(x['destinationDefinitionId'] for x in dest_defs if x['name']=='MotherDuck')
    ids={'workspace_id':workspace,'source_ids':{}}
    for api in ['pokeapi','github']:
        name='MySQL '+api+' observaciones'
        existing=next((x for x in sources if x['name']==name),None)
        if existing:source=existing
        else:
            config={'host':'host.docker.internal','port':3307,'database':os.getenv('MYSQL_DATABASE','monitoreo'),
                'username':os.getenv('MYSQL_USER','curso'),'password':os.environ['MYSQL_PASSWORD'],
                'replication_method':{'method':'STANDARD'},'ssl_mode':{'mode':'preferred'},
                'tunnel_method':{'tunnel_method':'NO_TUNNEL'},
                'table_filters':[{'database_name':os.getenv('MYSQL_DATABASE','monitoreo'),
                                  'table_name_patterns':[api+'_observaciones']}]}
            source=post(s,base,'sources/create',{'workspaceId':workspace,'sourceDefinitionId':source_definition,
                        'name':name,'connectionConfiguration':config})
        ids['source_ids'][api]=source['sourceId']
    existing=next((x for x in destinations if x['name']=='MotherDuck curso'),None)
    if existing:dest=existing
    else:dest=post(s,base,'destinations/create',{'workspaceId':workspace,'destinationDefinitionId':destination_definition,
        'name':'MotherDuck curso','connectionConfiguration':{
            'destination_path':'md:'+os.getenv('MOTHERDUCK_DATABASE','monitoreo_apis'),'schema':'raw',
            'motherduck_api_key':os.environ['DBT_ENV_SECRET_MOTHERDUCK_TOKEN']}})
    ids['destination_id']=dest['destinationId']
    (ROOT/'config/airbyte_ids.json').write_text(json.dumps(ids,indent=2))
    print('Fuentes y destino creados:',json.dumps(ids),flush=True)
    return ids


def conexiones(ids, refresh=False):
    s,base=session()
    existing=post(s,base,'connections/list',{'workspaceId':ids['workspace_id']})['connections']
    connections=[]
    for api,source_id in ids['source_ids'].items():
        name=f'{api} MySQL a MotherDuck'
        found=next((x for x in existing if x['name']==name),None)
        if found and not refresh:connections.append(found['connectionId']);continue
        discovery=post(s,base,'sources/discover_schema',{'sourceId':source_id,'disable_cache':False})
        if not discovery.get('jobInfo',{}).get('succeeded'):
            raise RuntimeError('No se pudo descubrir el esquema real de '+api)
        streams=[]
        for item in discovery['catalog']['streams']:
            stream=item.get('stream',item)
            if stream['name']==api+'_observaciones':
                streams.append({'stream':stream,'config':{'syncMode':'full_refresh',
                    'destinationSyncMode':'overwrite','selected':True,'cursorField':[],
                    'primaryKey':[['observation_id']]}})
        if len(streams)!=1:raise ValueError('Se esperaba exactamente la tabla de '+api)
        if found:
            result=post(s,base,'connections/update',{'connectionId':found['connectionId'],
                'syncCatalog':{'streams':streams},'sourceCatalogId':discovery['catalogId']})
        else:
            result=post(s,base,'connections/create',{
                'name':name,'sourceId':source_id,'destinationId':ids['destination_id'],
                'namespaceDefinition':'customformat','namespaceFormat':'raw','prefix':'',
                'syncCatalog':{'streams':streams},'sourceCatalogId':discovery['catalogId'],
                'status':'active','scheduleType':'manual','operationIds':[],
                'resourceRequirements':{'cpu_request':'0.1','cpu_limit':'1','memory_request':'256Mi','memory_limit':'1Gi'}})
        connections.append(result['connectionId'])
        print('Conexión creada:',api,flush=True)
    ids['connection_ids']=connections
    set_key(ROOT/'.env','AIRBYTE_CONNECTION_IDS',','.join(connections))
    (ROOT/'config/airbyte_ids.json').write_text(json.dumps(ids,indent=2))
    return ids


if __name__=='__main__':
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument('--refresh-catalogs',action='store_true')
    args=parser.parse_args()
    ids=configurar();print(json.dumps(conexiones(ids,args.refresh_catalogs),indent=2))
