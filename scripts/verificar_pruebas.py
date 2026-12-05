"""Comprueba los controles sobre copias aisladas, sin alterar la base original."""
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb

ROOT=Path(__file__).resolve().parents[1]
original=ROOT/'data/monitoreo.duckdb'
before=hashlib.sha256(original.read_bytes()).hexdigest()
report=[]
for scenario in ['respuesta_invalida','fuente_vacia']:
    with tempfile.TemporaryDirectory(prefix='miaad-pruebas-') as td:
        db=Path(td)/'control.duckdb';shutil.copy2(original,db)
        con=duckdb.connect(str(db))
        if scenario=='respuesta_invalida':
            con.execute('''update raw.github_observaciones set valid_json=false, latency_ms=-1
                where observation_id=(select min(observation_id) from raw.github_observaciones)''')
        else:
            con.execute('delete from raw.pokeapi_observaciones')
        con.close()
        env=dict(os.environ,DBT_TARGET='local',DUCKDB_PATH=str(db),DBT_SEND_ANONYMOUS_USAGE_STATS='false')
        r=subprocess.run([str(Path(sys.executable).with_name('dbt')),'build','--profiles-dir','config',
            '--target-path',str(Path(td)/'target')],cwd=ROOT,env=env,text=True,
            stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
        results=json.loads((Path(td)/'target/run_results.json').read_text())
        failed=[x['unique_id'] for x in results['results'] if x['status']=='fail']
        assert r.returncode!=0, 'La ejecución debía rechazar los datos alterados'
        if scenario=='respuesta_invalida':
            assert any('respuesta_exitosa_con_datos' in x for x in failed),failed
            assert any('expect_column_values_to_be_between_obt_consultas_latency_ms' in x for x in failed),failed
        else:
            assert any('expect_table_row_count_to_be_between_stg_pokeapi' in x for x in failed),failed
        report.append({'escenario':scenario,'deteccion_correcta':True,'tests_fallidos_esperados':failed})
assert hashlib.sha256(original.read_bytes()).hexdigest()==before
result={'escenarios':report,'base_original_modificada':False}
(ROOT/'evidencias/prueba_negativa.json').write_text(json.dumps(result,indent=2,ensure_ascii=False))
print(json.dumps(result,ensure_ascii=False))
