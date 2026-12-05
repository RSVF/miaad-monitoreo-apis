"""Ejecuta dbt cargando .env, sin pasar credenciales en la línea de comandos."""
import os
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / '.env')
os.environ['DBT_SEND_ANONYMOUS_USAGE_STATS'] = 'false'
sys.exit(subprocess.call([str(Path(sys.executable).with_name('dbt')), *sys.argv[1:],
                          '--profiles-dir', 'config'], cwd=ROOT))
