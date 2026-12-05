# Monitoreo de APIs públicas

Proyecto de Rodolfo Sebastian Vergara Ferreira para Introducción a la Integración de Datos, MIAAD 2026, Grupo 1.

El proyecto integra observaciones HTTP de PokeAPI y GitHub en un modelo común. Permite analizar respuestas, latencias y volumen recibido por API, URL y fecha. Cada fila representa una solicitud real. Los contenidos de Pokémon y repositorios se conservan por separado; el mart analiza su telemetría técnica.

## Entregas

| Clase | Contenido |
|---|---|
| 4 | Diseños Star Schema y OBT, diagramas, columnas, consultas y elección justificada. El informe Word se entrega por separado. |
| 5 | Dos modelos staging, un intermediate y cinco marts, `_sources.yml` y documentación de dbt con captura del DAG. |
| 6 | `dbt-expectations`, 26 tests genéricos nativos, cinco expectations y dos tests singulares. Documentación de modelos y columnas. |
| 7 | MySQL como origen, Airbyte hacia MotherDuck, orquestación con Prefect y tablero de Metabase con filtros por fuente y fecha. |

Los archivos de `evidencias/` distinguen explícitamente los resultados locales de las ejecuciones en MotherDuck. El éxito del modo local no acredita una sincronización de Airbyte.

## Arquitectura

```mermaid
flowchart LR
  P[PokeAPI] --> E[Recolector HTTP]
  G[GitHub REST] --> E
  E --> J[Respuestas JSON y observaciones]
  J --> M[MySQL]
  M --> A[Airbyte]
  A --> R[MotherDuck raw]
  R --> S[dbt staging]
  S --> I[dbt intermediate]
  I --> D[Star Schema y OBT]
  D --> B[Metabase]
  F[Prefect] -. coordina .-> M
  F -. espera sincronización .-> A
  F -. ejecuta build y docs .-> S
```

Hay un modo de desarrollo que carga las mismas observaciones directamente a DuckDB local. Sirve para probar transformaciones y reglas sin servicios externos.

## Reproducir localmente

Requisitos: Python 3.12, `uv` y, para los servicios del pipeline, Docker Desktop. Los comandos se ejecutan desde la raíz de este proyecto.

```bash
uv venv .venv --python 3.12
uv pip install --python .venv/bin/python -r requirements.lock.txt
cp .env.example .env
# Completar las contraseñas locales en .env antes de levantar MySQL.
.venv/bin/python scripts/ejecutar_dbt.py deps
.venv/bin/python scripts/observar_apis.py --rounds 2
.venv/bin/python scripts/cargar_datos.py
.venv/bin/python scripts/ejecutar_dbt.py build
.venv/bin/python scripts/ejecutar_dbt.py docs generate
.venv/bin/python scripts/ejecutar_dbt.py docs serve --port 8001 --no-browser
```

La muestra inicial de 16 consultas se incluye en `data/raw/observaciones.jsonl`. Para reproducirla exactamente se puede omitir el recolector; una nueva captura añade observaciones con otros UUID y otros tiempos. Los cuerpos completos se guardan localmente y se excluyen de Git para evitar publicar contenido de terceros que el mart no necesita.

El recolector consulta recursos públicos sin un token de GitHub. Un fallo de transporte detiene la extracción. Los estados HTTP recibidos se registran como observaciones y se pueden analizar; `succeeded` significa exclusivamente HTTP 2xx.

## Ejecutar MySQL y Airbyte

```bash
docker compose --env-file .env -f infra/compose.yml up -d mysql
.venv/bin/python scripts/cargar_datos.py --mysql
```

El script `scripts/airbyte.py` crea dos fuentes MySQL filtradas, una por API, y sus conexiones con MotherDuck. Utiliza el catálogo real descubierto por Airbyte para conservar las anotaciones de tipos del conector. `--refresh-catalogs` actualiza las conexiones existentes. El flujo compara después los UUID de MySQL con MotherDuck y rechaza cargas vacías o incompletas.

Las tablas de MySQL son `monitoreo.pokeapi_observaciones` y `monitoreo.github_observaciones`. Tienen clave primaria `observation_id`; recargar un mismo UUID no duplica registros.

Configurar en Airbyte una fuente MySQL con acceso a estas dos tablas y un destino MotherDuck en la base `monitoreo_apis`, esquema `raw`. Usar carga completa con sobrescritura para esta muestra pequeña. Desde Docker Desktop el host de MySQL se expone en `host.docker.internal:3307`; desde el host es `127.0.0.1:3307`.

Las credenciales y los IDs de conexión van en `.env`. El secreto de MotherDuck se llama `DBT_ENV_SECRET_MOTHERDUCK_TOKEN` para que dbt lo oculte en sus registros. El archivo real nunca debe subirse al repositorio. Las dos fuentes lógicas de dbt representan las observaciones de cada API, aunque ambas se transporten a través del mismo servidor MySQL.

## Orquestar con Prefect

```bash
.venv/bin/prefect server start --host 127.0.0.1
# En otra terminal:
.venv/bin/python scripts/pipeline.py --mode local
# Con MySQL, Airbyte y MotherDuck configurados:
.venv/bin/python scripts/pipeline.py --mode motherduck
```

El flujo de MotherDuck carga MySQL, solicita y espera el job de Airbyte, compara los UUID entre origen y destino, detiene el proceso si falla o excede el plazo, ejecuta `dbt build` y genera la documentación. `--refresh` agrega antes una ronda nueva de consultas. Los reintentos se aplican a extracción, carga y sincronización. La ejecución no configura un cron ni inicia un servicio de pago.

## Modelos y calidad

- `stg_pokeapi` y `stg_github`: normalizan tipos y nombres.
- `int_observaciones`: une la telemetría, deduplica UUID y deriva claves y fecha UTC.
- `dim_fuente`, `dim_endpoint`, `dim_fecha`, `fct_consulta`: alternativa dimensional.
- `obt_consultas`: mart para el tablero, con las mismas observaciones.

`models/schema.yml` documenta todos los modelos y columnas. Los tests verifican fuentes no vacías, unicidad, valores obligatorios, relaciones con las dimensiones, códigos de fuente y rangos de HTTP, bytes y latencia. Los tests singulares comprueban la conservación de observaciones y que las respuestas exitosas de estos endpoints contengan JSON y datos.

```bash
.venv/bin/python scripts/verificar_pruebas.py
```

Esta comprobación trabaja sobre una copia temporal. Prueba por separado una respuesta con latencia negativa y JSON inválido, y una fuente vacía. Exige los fallos correspondientes y verifica que la base original conserve su SHA256. No modifica la base original.

## Tablero y lectura de métricas

Para iniciar Metabase con el controlador verificado:

```bash
.venv/bin/python scripts/descargar_driver.py
docker compose --env-file .env -f infra/compose.yml up -d --build metabase
.venv/bin/python scripts/metabase.py
```

El primer inicio crea una cuenta local del curso y guarda sus datos de acceso en `.env`. Los siguientes inicios reutilizan esa cuenta. La descarga del controlador se valida con el SHA256 publicado en su release oficial.

Metabase utiliza el controlador DuckDB mantenido por MotherDuck. El dashboard reúne conteo de consultas, porcentaje HTTP 2xx, percentil 95 de latencia, latencia media por fuente, volumen por fuente y detalle por endpoint. Los filtros por fuente y fecha se aplican a todas las tarjetas.

- `latency_ms`: tiempo del cliente hasta recibir el cuerpo; incluye efectos de red y caché.
- `payload_bytes`: bytes del cuerpo descomprimido, no tráfico efectivo en la red.
- `record_count`: elementos de la respuesta; un objeto de detalle cuenta como uno. No representa entidades únicas ni un total de negocio entre endpoints.
- Una muestra pequeña verifica el pipeline; no establece un SLA ni una comparación general de rendimiento entre servicios.

## Referencias técnicas

- [PokeAPI](https://pokeapi.co/docs/v2)
- [GitHub REST API](https://docs.github.com/en/rest)
- [Configuración de DuckDB y MotherDuck en dbt](https://docs.getdbt.com/docs/local/connect-data-platform/duckdb-setup)
- [dbt-expectations mantenido por Metaplane](https://github.com/metaplane/dbt-expectations)
- [API de Airbyte](https://docs.airbyte.com/developers/api-documentation)
- [Prefect](https://docs.prefect.io/v3/)
- [Controlador de Metabase para DuckDB y MotherDuck](https://github.com/motherduckdb/metabase_duckdb_driver)
