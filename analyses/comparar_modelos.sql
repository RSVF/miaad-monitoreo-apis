-- Star Schema: porcentaje HTTP 2xx y latencia media por fuente.
select s.source_name, count(*) as consultas,
  round(100.0 * avg(cast(f.succeeded as integer)), 2) as porcentaje_2xx,
  round(avg(f.latency_ms), 2) as latencia_media_ms
from {{ ref('fct_consulta') }} f
join {{ ref('dim_fuente') }} s using(source_key)
group by s.source_name;

-- OBT: la misma consulta evita el join de dimensiones.
select source_name, count(*) as consultas,
  round(100.0 * avg(cast(succeeded as integer)), 2) as porcentaje_2xx,
  round(avg(latency_ms), 2) as latencia_media_ms
from {{ ref('obt_consultas') }}
group by source_name;
