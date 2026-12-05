-- Los dos modelos deben conservar cada observación de las fuentes, sin inventar filas.
with esperado as (
  select observation_id from {{ ref('stg_pokeapi') }}
  union
  select observation_id from {{ ref('stg_github') }}
), conteos as (
  select e.observation_id, count(f.observation_id) as n_fact, count(o.observation_id) as n_obt
  from esperado e
  left join {{ ref('fct_consulta') }} f using(observation_id)
  left join {{ ref('obt_consultas') }} o using(observation_id)
  group by e.observation_id
)
select observation_id from conteos where n_fact <> 1 or n_obt <> 1
union all
select observation_id from {{ ref('obt_consultas') }}
where observation_id not in (select observation_id from esperado)
union all
select observation_id from {{ ref('fct_consulta') }}
where observation_id not in (select observation_id from esperado)
