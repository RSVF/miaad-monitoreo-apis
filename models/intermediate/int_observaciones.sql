with unificadas as (
    select * from {{ ref('stg_pokeapi') }}
    union all
    select * from {{ ref('stg_github') }}
), normalizadas as (
    select *,
      md5(source_code) as source_key,
      md5(source_code || '|' || endpoint) as endpoint_key,
      cast(strftime(observed_at at time zone 'UTC', '%Y%m%d') as integer) as date_key,
      http_status between 200 and 299 as succeeded
    from unificadas
)
select * from normalizadas
qualify row_number() over (partition by observation_id order by observed_at desc) = 1
