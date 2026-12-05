select i.observation_id, i.run_id, i.source_key, i.endpoint_key, i.date_key,
  i.source_code, s.source_name, i.endpoint,
  cast(i.observed_at at time zone 'UTC' as date) as calendar_date,
  i.observed_at, i.http_status, i.latency_ms, i.payload_bytes,
  i.record_count, i.valid_json, i.succeeded
from {{ ref('int_observaciones') }} i
join {{ ref('dim_fuente') }} s using(source_key)
