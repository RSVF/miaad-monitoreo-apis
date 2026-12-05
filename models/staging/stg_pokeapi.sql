select
  cast(observation_id as varchar) as observation_id,
  cast(run_id as varchar) as run_id,
  'pokeapi' as source_code,
  cast(endpoint as varchar) as endpoint,
  cast(observed_at as timestamptz) as observed_at,
  cast(http_status as integer) as http_status,
  cast(latency_ms as double) as latency_ms,
  cast(payload_bytes as bigint) as payload_bytes,
  cast(record_count as bigint) as record_count,
  cast(valid_json as boolean) as valid_json
from {{ source('pokeapi', 'pokeapi_observaciones') }}
