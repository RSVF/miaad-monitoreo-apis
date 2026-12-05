select observation_id, run_id, source_key, endpoint_key, date_key,
  observed_at, http_status, latency_ms, payload_bytes, record_count, valid_json, succeeded
from {{ ref('int_observaciones') }}
