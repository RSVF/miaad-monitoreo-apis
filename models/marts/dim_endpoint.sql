select distinct endpoint_key, source_key, endpoint
from {{ ref('int_observaciones') }}
