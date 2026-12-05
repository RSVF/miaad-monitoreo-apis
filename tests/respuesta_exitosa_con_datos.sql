-- Una respuesta de estas consultas concretas debe ser JSON y contener datos.
select observation_id, http_status, valid_json, record_count
from {{ ref('obt_consultas') }}
where succeeded and (not valid_json or record_count < 1)
