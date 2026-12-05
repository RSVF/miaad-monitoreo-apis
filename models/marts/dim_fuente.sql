select distinct source_key, source_code,
  case source_code when 'pokeapi' then 'PokeAPI' when 'github' then 'GitHub' end as source_name
from {{ ref('int_observaciones') }}
