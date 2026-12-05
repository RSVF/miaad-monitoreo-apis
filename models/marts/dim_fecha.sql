select distinct date_key,
  cast(observed_at at time zone 'UTC' as date) as calendar_date,
  year(observed_at at time zone 'UTC') as calendar_year,
  month(observed_at at time zone 'UTC') as calendar_month,
  day(observed_at at time zone 'UTC') as calendar_day
from {{ ref('int_observaciones') }}
