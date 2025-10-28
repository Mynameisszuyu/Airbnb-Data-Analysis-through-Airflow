{{ config(materialized='table') }}

with days as (
  select distinct
         cast(updated_at as date) as day_date
  from {{ ref('listings_conformed') }}
  where updated_at is not null
)
select
  day_date                              as day_date,
  extract(year  from day_date)::int     as year,
  extract(month from day_date)::int     as month_num,
  extract(day   from day_date)::int     as day_num,
  to_char(day_date, 'YYYY-MM-DD')       as day_ymd
from days
order by day_date