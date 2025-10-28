{{ config(materialized='table') }}

with src as (
  select
    host_id,
    host_is_superhost,
    host_neighbourhood,
    max(updated_at) as latest_update
  from {{ ref('listings_conformed') }}
  where host_id is not null and updated_at is not null
  group by host_id, host_is_superhost, host_neighbourhood
)

select
  host_id,
  host_is_superhost,
  host_neighbourhood,
  latest_update as updated_at
from src
