{{ config(materialized='table') }}

-- SCD2 host dimension (one row per version)
select
  host_id,
  host_neighbourhood,
  host_is_superhost,
  updated_at,
  -- Never allow NULLs in the SCD2 window
  coalesce(dbt_valid_from, updated_at, '1900-01-01'::timestamp) as valid_from,
  coalesce(dbt_valid_to,   '9999-12-31'::timestamp)             as valid_to,
  (dbt_valid_to is null)                                        as is_current
from {{ ref('snp_hosts') }}