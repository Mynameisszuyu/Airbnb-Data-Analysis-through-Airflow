{{ config(materialized='table') }}

select
  trim(lower("LGA_NAME"))    as lga_name,
  trim(lower("SUBURB_NAME")) as suburb_name,
  source_file,
  load_ts
from {{ source('bronze', 'nsw_lga_suburb_raw') }}