{{ config(materialized='table') }}

select distinct
  trim(lower("LGA_CODE")) as lga_code,
  trim(lower("LGA_NAME")) as lga_name
from {{ source('bronze','nsw_lga_code_raw') }}
where nullif(trim("LGA_CODE"), '') is not null
