{{ config(materialized='table') }}

-- one row per LGA code
select
  lga_code,
  min(lga_name) as lga_name
from {{ ref('stg_lga_code') }}
group by 1
order by 1