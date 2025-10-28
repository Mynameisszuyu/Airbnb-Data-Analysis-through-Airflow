{{ config(materialized='table') }}

select
  trim(lower(suburb_name))            as suburb_name,
  trim(lga_name)                      as lga_name
from {{ ref('stg_lga_suburb') }}
where nullif(suburb_name,'') is not null
group by 1,2
order by 1,2