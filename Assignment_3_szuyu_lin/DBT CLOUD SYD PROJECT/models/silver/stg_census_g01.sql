{{ config(materialized='table') }}

select *
from {{ source('bronze', 'census_g01_raw') }}