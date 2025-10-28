{{ config(materialized='table') }}

select trim(room_type) as room_type
from {{ ref('listings_conformed') }}
where nullif(room_type,'') is not null
group by 1
order by 1

