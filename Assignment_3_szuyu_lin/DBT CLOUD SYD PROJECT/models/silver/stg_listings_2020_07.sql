{{ config(materialized='table') }}

{% set cols = adapter.get_columns_in_relation(source('bronze','listings_05_2020_raw')) %}

select
  "LISTING_ID"::bigint  as listing_id,
  "HOST_ID"::bigint     as host_id,

  nullif("LISTING_NEIGHBOURHOOD",'') as listing_neighbourhood,
  nullif("HOST_NEIGHBOURHOOD",'')    as host_neighbourhood,

  nullif("PROPERTY_TYPE",'')         as property_type,
  nullif("ROOM_TYPE",'')             as room_type,
  nullif("ACCOMMODATES",'')::int     as accommodates,

  {{ to_bool('"HOST_IS_SUPERHOST"') }}       as host_is_superhost,

  {{ parse_price('"PRICE"') }}               as price,

  nullif("HAS_AVAILABILITY",'')         as has_availability,
  nullif("AVAILABILITY_30",'')::int          as availability_30,
  nullif("REVIEW_SCORES_RATING",'')::numeric as review_scores_rating,

  nullif("SCRAPED_DATE", '')::timestamp         as updated_at,

  source_file,
  load_ts
from {{ source('bronze','listings_07_2020_raw') }}
