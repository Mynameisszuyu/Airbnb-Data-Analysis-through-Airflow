{{ config(materialized='table') }}

select
  listing_id,
  host_id,
  listing_neighbourhood,
  host_neighbourhood,
  property_type,
  room_type,
  accommodates,
  host_is_superhost,
  price::numeric                               as price,
  has_availability, 
  availability_30,
  review_scores_rating,
  updated_at,
  -- SCD2 window columns from the snapshot
  dbt_valid_from                               as valid_from,
  coalesce(dbt_valid_to, '9999-12-31'::timestamp) as valid_to,
  (dbt_valid_to is null)                       as is_current
from {{ ref('snp_listings') }}