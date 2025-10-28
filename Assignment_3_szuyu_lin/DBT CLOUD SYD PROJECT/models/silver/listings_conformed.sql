{{ config(materialized='table') }}

select
  listing_id,
  host_id,
  listing_neighbourhood,
  host_neighbourhood,
  has_availability,
  property_type,
  room_type,
  accommodates,
  host_is_superhost,
  price,
  availability_30,
  review_scores_rating,
  updated_at,
  source_file,
  load_ts
from {{ ref('stg_listings_all') }}