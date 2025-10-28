{% snapshot snp_listings %}
{{
  config(
    target_schema = 'silver',
    unique_key    = 'listing_id',
    strategy      = 'timestamp',
    updated_at    = var('listings_updated_at_col', 'updated_at'),
    invalidate_hard_deletes = true
  )
}}
select
  listing_id,
  host_id,
  listing_neighbourhood,
  host_neighbourhood,
  property_type,
  room_type,
  accommodates,
  host_is_superhost,
  price,
  has_availability,              -- <— pass-through
  availability_30,
  review_scores_rating,
  updated_at
from {{ ref('listings_conformed') }}
{% endsnapshot %}