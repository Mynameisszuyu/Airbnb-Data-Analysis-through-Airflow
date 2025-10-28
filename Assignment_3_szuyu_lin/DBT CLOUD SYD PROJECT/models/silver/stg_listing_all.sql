{{ config(materialized='table', schema='silver', alias='stg_listings_all') }}

{{ dbt_utils.union_relations(
  relations=[
    ref('stg_listings_2020_05'),
    ref('stg_listings_2020_06'),
    ref('stg_listings_2020_07'),
    ref('stg_listings_2020_08'),
    ref('stg_listings_2020_09'),
    ref('stg_listings_2020_10'),
    ref('stg_listings_2020_11'),
    ref('stg_listings_2020_12'),
    ref('stg_listings_2021_01'),
    ref('stg_listings_2021_02'),
    ref('stg_listings_2021_03'),
    ref('stg_listings_2021_04')
  ],
  include=[
    'listing_id','host_id','listing_neighbourhood','host_neighbourhood','has_availability',
    'property_type','room_type','accommodates','host_is_superhost','price','availability_30',
    'review_scores_rating','updated_at','source_file','load_ts'
  ]
) }}
