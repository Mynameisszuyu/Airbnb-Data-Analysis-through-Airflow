{{ config(materialized='table') }}

with base as (
  select
    listing_id,
    host_id,
    listing_neighbourhood,
    has_availability,
    price::numeric                as price,
    availability_30::int          as availability_30,
    {{ to_bool('host_is_superhost') }} as host_is_superhost,
    review_scores_rating::numeric as review_scores_rating,

    
    date_trunc('month', updated_at)::date as month_date,

    updated_at
  from {{ ref('listings_conformed') }}
  where listing_id is not null
),
last_in_month as (
  select
    *,
    row_number() over (
      partition by listing_id, month_date
      order by updated_at desc nulls last
    ) as rn
  from base
),
picked as (
  select *
  from last_in_month
  where rn = 1
),
final as (
  select
    -- Grain
    month_date,
    updated_at,
    listing_id,

    -- Joins to dims
    host_id,
    listing_neighbourhood,

    -- Business metrics
    
    COALESCE( lower(has_availability) IN ('t','true','1','y'), false ) AS is_active,

    price,

    -- Number of stays in the month = 30 - availability_30 (never negative)
    greatest(0, 30 - coalesce(availability_30, 30)) as number_of_stays,

    -- Estimated revenue per listing per month
    (greatest(0, 30 - coalesce(availability_30, 30)) * coalesce(price, 0))::numeric
      as estimated_revenue,

    -- Useful supporting metrics
    host_is_superhost,
    review_scores_rating
  from picked
)
select * from final
