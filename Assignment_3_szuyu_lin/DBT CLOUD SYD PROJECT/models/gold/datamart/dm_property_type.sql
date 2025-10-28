{{ config(materialized='view') }}

-- Grain: property_type × room_type × accommodates × month_date
-- Dimensions aligned monthly (SCD2 windows). is_active is derived from the fact table (boolean)

with
-- 1) Dimension: monthly-effective windows per listing
dim_listing_win as (
  select
    l.listing_id,
    l.property_type,
    l.room_type,
    l.accommodates,
    date_trunc('month', l.updated_at)::date as eff_from,
    lead(date_trunc('month', l.updated_at)::date)
      over (partition by l.listing_id order by l.updated_at) as eff_to
  from {{ ref('dim_listing') }} l
),

-- 2) Dimension: monthly-effective windows per host
dim_host_win as (
  select
    h.host_id,
    h.host_is_superhost,
    date_trunc('month', h.updated_at)::date as eff_from,
    lead(date_trunc('month', h.updated_at)::date)
      over (partition by h.host_id order by h.updated_at) as eff_to
  from {{ ref('dim_host') }} h
),

-- 3) Fact + dimension window alignment (SCD2 by month)
base as (
  select
    f.month_date::date                                        as month_date,
    f.listing_id,
    f.host_id,
    f.price::numeric                                          as price,
    f.number_of_stays,
    f.estimated_revenue::numeric                              as estimated_revenue,

    /* Normalize is_active to boolean; treat unexpected values as false (change to NULL if preferred) */
    coalesce(
      case
        when lower(cast(f.is_active as text)) in ('t','true','1','yes','y')  then true
        when lower(cast(f.is_active as text)) in ('f','false','0','no','n')  then false
        else null
      end,
      false
    )                                                         as is_active,

    f.review_scores_rating,
    dl.property_type,
    dl.room_type,
    dl.accommodates,
    dh.host_is_superhost
  from {{ ref('fact_listing_monthly') }} f
  join dim_listing_win dl
    on dl.listing_id = f.listing_id
   and f.month_date::date >= dl.eff_from
   and f.month_date::date <  coalesce(dl.eff_to, date '9999-12-31')
  join dim_host_win dh
    on dh.host_id = f.host_id
   and f.month_date::date >= dh.eff_from
   and f.month_date::date <  coalesce(dh.eff_to, date '9999-12-31')
),

-- 4) Aggregate at the grain + metrics (use explicit `= true` to avoid dialect differences)
agg as (
  select
    property_type,
    room_type,
    accommodates,
    month_date,

    count(distinct listing_id)                                                     as total_listings,
    count(distinct listing_id) filter (where is_active = true)                     as active_listings,
    count(distinct listing_id) filter (where is_active = false)                    as inactive_listings,
    count(distinct host_id)                                                        as distinct_hosts,

    (100.0 * count(distinct listing_id) filter (where is_active = true)
      / nullif(count(distinct listing_id), 0))::numeric(12,4)                      as active_listings_rate,

    (100.0 * count(distinct host_id) filter (where host_is_superhost = true)
      / nullif(count(distinct host_id), 0))::numeric(12,4)                         as superhost_rate,

    min(price)  filter (where is_active = true)                                    as min_price_active,
    max(price)  filter (where is_active = true)                                    as max_price_active,
    avg(price)  filter (where is_active = true)                                    as avg_price_active,
    percentile_cont(0.5) within group (order by price)
      filter (where is_active = true)                                              as median_price_active,

    avg(review_scores_rating) filter (where is_active = true)                      as avg_review_scores_rating_active,
    sum(number_of_stays)       filter (where is_active = true)                     as total_number_of_stays,
    avg(estimated_revenue)     filter (where is_active = true)                     as avg_estimated_revenue_per_active_listing
  from base
  group by 1,2,3,4
),

-- 5) MoM deltas; use nullif to avoid division by zero
final as (
  select
    property_type,
    room_type,
    accommodates,
    month_date,

    total_listings,
    active_listings,
    inactive_listings,
    distinct_hosts,

    active_listings_rate,
    superhost_rate,

    min_price_active,
    max_price_active,
    median_price_active,
    avg_price_active,

    avg_review_scores_rating_active,
    total_number_of_stays,
    avg_estimated_revenue_per_active_listing,

    (
      100.0 * (
        active_listings
        - lag(active_listings) over (
            partition by property_type, room_type, accommodates
            order by month_date
          )
      ) / nullif(
            lag(active_listings) over (
              partition by property_type, room_type, accommodates
              order by month_date
            ), 0
          )
    )::numeric(12,4)                                                                as pct_change_active_listings,

    (
      100.0 * (
        inactive_listings
        - lag(inactive_listings) over (
            partition by property_type, room_type, accommodates
            order by month_date
          )
      ) / nullif(
            lag(inactive_listings) over (
              partition by property_type, room_type, accommodates
              order by month_date
            ), 0
          )
    )::numeric(12,4)                                                                as pct_change_inactive_listings
  from agg
)

select *
from final
order by property_type, room_type, accommodates, month_date
