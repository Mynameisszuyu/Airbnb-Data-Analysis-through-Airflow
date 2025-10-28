{{ config(materialized='view') }}

-- Grain: host_neighbourhood_lga x month
-- Map host_neighbourhood -> LGA via suburb table; fall back to listing_neighbourhood (an LGA)

-- 0) A clean suburb↔LGA lookup with normalized keys
with suburb_norm as (
  select
    trim(lower(suburb_name))                                          as suburb_name,
    trim(lower(lga_name))                                             as lga_name,
    lower(regexp_replace(trim(suburb_name), '[^a-z0-9 ]', '', 'g'))   as suburb_norm,
    lower(regexp_replace(trim(lga_name),    '[^a-z0-9 ]', '', 'g'))   as lga_norm
  from {{ ref('dim_suburb') }}
),

-- 1) Host monthly revenue + a candidate LGA from listings for that host-month
host_month as (
  select
    f.month_date::date                                            as month_date,
    f.host_id,
    sum(f.estimated_revenue)::numeric                             as host_month_revenue,
    -- pick a deterministic candidate LGA from the month's listings 
    min(trim(lower(f.listing_neighbourhood)))                     as lga_guess_from_listings_raw,
    lower(regexp_replace(min(trim(lower(f.listing_neighbourhood))),
                         '[^a-z0-9 ]', '', 'g'))                  as lga_guess_norm
  from {{ ref('fact_listing_monthly') }} f
  group by 1,2
),

-- 2) Monthly windows from host snapshot so month_date will fall inside
host_win as (
  select
    h.host_id,
    h.host_neighbourhood,
    h.host_is_superhost,
    date_trunc('month', h.updated_at)::date                                as eff_from,
    lead(date_trunc('month', h.updated_at)::date)
      over (partition by h.host_id order by h.updated_at)                  as eff_to
  from {{ ref('dim_host') }} h
),

-- 3) Bring host attributes "as of" the month (using monthly eff_from/eff_to)
host_asof as (
  select
    m.month_date,
    m.host_id,
    m.host_month_revenue,
    hw.host_neighbourhood,
    hw.host_is_superhost,
    lower(regexp_replace(trim(hw.host_neighbourhood), '[^a-z0-9 ]', '', 'g')) as host_neigh_norm,
    m.lga_guess_norm
  from host_month m
  join host_win hw
    on hw.host_id = m.host_id
   and m.month_date >= hw.eff_from
   and m.month_date <  coalesce(hw.eff_to, date '9999-12-31')
),

-- 4) First try suburb match; if not, try LGA-name match from listings
mapped as (
  select
    ha.month_date,
    ha.host_id,
    ha.host_month_revenue,
    coalesce(s1.lga_name, s2.lga_name) as host_neighbourhood_lga
  from host_asof ha
  left join suburb_norm s1
    on ha.host_neigh_norm = s1.suburb_norm          -- suburb match
  left join suburb_norm s2
    on s2.lga_norm = ha.lga_guess_norm              -- fallback: listing LGA
)

-- 5) Final agg
select
  host_neighbourhood_lga,
  month_date,
  count(distinct host_id)                                       as distinct_hosts,
  sum(host_month_revenue)::numeric                              as total_estimated_revenue,
  (sum(host_month_revenue)::numeric / nullif(count(distinct host_id), 0))
                                                                as estimated_revenue_per_host
from mapped
where host_neighbourhood_lga is not null
group by 1,2
order by 1,2