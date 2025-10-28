--a)
WITH max_month AS (
    SELECT MAX(month_date) AS max_month_date
    FROM gold.dm_host_neighbourhood
),
lga_revenue AS (
    SELECT
        dhn.host_neighbourhood_lga AS lga_name,
        SUM(dhn.total_estimated_revenue) AS total_revenue,
        SUM(dhn.distinct_hosts)         AS total_hosts,
        SUM(dhn.total_estimated_revenue) /
          NULLIF(SUM(dhn.distinct_hosts), 0) AS revenue_per_active_listing
    FROM gold.dm_host_neighbourhood AS dhn,
         max_month mm
    WHERE dhn.month_date >= mm.max_month_date - INTERVAL '12 months'
    GROUP BY dhn.host_neighbourhood_lga
),
ranked_lgas AS (
    SELECT
        lga_name,
        revenue_per_active_listing,
        ROW_NUMBER() OVER (ORDER BY revenue_per_active_listing DESC) AS rn_desc,
        ROW_NUMBER() OVER (ORDER BY revenue_per_active_listing ASC)  AS rn_asc
    FROM lga_revenue
)
SELECT
    CASE WHEN rn_desc <= 3 THEN 'Top 3' ELSE 'Bottom 3' END AS group_name,
    COUNT(*)                                                AS lga_count,
    AVG(c."Median_age_persons"::numeric)                   AS avg_median_age,
    AVG(c."Average_household_size"::numeric)               AS avg_household_size,
    AVG(lr.revenue_per_active_listing)                     AS avg_revenue_per_active_listing
FROM ranked_lgas AS lr
JOIN gold.dim_lga AS dl
  ON lr.lga_name = dl.lga_name
JOIN silver.stg_census_g02 AS c
  ON c."LGA_CODE_2016" = CONCAT('LGA', dl.lga_code)
WHERE rn_desc <= 3 OR rn_asc <= 3
GROUP BY group_name;



-- b) 
--Compute revenue per active host for each LGA
WITH max_month AS (
    SELECT MAX(month_date) AS max_month_date
    FROM gold.dm_host_neighbourhood
),
lga_revenue AS (
    SELECT
        dhn.host_neighbourhood_lga AS lga_name,
        SUM(dhn.total_estimated_revenue) /
          NULLIF(SUM(dhn.distinct_hosts), 0) AS revenue_per_active_listing
    FROM gold.dm_host_neighbourhood AS dhn
    JOIN max_month mm ON TRUE
    WHERE dhn.month_date >= mm.max_month_date - INTERVAL '12 months'
    GROUP BY dhn.host_neighbourhood_lga
)
SELECT
    corr(c."Median_age_persons"::numeric, lr.revenue_per_active_listing) AS corr_median_age_revenue
FROM lga_revenue AS lr
JOIN gold.dim_lga AS dl     ON lr.lga_name = dl.lga_name
JOIN silver.stg_census_g02 AS c
  ON c."LGA_CODE_2016" = CONCAT('LGA', dl.lga_code);



-- c)
-- Identify the last month in the dm_listing_neighbourhood data
--  Find last available month in the fact table
WITH max_month AS (
    SELECT MAX(month_date) AS max_month_date
    FROM gold.fact_listing_monthly
),
--  Aggregate revenue per listing for each neighbourhood
neighbourhood_rev AS (
    SELECT
        flm.listing_neighbourhood,
        SUM(flm.estimated_revenue)                   AS total_revenue,
        COUNT(DISTINCT flm.listing_id)               AS total_listings,
        SUM(flm.estimated_revenue) /
          NULLIF(COUNT(DISTINCT flm.listing_id), 0) AS revenue_per_active_listing
    FROM gold.fact_listing_monthly flm
    CROSS JOIN max_month mm
    WHERE flm.month_date >= mm.max_month_date - INTERVAL '12 months'
    GROUP BY flm.listing_neighbourhood
),
--  Pick the top 5 neighbourhoods by revenue per active listing
top_neighbourhoods AS (
    SELECT listing_neighbourhood
    FROM neighbourhood_rev
    ORDER BY revenue_per_active_listing DESC
    LIMIT 5
),
--  Summarise stays by property type/room type/accommodates for the top neighbourhoods
stays_by_type AS (
    SELECT
        flm.listing_neighbourhood,
        dl.property_type,
        dl.room_type,
        dl.accommodates,
        SUM(flm.number_of_stays) AS total_stays
    FROM gold.fact_listing_monthly flm
    JOIN gold.dim_listing dl
      ON flm.listing_id = dl.listing_id
    JOIN top_neighbourhoods tn
      ON flm.listing_neighbourhood = tn.listing_neighbourhood
    CROSS JOIN max_month mm
    WHERE flm.month_date >= mm.max_month_date - INTERVAL '12 months'
    GROUP BY
        flm.listing_neighbourhood,
        dl.property_type,
        dl.room_type,
        dl.accommodates
),
--  Rank the combinations within each neighbourhood by number of stays
ranked_types AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY listing_neighbourhood
            ORDER BY total_stays DESC
        ) AS rn
    FROM stays_by_type
)
--  Return the best combination for each of the top 5 neighbourhoods
SELECT
    listing_neighbourhood,
    property_type,
    room_type,
    accommodates,
    total_stays
FROM ranked_types
WHERE rn = 1;




-- d)
-- Count how many LGAs each host operates in
WITH mapped_listings AS (
  SELECT
    dl.host_id,
    dl.listing_id,
    lga.lga_code
  FROM gold.dim_listing AS dl
  JOIN gold.dim_suburb AS ds
    ON LOWER(dl.listing_neighbourhood) = LOWER(ds.suburb_name)
  JOIN gold.dim_lga AS lga
    ON ds.lga_name = lga.lga_name
),
host_lga_counts AS (
  SELECT
    host_id,
    COUNT(listing_id)                          AS total_listings,     -- only mapped listings
    COUNT(DISTINCT lga_code)                   AS distinct_lgas
  FROM mapped_listings
  GROUP BY host_id
),
summary AS (
  SELECT
    CASE WHEN distinct_lgas = 1 THEN 'Concentrated in one LGA'
         ELSE 'Distributed across multiple LGAs' END AS distribution,
    COUNT(*) AS host_count
  FROM host_lga_counts
  WHERE total_listings > 1 ---for hosts with multiple listings
  GROUP BY distribution
)
SELECT
  distribution,
  host_count,
  ROUND(host_count::numeric * 100 / SUM(host_count) OVER (), 2) AS pct_of_multi_listing_hosts
FROM summary
ORDER BY host_count DESC;




-- e)
WITH max_month AS (
  SELECT MAX(month_date) AS max_month_date
  FROM gold.fact_listing_monthly
),
-- Hosts with exactly one listing (lifetime)
single_listing_hosts AS (
  SELECT host_id, MIN(listing_id) AS listing_id
  FROM gold.dim_listing
  GROUP BY host_id
  HAVING COUNT(*) = 1
),
-- Map that listing to an LGA via suburb
host_lga AS (
  SELECT
    slh.host_id,
    lga.lga_code,
    lga.lga_name
  FROM single_listing_hosts slh
  JOIN gold.dim_listing dl
    ON dl.listing_id = slh.listing_id
  JOIN gold.dim_suburb ds
    ON LOWER(dl.listing_neighbourhood) = LOWER(ds.suburb_name)
  JOIN gold.dim_lga lga
    ON ds.lga_name = lga.lga_name
),
-- Revenue per host over the latest 12 months
host_revenue AS (
  SELECT
    f.host_id,
    SUM(f.estimated_revenue) AS revenue_last_12m
  FROM gold.fact_listing_monthly f
  CROSS JOIN max_month mm
  WHERE f.month_date >= mm.max_month_date - INTERVAL '12 months'
  GROUP BY f.host_id
),
-- Combine revenue + LGA + annualised mortgage from Census
host_eval AS (
  SELECT
    hl.host_id,
    hl.lga_code,
    hl.lga_name,
    COALESCE(hr.revenue_last_12m, 0) AS revenue_last_12m,
    (c."Median_mortgage_repay_monthly"::numeric * 12) AS annual_mortgage
  FROM host_lga hl
  LEFT JOIN host_revenue hr
    ON hr.host_id = hl.host_id
  JOIN silver.stg_census_g02 c
    ON c."LGA_CODE_2016" = CONCAT('LGA', hl.lga_code)
)
SELECT
  lga_name,
  COUNT(*) AS total_single_listing_hosts,
  SUM(CASE WHEN revenue_last_12m >= annual_mortgage THEN 1 ELSE 0 END) AS hosts_covering_mortgage,
  ROUND(
    100.0 * SUM(CASE WHEN revenue_last_12m >= annual_mortgage THEN 1 ELSE 0 END)::numeric
    / NULLIF(COUNT(*), 0), 2
  ) AS pct_covering_mortgage
FROM host_eval
GROUP BY lga_name
ORDER BY pct_covering_mortgage DESC;

