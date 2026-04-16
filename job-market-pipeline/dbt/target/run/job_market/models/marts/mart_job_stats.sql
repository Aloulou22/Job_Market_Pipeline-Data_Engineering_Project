
  
    
    

    create  table
      "job_market"."main_marts"."mart_job_stats__dbt_tmp"
  
    as (
      -- mart_job_stats.sql
-- Pre-aggregated statistics table for the dashboard charts.
-- Materialized as TABLE so chart queries are instant (< 100ms).
--
-- Why pre-aggregate instead of computing in Streamlit?
--   - DuckDB runs aggregations in microseconds, but dashboard Python code
--     running GROUP BY on 10,000 rows is slower and harder to maintain.
--   - Separates concerns: dbt handles analytics, Streamlit handles display.
--
-- This model feeds:
--   - "Jobs by technology" bar chart
--   - "Jobs by location" map/bar chart
--   - "Jobs by contract type" pie chart
--   - "Salary distribution" histogram
--   - "Volume over time" line chart

-- ── 1. Jobs per technology tag ─────────────────────────────────────────────
-- unnest(tags) expands ["python","spark"] into one row per tag,
-- then we COUNT and GROUP to get how many offers mention each technology.



with offers as (
    select * from "job_market"."main_marts"."mart_job_offers"
),

-- Unnest tags array into one row per (offer_id, tag) pair
tags_unnested as (

    select
        offer_id,
        source,
        published_at,
        unnest(tags) as tag
    from offers
    where array_length(tags) > 0

),

stats_by_tech as (

    select
        'tech'                      as stat_type,
        lower(trim(tag))            as dimension,     -- e.g. "python", "spark"
        source,
        count(distinct offer_id)    as offer_count,
        --null::double                as avg_salary_min,
        --null::double                as avg_salary_max,
        null::date                  as stat_date
    from tags_unnested
    where length(trim(tag)) > 1    -- exclude single-char noise
    group by lower(trim(tag)), source

),

-- ── 2. Jobs per location city (Adzuna only) ────────────────────────────────
stats_by_city as (

    select
        'city'                      as stat_type,
        coalesce(location_city, 'Non précisé') as dimension,
        source,
        count(distinct offer_id)    as offer_count,
        --avg(salary_min)             as avg_salary_min,
        --avg(salary_max)             as avg_salary_max,
        null::date                  as stat_date
    from offers
    where source = 'adzuna'
    group by location_city, source

),

-- ── 3. Jobs per location zone (Remotive only) ──────────────────────────────
stats_by_zone as (

    select
        'zone'                      as stat_type,
        coalesce(location_zone, 'Other') as dimension,
        source,
        count(distinct offer_id)    as offer_count,
        --null::double                as avg_salary_min,
        --null::double                as avg_salary_max,
        null::date                  as stat_date
    from offers
    where source = 'remotive'
    group by location_zone, source

),

-- ── 4. Jobs per contract type ──────────────────────────────────────────────
stats_by_contract as (

    select
        'contract'                  as stat_type,
        contract_type               as dimension,
        source,
        count(distinct offer_id)    as offer_count,
        --avg(salary_min)             as avg_salary_min,
        --avg(salary_max)             as avg_salary_max,
        null::date                  as stat_date
    from offers
    group by contract_type, source

),

-- ── 5. Daily ingestion volume (trend line) ─────────────────────────────────
stats_by_date as (

    select
        'daily_volume'              as stat_type,
        'all'                       as dimension,
        source,
        count(distinct offer_id)    as offer_count,
        --null::double                as avg_salary_min,
        --null::double                as avg_salary_max,
        ingestion_date              as stat_date
    from offers
    group by ingestion_date, source

),

-- ── Union all stat types into one table ───────────────────────────────────
-- Single table makes the dashboard simpler: one query with WHERE stat_type = '...'
all_stats as (

    select * from stats_by_tech
    union all
    select * from stats_by_city
    union all
    select * from stats_by_zone
    union all
    select * from stats_by_contract
    union all
    select * from stats_by_date

)

select
    stat_type,
    dimension,
    source,
    offer_count,
    --round(avg_salary_min, 0)    as avg_salary_min,
    --round(avg_salary_max, 0)    as avg_salary_max,
    stat_date,
    -- Rank within each stat_type (for top-N charts: top 10 technologies)
    row_number() over (
        partition by stat_type, source
        order by offer_count desc
    )                           as rank_in_type
from all_stats
    );
  
  