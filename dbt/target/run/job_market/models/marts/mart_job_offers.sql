
  
    
    

    create  table
      "job_market"."main_marts"."mart_job_offers__dbt_tmp"
  
    as (
      -- mart_job_offers.sql
-- Final unified table: merges Adzuna + Remotive into one clean dataset.
-- Materialized as a TABLE (not a view) so the dashboard queries are fast.
--
-- This is the main table queried by:
--   - The Streamlit dashboard (job listings page)
--   - The FastAPI /jobs endpoint
--
-- Business transformation #5: FRESHNESS SCORING
--   Adds a "freshness_score" (1-5) based on how old the offer is.
--   Used in the dashboard to highlight recent opportunities.
--
-- Business transformation #6: CROSS-SOURCE DEDUPLICATION
--   An offer from Adzuna and one from Remotive could be the same job
--   if the company posted on both platforms.
--   We detect this by matching on (company, title) similarity.
--   Preference: keep Adzuna (has salary data) over Remotive.

with adzuna as (

    -- Pull from staging model (already cleaned + deduplicated per source)
    select
        offer_id,
        source,
        title,
        company,
        location_raw,
        location_city,
        location_region,
        null::varchar           as location_zone,   -- Adzuna has city/region, not zone
        contract_type,
        description,
        salary_raw,
        --salary_min,
        --salary_max,
        tags,
        --category,
        published_at,
        fetched_at,
        search_keyword,
        url
    from "job_market"."main_staging"."stg_adzuna"

),

remotive as (

    select
        offer_id,
        source,
        title,
        company,
        location_raw,
        null::varchar           as location_city,   -- Remotive is remote, no city
        null::varchar           as location_region,
        location_zone,
        contract_type,
        description,
        salary_raw,
        --salary_min,
        --salary_max,
        tags,
        --category,
        published_at,
        fetched_at,
        search_keyword,
        url
    from "job_market"."main_staging"."stg_remotive"

),

-- Business transformation #6: Cross-source deduplication
-- Mark Remotive offers that appear to be duplicates of Adzuna offers.
-- Match criterion: same company name AND very similar title (within 5 chars length diff).
-- Imperfect but practical — a proper fuzzy match would require pg_trgm or a Python step.
remotive_deduped as (

    select r.*
    from remotive r
    where not exists (
        select 1
        from adzuna a
        where lower(a.company)  = lower(r.company)
          and abs(length(a.title) - length(r.title)) < 5
          and lower(a.title) like '%' || split_part(lower(r.title), ' ', 1) || '%'
    )

),

combined as (

    select * from adzuna
    union all
    select * from remotive_deduped

),

enriched as (

    select
        *,

        -- Business transformation #5: Freshness score
        -- Scores how recent the offer is, for dashboard sorting/highlighting
        -- 5 = posted today, 1 = posted 3+ weeks ago
        case
            when published_at >= current_timestamp - interval '1 day'   then 5
            when published_at >= current_timestamp - interval '3 days'  then 4
            when published_at >= current_timestamp - interval '7 days'  then 3
            when published_at >= current_timestamp - interval '14 days' then 2
            else 1
        end                                                             as freshness_score,

        -- Days since publication (useful for filtering "last 7 days")
        datediff('day', published_at, current_timestamp)                as days_since_posted,

        -- Has salary data? (boolean for dashboard filter)
        (salary_raw is not null)              as has_salary,

        -- Tag count: proxy for offer richness
        coalesce(array_length(tags), 0)                                 as tag_count,

        -- Ingestion date (for partitioned queries in dashboard)
        cast(fetched_at as date)                                        as ingestion_date

    from combined

)

select * from enriched
    );
  
  