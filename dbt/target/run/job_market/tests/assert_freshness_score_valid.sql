select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      -- tests/assert_freshness_score_valid.sql
-- Custom data quality test: freshness_score must be exactly 1, 2, 3, 4, or 5.
-- An out-of-range score means the CASE logic in mart_job_offers has a bug.
-- dbt tests pass when this query returns 0 rows.

select
    offer_id,
    freshness_score,
    published_at
from "job_market"."main_marts"."mart_job_offers"
where freshness_score not between 1 and 5
   or freshness_score is null
      
    ) dbt_internal_test