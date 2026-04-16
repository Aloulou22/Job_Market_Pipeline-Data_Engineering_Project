select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      -- tests/assert_no_future_dates.sql
-- Custom data quality test: published_at must not be in the future.
-- A future date means a parsing error or a bad value from the API.
-- dbt tests pass when this query returns 0 rows.

select
    offer_id,
    source,
    title,
    published_at
from "job_market"."main_marts"."mart_job_offers"
where published_at > current_timestamp + interval '1 day'
  -- Allow 1 day buffer for timezone differences between API and our server
      
    ) dbt_internal_test