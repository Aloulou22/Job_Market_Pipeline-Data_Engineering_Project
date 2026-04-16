select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      -- tests/assert_both_sources_present.sql
-- Custom data quality test: mart_job_offers must contain rows from BOTH sources.
-- If this returns any rows, one source failed completely (producer crashed, API down).
-- dbt tests pass when this query returns 0 rows.

with source_counts as (
    select
        source,
        count(*) as cnt
    from "job_market"."main_marts"."mart_job_offers"
    group by source
),

expected_sources as (
    -- We expect exactly these two sources
    select 'adzuna'   as source
    union all
    select 'remotive' as source
)

select e.source
from expected_sources e
left join source_counts s on e.source = s.source
where s.source is null      -- source completely missing
   or s.cnt = 0             -- source present but zero rows
      
    ) dbt_internal_test