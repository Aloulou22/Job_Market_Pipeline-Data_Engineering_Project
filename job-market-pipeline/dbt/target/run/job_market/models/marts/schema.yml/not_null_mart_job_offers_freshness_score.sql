select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select freshness_score
from "job_market"."main_marts"."mart_job_offers"
where freshness_score is null



      
    ) dbt_internal_test