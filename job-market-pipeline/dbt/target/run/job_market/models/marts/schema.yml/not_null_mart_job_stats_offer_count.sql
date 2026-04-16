select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select offer_count
from "job_market"."main_marts"."mart_job_stats"
where offer_count is null



      
    ) dbt_internal_test