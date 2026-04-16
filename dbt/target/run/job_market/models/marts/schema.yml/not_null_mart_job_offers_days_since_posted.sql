select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select days_since_posted
from "job_market"."main_marts"."mart_job_offers"
where days_since_posted is null



      
    ) dbt_internal_test