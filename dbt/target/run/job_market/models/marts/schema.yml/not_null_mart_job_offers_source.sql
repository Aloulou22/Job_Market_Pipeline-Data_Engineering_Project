select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select source
from "job_market"."main_marts"."mart_job_offers"
where source is null



      
    ) dbt_internal_test