select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select published_at
from "job_market"."main_marts"."mart_job_offers"
where published_at is null



      
    ) dbt_internal_test