select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select offer_id
from "job_market"."main_marts"."mart_job_offers"
where offer_id is null



      
    ) dbt_internal_test