select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select has_salary
from "job_market"."main_marts"."mart_job_offers"
where has_salary is null



      
    ) dbt_internal_test