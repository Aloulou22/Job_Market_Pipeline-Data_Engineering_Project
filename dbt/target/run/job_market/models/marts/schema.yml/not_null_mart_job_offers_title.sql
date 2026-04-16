select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select title
from "job_market"."main_marts"."mart_job_offers"
where title is null



      
    ) dbt_internal_test