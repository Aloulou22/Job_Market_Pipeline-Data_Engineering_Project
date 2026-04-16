select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select dimension
from "job_market"."main_marts"."mart_job_stats"
where dimension is null



      
    ) dbt_internal_test