select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select rank_in_type
from "job_market"."main_marts"."mart_job_stats"
where rank_in_type is null



      
    ) dbt_internal_test