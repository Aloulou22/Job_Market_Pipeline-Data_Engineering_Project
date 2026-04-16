select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select fetched_at
from "job_market"."main_staging"."stg_remotive"
where fetched_at is null



      
    ) dbt_internal_test