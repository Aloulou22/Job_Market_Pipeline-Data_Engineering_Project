select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select location_zone
from "job_market"."main_staging"."stg_remotive"
where location_zone is null



      
    ) dbt_internal_test