select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

with all_values as (

    select
        location_zone as value_field,
        count(*) as n_records

    from "job_market"."main_staging"."stg_remotive"
    group by location_zone

)

select *
from all_values
where value_field not in (
    'Worldwide','Europe','Americas','Other'
)



      
    ) dbt_internal_test