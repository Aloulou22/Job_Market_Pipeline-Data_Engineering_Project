
    
    

with all_values as (

    select
        source as value_field,
        count(*) as n_records

    from "job_market"."main_staging"."stg_remotive"
    group by source

)

select *
from all_values
where value_field not in (
    'remotive'
)


