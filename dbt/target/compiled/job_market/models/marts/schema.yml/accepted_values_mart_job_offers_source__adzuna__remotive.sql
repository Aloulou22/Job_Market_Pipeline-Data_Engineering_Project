
    
    

with all_values as (

    select
        source as value_field,
        count(*) as n_records

    from "job_market"."main_marts"."mart_job_offers"
    group by source

)

select *
from all_values
where value_field not in (
    'adzuna','remotive'
)


