
    
    

with all_values as (

    select
        stat_type as value_field,
        count(*) as n_records

    from "job_market"."main_marts"."mart_job_stats"
    group by stat_type

)

select *
from all_values
where value_field not in (
    'tech','city','zone','contract','daily_volume'
)


