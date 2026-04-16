select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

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



      
    ) dbt_internal_test