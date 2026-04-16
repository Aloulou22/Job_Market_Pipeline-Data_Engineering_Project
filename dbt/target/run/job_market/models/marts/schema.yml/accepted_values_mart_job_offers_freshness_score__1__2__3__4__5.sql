select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

with all_values as (

    select
        freshness_score as value_field,
        count(*) as n_records

    from "job_market"."main_marts"."mart_job_offers"
    group by freshness_score

)

select *
from all_values
where value_field not in (
    '1','2','3','4','5'
)



      
    ) dbt_internal_test