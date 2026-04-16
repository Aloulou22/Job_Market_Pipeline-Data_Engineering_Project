select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

with all_values as (

    select
        contract_type as value_field,
        count(*) as n_records

    from "job_market"."main_staging"."stg_remotive"
    group by contract_type

)

select *
from all_values
where value_field not in (
    'CDI','CDD / Freelance','Stage','Temps partiel','Non précisé'
)



      
    ) dbt_internal_test