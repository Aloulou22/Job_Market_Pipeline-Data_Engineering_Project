
  
  create view "job_market"."main_staging"."stg_adzuna__dbt_tmp" as (
    -- stg_adzuna.sql
-- Staging model: reads raw Adzuna Parquet files from MinIO, applies first-pass cleaning.
--
-- Business transformation #1: DEDUPLICATION
--   The same job offer can appear multiple times in the raw lake because:
--   - We search 5 different keywords, and one offer may match several
--   - The DAG runs daily, so yesterday's offers re-appear today
--   ROW_NUMBER() partitioned by offer_id keeps only the most recent fetch.
--
-- Business transformation #2: LOCATION NORMALIZATION
--   Adzuna gives "Paris, Île-de-France" or "Lyon, Auvergne-Rhône-Alpes".
--   We split on ", " to extract the city separately for dashboard filtering.
--
-- Business transformation #3: CONTRACT TYPE STANDARDIZATION
--   Adzuna returns English values: "permanent", "contract", "part_time".
--   We map these to French labels consistent with Remotive data.

with raw as (

    select *
    from read_parquet('s3://jobs-raw/**/batch_*.parquet')
    where source = 'adzuna'

),

deduplicated as (

    select *,
        row_number() over (
            partition by offer_id
            order by fetched_at desc
        ) as row_num
    from raw

),

cleaned as (

    select
        offer_id,
        source,
        trim(title)                                         as title,
        nullif(trim(company), '')                           as company,
        location_raw,
        
        -- Location normalization
        case
            when location_raw like '%, %'
                then trim(split_part(location_raw, ', ', 1))
            else trim(location_raw)
        end                                                 as location_city,
        
        case
            when location_raw like '%, %'
                then trim(split_part(location_raw, ', ', 2))
            else null
        end                                                 as location_region,
        
        -- Contract type standardization
        case lower(trim(contract_type))
            when 'permanent'  then 'CDI'
            when 'contract'   then 'CDD / Freelance'
            when 'part_time'  then 'Temps partiel'
            when 'internship' then 'Stage'
            else coalesce(nullif(trim(contract_type), ''), 'Non précisé')
        end                                                 as contract_type,
        
        trim(description)                                   as description,
        nullif(trim(salary_raw), '')                        as salary_raw,
        
        -- Tags from the producer
        tags,
        
        -- Dates
        try_cast(published_at as timestamp)                 as published_at,
        try_cast(fetched_at  as timestamp)                  as fetched_at,
        
        -- Metadata
        search_keyword,
        url

    from deduplicated
    where row_num = 1
      and title is not null
      and title != ''

)

select * from cleaned
  );
