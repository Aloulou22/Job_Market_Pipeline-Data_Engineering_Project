
  
  create view "job_market"."main_staging"."stg_remotive__dbt_tmp" as (
    -- stg_remotive.sql
-- Staging model: reads raw Remotive Parquet files from MinIO, applies first-pass cleaning.
--
-- Remotive-specific transformations:
--   - Description is raw HTML -> strip tags with regexp_replace
--   - Tags is already a clean list -> unnest for tag-level analysis in marts
--   - Location is free-form ("Europe", "Worldwide", "USA Only") -> classify into zones
--   - Contract type uses English values different from Adzuna's

with raw as (

    select *
    from read_parquet('s3://jobs-raw/**/batch_*.parquet')
    where source = 'remotive'

),

deduplicated as (

    -- Business transformation #1: Deduplication (same logic as stg_adzuna)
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

        -- Location raw: Remotive uses free-form ("Europe", "Worldwide", "USA Only")
        location_raw,

        -- Business transformation #2: Location zone classification
        -- Groups loose location strings into clean geographic zones
        -- for dashboard filtering and aggregation
        case
            when lower(location_raw) like '%worldwide%'
              or lower(location_raw) like '%anywhere%'
              or location_raw = ''
                then 'Worldwide'
            when lower(location_raw) like '%europe%'
              or lower(location_raw) like '%france%'
              or lower(location_raw) like '%germany%'
              or lower(location_raw) like '%uk%'
              or lower(location_raw) like '%spain%'
                then 'Europe'
            when lower(location_raw) like '%usa%'
              or lower(location_raw) like '%united states%'
              or lower(location_raw) like '%america%'
              or lower(location_raw) like '%canada%'
                then 'Americas'
            when lower(location_raw) like '%asia%'
              or lower(location_raw) like '%india%'
              or lower(location_raw) like '%latam%'
                then 'Other'
            else 'Other'
        end                                                 as location_zone,

        -- For Remotive, city/region don't apply (jobs are remote)
        null::varchar                                       as location_city,
        null::varchar                                       as location_region,

        -- Business transformation #3: Contract type standardization (Remotive values)
        case lower(trim(contract_type))
            when 'full_time'   then 'CDI'
            when 'contract'    then 'CDD / Freelance'
            when 'part_time'   then 'Temps partiel'
            when 'freelance'   then 'CDD / Freelance'
            when 'internship'  then 'Stage'
            else 'Non précisé'
        end                                                 as contract_type,

        -- Business transformation #4: HTML stripping
        -- Remotive descriptions contain raw HTML tags like <p>, <ul>, <li>, <strong>
        -- regexp_replace removes all HTML tags, leaving plain text
        -- This makes the description readable in the dashboard
        trim(
            regexp_replace(
                regexp_replace(description, '<[^>]+>', ' ', 'g'),  -- remove tags
                '\s+', ' ', 'g'                                     -- collapse whitespace
            )
        )                                                   as description,

        nullif(trim(salary_raw), '')                        as salary_raw,

        -- Remotive has no salary_min/max numbers
        null::double                                        as salary_min,
        null::double                                        as salary_max,

        -- Tags: clean list already provided by Remotive
        tags,

        -- Remotive category label (e.g. "Software Development", "DevOps / Sysadmin")
        search_keyword                                      as category,

        try_cast(published_at as timestamp)                 as published_at,
        try_cast(fetched_at  as timestamp)                  as fetched_at,

        search_keyword,
        url

    from deduplicated
    where row_num = 1
      and title is not null
      and title != ''

)

select * from cleaned
  );
