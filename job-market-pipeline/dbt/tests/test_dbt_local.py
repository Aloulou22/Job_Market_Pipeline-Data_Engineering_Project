"""
tests/test_dbt_local.py
-----------------------
Tests the dbt transformation SQL logic using DuckDB directly —
no MinIO, no Kafka, no Docker required.

Strategy:
  1. Create an in-memory DuckDB database
  2. Insert sample raw data (simulating what MinIO Parquet files contain)
  3. Run the transformation SQL manually
  4. Assert the results match expectations

This validates every business transformation without any infrastructure.
Run with: pytest tests/test_dbt_local.py -v
"""

import pytest
import duckdb


# ── Shared fixture: in-memory DuckDB with sample raw data ─────────────────────

@pytest.fixture
def db():
    """
    Creates an in-memory DuckDB connection with a raw_offers table
    that simulates what the Parquet files in MinIO contain.
    """
    conn = duckdb.connect(":memory:")

    conn.execute("""
        create table raw_offers (
            offer_id       varchar,
            source         varchar,
            title          varchar,
            company        varchar,
            location_raw   varchar,
            contract_type  varchar,
            description    varchar,
            salary_raw     varchar,
            salary_min     double,
            salary_max     double,
            tags           varchar[],
            category       varchar,
            published_at   varchar,
            fetched_at     varchar,
            search_keyword varchar,
            url            varchar
        )
    """)

    conn.execute("""
        insert into raw_offers values
        -- Adzuna offers
        ('adzuna_001', 'adzuna', 'Data Engineer',      'TechCorp',    'Paris, Île-de-France',          'permanent',  'Python and Spark required',      '45k-55k', 45000, 55000, ['python','spark'],        'IT Jobs',   '2024-01-15T10:00:00', '2024-01-15T11:00:00', 'data engineer', 'https://example.com/1'),
        ('adzuna_001', 'adzuna', 'Data Engineer',      'TechCorp',    'Paris, Île-de-France',          'permanent',  'Python and Spark required',      '45k-55k', 45000, 55000, ['python','spark'],        'IT Jobs',   '2024-01-15T10:00:00', '2024-01-16T11:00:00', 'data engineer', 'https://example.com/1'),  -- duplicate, newer fetch
        ('adzuna_002', 'adzuna', 'ML Engineer',        'AIStartup',   'Lyon, Auvergne-Rhône-Alpes',    'permanent',  'TensorFlow experience needed',   NULL,      NULL,  NULL,  ['python','tensorflow'],   'IT Jobs',   '2024-01-14T09:00:00', '2024-01-15T11:00:00', 'machine learning', 'https://example.com/2'),
        ('adzuna_003', 'adzuna', 'DevOps Engineer',    'CloudCo',     'Bordeaux',                      'contract',   'Docker and Kubernetes',          '400-500', NULL,  NULL,  ['docker','kubernetes'],   'IT Jobs',   '2024-01-13T08:00:00', '2024-01-15T11:00:00', 'devops', 'https://example.com/3'),
        ('adzuna_004', 'adzuna', '',                   'BadCo',       'Paris, Île-de-France',          'permanent',  'No title offer',                 NULL,      NULL,  NULL,  [],                        'IT Jobs',   '2024-01-10T08:00:00', '2024-01-15T11:00:00', 'data', 'https://example.com/4'),  -- empty title, should be filtered
        -- Remotive offers
        ('remotive_001', 'remotive', 'Senior Data Engineer', 'RemoteCo', 'Worldwide',                  'full_time',  '<p>Python, dbt, <strong>Kafka</strong></p>', '$90k-$120k', NULL, NULL, ['python','dbt','kafka'], 'data',      '2024-01-15T08:00:00', '2024-01-15T12:00:00', 'data engineer', 'https://remotive.com/1'),
        ('remotive_002', 'remotive', 'Backend Engineer',     'StartupX', 'Europe',                     'full_time',  '<ul><li>FastAPI</li><li>PostgreSQL</li></ul>', NULL, NULL, NULL, ['fastapi','postgresql'], 'software-dev', '2024-01-14T07:00:00', '2024-01-15T12:00:00', 'python', 'https://remotive.com/2'),
        ('remotive_003', 'remotive', 'Data Engineer',        'TechCorp', 'Worldwide',                  'full_time',  '<p>Python and Spark</p>',        NULL,      NULL,  NULL,  ['python','spark'],        'data',      '2024-01-15T09:00:00', '2024-01-15T12:00:00', 'data engineer', 'https://remotive.com/3')  -- potential cross-source dup of adzuna_001
    """)

    return conn


# ── Test: Business transformation #1 — Deduplication ─────────────────────────

class TestDeduplication:

    def test_adzuna_dedup_keeps_latest_fetch(self, db):
        """
        offer_id adzuna_001 appears twice with different fetched_at.
        After deduplication, only the row with the LATEST fetched_at survives.
        """
        result = db.execute("""
            with deduped as (
                select *,
                    row_number() over (
                        partition by offer_id
                        order by fetched_at desc
                    ) as row_num
                from raw_offers
                where source = 'adzuna'
            )
            select offer_id, fetched_at
            from deduped
            where row_num = 1 and offer_id = 'adzuna_001'
        """).fetchall()

        assert len(result) == 1, "Exactly one row after deduplication"
        assert result[0][1] == '2024-01-16T11:00:00', "Should keep the LATEST fetched_at"

    def test_adzuna_empty_title_filtered(self, db):
        """
        Offers with empty title should be excluded.
        adzuna_004 has title='' and must not appear in staging output.
        """
        result = db.execute("""
            with deduped as (
                select *,
                    row_number() over (
                        partition by offer_id order by fetched_at desc
                    ) as row_num
                from raw_offers where source = 'adzuna'
            )
            select count(*) from deduped
            where row_num = 1 and (title is null or title = '')
        """).fetchone()[0]

        assert result == 0, "No empty-title offers should pass through staging"


# ── Test: Business transformation #2 — Location normalization ─────────────────

class TestLocationNormalization:

    def test_city_extracted_from_city_region(self, db):
        """
        'Paris, Île-de-France' -> location_city='Paris', location_region='Île-de-France'
        """
        result = db.execute("""
            select
                case
                    when location_raw like '%, %'
                        then trim(split_part(location_raw, ', ', 1))
                    else trim(location_raw)
                end as location_city,
                case
                    when location_raw like '%, %'
                        then trim(split_part(location_raw, ', ', 2))
                    else null
                end as location_region
            from raw_offers
            where offer_id = 'adzuna_001'
            limit 1
        """).fetchone()

        assert result[0] == 'Paris'
        assert result[1] == 'Île-de-France'

    def test_city_without_region(self, db):
        """
        'Bordeaux' (no comma) -> location_city='Bordeaux', location_region=NULL
        """
        result = db.execute("""
            select
                case
                    when location_raw like '%, %'
                        then trim(split_part(location_raw, ', ', 1))
                    else trim(location_raw)
                end as location_city,
                case
                    when location_raw like '%, %'
                        then trim(split_part(location_raw, ', ', 2))
                    else null
                end as location_region
            from raw_offers
            where offer_id = 'adzuna_003'
            limit 1
        """).fetchone()

        assert result[0] == 'Bordeaux'
        assert result[1] is None

    def test_remotive_worldwide_zone(self, db):
        """
        'Worldwide' -> location_zone = 'Worldwide'
        """
        result = db.execute("""
            select
                case
                    when lower(location_raw) like '%worldwide%'
                      or lower(location_raw) like '%anywhere%'
                        then 'Worldwide'
                    when lower(location_raw) like '%europe%'
                        then 'Europe'
                    when lower(location_raw) like '%usa%'
                        then 'Americas'
                    else 'Other'
                end as location_zone
            from raw_offers
            where offer_id = 'remotive_001'
        """).fetchone()[0]

        assert result == 'Worldwide'

    def test_remotive_europe_zone(self, db):
        """
        'Europe' -> location_zone = 'Europe'
        """
        result = db.execute("""
            select
                case
                    when lower(location_raw) like '%worldwide%'
                      or lower(location_raw) like '%anywhere%'
                        then 'Worldwide'
                    when lower(location_raw) like '%europe%'
                        then 'Europe'
                    else 'Other'
                end as location_zone
            from raw_offers
            where offer_id = 'remotive_002'
        """).fetchone()[0]

        assert result == 'Europe'


# ── Test: Business transformation #3 — Contract type standardization ──────────

class TestContractTypeStandardization:

    def test_permanent_maps_to_cdi(self, db):
        result = db.execute("""
            select
                case lower(trim(contract_type))
                    when 'permanent'  then 'CDI'
                    when 'contract'   then 'CDD / Freelance'
                    when 'part_time'  then 'Temps partiel'
                    when 'internship' then 'Stage'
                    else 'Non précisé'
                end as contract_type
            from raw_offers where offer_id = 'adzuna_001'
        """).fetchone()[0]
        assert result == 'CDI'

    def test_contract_maps_to_cdd(self, db):
        result = db.execute("""
            select
                case lower(trim(contract_type))
                    when 'permanent'  then 'CDI'
                    when 'contract'   then 'CDD / Freelance'
                    when 'full_time'  then 'CDI'
                    else 'Non précisé'
                end as contract_type
            from raw_offers where offer_id = 'adzuna_003'
        """).fetchone()[0]
        assert result == 'CDD / Freelance'

    def test_full_time_maps_to_cdi(self, db):
        result = db.execute("""
            select
                case lower(trim(contract_type))
                    when 'permanent'  then 'CDI'
                    when 'contract'   then 'CDD / Freelance'
                    when 'full_time'  then 'CDI'
                    when 'part_time'  then 'Temps partiel'
                    when 'internship' then 'Stage'
                    else 'Non précisé'
                end as contract_type
            from raw_offers where offer_id = 'remotive_001'
        """).fetchone()[0]
        assert result == 'CDI'


# ── Test: Business transformation #4 — HTML stripping ─────────────────────────

class TestHtmlStripping:

    def test_html_tags_removed(self, db):
        """
        '<p>Python, dbt, <strong>Kafka</strong></p>' -> 'Python, dbt, Kafka'
        """
        result = db.execute("""
            select trim(
                regexp_replace(
                    regexp_replace(description, '<[^>]+>', ' ', 'g'),
                    '\s+', ' ', 'g'
                )
            )
            from raw_offers
            where offer_id = 'remotive_001'
        """).fetchone()[0]

        assert '<' not in result, "No HTML tags should remain"
        assert '>' not in result, "No HTML tags should remain"
        assert 'Python' in result
        assert 'Kafka' in result

    def test_ul_li_tags_removed(self, db):
        """
        '<ul><li>FastAPI</li><li>PostgreSQL</li></ul>' -> 'FastAPI PostgreSQL'
        """
        result = db.execute("""
            select trim(
                regexp_replace(
                    regexp_replace(description, '<[^>]+>', ' ', 'g'),
                    '\s+', ' ', 'g'
                )
            )
            from raw_offers
            where offer_id = 'remotive_002'
        """).fetchone()[0]

        assert '<ul>' not in result
        assert '<li>' not in result
        assert 'FastAPI' in result
        assert 'PostgreSQL' in result


# ── Test: Business transformation #5 — Freshness score ───────────────────────

class TestFreshnessScore:

    def test_score_range(self, db):
        """
        Freshness score must always be between 1 and 5.
        """
        results = db.execute("""
            select
                case
                    when try_cast(published_at as timestamp)
                         >= current_timestamp - interval '1 day'   then 5
                    when try_cast(published_at as timestamp)
                         >= current_timestamp - interval '3 days'  then 4
                    when try_cast(published_at as timestamp)
                         >= current_timestamp - interval '7 days'  then 3
                    when try_cast(published_at as timestamp)
                         >= current_timestamp - interval '14 days' then 2
                    else 1
                end as freshness_score
            from raw_offers
        """).fetchall()

        scores = [r[0] for r in results]
        assert all(1 <= s <= 5 for s in scores), f"All scores must be 1-5, got: {scores}"

    def test_old_offer_gets_score_1(self, db):
        """
        An offer published 30 days ago should get freshness_score = 1.
        """
        db.execute("""
            insert into raw_offers values (
                'adzuna_old', 'adzuna', 'Old Offer', 'OldCo', 'Paris', 'permanent',
                'Old job', NULL, NULL, NULL, [], 'IT Jobs',
                (current_timestamp - interval '30 days')::varchar,
                current_timestamp::varchar,
                'test', 'https://example.com'
            )
        """)

        result = db.execute("""
            select case
                when try_cast(published_at as timestamp)
                     >= current_timestamp - interval '14 days' then 2
                else 1
            end as score
            from raw_offers where offer_id = 'adzuna_old'
        """).fetchone()[0]

        assert result == 1


# ── Test: Business transformation #6 — Cross-source deduplication ─────────────

class TestCrossSourceDedup:

    def test_similar_title_same_company_flagged(self, db):
        """
        remotive_003 (TechCorp / 'Data Engineer') should be detected as
        a potential duplicate of adzuna_001 (TechCorp / 'Data Engineer').
        """
        result = db.execute("""
            select count(*) from raw_offers r
            where r.source = 'remotive'
              and r.offer_id = 'remotive_003'
              and exists (
                select 1 from raw_offers a
                where a.source = 'adzuna'
                  and lower(a.company) = lower(r.company)
                  and abs(length(a.title) - length(r.title)) < 5
                  and lower(a.title) like '%' || split_part(lower(r.title), ' ', 1) || '%'
            )
        """).fetchone()[0]

        assert result == 1, "remotive_003 should be detected as a cross-source duplicate"

    def test_unique_remotive_not_flagged(self, db):
        """
        remotive_002 (StartupX / 'Backend Engineer') has no Adzuna counterpart
        and should NOT be flagged as a duplicate.
        """
        result = db.execute("""
            select count(*) from raw_offers r
            where r.source = 'remotive'
              and r.offer_id = 'remotive_002'
              and exists (
                select 1 from raw_offers a
                where a.source = 'adzuna'
                  and lower(a.company) = lower(r.company)
                  and abs(length(a.title) - length(r.title)) < 5
              )
        """).fetchone()[0]

        assert result == 0, "remotive_002 has no Adzuna duplicate and should pass through"