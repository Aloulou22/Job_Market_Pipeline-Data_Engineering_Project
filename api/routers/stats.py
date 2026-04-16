"""
api/routers/stats.py
--------------------
/stats endpoints — aggregated market statistics.

Endpoints:
    GET /stats/technologies   — top technologies by offer count
    GET /stats/locations      — top locations by offer count
    GET /stats/contracts      — offer count by contract type
    GET /stats/volume         — daily ingestion volume over time
    GET /stats/summary        — single-call summary of all KPIs
"""

from fastapi import APIRouter, Query
from pydantic import BaseModel
from typing import Optional
import duckdb
import os

router = APIRouter()
DB_PATH = os.getenv("DUCKDB_PATH", "/data/job_market.duckdb")


# ── Response models ───────────────────────────────────────────────────────────

class StatItem(BaseModel):
    dimension:   str
    offer_count: int
    source:      Optional[str] = None


class DailyVolume(BaseModel):
    date:        str
    source:      str
    offer_count: int


class SummaryStats(BaseModel):
    total_offers:       int
    total_companies:    int
    adzuna_count:       int
    remotive_count:     int
    recent_offers:      int
    top_technology:     str
    top_location:       str


# ── Helper ────────────────────────────────────────────────────────────────────

def query_stats(stat_type: str, source: Optional[str], top_n: int) -> list[StatItem]:
    source_filter = "" if not source else f"AND source = '{source}'"
    conn = duckdb.connect(DB_PATH, read_only=True)
    rows = conn.execute(f"""
        SELECT dimension, SUM(offer_count)::int AS offer_count, source
        FROM marts.mart_job_stats
        WHERE stat_type = '{stat_type}' {source_filter}
        GROUP BY dimension, source
        ORDER BY offer_count DESC
        LIMIT {top_n}
    """).fetchall()
    conn.close()
    return [StatItem(dimension=r[0], offer_count=r[1], source=r[2]) for r in rows]


# ── Endpoints ─────────────────────────────────────────────────────────────────

@router.get("/technologies", response_model=list[StatItem], summary="Top technologies")
def top_technologies(
    source: Optional[str] = Query(None, description="adzuna or remotive"),
    top_n: int = Query(15, ge=1, le=50),
):
    """Returns the most in-demand technologies ranked by number of job offers."""
    return query_stats("tech", source, top_n)


@router.get("/locations", response_model=list[StatItem], summary="Top locations")
def top_locations(
    source: Optional[str] = Query(None, description="adzuna or remotive"),
    top_n: int = Query(10, ge=1, le=50),
):
    """
    Returns top locations by offer count.
    Adzuna → cities (Paris, Lyon...). Remotive → zones (Europe, Worldwide...).
    """
    source_filter = "" if not source else f"AND source = '{source}'"
    conn = duckdb.connect(DB_PATH, read_only=True)
    rows = conn.execute(f"""
        SELECT dimension, SUM(offer_count)::int, source
        FROM marts.mart_job_stats
        WHERE stat_type IN ('city', 'zone')
          AND dimension != 'Non précisé'
          {source_filter}
        GROUP BY dimension, source
        ORDER BY SUM(offer_count) DESC
        LIMIT {top_n}
    """).fetchall()
    conn.close()
    return [StatItem(dimension=r[0], offer_count=r[1], source=r[2]) for r in rows]


@router.get("/contracts", response_model=list[StatItem], summary="Offers by contract type")
def by_contract(source: Optional[str] = Query(None)):
    """Returns the distribution of contract types (CDI, Stage, etc.)."""
    return query_stats("contract", source, 10)


@router.get("/volume", response_model=list[DailyVolume], summary="Daily ingestion volume")
def daily_volume():
    """Returns the number of offers ingested per day per source. Useful for monitoring."""
    conn = duckdb.connect(DB_PATH, read_only=True)
    rows = conn.execute("""
        SELECT stat_date::varchar, source, SUM(offer_count)::int
        FROM marts.mart_job_stats
        WHERE stat_type = 'daily_volume' AND stat_date IS NOT NULL
        GROUP BY stat_date, source
        ORDER BY stat_date DESC
        LIMIT 30
    """).fetchall()
    conn.close()
    return [DailyVolume(date=r[0], source=r[1], offer_count=r[2]) for r in rows]


@router.get("/summary", response_model=SummaryStats, summary="All KPIs in one call")
def summary():
    """Returns all key metrics in a single response. Used by the dashboard header."""
    conn = duckdb.connect(DB_PATH, read_only=True)

    kpis = conn.execute("""
        SELECT
            COUNT(*)                                        AS total_offers,
            COUNT(DISTINCT company)                         AS total_companies,
            COUNT(*) FILTER (WHERE source = 'adzuna')       AS adzuna_count,
            COUNT(*) FILTER (WHERE source = 'remotive')     AS remotive_count,
            COUNT(*) FILTER (WHERE freshness_score >= 4)    AS recent_offers
        FROM marts.mart_job_offers
    """).fetchone()

    top_tech = conn.execute("""
        SELECT dimension FROM marts.mart_job_stats
        WHERE stat_type = 'tech'
        ORDER BY offer_count DESC LIMIT 1
    """).fetchone()

    top_loc = conn.execute("""
        SELECT dimension FROM marts.mart_job_stats
        WHERE stat_type IN ('city','zone') AND dimension != 'Non précisé'
        ORDER BY offer_count DESC LIMIT 1
    """).fetchone()

    conn.close()

    return SummaryStats(
        total_offers=kpis[0],
        total_companies=kpis[1],
        adzuna_count=kpis[2],
        remotive_count=kpis[3],
        recent_offers=kpis[4],
        top_technology=top_tech[0] if top_tech else "N/A",
        top_location=top_loc[0] if top_loc else "N/A",
    )