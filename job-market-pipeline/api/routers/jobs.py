"""
api/routers/jobs.py
-------------------
/jobs endpoints — search and retrieve individual job offers.

Endpoints:
    GET /jobs           — paginated list with filters
    GET /jobs/{offer_id} — single offer detail
"""

from fastapi import APIRouter, Query, HTTPException
from pydantic import BaseModel
from typing import Optional
import duckdb
import os

router = APIRouter()
DB_PATH = os.getenv("DUCKDB_PATH", "/data/job_market.duckdb")


# ── Response models ───────────────────────────────────────────────────────────

class JobOffer(BaseModel):
    offer_id:         str
    source:           str
    title:            str
    company:          Optional[str]
    location:         Optional[str]
    contract_type:    Optional[str]
    salary_raw:       Optional[str]
    tags:             list[str]
    freshness_score:  int
    days_since_posted: int
    published_at:     str
    url:              Optional[str]


class JobListResponse(BaseModel):
    total:  int
    page:   int
    limit:  int
    items:  list[JobOffer]


# ── Endpoints ─────────────────────────────────────────────────────────────────

@router.get("", response_model=JobListResponse, summary="Search job offers")
def list_jobs(
    source: Optional[str] = Query(None, description="Filter by source: adzuna or remotive"),
    contract_type: Optional[str] = Query(None, description="Filter: CDI, CDD / Freelance, Stage..."),
    location: Optional[str] = Query(None, description="Partial match on city or zone"),
    search: Optional[str] = Query(None, description="Partial match on title or company"),
    tech: Optional[str] = Query(None, description="Filter offers mentioning this technology tag"),
    min_freshness: int = Query(1, ge=1, le=5, description="Minimum freshness score (1=old, 5=today)"),
    page: int = Query(1, ge=1, description="Page number"),
    limit: int = Query(20, ge=1, le=100, description="Results per page"),
):
    """
    Returns a paginated list of job offers with optional filters.

    Freshness score guide:
    - 5 = posted today
    - 4 = posted in the last 3 days
    - 3 = posted in the last week
    - 2 = posted in the last 2 weeks
    - 1 = older
    """
    filters = ["freshness_score >= ?"]
    params = [min_freshness]

    if source:
        filters.append("source = ?")
        params.append(source)
    if contract_type:
        filters.append("contract_type = ?")
        params.append(contract_type)
    if location:
        filters.append(
            "(lower(COALESCE(location_city, location_zone, location_raw)) LIKE ?)"
        )
        params.append(f"%{location.lower()}%")
    if search:
        filters.append("(lower(title) LIKE ? OR lower(COALESCE(company,'')) LIKE ?)")
        params.extend([f"%{search.lower()}%", f"%{search.lower()}%"])
    if tech:
        filters.append("list_contains(tags, ?)")
        params.append(tech.lower())

    where = " AND ".join(filters)
    offset = (page - 1) * limit

    try:
        conn = duckdb.connect(DB_PATH, read_only=True)

        total = conn.execute(
            f"SELECT COUNT(*) FROM marts.mart_job_offers WHERE {where}",
            params,
        ).fetchone()[0]

        rows = conn.execute(f"""
            SELECT
                offer_id,
                source,
                title,
                company,
                COALESCE(location_city, location_zone, location_raw) AS location,
                contract_type,
                salary_raw,
                tags,
                freshness_score,
                days_since_posted,
                published_at::varchar,
                url
            FROM marts.mart_job_offers
            WHERE {where}
            ORDER BY freshness_score DESC, published_at DESC
            LIMIT ? OFFSET ?
        """, params + [limit, offset]).fetchall()

        conn.close()

        items = [
            JobOffer(
                offer_id=r[0], source=r[1], title=r[2],
                company=r[3], location=r[4], contract_type=r[5],
                salary_raw=r[6], tags=r[7] or [],
                freshness_score=r[8], days_since_posted=int(r[9] or 0),
                published_at=str(r[10]), url=r[11],
            )
            for r in rows
        ]

        return JobListResponse(total=total, page=page, limit=limit, items=items)

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/{offer_id}", response_model=JobOffer, summary="Get a single job offer")
def get_job(offer_id: str):
    """Returns the full details of a single job offer by its ID."""
    try:
        conn = duckdb.connect(DB_PATH, read_only=True)
        row = conn.execute("""
            SELECT
                offer_id, source, title, company,
                COALESCE(location_city, location_zone, location_raw),
                contract_type, salary_raw, tags,
                freshness_score, days_since_posted,
                published_at::varchar, url
            FROM marts.mart_job_offers
            WHERE offer_id = ?
        """, [offer_id]).fetchone()
        conn.close()

        if not row:
            raise HTTPException(status_code=404, detail=f"Offer {offer_id} not found")

        return JobOffer(
            offer_id=row[0], source=row[1], title=row[2],
            company=row[3], location=row[4], contract_type=row[5],
            salary_raw=row[6], tags=row[7] or [],
            freshness_score=row[8], days_since_posted=int(row[9] or 0),
            published_at=str(row[10]), url=row[11],
        )

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))