"""
api/main.py
-----------
FastAPI public REST API.
Exposes the mart tables as documented HTTP endpoints.

Swagger UI available at: http://localhost:8000/docs
ReDoc available at:       http://localhost:8000/redoc

Run locally:
    uvicorn api.main:app --reload --port 8000
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from api.routers import jobs, stats

app = FastAPI(
    title="Job Market Intelligence API",
    description=(
        "Public REST API exposing tech job market data collected from "
        "Adzuna (France) and Remotive (remote). "
        "Data is refreshed daily by the ingestion pipeline."
    ),
    version="1.0.0",
    contact={"name": "Data Engineering Project — ISIMM"},
)

# Allow all origins so the Streamlit dashboard can call the API
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)

# Register routers
app.include_router(jobs.router,  prefix="/jobs",  tags=["Jobs"])
app.include_router(stats.router, prefix="/stats", tags=["Statistics"])


@app.get("/", tags=["Health"])
def root():
    """Health check — confirms the API is running."""
    return {
        "status": "ok",
        "message": "Job Market Intelligence API",
        "docs": "/docs",
    }


@app.get("/health", tags=["Health"])
def health():
    """Detailed health check including database connectivity."""
    import duckdb, os
    db_path = os.getenv("DUCKDB_PATH", "/data/job_market.duckdb")
    try:
        conn = duckdb.connect(db_path, read_only=True)
        count = conn.execute("SELECT COUNT(*) FROM marts.mart_job_offers").fetchone()[0]
        conn.close()
        return {"status": "ok", "offer_count": count, "database": db_path}
    except Exception as e:
        return {"status": "error", "detail": str(e)}