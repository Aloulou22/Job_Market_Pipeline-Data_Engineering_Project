"""
tests/test_api.py
-----------------
Tests for the FastAPI endpoints.
Uses FastAPI's TestClient + patches DuckDB so no real database is needed.

Run with: pytest tests/test_api.py -v
"""

import pytest
import sys
import os
from unittest.mock import patch, MagicMock
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "api"))

from main import app

client = TestClient(app)


# ── Shared mock data ──────────────────────────────────────────────────────────

MOCK_OFFER_ROW = (
    "adzuna_001",       # offer_id
    "adzuna",           # source
    "Data Engineer",    # title
    "TechCorp",         # company
    "Paris",            # location
    "CDI",              # contract_type
    "45k-55k",          # salary_raw
    ["python", "spark"],# tags
    5,                  # freshness_score
    1,                  # days_since_posted
    "2024-01-15",       # published_at
    "https://example.com/job/1",  # url
)

MOCK_STAT_ROW = ("python", 150, "adzuna")


def make_mock_conn(fetchone_val=None, fetchall_val=None):
    """Creates a mock DuckDB connection."""
    mock_conn = MagicMock()
    mock_execute = MagicMock()
    mock_conn.execute.return_value = mock_execute
    mock_execute.fetchone.return_value = fetchone_val
    mock_execute.fetchall.return_value = fetchall_val or []
    return mock_conn


# ── Health endpoints ──────────────────────────────────────────────────────────

class TestHealthEndpoints:

    def test_root_returns_ok(self):
        """GET / should always return status ok."""
        response = client.get("/")
        assert response.status_code == 200
        assert response.json()["status"] == "ok"

    def test_root_includes_docs_link(self):
        """GET / should include a link to the docs."""
        response = client.get("/")
        assert "docs" in response.json()

    @patch("duckdb.connect")
    def test_health_with_database(self, mock_connect):
        """GET /health should return offer_count when DB is accessible."""
        mock_connect.return_value = make_mock_conn(fetchone_val=(42,))
        response = client.get("/health")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "ok"
        assert data["offer_count"] == 42


# ── Jobs endpoints ────────────────────────────────────────────────────────────

class TestJobsEndpoints:

    @patch("duckdb.connect")
    def test_list_jobs_returns_200(self, mock_connect):
        """GET /jobs should return 200 with items list."""
        mock_conn = make_mock_conn(
            fetchone_val=(1,),
            fetchall_val=[MOCK_OFFER_ROW],
        )
        mock_connect.return_value = mock_conn

        response = client.get("/jobs")
        assert response.status_code == 200
        data = response.json()
        assert "items" in data
        assert "total" in data
        assert "page" in data

    @patch("duckdb.connect")
    def test_list_jobs_pagination_fields(self, mock_connect):
        """Response must include pagination metadata."""
        mock_conn = make_mock_conn(fetchone_val=(0,), fetchall_val=[])
        mock_connect.return_value = mock_conn

        response = client.get("/jobs?page=2&limit=10")
        assert response.status_code == 200
        data = response.json()
        assert data["page"] == 2
        assert data["limit"] == 10

    @patch("duckdb.connect")
    def test_list_jobs_source_filter(self, mock_connect):
        """GET /jobs?source=adzuna should be accepted."""
        mock_conn = make_mock_conn(fetchone_val=(0,), fetchall_val=[])
        mock_connect.return_value = mock_conn

        response = client.get("/jobs?source=adzuna")
        assert response.status_code == 200

    @patch("duckdb.connect")
    def test_get_single_job_found(self, mock_connect):
        """GET /jobs/{id} should return the offer when found."""
        mock_conn = make_mock_conn(fetchone_val=MOCK_OFFER_ROW)
        mock_connect.return_value = mock_conn

        response = client.get("/jobs/adzuna_001")
        assert response.status_code == 200
        data = response.json()
        assert data["offer_id"] == "adzuna_001"
        assert data["title"] == "Data Engineer"
        assert data["source"] == "adzuna"

    @patch("duckdb.connect")
    def test_get_single_job_not_found(self, mock_connect):
        """GET /jobs/{id} should return 404 when offer does not exist."""
        mock_conn = make_mock_conn(fetchone_val=None)
        mock_connect.return_value = mock_conn

        response = client.get("/jobs/nonexistent_id")
        assert response.status_code == 404

    def test_limit_max_100(self):
        """limit > 100 should be rejected by FastAPI validation."""
        response = client.get("/jobs?limit=999")
        assert response.status_code == 422  # Unprocessable Entity

    def test_min_freshness_must_be_1_to_5(self):
        """min_freshness outside 1-5 should be rejected."""
        response = client.get("/jobs?min_freshness=0")
        assert response.status_code == 422


# ── Stats endpoints ───────────────────────────────────────────────────────────

class TestStatsEndpoints:

    @patch("duckdb.connect")
    def test_top_technologies(self, mock_connect):
        """GET /stats/technologies should return a list of StatItems."""
        mock_conn = make_mock_conn(fetchall_val=[MOCK_STAT_ROW])
        mock_connect.return_value = mock_conn

        response = client.get("/stats/technologies")
        assert response.status_code == 200
        data = response.json()
        assert isinstance(data, list)
        assert data[0]["dimension"] == "python"
        assert data[0]["offer_count"] == 150

    @patch("duckdb.connect")
    def test_top_locations(self, mock_connect):
        """GET /stats/locations should return a list."""
        mock_conn = make_mock_conn(fetchall_val=[("Paris", 80, "adzuna")])
        mock_connect.return_value = mock_conn

        response = client.get("/stats/locations")
        assert response.status_code == 200
        assert isinstance(response.json(), list)

    @patch("duckdb.connect")
    def test_contracts(self, mock_connect):
        """GET /stats/contracts should return contract distribution."""
        mock_conn = make_mock_conn(fetchall_val=[("CDI", 200, "adzuna")])
        mock_connect.return_value = mock_conn

        response = client.get("/stats/contracts")
        assert response.status_code == 200

    @patch("duckdb.connect")
    def test_daily_volume(self, mock_connect):
        """GET /stats/volume should return DailyVolume items."""
        mock_conn = make_mock_conn(fetchall_val=[("2024-01-15", "adzuna", 120)])
        mock_connect.return_value = mock_conn

        response = client.get("/stats/volume")
        assert response.status_code == 200
        data = response.json()
        assert data[0]["date"] == "2024-01-15"
        assert data[0]["source"] == "adzuna"
        assert data[0]["offer_count"] == 120

    @patch("duckdb.connect")
    def test_summary(self, mock_connect):
        """GET /stats/summary should return all KPI fields."""
        mock_conn = MagicMock()
        mock_conn.execute.return_value.fetchone.side_effect = [
            (500, 120, 350, 150, 80),  # kpis row
            ("python",),               # top tech
            ("Paris",),                # top location
        ]
        mock_connect.return_value = mock_conn

        response = client.get("/stats/summary")
        assert response.status_code == 200
        data = response.json()
        assert data["total_offers"] == 500
        assert data["top_technology"] == "python"
        assert data["top_location"] == "Paris"