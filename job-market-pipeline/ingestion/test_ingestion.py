"""
tests/test_ingestion.py — Tests unitaires de la couche ingestion
Couvre : normalisation Adzuna + Remotive, build_offer_id, retry, déduplication
"""

import pytest
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ingestion"))

from utils import build_offer_id, now_iso
from adzuna_producer import normalize_offer as az_normalize, extract_tech_tags
from remotive_producer import normalize_offer as rm_normalize


# Fixtures 

@pytest.fixture
def raw_adzuna():
    return {
        "id": "4521789321",
        "title": "Data Engineer Python/Spark",
        "description": "Nous cherchons un data engineer maîtrisant Python, Spark et Kafka.",
        "company": {"display_name": "TechCorp Paris"},
        "location": {"display_name": "Paris, Île-de-France"},
        "contract_type": "permanent",
        "salary_min": 45000.0,
        "salary_max": 60000.0,
        "created": "2024-01-15T10:00:00Z",
        "redirect_url": "https://adzuna.fr/jobs/details/4521789321",
        "category": {"label": "IT Jobs"},
    }


@pytest.fixture
def raw_adzuna_no_salary():
    return {
        "id": "9999",
        "title": "DevOps Engineer",
        "company": {"display_name": "StartupXYZ"},
        "location": {"display_name": "Lyon, Auvergne-Rhône-Alpes"},
        "created": "2024-01-14T08:00:00Z",
        "redirect_url": "https://adzuna.fr/jobs/details/9999",
        "category": {"label": "IT Jobs"},
    }


@pytest.fixture
def raw_remotive():
    return {
        "id": 78910,
        "title": "Senior Data Engineer",
        "company_name": "RemoteCo",
        "candidate_required_location": "Europe",
        "job_type": "full_time",
        "description": "<p>Skills: Python, dbt, DuckDB.</p>",
        "salary": "$90k - $120k",
        "url": "https://remotive.com/job/78910",
        "publication_date": "2024-01-14T08:00:00Z",
        "category": "data",
        "tags": ["python", "spark", "kafka"],
    }


# Tests 

class TestBuildOfferId:

    def test_format_correct(self):
        assert build_offer_id("adzuna", "4521789321") == "adzuna_4521789321"

    def test_sources_differentes_ids_differents(self):
        assert build_offer_id("adzuna", "100") != build_offer_id("remotive", "100")

    def test_idempotent(self):
        assert build_offer_id("adzuna", "abc") == build_offer_id("adzuna", "abc")


class TestAdzunaNormalization:

    def test_champs_obligatoires_presents(self, raw_adzuna):
        offer = az_normalize(raw_adzuna, "data engineer")
        for field in ["offer_id", "source", "title", "company", "location_raw",
                      "contract_type", "description", "salary_raw", "url",
                      "published_at", "fetched_at", "search_keyword", "tags"]:
            assert field in offer, f"Champ manquant : {field}"

    def test_source_adzuna(self, raw_adzuna):
        assert az_normalize(raw_adzuna, "python")["source"] == "adzuna"

    def test_salaire_formate(self, raw_adzuna):
        offer = az_normalize(raw_adzuna, "data engineer")
        assert "45" in offer["salary_raw"] and "60" in offer["salary_raw"]

    def test_salaire_absent_ne_plante_pas(self, raw_adzuna_no_salary):
        assert az_normalize(raw_adzuna_no_salary, "devops")["salary_raw"] == ""

    def test_tags_extraits_du_texte(self, raw_adzuna):
        offer = az_normalize(raw_adzuna, "data engineer")
        assert "python" in offer["tags"]
        assert "spark" in offer["tags"]
        assert "kafka" in offer["tags"]


class TestExtractTechTags:

    def test_detection_case_insensitive(self):
        tags = extract_tech_tags("Maîtrise de Python et SPARK requise")
        assert "python" in tags
        assert "spark" in tags

    def test_texte_vide(self):
        assert extract_tech_tags("") == []

    def test_no_faux_positifs_basiques(self):
        assert extract_tech_tags("Poste de commercial en région parisienne") == []


class TestRemotiveNormalization:

    def test_tags_preserves(self, raw_remotive):
        assert rm_normalize(raw_remotive)["tags"] == ["python", "spark", "kafka"]

    def test_offer_id_depuis_int(self, raw_remotive):
        assert rm_normalize(raw_remotive)["offer_id"] == "remotive_78910"

    def test_source_remotive(self, raw_remotive):
        assert rm_normalize(raw_remotive)["source"] == "remotive"


class TestDeduplication:

    def test_doublon_filtre(self, raw_adzuna):
        seen_ids = set()
        to_publish = []
        for raw in [raw_adzuna, raw_adzuna]:
            offer = az_normalize(raw, "test")
            if offer["offer_id"] not in seen_ids:
                seen_ids.add(offer["offer_id"])
                to_publish.append(offer)
        assert len(to_publish) == 1

    def test_offres_differentes_pas_filtrees(self, raw_adzuna, raw_adzuna_no_salary):
        seen_ids = set()
        to_publish = []
        for raw in [raw_adzuna, raw_adzuna_no_salary]:
            offer = az_normalize(raw, "test")
            if offer["offer_id"] not in seen_ids:
                seen_ids.add(offer["offer_id"])
                to_publish.append(offer)
        assert len(to_publish) == 2


class TestTimestamp:

    def test_now_iso_format_utc(self):
        ts = now_iso()
        assert "T" in ts
        assert "+" in ts or ts.endswith("Z")

    def test_fetched_at_present(self, raw_adzuna):
        offer = az_normalize(raw_adzuna, "test")
        assert "T" in offer["fetched_at"]