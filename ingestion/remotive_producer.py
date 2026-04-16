"""
remotive_producer.py — Source 2: Remotive API (remote tech jobs)
Role: fetch without auth -> normalize -> publish to Kafka

Remotive is a public API, free, no key needed.
We use the `search` parameter (partial match on title + description)
instead of `category` because category="data" often returns 0 results.

Flow:
  [Remotive API] -> fetch_with_retry() -> normalize -> [Kafka topic: jobs-raw]
"""

import os
import json
from dotenv import load_dotenv
from kafka import KafkaProducer
from utils import fetch_with_retry, now_iso, build_offer_id, log

load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────

REMOTIVE_URL = "https://remotive.com/api/remote-jobs"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = "jobs-raw"

# Use search= (partial match on title+description) — more reliable than category=
# category="data" frequently returns 0 jobs when listings are sparse
REMOTIVE_SEARCHES = [
    "data engineer",
    "data analyst",
    "machine learning",
    "devops",
    "python",
]


# ── Fetch ─────────────────────────────────────────────────────────────────────

def fetch_offers(search_term: str, limit: int = 100) -> list[dict]:
    """
    Fetches jobs using the `search` parameter (title + description match).
    Returns the list of job dicts from the `jobs` key.
    """
    data = fetch_with_retry(
        REMOTIVE_URL,
        params={"search": search_term, "limit": limit},
    )

    offers = data.get("jobs", [])
    log.info(json.dumps({
        "event": "offers_fetched",
        "source": "remotive",
        "search": search_term,
        "count": len(offers),
    }))
    return offers


# ── Normalize ─────────────────────────────────────────────────────────────────

def normalize_offer(raw: dict) -> dict:
    """
    Normalizes a Remotive raw offer into the common schema.

    Key differences vs Adzuna:
    - `tags` is already a clean list  ["python", "spark", "kafka"]
    - `candidate_required_location` replaces location_raw
    - `job_type` replaces contract_type
    - `description` is raw HTML -> stripped by dbt later
    - `salary` is a free-form string ("$80k-$100k") -> salary_raw
    """
    return {
        "offer_id":       build_offer_id("remotive", str(raw.get("id", ""))),
        "source":         "remotive",
        "title":          raw.get("title", ""),
        "company":        raw.get("company_name", ""),
        "location_raw":   raw.get("candidate_required_location", "Anywhere"),
        "contract_type":  raw.get("job_type", ""),
        "description":    raw.get("description", ""),
        "salary_raw":     raw.get("salary", ""),
        "url":            raw.get("url", ""),
        "published_at":   raw.get("publication_date", now_iso()),
        "fetched_at":     now_iso(),
        "search_keyword": raw.get("category", ""),
        "tags":           raw.get("tags", []),
    }


# ── Kafka ─────────────────────────────────────────────────────────────────────

def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=3,
    )


def publish_offers(producer: KafkaProducer, offers: list[dict]) -> int:
    published = 0
    for offer in offers:
        producer.send(
            KAFKA_TOPIC,
            key=offer["offer_id"].encode("utf-8"),
            value=offer,
        )
        published += 1
    producer.flush()
    log.info(json.dumps({"event": "offers_published", "topic": KAFKA_TOPIC, "count": published}))
    return published


# ── Entry point ───────────────────────────────────────────────────────────────

def run():
    log.info(json.dumps({"event": "producer_start", "source": "remotive"}))

    producer = create_producer()
    seen_ids = set()
    total_published = 0

    for search_term in REMOTIVE_SEARCHES:
        raw_offers = fetch_offers(search_term)

        normalized = []
        for raw in raw_offers:
            offer = normalize_offer(raw)
            if offer["offer_id"] not in seen_ids:
                seen_ids.add(offer["offer_id"])
                normalized.append(offer)

        total_published += publish_offers(producer, normalized)

    producer.close()
    log.info(json.dumps({
        "event": "producer_done",
        "source": "remotive",
        "total_published": total_published,
    }))


if __name__ == "__main__":
    run()