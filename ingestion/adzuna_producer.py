"""
adzuna_producer.py — Source principale : API Adzuna
Rôle : récupérer les offres d'emploi tech en France → publier dans Kafka

Adzuna agrège les offres de Indeed, Monster, APEC et d'autres job boards.
Signup gratuit sur developer.adzuna.com → app_id + app_key immédiats.

Flux :
  [Adzuna API] → fetch_with_retry() → normalisation → [Kafka topic: jobs-raw]

Planification : appelé par le DAG Airflow toutes les heures.

Documentation API : https://developer.adzuna.com/docs/search
"""

import os
import json
from dotenv import load_dotenv
from kafka import KafkaProducer
from utils import fetch_with_retry, now_iso, build_offer_id, log

load_dotenv()

# ── Configuration ─────────────────────────────────────────────────────────────

ADZUNA_BASE_URL = "https://api.adzuna.com/v1/api/jobs"
ADZUNA_COUNTRY = "fr"  # France — aussi disponible : gb, us, de, au...

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = "jobs-raw"

# Recherches qu'on effectue à chaque run
# Adzuna supporte les opérateurs booléens dans what : "python AND data"
SEARCH_QUERIES = [
    "data engineer",
    "data analyst",
    "machine learning engineer",
    "python developer",
    "devops",
]

# Nombre de résultats par page (max 50 selon l'API)
RESULTS_PER_PAGE = 50
# Nombre de pages à récupérer par requête (1 page = 50 offres max)
MAX_PAGES = 3  # → 150 offres max par mot-clé, cohérent avec l'ancienne source


# Récupération des offres 

def fetch_offers(keyword: str, page: int = 1) -> dict:
    """
    Appelle l'endpoint Adzuna pour un mot-clé et une page donnés.

    Structure de l'URL :
      GET /v1/api/jobs/{country}/search/{page}
          ?app_id=...&app_key=...
          &what=data+engineer      ← mots-clés du poste
          &where=france            ← localisation
          &results_per_page=50
          &content-type=application/json

    Réponse clés :
    - results      : liste d'offres
    - count        : nombre total d'offres pour cette recherche
    - mean          : salaire moyen (utile pour les stats du dashboard)
    """
    app_id  = os.getenv("ADZUNA_APP_ID")
    app_key = os.getenv("ADZUNA_APP_KEY")

    if not app_id or not app_key:
        raise EnvironmentError(
            "Variables ADZUNA_APP_ID et ADZUNA_APP_KEY manquantes.\n"
            "1. Va sur https://developer.adzuna.com\n"
            "2. Crée un compte et une app\n"
            "3. Copie app_id et app_key dans ton .env"
        )

    url = f"{ADZUNA_BASE_URL}/{ADZUNA_COUNTRY}/search/{page}"

    data = fetch_with_retry(
        url,
        params={
            "app_id": app_id,
            "app_key": app_key,
            "what": keyword,
            "where": "france",
            "results_per_page": RESULTS_PER_PAGE,
            "content-type": "application/json",
            "sort_by": "date",          # offres les plus récentes en premier
            "max_days_old": 30,         # offres des 30 derniers jours seulement
        },
    )

    count = data.get("count", 0)
    results = data.get("results", [])

    log.info(json.dumps({
        "event": "offers_fetched",
        "source": "adzuna",
        "keyword": keyword,
        "page": page,
        "page_count": len(results),
        "total_available": count,
    }))

    return {"results": results, "total": count}


def fetch_all_pages(keyword: str) -> list[dict]:
    """
    Récupère plusieurs pages pour un mot-clé.

    Pourquoi paginer ?
    L'API Adzuna retourne 50 offres max par appel.
    Pour avoir 150 offres, on fait 3 appels (pages 1, 2, 3).
    On s'arrête si on atteint la dernière page disponible.
    """
    all_results = []

    for page in range(1, MAX_PAGES + 1):
        data = fetch_offers(keyword, page)
        results = data["results"]
        all_results.extend(results)

        # S'arrêter si on a tout récupéré
        if len(results) < RESULTS_PER_PAGE:
            break

    return all_results


# Normalisation 

def normalize_offer(raw: dict, keyword: str) -> dict:
    """
    Transforme une offre brute Adzuna en schéma commun.

    Spécificités Adzuna :
    - "location"      : dict avec "display_name" (ex: "Paris, Île-de-France")
    - "category"      : dict avec "label" (ex: "IT Jobs")
    - "company"       : dict avec "display_name"
    - "contract_type" : string directe ("permanent", "contract", "part_time")
    - "salary_min/max": floats séparés → on les formate en string lisible
    - "created"       : timestamp ISO déjà propre

    Champ "redirect_url" : URL vers l'offre originale (pas chez Adzuna)
    → C'est ce qu'on met dans "url" pour que l'utilisateur accède à la source.

    Le champ "description" peut être None → on met "" par défaut.
    """
    location = raw.get("location", {})
    company  = raw.get("company", {})
    category = raw.get("category", {})

    # Formatage du salaire : Adzuna donne des floats séparés
    salary_min = raw.get("salary_min")
    salary_max = raw.get("salary_max")
    if salary_min and salary_max:
        salary_raw = f"{int(salary_min):,} € - {int(salary_max):,} € / an"
    elif salary_min:
        salary_raw = f"À partir de {int(salary_min):,} €"
    else:
        salary_raw = ""

    # Extraction des tags depuis la description et le titre
    # (Adzuna ne fournit pas de tags structurés, contrairement à Remotive)
    tags = extract_tech_tags(
        raw.get("title", "") + " " + (raw.get("description") or "")
    )

    return {
        "offer_id":       build_offer_id("adzuna", raw.get("id", "")),
        "source":         "adzuna",
        "title":          raw.get("title", ""),
        "company":        company.get("display_name", ""),
        "location_raw":   location.get("display_name", ""),
        "contract_type":  raw.get("contract_type", ""),
        "description":    raw.get("description") or "",
        "salary_raw":     salary_raw,
        "url":            raw.get("redirect_url", ""),
        "published_at":   raw.get("created", now_iso()),
        "fetched_at":     now_iso(),
        "search_keyword": keyword,
        "tags":           tags,
        # Champs bonus Adzuna (exploités dans les agrégats dbt)
        "salary_min":     salary_min,
        "salary_max":     salary_max,
        "category":       category.get("label", ""),
    }


# Extraction de tags technologiques 

# Liste de technos à détecter dans le texte de l'offre.
# dbt enrichira ça avec une logique plus fine, mais ce premier
# passage rapide permet d'avoir des tags dès le stade raw.
TECH_KEYWORDS = [
    "python", "sql", "spark", "kafka", "airflow", "dbt", "docker",
    "kubernetes", "aws", "gcp", "azure", "postgresql", "mongodb",
    "elasticsearch", "redis", "pandas", "numpy", "tensorflow", "pytorch",
    "scikit-learn", "fastapi", "django", "react", "typescript", "java",
    "scala", "rust", "go", "duckdb", "snowflake", "databricks",
]

def extract_tech_tags(text: str) -> list[str]:
    """
    Détecte les technologies mentionnées dans un texte libre.

    Méthode simple : recherche de sous-chaînes (case-insensitive).
    Suffisant pour un premier enrichissement — dbt affinera avec
    des règles plus précises (ex: "Go" ne matche que si entouré
    d'espaces pour éviter les faux positifs dans "Django").
    """
    text_lower = text.lower()
    return [tech for tech in TECH_KEYWORDS if tech in text_lower]


# Publication Kafka 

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
    log.info(json.dumps({
        "event": "offers_published",
        "topic": KAFKA_TOPIC,
        "count": published,
    }))
    return published


# Point d'entrée 

def run():
    """
    Orchestration principale :
    1. Pour chaque mot-clé → fetch toutes les pages → normalisation
    2. Déduplication locale (même offre peut apparaître sur plusieurs mots-clés)
    3. Publication Kafka
    """
    log.info(json.dumps({"event": "producer_start", "source": "adzuna"}))

    producer    = create_producer()
    seen_ids    = set()
    total_published = 0

    for keyword in SEARCH_QUERIES:
        raw_offers = fetch_all_pages(keyword)

        normalized = []
        for raw in raw_offers:
            offer = normalize_offer(raw, keyword)
            if offer["offer_id"] not in seen_ids:
                seen_ids.add(offer["offer_id"])
                normalized.append(offer)

        total_published += publish_offers(producer, normalized)

    producer.close()
    log.info(json.dumps({
        "event": "producer_done",
        "source": "adzuna",
        "total_published": total_published,
        "unique_offers": len(seen_ids),
    }))


if __name__ == "__main__":
    run()