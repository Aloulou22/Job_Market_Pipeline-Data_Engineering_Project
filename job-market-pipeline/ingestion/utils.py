"""
utils.py — Utilitaires partagés pour l'ingestion
Rôle : fournir un fetch HTTP robuste avec retry automatique et logs structurés.
Utilisé par tous les producers (France Travail, Remotive).
"""

import time
import logging
import json
from datetime import datetime, timezone
from typing import Optional
import httpx

# Configuration du logger structuré
# Format JSON : chaque log est un dict sérialisable, facile à ingérer par Grafana/ELK
logging.basicConfig(
    level=logging.INFO,
    format='{"time": "%(asctime)s", "level": "%(levelname)s", "logger": "%(name)s", "message": %(message)s}',
)
log = logging.getLogger("ingestion")


def fetch_with_retry(
    url: str,
    *,
    method: str = "GET",
    headers: Optional[dict] = None,
    params: Optional[dict] = None,
    data: Optional[dict] = None,
    max_attempts: int = 3,
    backoff_base: int = 2,
) -> dict:
    """
    Effectue une requête HTTP avec retry exponentiel.

    Stratégie de retry :
    - Tentative 1 : immédiate
    - Tentative 2 : attend 2^1 = 2 secondes
    - Tentative 3 : attend 2^2 = 4 secondes
    - Après max_attempts échecs → lève RuntimeError

    C'est l'étape critique du pipeline : si l'API est down,
    on réessaie plutôt que d'abandonner silencieusement.
    """
    last_error = None

    for attempt in range(1, max_attempts + 1):
        try:
            log.info(json.dumps({
                "event": "fetch_attempt",
                "url": url,
                "attempt": attempt,
                "max_attempts": max_attempts,
            }))

            with httpx.Client(timeout=15.0) as client:
                if method == "POST":
                    response = client.post(url, headers=headers, params=params, data=data)
                else:
                    response = client.get(url, headers=headers, params=params)

            response.raise_for_status()

            log.info(json.dumps({
                "event": "fetch_success",
                "url": url,
                "attempt": attempt,
                "status_code": response.status_code,
                "response_size_bytes": len(response.content),
            }))
            return response.json()

        except httpx.HTTPStatusError as e:
            last_error = e
            log.warning(json.dumps({
                "event": "fetch_http_error",
                "url": url,
                "attempt": attempt,
                "status_code": e.response.status_code,
                "reason": str(e),
            }))
            # 4xx (sauf 429) → inutile de réessayer
            if e.response.status_code < 500 and e.response.status_code != 429:
                break

        except httpx.RequestError as e:
            last_error = e
            log.warning(json.dumps({
                "event": "fetch_network_error",
                "url": url,
                "attempt": attempt,
                "error": str(e),
            }))

        # Attente exponentielle avant la prochaine tentative
        if attempt < max_attempts:
            wait = backoff_base ** attempt
            log.info(json.dumps({"event": "fetch_retry_wait", "seconds": wait}))
            time.sleep(wait)

    log.error(json.dumps({
        "event": "fetch_failed_all_attempts",
        "url": url,
        "max_attempts": max_attempts,
        "error": str(last_error),
    }))
    raise RuntimeError(f"fetch_with_retry: échec après {max_attempts} tentatives — {url}") from last_error


def now_iso() -> str:
    """Retourne le timestamp UTC courant en format ISO 8601."""
    return datetime.now(timezone.utc).isoformat()


def build_offer_id(source: str, external_id: str) -> str:
    """
    Construit un identifiant unique et stable pour chaque offre.
    Format : {source}_{external_id}
    Ex : "france_travail_123456", "remotive_78910"

    Utilisé par dbt pour la déduplication inter-sources.
    """
    return f"{source}_{external_id}"