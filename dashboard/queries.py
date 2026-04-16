# dashboard/queries.py
"""
All DuckDB queries used by the Streamlit dashboard.
"""

import duckdb
import pandas as pd
import os
from pathlib import Path

# Configuration du chemin de la base de données
def get_db_path():
    """Retourne le chemin correct vers la base DuckDB"""
    if os.getenv("DUCKDB_PATH"):
        return os.getenv("DUCKDB_PATH")
    
    # Chemin relatif depuis le dossier dashboard
    current_dir = Path(__file__).parent
    project_root = current_dir.parent
    db_path = project_root / "dbt" / "job_market.duckdb"
    
    if db_path.exists():
        return str(db_path)
    
    raise FileNotFoundError(f"Base de données non trouvée. Cherchée dans: {db_path}")

DB_PATH = get_db_path()
print(f"📁 Connexion à la base: {DB_PATH}")

def get_connection() -> duckdb.DuckDBPyConnection:
    """Returns a read-only DuckDB connection to the mart database."""
    return duckdb.connect(DB_PATH, read_only=True)


# ── Summary metrics ───────────────────────────────────────────────────────────

def get_summary_metrics() -> dict:
    """Returns top-level KPI numbers shown in the dashboard header cards."""
    conn = get_connection()
    try:
        row = conn.execute("""
            SELECT
                COUNT(*)                                        AS total_offers,
                COUNT(DISTINCT company)                         AS total_companies,
                COUNT(*) FILTER (WHERE source = 'adzuna')       AS adzuna_count,
                COUNT(*) FILTER (WHERE source = 'remotive')     AS remotive_count,
                COUNT(*) FILTER (WHERE freshness_score >= 4)    AS recent_offers,
                COUNT(*) FILTER (WHERE salary_raw IS NOT NULL AND salary_raw != '') AS offers_with_salary
            FROM main_marts.mart_job_offers
        """).fetchone()
    except Exception as e:
        conn.close()
        raise Exception(f"Erreur lors de la requête: {e}")
    
    conn.close()

    return {
        "total_offers":      row[0] or 0,
        "total_companies":   row[1] or 0,
        "adzuna_count":      row[2] or 0,
        "remotive_count":    row[3] or 0,
        "recent_offers":     row[4] or 0,
        "offers_with_salary": row[5] or 0,
    }


# ── Job listings ──────────────────────────────────────────────────────────────
def get_job_listings(
    source: str = "all",
    contract_type: str = "all",
    location: str = "",
    search: str = "",
    limit: int = 50,
) -> pd.DataFrame:
    """
    Returns filtered job listings for the main listings page.
    All filters are optional — no filter = return all offers.
    """
    conn = get_connection()
    
    # Construction sécurisée des conditions
    conditions = ["1=1"]  # Condition toujours vraie
    
    if source and source != "all":
        conditions.append(f"source = '{source}'")
    
    if contract_type and contract_type != "all":
        conditions.append(f"contract_type = '{contract_type}'")
    
    if location and location.strip():
        # Échapper les caractères spéciaux et normaliser
        loc = location.strip().lower()
        # Remplacer les apostrophes pour éviter les erreurs SQL
        loc = loc.replace("'", "''")
        conditions.append(
            f"(LOWER(location_city) LIKE '%{loc}%' "
            f"OR LOWER(location_zone) LIKE '%{loc}%' "
            f"OR LOWER(location_raw) LIKE '%{loc}%')"
        )
    
    if search and search.strip():
        s = search.strip().lower().replace("'", "''")
        conditions.append(
            f"(LOWER(title) LIKE '%{s}%' "
            f"OR LOWER(company) LIKE '%{s}%')"
        )
    
    where_clause = " AND ".join(conditions)
    
    try:
        df = conn.execute(f"""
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
                published_at,
                url
            FROM main_marts.mart_job_offers
            WHERE {where_clause}
            ORDER BY published_at DESC, freshness_score DESC
            LIMIT {limit}
        """).df()
        
        # Nettoyer les données problématiques
        if 'days_since_posted' in df.columns:
            df['days_since_posted'] = pd.to_numeric(df['days_since_posted'], errors='coerce').fillna(0).astype(int)
        
        if 'freshness_score' in df.columns:
            df['freshness_score'] = pd.to_numeric(df['freshness_score'], errors='coerce').fillna(1).astype(int)
        
        # Convertir les dates
        if 'published_at' in df.columns:
            df['published_at'] = pd.to_datetime(df['published_at'], errors='coerce')
        
        # Convertir les tags en liste si ce sont des strings
        if 'tags' in df.columns:
            df['tags'] = df['tags'].apply(
                lambda x: eval(x) if isinstance(x, str) and x.startswith('[') else (x if isinstance(x, list) else [])
            )
        
    except Exception as e:
        conn.close()
        raise Exception(f"Erreur lors de la requête: {e}")
    
    conn.close()
    return df


# ── Stats for charts ──────────────────────────────────────────────────────────

def get_top_technologies(source: str = "all", top_n: int = 15) -> pd.DataFrame:
    """Returns top N technologies by number of job offers."""
    conn = get_connection()

    source_filter = "" if source == "all" else f"AND source = '{source}'"

    df = conn.execute(f"""
        SELECT
            dimension   AS technology,
            SUM(offer_count) AS offer_count
        FROM main_marts.mart_job_stats
        WHERE stat_type = 'tech'
          {source_filter}
        GROUP BY dimension
        ORDER BY offer_count DESC
        LIMIT {top_n}
    """).df()

    conn.close()
    return df


def get_jobs_by_contract(source: str = "all") -> pd.DataFrame:
    """Returns offer counts by contract type."""
    conn = get_connection()

    source_filter = "" if source == "all" else f"AND source = '{source}'"

    df = conn.execute(f"""
        SELECT
            dimension       AS contract_type,
            SUM(offer_count) AS offer_count
        FROM main_marts.mart_job_stats
        WHERE stat_type = 'contract'
          {source_filter}
        GROUP BY dimension
        ORDER BY offer_count DESC
    """).df()

    conn.close()
    return df


def get_jobs_by_location(top_n: int = 10) -> pd.DataFrame:
    """Returns offer counts by city (Adzuna) and zone (Remotive)."""
    conn = get_connection()

    df = conn.execute(f"""
        SELECT
            dimension   AS location,
            source,
            SUM(offer_count) AS offer_count
        FROM main_marts.mart_job_stats
        WHERE stat_type IN ('city', 'zone')
          AND dimension != 'Non précisé'
        GROUP BY dimension, source
        ORDER BY offer_count DESC
        LIMIT {top_n}
    """).df()

    conn.close()
    return df


def get_daily_volume() -> pd.DataFrame:
    """Returns daily ingestion volume for the trend line chart."""
    conn = get_connection()

    df = conn.execute("""
        SELECT
            stat_date       AS date,
            source,
            SUM(offer_count) AS offer_count
        FROM main_marts.mart_job_stats
        WHERE stat_type = 'daily_volume'
          AND stat_date IS NOT NULL
        GROUP BY stat_date, source
        ORDER BY stat_date ASC
    """).df()

    conn.close()
    return df


if __name__ == "__main__":
    # Test rapide de la connexion
    try:
        metrics = get_summary_metrics()
        print("✅ Connexion réussie!")
        print(f"   Total offres: {metrics['total_offers']}")
        print(f"   Adzuna: {metrics['adzuna_count']}")
        print(f"   Remotive: {metrics['remotive_count']}")
    except Exception as e:
        print(f"❌ Erreur: {e}")