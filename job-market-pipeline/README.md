# Job Market Pipeline - Data Engineering Project

## Overview

This project implements a complete **End-to-End Data Engineering Pipeline** that collects, transforms, and visualizes tech job listings from multiple sources. The pipeline demonstrates mastery of the full data value chain from ingestion to visual restitution.

**Use Case**: Tech job market intelligence for France (Adzuna) and remote positions (Remotive), providing insights on in-demand technologies, salary trends, and job availability.

---

## Architecture Diagram

```mermaid
flowchart TB
    subgraph Sources["DATA SOURCES"]
        A1["Adzuna API<br/>France Jobs<br/>(Indeed, Monster, APEC)"]
        A2["Remotive API<br/>Remote Jobs<br/>(Tech, Free)"]
    end

    subgraph Ingestion["INGESTION LAYER"]
        P1["adzuna_producer.py<br/>Fetch + Normalize"]
        P2["remotive_producer.py<br/>Fetch + Normalize"]
        K["Apache Kafka<br/>Topic: jobs-raw"]
        C["kafka_consumer.py<br/>Batch Writer"]
    end

    subgraph Storage["STORAGE LAYER"]
        ML["MinIO Data Lake<br/>(S3-compatible)<br/>Parquet + Hive Partitioning"]
        DB["DuckDB Warehouse<br/>(Analytical Queries)"]
    end

    subgraph Transform["TRANSFORMATION LAYER<br/>(dbt)"]
        STG["Staging Models<br/>stg_adzuna<br/>stg_remotive"]
        MART["Mart Models<br/>mart_job_offers<br/>mart_job_stats"]
    end

    subgraph Presentation["PRESENTATION LAYER"]
        API["FastAPI<br/>/jobs endpoint<br/>/stats endpoint"]
        DASH["Streamlit<br/>Dashboard<br/>KPIs + Charts"]
    end

    subgraph Orchestration["ORCHESTRATION"]
        AF["Apache Airflow<br/>DAG: job_pipeline_daily<br/>Schedule: Daily 6AM UTC"]
    end

    Sources --> Ingestion
    Ingestion --> Storage
    Storage --> Transform
    Transform --> Presentation
    Orchestration --> Ingestion
    Orchestration --> Transform

    style Sources fill:#1565C0,color:#fff,stroke:#0D47A1
    style Ingestion fill:#E65100,color:#fff,stroke:#BF360C
    style Storage fill:#6A1B9A,color:#fff,stroke:#4A148C
    style Transform fill:#2E7D32,color:#fff,stroke:#1B5E20
    style Presentation fill:#C62828,color:#fff,stroke:#B71C1C
    style Orchestration fill:#00695C,color:#fff,stroke:#004D40
```

---

## Data Flow Sequence

```mermaid
sequenceDiagram
    participant AF as Airflow DAG
    participant A1 as Adzuna API
    participant A2 as Remotive API
    participant K as Kafka Broker
    participant ML as MinIO Data Lake
    participant DB as DuckDB
    participant dbt as dbt Models
    participant API as FastAPI
    participant ST as Streamlit

    Note over AF,ST: DAILY PIPELINE CYCLE (6AM UTC)

    AF->>A1: fetch_adzuna task
    A1-->>AF: Job listings (JSON)
    AF->>K: Publish to jobs-raw topic

    AF->>A2: fetch_remotive task
    A2-->>AF: Job listings (JSON)
    AF->>K: Publish to jobs-raw topic

    AF->>K: consume_to_minio task
    K-->>AF: Read messages
    AF->>ML: Write Parquet files

    AF->>dbt: run_dbt task
    dbt->>ML: Read Parquet
    dbt->>DB: Transform & materialize marts

    User->>ST: Open dashboard
    ST->>DB: Query mart tables
    ST-->>User: KPIs & Charts

    User->>API: GET /jobs, /stats
    API->>DB: Query marts
    API-->>User: JSON response
```

---

## Data Sources

| Source | Type | Coverage | Auth Required |
|--------|------|----------|---------------|
| **Adzuna API** | REST API | France (jobs from Indeed, Monster, APEC) | Yes (free tier: developer.adzuna.com) |
| **Remotive API** | REST API | Remote tech jobs globally | No (public, free) |

### Search Keywords
- Data Engineer, Data Analyst, Machine Learning Engineer
- Python Developer, DevOps

---

## Tech Stack & Justification

| Category | Technology | Version | Justification |
|----------|------------|---------|---------------|
| **Ingestion** | kafka-python | 2.0.2 | Lightweight Kafka client, easy async pattern |
| **Message Queue** | Apache Kafka | 7.5.0 | Decouples producers/consumers, enables replay |
| **Data Lake** | MinIO | latest | S3-compatible, runs locally, zero-cost for dev |
| **File Format** | PyArrow + Parquet | 15.0.0 | Columnar, compressed, Hive-partitioned |
| **Warehouse** | DuckDB | 0.10.3 | Embedded OLAP, fast aggregations, no infra |
| **Transformation** | dbt-duckdb | 1.7.4 | SQL-first, versioned models, built-in testing |
| **Orchestration** | Apache Airflow | via Docker | Industry standard, DAG dependencies, retry logic |
| **API** | FastAPI | 0.110.2 | Async, auto-docs, type validation |
| **Dashboard** | Streamlit | 1.33.0 | Python-native, rapid prototyping |
| **Visualization** | Plotly | - | Interactive charts with no JS needed |
| **HTTP Client** | httpx | 0.27.0 | Async, retry with backoff |
| **Testing** | pytest | 8.1.2 | Unit + integration tests |

### Why Lakehouse Architecture?
- **Data Lake (MinIO)**: Stores raw Parquet files - cheap, scalable, schema-on-read
- **Analytical Warehouse (DuckDB)**: Transformed marts for fast queries
- **Benefit**: Flexibility to reprocess raw data while serving fast dashboard queries

---

## Pipeline Steps Explained

### Step 1: Ingestion Layer
| Step | Task | Function |
|------|------|----------|
| 1.1 | Fetch Adzuna | `adzuna_producer.py` queries API for 5 keywords × 3 pages |
| 1.2 | Fetch Remotive | `remotive_producer.py` queries API for 5 search terms |
| 1.3 | Normalize | Transform raw API data to common schema |
| 1.4 | Publish | Send to Kafka topic `jobs-raw` with deduplication |

### Step 2: Storage Layer
| Step | Task | Function |
|------|------|----------|
| 2.1 | Consume Kafka | `kafka_consumer.py` reads from `jobs-raw` topic |
| 2.2 | Batch | Accumulate 100 messages per batch |
| 2.3 | Write Parquet | Store in MinIO with Hive partitioning |

### Step 3: Transformation (dbt)
| Model | Type | Transformations |
|-------|------|-----------------|
| `stg_adzuna` | Staging (view) | Clean schema, extract location city/region |
| `stg_remotive` | Staging (view) | Clean schema, extract location zones |
| `mart_job_offers` | Mart (table) | Merge sources, cross-source dedup, freshness score |
| `mart_job_stats` | Mart (table) | Aggregations by tech, location, contract |

### Step 4: Orchestration
- **Schedule**: Daily at 6:00 AM UTC
- **DAG**: `job_pipeline_daily`
- **Task Dependencies**: fetch_adzuna + fetch_remotive → consume → dbt → notify

### Step 5: Presentation
| Component | URL | Purpose |
|----------|-----|---------|
| Streamlit Dashboard | localhost:8501 | KPIs, charts, job listings |
| FastAPI | localhost:8000/docs | REST API for programmatic access |

---

## Business Transformations (7 Total)

1. **Data Normalization**: Standardize schemas from Adzuna + Remotive
2. **Location Parsing**: Extract city, region, zone from raw location strings
3. **Tag Extraction**: Detect tech keywords (Python, SQL, AWS, etc.) in descriptions
4. **Cross-source Deduplication**: Detect same jobs posted on both platforms
5. **Freshness Scoring**: Score 1-5 based on days since publication
6. **Salary Formatting**: Parse min/max into readable EUR strings
7. **Statistics Aggregation**: Count by technology, location, contract type

---

## Installation

### Prerequisites
- Docker & Docker Compose
- Python 3.10+
- Adzuna API credentials (free at developer.adzuna.com)

### Quick Start

```bash
# 1. Clone repository
git clone <repository-url>
cd job-market-pipeline

# 2. Create .env file
cat > .env << EOF
ADZUNA_APP_ID=your_app_id
ADZUNA_APP_KEY=your_app_key
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
MINIO_ENDPOINT=localhost:9000
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin
DUCKDB_PATH=./data/job_market.duckdb
EOF

# 3. Start infrastructure
cd infra && docker-compose up -d

# 4. Wait for services (2-3 minutes)
sleep 120

# 5. Run pipeline manually
docker-compose exec airflow airflow dags trigger job_pipeline_daily

# 6. Access services
# - Airflow UI: http://localhost:8080 (admin/admin)
# - Kafka UI: http://localhost:8090
# - MinIO Console: http://localhost:9001 (minioadmin/minioadmin)
# - Streamlit Dashboard: http://localhost:8501
# - FastAPI Docs: http://localhost:8000/docs
```

### Local Development (without Docker)

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Start Kafka + MinIO via Docker
cd infra && docker-compose up -d zookeeper kafka minio minio-init

# 3. Run producers
cd ingestion && python adzuna_producer.py && python remotive_producer.py

# 4. Run consumer
cd ingestion && python kafka_consumer.py

# 5. Run dbt transformations
cd dbt && dbt run && dbt test

# 6. Start dashboard
cd dashboard && streamlit run app.py

# 7. Start API
cd api && uvicorn main:app --reload --port 8000
```

---

## Testing

```bash
# Run all tests
pytest tests/ -v

# Run ingestion tests
pytest ingestion/test_ingestion.py -v

# Run dbt tests
cd dbt && dbt test
```

---

## Project Structure

```
job-market-pipeline/
├── airflow/
│   └── dags/
│       └── job_pipeline_daily.py      # Orchestration DAG
├── api/
│   ├── main.py                         # FastAPI app
│   └── routers/
│       ├── jobs.py                     # /jobs endpoints
│       └── stats.py                    # /stats endpoints
├── dashboard/
│   ├── app.py                          # Streamlit main
│   ├── queries.py                      # DuckDB queries
│   └── pages/
│       └── 1_Job_Listings.py           # Job listings page
├── dbt/
│   ├── dbt_project.yml                 # dbt configuration
│   ├── profiles.yml                   # DuckDB connection
│   ├── models/
│   │   ├── staging/                   # Staging models
│   │   └── marts/                     # Mart models
│   └── tests/                         # dbt tests
├── ingestion/
│   ├── adzuna_producer.py             # Adzuna ingestion
│   ├── remotive_producer.py           # Remotive ingestion
│   ├── kafka_consumer.py             # Kafka to MinIO
│   ├── utils.py                       # Shared utilities
│   └── test_ingestion.py             # Unit tests
├── infra/
│   ├── docker-compose.yml            # All services
│   └── Dockerfile                   # Airflow Dockerfile
├── tests/
│   ├── test_api.py                    # API tests
│   └── test_dbt_local.py             # dbt tests
├── requirements.txt                   # Python dependencies
└── README.md                          # This file
```

---

## Credentials & URLs

| Service | URL | Credentials |
|---------|-----|-------------|
| **Airflow** | http://localhost:8080 | admin / admin |
| **Kafka UI** | http://localhost:8090 | (no auth) |
| **MinIO Console** | http://localhost:9001 | minioadmin / minioadmin |
| **Streamlit** | http://localhost:8501 | (no auth) |
| **FastAPI Docs** | http://localhost:8000/docs | (no auth) |
| **DuckDB** | /data/job_market.duckdb | (file-based) |

---

## Quality & Robustness Features

- **Structured Logging**: JSON logs with event types via `structlog`
- **Retry Logic**: Exponential backoff on API calls (`fetch_with_retry`)
- **Error Handling**: Comprehensive try/except blocks
- **Data Validation**: dbt schema tests (not_null, unique, accepted_values)
- **Consumer Offsets**: Kafka consumer group ensures no data loss
- **Idempotency**: Deduplication by offer_id at multiple stages

---

## Limits & Future Improvements

### Current Limitations
- DuckDB as single instance (not distributed)
- No incremental dbt models (full refresh daily)
- Limited fuzzy matching for cross-source deduplication

### Potential Improvements
- Add incremental dbt models for cost efficiency
- Implement proper fuzzy matching (pg_trgm or Python step)
- Add data quality monitoring (Great Expectations)
- Deploy to cloud (AWS/GCP) for production scale
- Add Slack/email notifications on pipeline failures
- Implement CDC for real-time updates

---

## License

This project is for educational purposes (ISIMM Data Engineering course).

---

## Author

**Matrix Agent** - Data Engineering Project

*Pipeline: Adzuna + Remotive → Kafka → MinIO → dbt → DuckDB → Streamlit/FastAPI*
