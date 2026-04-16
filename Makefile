# ── Job Market Pipeline — Makefile ───────────────────────────────────────────
# Run `make help` to see all available commands.

.PHONY: help up down logs test test-remotive test-adzuna ingest-remotive kafka-topics kafka-watch clean

COMPOSE = docker compose -f infra/docker-compose.yml
PYTHON  = python

help:
	@echo ""
	@echo "  make up              Start all Docker services"
	@echo "  make down            Stop all Docker services"
	@echo "  make logs            Stream logs from all services"
	@echo "  make test            Run unit tests (no Docker needed)"
	@echo "  make test-remotive   Test Remotive API live (no key needed)"
	@echo "  make test-adzuna     Test Adzuna API live (needs .env)"
	@echo "  make ingest-remotive Run Remotive producer (needs Kafka running)"
	@echo "  make kafka-topics    List all Kafka topics"
	@echo "  make kafka-watch     Watch messages arriving in jobs-raw topic"
	@echo "  make clean           Remove all Docker volumes (wipes data)"
	@echo ""

# ── Docker ────────────────────────────────────────────────────────────────────

up:
	$(COMPOSE) up -d
	@echo ""
	@echo "Services started:"
	@echo "  Kafka UI   -> http://localhost:8090"
	@echo "  MinIO      -> http://localhost:9001  (minioadmin/minioadmin)"
	@echo "  Airflow    -> http://localhost:8080  (admin/admin)"
	@echo "  Dashboard  -> http://localhost:8501"
	@echo "  API docs   -> http://localhost:8000/docs"

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f

kafka-logs:
	$(COMPOSE) logs -f kafka

# ── Testing ───────────────────────────────────────────────────────────────────

test:
	@echo "Running unit tests (no Docker, no API keys needed)..."
	pytest tests/test_ingestion.py -v

test-remotive:
	@echo "Testing Remotive API live..."
	cd ingestion && $(PYTHON) -c "\
from remotive_producer import fetch_offers, normalize_offer; \
offers = fetch_offers('data engineer'); \
print(f'Got {len(offers)} offers'); \
o = normalize_offer(offers[0]); \
print('Title   :', o['title']); \
print('Company :', o['company']); \
print('Tags    :', o['tags']); \
print('ID      :', o['offer_id']); \
"

test-adzuna:
	@echo "Testing Adzuna API live (needs ADZUNA_APP_ID and ADZUNA_APP_KEY in .env)..."
	cd ingestion && $(PYTHON) -c "\
from adzuna_producer import fetch_offers, normalize_offer; \
data = fetch_offers('data engineer', page=1); \
offers = data['results']; \
print(f'Got {len(offers)} offers (total available: {data[\"total\"]})\'); \
o = normalize_offer(offers[0], 'data engineer'); \
print('Title   :', o['title']); \
print('Company :', o['company']); \
print('Salary  :', o['salary_raw']); \
print('Tags    :', o['tags']); \
"

# ── Ingestion ─────────────────────────────────────────────────────────────────

ingest-remotive:
	@echo "Running Remotive producer (Kafka must be running)..."
	cd ingestion && $(PYTHON) remotive_producer.py

ingest-adzuna:
	@echo "Running Adzuna producer (Kafka must be running)..."
	cd ingestion && $(PYTHON) adzuna_producer.py

consume:
	@echo "Running Kafka consumer -> MinIO (Kafka + MinIO must be running)..."
	cd ingestion && $(PYTHON) kafka_consumer.py

# ── Kafka inspection ──────────────────────────────────────────────────────────

kafka-topics:
	$(COMPOSE) exec kafka kafka-topics --bootstrap-server localhost:9092 --list

kafka-watch:
	@echo "Watching jobs-raw topic (press Ctrl+C to stop)..."
	$(COMPOSE) exec kafka kafka-console-consumer \
		--bootstrap-server localhost:9092 \
		--topic jobs-raw \
		--from-beginning \
		--max-messages 10

# ── Cleanup ───────────────────────────────────────────────────────────────────

clean:
	$(COMPOSE) down -v
	@echo "All volumes removed."