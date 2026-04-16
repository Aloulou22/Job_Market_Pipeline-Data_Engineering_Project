"""
kafka_consumer.py — Consumer Kafka → MinIO (Data Lake)
Rôle : lire les messages du topic "jobs-raw" et les persister en Parquet dans MinIO.

C'est le pont entre le streaming temps réel et le stockage permanent.

Flux :
  [Kafka topic: jobs-raw] → consumer → batch → Parquet → [MinIO bucket: jobs-raw]

Architecture :
  Le consumer fonctionne en deux modes :
  1. Mode "micro-batch" (défaut) : accumule N messages puis écrit un fichier Parquet
  2. Mode "poll-once" : utilisé par Airflow pour vider le backlog toutes les heures

Pourquoi Parquet ?
  - Format colonne : parfait pour les requêtes analytiques de dbt/DuckDB
  - Compression efficace (snappy par défaut)
  - Lecture partielle possible (on lit seulement les colonnes nécessaires)
  - Schéma intégré : DuckDB peut inférer les types automatiquement
"""

import os
import io
import json
from datetime import datetime, timezone
from typing import Optional
import pyarrow as pa
import pyarrow.parquet as pq
from kafka import KafkaConsumer
from minio import Minio
from minio.error import S3Error
from dotenv import load_dotenv
from utils import log

load_dotenv()

# Configuration 

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = "jobs-raw"
KAFKA_GROUP_ID = "minio-writer"  # Consumer group → Kafka mémorise le dernier offset lu

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET = "jobs-raw"

BATCH_SIZE = int(os.getenv("CONSUMER_BATCH_SIZE", "100"))
POLL_TIMEOUT_MS = 5000  # 5 secondes d'attente max par poll


# Schéma PyArrow 
#
# On définit un schéma explicite pour garantir des types cohérents dans Parquet.
# Sans ça, PyArrow inférerait les types et pourrait se tromper (ex: null → int).
#
SCHEMA = pa.schema([
    pa.field("offer_id",       pa.string()),
    pa.field("source",         pa.string()),
    pa.field("title",          pa.string()),
    pa.field("company",        pa.string()),
    pa.field("location_raw",   pa.string()),
    pa.field("contract_type",  pa.string()),
    pa.field("description",    pa.string()),
    pa.field("salary_raw",     pa.string()),
    pa.field("url",            pa.string()),
    pa.field("published_at",   pa.string()),  # ISO string, converti en timestamp par dbt
    pa.field("fetched_at",     pa.string()),
    pa.field("search_keyword", pa.string()),
    pa.field("tags",           pa.list_(pa.string())),
])


# MinIO client 

def get_minio_client() -> Minio:
    """
    Crée un client MinIO et s'assure que le bucket existe.

    MinIO est une implémentation open-source de l'API S3 :
    - même API que AWS S3
    - déployé localement via Docker
    - le bucket "jobs-raw" = le dossier racine de notre Data Lake
    """
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False,  # HTTP en local, HTTPS en prod
    )

    try:
        if not client.bucket_exists(MINIO_BUCKET):
            client.make_bucket(MINIO_BUCKET)
            log.info(json.dumps({"event": "bucket_created", "bucket": MINIO_BUCKET}))
    except S3Error as e:
        log.error(json.dumps({"event": "minio_error", "error": str(e)}))
        raise

    return client


# Écriture Parquet dans MinIO 

def write_batch_to_minio(client: Minio, messages: list[dict]) -> str:
    """
    Convertit un batch de messages en fichier Parquet et l'upload dans MinIO.

    Chemin de stockage : jobs-raw/year=2024/month=01/day=15/batch_20240115_143022.parquet
    → Partitionnement Hive : permet à DuckDB de lire seulement les partitions nécessaires.
    → Ex: WHERE published_at >= '2024-01-15' → DuckDB lit seulement year=2024/month=01/day=15/

    Processus :
    1. Liste de dicts → PyArrow Table (vérification du schéma)
    2. Table → buffer Parquet en mémoire (compression snappy)
    3. Buffer → upload MinIO (équivalent PUT S3)
    """
    now = datetime.now(timezone.utc)
    partition = f"year={now.year}/month={now.month:02d}/day={now.day:02d}"
    filename = f"batch_{now.strftime('%Y%m%d_%H%M%S')}.parquet"
    object_name = f"{partition}/{filename}"

    # Conversion dict → PyArrow Table avec validation du schéma
    # cast_to_schema = True → force les types si besoin (ex: int → string)
    table = pa.Table.from_pylist(messages, schema=SCHEMA)

    # Sérialisation Parquet en mémoire (évite les fichiers temporaires)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    buffer.seek(0)

    size = buffer.getbuffer().nbytes
    client.put_object(
        MINIO_BUCKET,
        object_name,
        buffer,
        length=size,
        content_type="application/octet-stream",
    )

    log.info(json.dumps({
        "event": "parquet_written",
        "bucket": MINIO_BUCKET,
        "object": object_name,
        "rows": len(messages),
        "size_bytes": size,
    }))
    return object_name


# Consumer principal 

def run(max_messages: Optional[int] = None):
    """
    Consomme les messages Kafka et les écrit par batch dans MinIO.

    Paramètre max_messages :
    - None → tourne indéfiniment (mode service)
    - N    → s'arrête après N messages (mode Airflow : vider le backlog)

    Consumer group "minio-writer" :
    - Kafka mémorise le dernier offset consommé par ce groupe
    - Si le consumer redémarre, il reprend là où il s'était arrêté
    - Aucun message perdu entre deux runs Airflow
    """
    log.info(json.dumps({
        "event": "consumer_start",
        "topic": KAFKA_TOPIC,
        "batch_size": BATCH_SIZE,
    }))

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=KAFKA_GROUP_ID,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",    # reprendre depuis le début si nouveau groupe
        enable_auto_commit=False,        # commit manuel après écriture réussie
        max_poll_records=BATCH_SIZE,
    )

    minio_client = get_minio_client()
    batch = []
    total_processed = 0

    try:
        while True:
            # poll() retourne un dict {TopicPartition: [messages]}
            records = consumer.poll(timeout_ms=POLL_TIMEOUT_MS)

            if not records:
                if batch:
                    # Timeout mais batch non vide → flush quand même
                    write_batch_to_minio(minio_client, batch)
                    consumer.commit()
                    total_processed += len(batch)
                    batch = []
                if max_messages and total_processed >= max_messages:
                    break
                continue

            for _, messages in records.items():
                for msg in messages:
                    batch.append(msg.value)

                    if len(batch) >= BATCH_SIZE:
                        write_batch_to_minio(minio_client, batch)
                        consumer.commit()  # commit = "j'ai bien traité jusqu'ici"
                        total_processed += len(batch)
                        batch = []

                        if max_messages and total_processed >= max_messages:
                            break

            if max_messages and total_processed >= max_messages:
                break

    finally:
        # Flush le dernier batch partiel avant de fermer
        if batch:
            write_batch_to_minio(minio_client, batch)
            consumer.commit()
            total_processed += len(batch)

        consumer.close()
        log.info(json.dumps({
            "event": "consumer_done",
            "total_processed": total_processed,
        }))


if __name__ == "__main__":
    run()