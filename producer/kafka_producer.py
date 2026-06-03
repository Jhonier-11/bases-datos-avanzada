"""
PaySim Fraud Detection — Confluent Cloud Kafka Producer
========================================================
Lee Fraud.csv desde el dataset PaySim y publica cada fila
como un evento JSON al topic de Confluent Cloud.

Uso:
    python kafka_producer.py [ruta_al_csv]

Variables de entorno requeridas (ver .env.example):
    KAFKA_BOOTSTRAP_SERVERS, KAFKA_API_KEY, KAFKA_API_SECRET

Opcionales:
    KAFKA_TOPIC    (default: paysim-transactions)
    BATCH_SIZE     (default: 100)
    SLEEP_MS       (default: 10)
"""

import json
import os
import sys
import time
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer
from dotenv import load_dotenv
from tqdm import tqdm

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
KAFKA_API_KEY = os.environ["KAFKA_API_KEY"]
KAFKA_API_SECRET = os.environ["KAFKA_API_SECRET"]
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "paysim-transactions")
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "100"))
SLEEP_MS = float(os.environ.get("SLEEP_MS", "10")) / 1000


def build_producer() -> Producer:
    """Construye un Producer Confluent con autenticación SASL/SSL."""
    config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": KAFKA_API_KEY,
        "sasl.password": KAFKA_API_SECRET,
        "client.id": "paysim-fraud-producer",
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 500,
        "compression.type": "lz4",
        "linger.ms": 5,
        "batch.size": 65536,
    }
    return Producer(config)


def delivery_report(err, msg):
    """Callback invocado por confluent-kafka al confirmar o fallar entrega."""
    if err is not None:
        print(f"[ERROR] Delivery failed — topic={msg.topic()} partition={msg.partition()}: {err}", file=sys.stderr)


def load_paysim(csv_path: str) -> pd.DataFrame:
    """Carga el CSV de PaySim con tipos explícitos para evitar inferencia incorrecta."""
    print(f"Loading PaySim dataset from: {csv_path}")
    df = pd.read_csv(
        csv_path,
        dtype={
            "step": int,
            "type": str,
            "amount": float,
            "nameOrig": str,
            "oldbalanceOrg": float,
            "newbalanceOrig": float,
            "nameDest": str,
            "oldbalanceDest": float,
            "newbalanceDest": float,
            "isFraud": int,
            "isFlaggedFraud": int,
        },
    )
    print(f"Loaded {len(df):,} rows. Fraud rate: {df['isFraud'].mean()*100:.4f}%")
    return df


def publish_events(producer: Producer, df: pd.DataFrame) -> int:
    """
    Publica todas las filas del DataFrame como eventos JSON al topic Kafka.
    Hace flush cada BATCH_SIZE registros para no saturar el buffer del producer.
    Retorna el número total de registros publicados.
    """
    total = len(df)
    published = 0
    errors = 0

    print(f"\nPublishing {total:,} transactions to topic '{KAFKA_TOPIC}'...")
    print(f"Batch size: {BATCH_SIZE} | Sleep between batches: {SLEEP_MS*1000:.0f}ms\n")

    for i, row in enumerate(tqdm(df.itertuples(index=False), total=total, unit="tx")):
        record = {
            "step": row.step,
            "type": row.type,
            "amount": round(float(row.amount), 2),
            "nameOrig": row.nameOrig,
            "oldbalanceOrg": round(float(row.oldbalanceOrg), 2),
            "newbalanceOrig": round(float(row.newbalanceOrig), 2),
            "nameDest": row.nameDest,
            "oldbalanceDest": round(float(row.oldbalanceDest), 2),
            "newbalanceDest": round(float(row.newbalanceDest), 2),
            "isFraud": int(row.isFraud),
            "isFlaggedFraud": int(row.isFlaggedFraud),
        }

        try:
            producer.produce(
                topic=KAFKA_TOPIC,
                key=row.nameOrig.encode("utf-8"),
                value=json.dumps(record).encode("utf-8"),
                callback=delivery_report,
            )
            published += 1
        except BufferError:
            producer.flush()
            producer.produce(
                topic=KAFKA_TOPIC,
                key=row.nameOrig.encode("utf-8"),
                value=json.dumps(record).encode("utf-8"),
                callback=delivery_report,
            )

        if (i + 1) % BATCH_SIZE == 0:
            producer.flush()
            time.sleep(SLEEP_MS)

    producer.flush()
    return published


def main():
    csv_path = sys.argv[1] if len(sys.argv) > 1 else "sample_data/Fraud.csv"

    if not Path(csv_path).exists():
        print(f"[ERROR] File not found: {csv_path}", file=sys.stderr)
        print("Download PaySim dataset from:", file=sys.stderr)
        print("  https://www.kaggle.com/datasets/ealaxi/paysim1/data", file=sys.stderr)
        print("Then place it at: sample_data/Fraud.csv", file=sys.stderr)
        sys.exit(1)

    producer = build_producer()
    df = load_paysim(csv_path)
    published = publish_events(producer, df)

    print(f"\n✓ Done. {published:,} records published to topic '{KAFKA_TOPIC}'.")
    print(f"  Fraud records: {df['isFraud'].sum():,}")
    print(f"  Non-fraud records: {(df['isFraud'] == 0).sum():,}")


if __name__ == "__main__":
    main()
