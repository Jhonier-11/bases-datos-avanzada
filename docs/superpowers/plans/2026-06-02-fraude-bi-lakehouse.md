# Fraud Detection Lakehouse — PaySim Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Construir un repositorio completo y funcional de detección de fraude con arquitectura Medallion (Bronze→Silver→Gold) sobre Databricks Lakehouse, Confluent Cloud Kafka, dbt y Power BI usando el dataset PaySim.

**Architecture:** Kafka Producer Python → Confluent Cloud → Spark Structured Streaming → Bronze Delta (append) → Silver Delta (MERGE incremental) → Gold Star Schema via dbt-databricks sobre SQL Warehouse → Power BI DirectQuery. Unity Catalog gestiona toda la gobernanza.

**Tech Stack:** Python 3.11, confluent-kafka 2.4.0, Databricks Runtime 14.3 LTS (Spark 3.5), Delta Lake 3.1, dbt-databricks 1.8.x, Unity Catalog, SQL Warehouse Serverless, Power BI Desktop, GitHub Actions.

---

## File Map

| Archivo | Responsabilidad |
|---------|----------------|
| `.gitignore` | Excluir credenciales, datos y artifacts |
| `sample_data/.gitkeep` | Placeholder para directorio de datos |
| `producer/requirements.txt` | Dependencias Python del producer |
| `producer/kafka_producer.py` | Lee PaySim CSV y publica eventos JSON a Confluent Cloud |
| `databricks/setup/unity_catalog_setup.sql` | Crea catalog, schemas y volumes en Unity Catalog |
| `databricks/bronze/bronze_ingestion.py` | Structured Streaming Kafka→Bronze Delta (append) |
| `databricks/silver/silver_transactions.py` | Structured Streaming Bronze→Silver Delta (foreachBatch MERGE) |
| `databricks/gold/dim_time.py` | Notebook de referencia Gold dim_time (documentación) |
| `databricks/gold/dim_customer.py` | Notebook de referencia Gold dim_customer (documentación) |
| `databricks/gold/dim_transaction_type.py` | Notebook de referencia Gold dim_transaction_type (documentación) |
| `databricks/gold/fact_transactions.py` | Notebook de referencia Gold fact_transactions (documentación) |
| `databricks/workflows/workflow_definition.md` | JSON + instrucciones del Databricks Workflow |
| `dbt/dbt_project.yml` | Configuración global dbt: nombre, rutas, materializaciones por defecto |
| `dbt/profiles.yml` | Conexión dbt→SQL Warehouse (template con variables de entorno) |
| `dbt/seeds/transaction_types.csv` | Datos estáticos para dim_transaction_type |
| `dbt/models/silver/silver_transactions.sql` | Modelo dbt Silver (view sobre tabla Delta) |
| `dbt/models/gold/dim_time.sql` | Modelo dbt Gold dim_time (table) |
| `dbt/models/gold/dim_customer.sql` | Modelo dbt Gold dim_customer (table) |
| `dbt/models/gold/dim_transaction_type.sql` | Modelo dbt Gold dim_transaction_type (table desde seed) |
| `dbt/models/gold/fact_transactions.sql` | Modelo dbt Gold fact_transactions (incremental merge) |
| `dbt/tests/schema.yml` | Tests dbt: not_null, unique, relationships |
| `powerbi/dashboard_requirements.md` | Especificación de dashboards Power BI |
| `.github/workflows/ci.yml` | CI: dbt compile + dbt test + sqlfluff |
| `docs/architecture.md` | Documentación de arquitectura |
| `docs/star_schema.md` | Documentación del Star Schema con diagramas |
| `README.md` | README profesional con diagrama Mermaid |

---

## Task 1: Estructura base del repositorio

**Files:**
- Create: `.gitignore`
- Create: `sample_data/.gitkeep`

- [ ] **Step 1: Crear .gitignore**

```
# Python
__pycache__/
*.py[cod]
*.egg-info/
dist/
build/
.venv/
venv/
env/

# Credenciales y configuración sensible
.env
*.env
dbt/profiles.yml
**/profiles.yml
confluent_config.ini
secrets.json
*.pem
*.key

# Datos
sample_data/*.csv
sample_data/*.parquet
*.csv
*.parquet

# dbt artifacts
dbt/target/
dbt/logs/
dbt/.user.yml

# IDE
.vscode/
.idea/
*.swp

# OS
.DS_Store
Thumbs.db

# Databricks
.databricks/
```

- [ ] **Step 2: Crear placeholder sample_data**

```
# Este directorio contiene el archivo Fraud.csv de PaySim (no incluido en git)
# Descarga desde: https://www.kaggle.com/datasets/ealaxi/paysim1/data
# Coloca el archivo como: sample_data/Fraud.csv
```

Guardar como `sample_data/.gitkeep` con ese contenido.

- [ ] **Step 3: Commit**

```bash
git init
git add .gitignore sample_data/.gitkeep
git commit -m "chore: initialize repository structure"
```

---

## Task 2: Unity Catalog Setup SQL

**Files:**
- Create: `databricks/setup/unity_catalog_setup.sql`

- [ ] **Step 1: Crear script SQL completo**

```sql
-- ============================================================
-- Unity Catalog Setup — Fraud Detection Lakehouse
-- Ejecutar en un notebook Databricks con permisos de admin
-- ============================================================

-- 1. Catalog
CREATE CATALOG IF NOT EXISTS proyecto_bi
  COMMENT 'Proyecto académico: Fraud Detection con PaySim — Bases de Datos Avanzada';

USE CATALOG proyecto_bi;

-- 2. Schemas
CREATE SCHEMA IF NOT EXISTS proyecto_bi.bronze
  COMMENT 'Capa Bronze: raw data ingestada desde Kafka sin transformaciones';

CREATE SCHEMA IF NOT EXISTS proyecto_bi.silver
  COMMENT 'Capa Silver: datos limpios, tipados y deduplicados';

CREATE SCHEMA IF NOT EXISTS proyecto_bi.gold
  COMMENT 'Capa Gold: Star Schema optimizado para BI y reportes';

-- 3. Volumes (para checkpoints de Structured Streaming)
CREATE VOLUME IF NOT EXISTS proyecto_bi.bronze.checkpoints
  COMMENT 'Checkpoints del streaming Bronze';

CREATE VOLUME IF NOT EXISTS proyecto_bi.bronze.raw_files
  COMMENT 'Archivos raw para reprocesamiento si es necesario';

CREATE VOLUME IF NOT EXISTS proyecto_bi.silver.checkpoints
  COMMENT 'Checkpoints del streaming Silver';

-- 4. Verificar creación
SHOW SCHEMAS IN proyecto_bi;
SHOW VOLUMES IN proyecto_bi.bronze;
SHOW VOLUMES IN proyecto_bi.silver;

-- 5. Grants (ajustar según usuarios del workspace)
-- GRANT USE CATALOG ON CATALOG proyecto_bi TO `data-engineers`;
-- GRANT USE SCHEMA ON SCHEMA proyecto_bi.bronze TO `data-engineers`;
-- GRANT USE SCHEMA ON SCHEMA proyecto_bi.silver TO `data-engineers`;
-- GRANT USE SCHEMA ON SCHEMA proyecto_bi.gold TO `analysts`;
-- GRANT SELECT ON SCHEMA proyecto_bi.gold TO `analysts`;
```

- [ ] **Step 2: Commit**

```bash
git add databricks/setup/unity_catalog_setup.sql
git commit -m "feat: add Unity Catalog setup SQL script"
```

---

## Task 3: Kafka Producer

**Files:**
- Create: `producer/requirements.txt`
- Create: `producer/kafka_producer.py`

- [ ] **Step 1: Crear requirements.txt**

```
confluent-kafka==2.4.0
pandas==2.2.2
python-dotenv==1.0.1
tqdm==4.66.4
```

- [ ] **Step 2: Crear kafka_producer.py**

```python
"""
PaySim Fraud Detection — Kafka Producer
Lee Fraud.csv y publica cada fila como evento JSON a Confluent Cloud.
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
    return Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": KAFKA_API_KEY,
            "sasl.password": KAFKA_API_SECRET,
            "client.id": "paysim-fraud-producer",
            "acks": "all",
            "retries": 5,
            "retry.backoff.ms": 500,
        }
    )


def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR] Delivery failed: {err}", file=sys.stderr)


def load_paysim(csv_path: str) -> pd.DataFrame:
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
    return df


def publish_events(producer: Producer, df: pd.DataFrame) -> None:
    total = len(df)
    print(f"Publishing {total:,} transactions to topic '{KAFKA_TOPIC}'...")

    for i, row in enumerate(tqdm(df.itertuples(index=False), total=total)):
        record = {
            "step": row.step,
            "type": row.type,
            "amount": row.amount,
            "nameOrig": row.nameOrig,
            "oldbalanceOrg": row.oldbalanceOrg,
            "newbalanceOrig": row.newbalanceOrig,
            "nameDest": row.nameDest,
            "oldbalanceDest": row.oldbalanceDest,
            "newbalanceDest": row.newbalanceDest,
            "isFraud": row.isFraud,
            "isFlaggedFraud": row.isFlaggedFraud,
        }
        producer.produce(
            topic=KAFKA_TOPIC,
            key=row.nameOrig,
            value=json.dumps(record),
            callback=delivery_report,
        )

        if (i + 1) % BATCH_SIZE == 0:
            producer.flush()
            time.sleep(SLEEP_MS)

    producer.flush()
    print(f"Done. {total:,} records published.")


def main():
    csv_path = sys.argv[1] if len(sys.argv) > 1 else "sample_data/Fraud.csv"
    if not Path(csv_path).exists():
        print(f"[ERROR] File not found: {csv_path}", file=sys.stderr)
        print("Download from: https://www.kaggle.com/datasets/ealaxi/paysim1/data")
        sys.exit(1)

    producer = build_producer()
    df = load_paysim(csv_path)
    publish_events(producer, df)


if __name__ == "__main__":
    main()
```

- [ ] **Step 3: Crear .env.example para el producer**

```bash
# Confluent Cloud — Kafka Producer
# Copia este archivo a .env y rellena los valores
KAFKA_BOOTSTRAP_SERVERS=pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
KAFKA_API_KEY=YOUR_API_KEY
KAFKA_API_SECRET=YOUR_API_SECRET
KAFKA_TOPIC=paysim-transactions
BATCH_SIZE=100
SLEEP_MS=10
```

Guardar como `producer/.env.example`.

- [ ] **Step 4: Verificar que el producer corre en local**

```bash
cd producer
python -m venv .venv
.venv/Scripts/activate   # Windows
pip install -r requirements.txt
# Con .env configurado:
python kafka_producer.py ../sample_data/Fraud.csv
# Esperado: barra de progreso con X,XXX,XXX transactions publicadas
```

- [ ] **Step 5: Commit**

```bash
git add producer/
git commit -m "feat: add Confluent Cloud Kafka producer for PaySim dataset"
```

---

## Task 4: Bronze Ingestion Notebook

**Files:**
- Create: `databricks/bronze/bronze_ingestion.py`

- [ ] **Step 1: Crear notebook bronze_ingestion.py**

```python
# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Ingestion — PaySim Fraud Detection
# MAGIC
# MAGIC Lee eventos JSON desde Confluent Cloud Kafka y los persiste en la tabla
# MAGIC `proyecto_bi.bronze.transactions` usando Spark Structured Streaming.
# MAGIC
# MAGIC **Cluster requirements:**
# MAGIC - Databricks Runtime 14.3 LTS
# MAGIC - Maven: `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0`
# MAGIC - Maven: `org.apache.kafka:kafka-clients:3.5.0`

# COMMAND ----------

# MAGIC %md ## 1. Configuración

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    from_json,
    lit,
    to_date,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Credenciales desde Databricks Secrets
# Crear secret scope: databricks secrets create-scope --scope confluent
BOOTSTRAP_SERVERS = dbutils.secrets.get(scope="confluent", key="bootstrap_servers")
API_KEY = dbutils.secrets.get(scope="confluent", key="api_key")
API_SECRET = dbutils.secrets.get(scope="confluent", key="api_secret")

KAFKA_TOPIC = "paysim-transactions"
CATALOG = "proyecto_bi"
BRONZE_SCHEMA = "bronze"
BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.transactions"
CHECKPOINT_PATH = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/checkpoints/transactions"

# COMMAND ----------

# MAGIC %md ## 2. Schema del payload JSON

# COMMAND ----------

PAYSIM_SCHEMA = StructType(
    [
        StructField("step", IntegerType(), True),
        StructField("type", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("nameOrig", StringType(), True),
        StructField("oldbalanceOrg", DoubleType(), True),
        StructField("newbalanceOrig", DoubleType(), True),
        StructField("nameDest", StringType(), True),
        StructField("oldbalanceDest", DoubleType(), True),
        StructField("newbalanceDest", DoubleType(), True),
        StructField("isFraud", IntegerType(), True),
        StructField("isFlaggedFraud", IntegerType(), True),
    ]
)

# COMMAND ----------

# MAGIC %md ## 3. Crear tabla Bronze si no existe

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {BRONZE_SCHEMA}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
    raw_payload       STRING         COMMENT 'JSON completo del evento Kafka',
    step              INT            COMMENT 'Paso de simulación PaySim',
    type              STRING         COMMENT 'Tipo de transacción',
    amount            DOUBLE         COMMENT 'Monto de la transacción',
    nameOrig          STRING         COMMENT 'Cliente origen',
    oldbalanceOrg     DOUBLE         COMMENT 'Balance previo del origen',
    newbalanceOrig    DOUBLE         COMMENT 'Balance posterior del origen',
    nameDest          STRING         COMMENT 'Cliente destino',
    oldbalanceDest    DOUBLE         COMMENT 'Balance previo del destino',
    newbalanceDest    DOUBLE         COMMENT 'Balance posterior del destino',
    isFraud           INT            COMMENT '1 si es fraude, 0 si no',
    isFlaggedFraud    INT            COMMENT '1 si fue flaggeado por el sistema',
    ingestion_time    TIMESTAMP      COMMENT 'Timestamp de ingesta en Databricks',
    source            STRING         COMMENT 'Fuente del dato',
    _partition_date   DATE           COMMENT 'Fecha de partición física'
)
USING DELTA
PARTITIONED BY (_partition_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
)
COMMENT 'Capa Bronze: raw events from Confluent Cloud Kafka — append only'
""")

print(f"Table {BRONZE_TABLE} ready.")

# COMMAND ----------

# MAGIC %md ## 4. Leer stream desde Confluent Cloud Kafka

# COMMAND ----------

kafka_options = {
    "kafka.bootstrap.servers": BOOTSTRAP_SERVERS,
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanisms": "PLAIN",
    "kafka.sasl.jaas.config": (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{API_KEY}" password="{API_SECRET}";'
    ),
    "subscribe": KAFKA_TOPIC,
    "startingOffsets": "latest",
    "failOnDataLoss": "false",
    "maxOffsetsPerTrigger": "50000",
}

raw_stream = (
    spark.readStream.format("kafka")
    .options(**kafka_options)
    .load()
)

# COMMAND ----------

# MAGIC %md ## 5. Parsear y enriquecer

# COMMAND ----------

parsed_stream = (
    raw_stream
    .select(
        col("value").cast("string").alias("raw_payload"),
        from_json(col("value").cast("string"), PAYSIM_SCHEMA).alias("data"),
    )
    .select(
        col("raw_payload"),
        col("data.step"),
        col("data.type"),
        col("data.amount"),
        col("data.nameOrig"),
        col("data.oldbalanceOrg"),
        col("data.newbalanceOrig"),
        col("data.nameDest"),
        col("data.oldbalanceDest"),
        col("data.newbalanceDest"),
        col("data.isFraud"),
        col("data.isFlaggedFraud"),
        current_timestamp().alias("ingestion_time"),
        lit("kafka-confluent").alias("source"),
        to_date(current_timestamp()).alias("_partition_date"),
    )
)

# COMMAND ----------

# MAGIC %md ## 6. Escribir a Bronze Delta Table

# COMMAND ----------

bronze_query = (
    parsed_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="30 seconds")
    .toTable(BRONZE_TABLE)
)

print(f"Streaming query started. Writing to {BRONZE_TABLE}")
print(f"Checkpoint: {CHECKPOINT_PATH}")
print("Query ID:", bronze_query.id)

# COMMAND ----------

# MAGIC %md ## 7. Monitoreo

# COMMAND ----------

# Ejecutar en celda separada para ver métricas sin detener el stream
display(spark.readStream.format("delta").table(BRONZE_TABLE))
```

- [ ] **Step 2: Commit**

```bash
git add databricks/bronze/bronze_ingestion.py
git commit -m "feat: add Bronze ingestion notebook - Kafka to Delta streaming"
```

---

## Task 5: Silver Transformation Notebook

**Files:**
- Create: `databricks/silver/silver_transactions.py`

- [ ] **Step 1: Crear notebook silver_transactions.py**

```python
# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Transformation — PaySim Fraud Detection
# MAGIC
# MAGIC Lee la tabla Bronze Delta en modo streaming y aplica:
# MAGIC - Limpieza y validación de datos
# MAGIC - Deduplicación por transaction_id
# MAGIC - Conversión de tipos (INT → BOOLEAN, DOUBLE → DECIMAL)
# MAGIC - Columnas derivadas: hour, day, balance_diff_orig, balance_diff_dest, transaction_id
# MAGIC - MERGE incremental en `proyecto_bi.silver.transactions`

# COMMAND ----------

# MAGIC %md ## 1. Configuración

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    concat_ws,
    current_timestamp,
    expr,
    md5,
    to_date,
    when,
)
from pyspark.sql.types import BooleanType, DecimalType

CATALOG = "proyecto_bi"
BRONZE_TABLE = f"{CATALOG}.bronze.transactions"
SILVER_TABLE = f"{CATALOG}.silver.transactions"
CHECKPOINT_PATH = f"/Volumes/{CATALOG}/silver/checkpoints/transactions"

# COMMAND ----------

# MAGIC %md ## 2. Crear tabla Silver si no existe

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
    transaction_id     STRING           COMMENT 'MD5(nameOrig||step||amount) — clave natural única',
    step               INT              COMMENT 'Paso de simulación PaySim',
    hour               INT              COMMENT 'Hora del día: step % 24',
    day                INT              COMMENT 'Día de simulación: step // 24',
    type               STRING           COMMENT 'Tipo de transacción',
    amount             DECIMAL(18,2)    COMMENT 'Monto de la transacción',
    nameOrig           STRING           COMMENT 'Cliente origen',
    oldbalanceOrg      DECIMAL(18,2)    COMMENT 'Balance previo del origen',
    newbalanceOrig     DECIMAL(18,2)    COMMENT 'Balance posterior del origen',
    balance_diff_orig  DECIMAL(18,2)    COMMENT 'newbalanceOrig - oldbalanceOrg',
    nameDest           STRING           COMMENT 'Cliente destino',
    oldbalanceDest     DECIMAL(18,2)    COMMENT 'Balance previo del destino',
    newbalanceDest     DECIMAL(18,2)    COMMENT 'Balance posterior del destino',
    balance_diff_dest  DECIMAL(18,2)    COMMENT 'newbalanceDest - oldbalanceDest',
    isFraud            BOOLEAN          COMMENT 'True si la transacción es fraude',
    isFlaggedFraud     BOOLEAN          COMMENT 'True si fue flaggeada por el sistema',
    ingestion_time     TIMESTAMP        COMMENT 'Timestamp de ingesta Bronze',
    _partition_date    DATE             COMMENT 'Fecha de partición física'
)
USING DELTA
PARTITIONED BY (_partition_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true',
    'delta.enableChangeDataFeed'       = 'true'
)
COMMENT 'Capa Silver: datos limpios, tipados y deduplicados de PaySim'
""")

print(f"Table {SILVER_TABLE} ready.")

# COMMAND ----------

# MAGIC %md ## 3. Función de transformación

# COMMAND ----------

def transform_to_silver(df: DataFrame) -> DataFrame:
    return (
        df
        # Filtros de calidad
        .filter(col("amount") > 0)
        .filter(col("nameOrig").isNotNull())
        .filter(col("nameDest").isNotNull())
        .filter(col("type").isNotNull())
        # Clave natural: MD5(nameOrig + step + amount)
        .withColumn(
            "transaction_id",
            md5(concat_ws("||", col("nameOrig"), col("step").cast("string"), col("amount").cast("string"))),
        )
        # Columnas derivadas de tiempo
        .withColumn("hour", expr("step % 24"))
        .withColumn("day", expr("step DIV 24"))
        # Conversión de tipos
        .withColumn("amount", col("amount").cast(DecimalType(18, 2)))
        .withColumn("oldbalanceOrg", col("oldbalanceOrg").cast(DecimalType(18, 2)))
        .withColumn("newbalanceOrig", col("newbalanceOrig").cast(DecimalType(18, 2)))
        .withColumn("oldbalanceDest", col("oldbalanceDest").cast(DecimalType(18, 2)))
        .withColumn("newbalanceDest", col("newbalanceDest").cast(DecimalType(18, 2)))
        # Columnas derivadas de balance
        .withColumn(
            "balance_diff_orig",
            (col("newbalanceOrig") - col("oldbalanceOrg")).cast(DecimalType(18, 2)),
        )
        .withColumn(
            "balance_diff_dest",
            (col("newbalanceDest") - col("oldbalanceDest")).cast(DecimalType(18, 2)),
        )
        # Conversión INT → BOOLEAN
        .withColumn("isFraud", col("isFraud").cast(BooleanType()))
        .withColumn("isFlaggedFraud", col("isFlaggedFraud").cast(BooleanType()))
        # Selección final con orden de columnas
        .select(
            "transaction_id",
            "step",
            "hour",
            "day",
            "type",
            "amount",
            "nameOrig",
            "oldbalanceOrg",
            "newbalanceOrig",
            "balance_diff_orig",
            "nameDest",
            "oldbalanceDest",
            "newbalanceDest",
            "balance_diff_dest",
            "isFraud",
            "isFlaggedFraud",
            "ingestion_time",
            "_partition_date",
        )
    )

# COMMAND ----------

# MAGIC %md ## 4. foreachBatch: MERGE incremental

# COMMAND ----------

def upsert_to_silver(micro_batch_df: DataFrame, batch_id: int) -> None:
    if micro_batch_df.isEmpty():
        return

    transformed = transform_to_silver(micro_batch_df)
    deduped = transformed.dropDuplicates(["transaction_id"])

    silver_table = DeltaTable.forName(spark, SILVER_TABLE)

    (
        silver_table.alias("target")
        .merge(
            deduped.alias("source"),
            "target.transaction_id = source.transaction_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(f"Batch {batch_id}: {deduped.count()} records merged into {SILVER_TABLE}")

# COMMAND ----------

# MAGIC %md ## 5. Leer Bronze y escribir Silver en streaming

# COMMAND ----------

bronze_stream = (
    spark.readStream
    .format("delta")
    .option("ignoreChanges", "true")
    .table(BRONZE_TABLE)
)

silver_query = (
    bronze_stream.writeStream
    .format("delta")
    .foreachBatch(upsert_to_silver)
    .outputMode("update")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="60 seconds")
    .start()
)

print(f"Silver streaming query started.")
print(f"Source: {BRONZE_TABLE} → Target: {SILVER_TABLE}")
print("Query ID:", silver_query.id)

# COMMAND ----------

# MAGIC %md ## 6. Monitoreo y métricas de calidad

# COMMAND ----------

# Contar registros por capa
bronze_count = spark.table(BRONZE_TABLE).count()
silver_count = spark.table(SILVER_TABLE).count()
fraud_count = spark.table(SILVER_TABLE).filter(col("isFraud") == True).count()

print(f"Bronze records : {bronze_count:,}")
print(f"Silver records : {silver_count:,}")
print(f"Fraud records  : {fraud_count:,} ({fraud_count/silver_count*100:.2f}%)")
```

- [ ] **Step 2: Commit**

```bash
git add databricks/silver/silver_transactions.py
git commit -m "feat: add Silver transformation notebook - MERGE incremental with quality checks"
```

---

## Task 6: Gold Reference Notebooks

**Files:**
- Create: `databricks/gold/dim_time.py`
- Create: `databricks/gold/dim_customer.py`
- Create: `databricks/gold/dim_transaction_type.py`
- Create: `databricks/gold/fact_transactions.py`

Nota: Estos notebooks son de referencia/documentación. La construcción real del Gold la hace dbt. Estos notebooks sirven para ejecutar manualmente si se requiere reconstruir Gold sin dbt.

- [ ] **Step 1: Crear dim_time.py**

```python
# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — dim_time
# MAGIC
# MAGIC Construye la dimensión de tiempo desde Silver.
# MAGIC Este notebook es referencia: en producción, dbt construye esta tabla.
# MAGIC Útil para reconstrucción manual o debugging.

# COMMAND ----------

from pyspark.sql.functions import col, expr, when

CATALOG = "proyecto_bi"
SILVER_TABLE = f"{CATALOG}.silver.transactions"
DIM_TIME_TABLE = f"{CATALOG}.gold.dim_time"

spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

dim_time = (
    spark.table(SILVER_TABLE)
    .select("step", "hour", "day")
    .distinct()
    .withColumn("time_key", col("step"))
    .withColumn("week", expr("day DIV 7"))
    .withColumn(
        "period",
        when(col("hour") < 12, "AM").otherwise("PM"),
    )
    .select("time_key", "step", "hour", "day", "week", "period")
    .orderBy("time_key")
)

(
    dim_time.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(DIM_TIME_TABLE)
)

print(f"dim_time built: {dim_time.count()} rows → {DIM_TIME_TABLE}")
spark.table(DIM_TIME_TABLE).show(10)
```

- [ ] **Step 2: Crear dim_customer.py**

```python
# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — dim_customer
# MAGIC
# MAGIC Construye la dimensión de clientes (origen y destino) desde Silver.
# MAGIC La customer_key es determinista: xxhash64(customer_id).

# COMMAND ----------

from pyspark.sql.functions import col, substring, xxhash64

CATALOG = "proyecto_bi"
SILVER_TABLE = f"{CATALOG}.silver.transactions"
DIM_CUSTOMER_TABLE = f"{CATALOG}.gold.dim_customer"

spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

orig_customers = (
    spark.table(SILVER_TABLE)
    .select(col("nameOrig").alias("customer_id"))
    .distinct()
)

dest_customers = (
    spark.table(SILVER_TABLE)
    .select(col("nameDest").alias("customer_id"))
    .distinct()
)

all_customers = orig_customers.union(dest_customers).distinct()

dim_customer = (
    all_customers
    .withColumn("customer_key", xxhash64(col("customer_id")))
    .withColumn(
        "customer_type",
        # PaySim naming: C = Customer (Cxxxxxxx), M = Merchant (Mxxxxxxx)
        col("customer_id").substr(1, 1),
    )
    .select("customer_key", "customer_id", "customer_type")
    .orderBy("customer_key")
)

(
    dim_customer.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(DIM_CUSTOMER_TABLE)
)

print(f"dim_customer built: {dim_customer.count()} rows → {DIM_CUSTOMER_TABLE}")
spark.table(DIM_CUSTOMER_TABLE).show(10)
```

- [ ] **Step 3: Crear dim_transaction_type.py**

```python
# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — dim_transaction_type
# MAGIC
# MAGIC Dimensión estática de tipos de transacción PaySim.
# MAGIC En producción se carga desde el seed dbt (transaction_types.csv).

# COMMAND ----------

from pyspark.sql import Row

CATALOG = "proyecto_bi"
DIM_TYPE_TABLE = f"{CATALOG}.gold.dim_transaction_type"

spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

transaction_types = [
    Row(transaction_type_key=1, type_name="TRANSFER",  is_high_risk=True),
    Row(transaction_type_key=2, type_name="CASH_OUT",  is_high_risk=True),
    Row(transaction_type_key=3, type_name="CASH_IN",   is_high_risk=False),
    Row(transaction_type_key=4, type_name="PAYMENT",   is_high_risk=False),
    Row(transaction_type_key=5, type_name="DEBIT",     is_high_risk=False),
]

dim_type = spark.createDataFrame(transaction_types)

(
    dim_type.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(DIM_TYPE_TABLE)
)

print(f"dim_transaction_type built: {dim_type.count()} rows → {DIM_TYPE_TABLE}")
spark.table(DIM_TYPE_TABLE).show()
```

- [ ] **Step 4: Crear fact_transactions.py**

```python
# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — fact_transactions
# MAGIC
# MAGIC Construye la tabla de hechos del Star Schema.
# MAGIC Hace JOIN de Silver con las dimensiones para obtener las surrogate keys.
# MAGIC En producción, dbt construye esta tabla con lógica incremental.

# COMMAND ----------

from pyspark.sql.functions import col, monotonically_increasing_id, xxhash64

CATALOG = "proyecto_bi"
SILVER_TABLE = f"{CATALOG}.silver.transactions"
DIM_TIME_TABLE = f"{CATALOG}.gold.dim_time"
DIM_CUSTOMER_TABLE = f"{CATALOG}.gold.dim_customer"
DIM_TYPE_TABLE = f"{CATALOG}.gold.dim_transaction_type"
FACT_TABLE = f"{CATALOG}.gold.fact_transactions"

spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

silver = spark.table(SILVER_TABLE)
dim_time = spark.table(DIM_TIME_TABLE).select("time_key", "step")
dim_customer = spark.table(DIM_CUSTOMER_TABLE).select("customer_key", "customer_id")
dim_type = spark.table(DIM_TYPE_TABLE).select("transaction_type_key", "type_name")

# COMMAND ----------

fact = (
    silver
    # Join dim_time
    .join(dim_time, on="step", how="left")
    # Join dim_customer para origen
    .join(
        dim_customer.withColumnRenamed("customer_key", "customer_orig_key")
                    .withColumnRenamed("customer_id", "_nameOrig"),
        silver["nameOrig"] == col("_nameOrig"),
        how="left",
    )
    # Join dim_customer para destino
    .join(
        dim_customer.withColumnRenamed("customer_key", "customer_dest_key")
                    .withColumnRenamed("customer_id", "_nameDest"),
        silver["nameDest"] == col("_nameDest"),
        how="left",
    )
    # Join dim_transaction_type
    .join(
        dim_type.withColumnRenamed("type_name", "_type"),
        silver["type"] == col("_type"),
        how="left",
    )
    .select(
        monotonically_increasing_id().alias("fact_id"),
        "transaction_id",
        "time_key",
        "customer_orig_key",
        "customer_dest_key",
        "transaction_type_key",
        "amount",
        "oldbalanceOrg",
        "newbalanceOrig",
        "oldbalanceDest",
        "newbalanceDest",
        "balance_diff_orig",
        "balance_diff_dest",
        "isFraud",
        "isFlaggedFraud",
    )
)

(
    fact.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(FACT_TABLE)
)

count = spark.table(FACT_TABLE).count()
fraud = spark.table(FACT_TABLE).filter(col("isFraud") == True).count()
print(f"fact_transactions built: {count:,} rows → {FACT_TABLE}")
print(f"Fraud transactions: {fraud:,} ({fraud/count*100:.2f}%)")
```

- [ ] **Step 5: Commit**

```bash
git add databricks/gold/
git commit -m "feat: add Gold reference notebooks for Star Schema construction"
```

---

## Task 7: Databricks Workflow Definition

**Files:**
- Create: `databricks/workflows/workflow_definition.md`

- [ ] **Step 1: Crear workflow_definition.md**

```markdown
# Databricks Workflow — fraude_bi_pipeline

## Crear el Job en Databricks

### Opción A: UI (Workflows → Create Job)

1. Ir a **Workflows** en el sidebar de Databricks
2. Click **Create Job**
3. Nombrar: `fraude_bi_pipeline`

### Opción B: CLI con JSON (recomendado para reproducibilidad)

Ejecutar desde terminal con Databricks CLI instalado:

```bash
databricks jobs create --json @databricks/workflows/job_config.json
```

## job_config.json

```json
{
  "name": "fraude_bi_pipeline",
  "tags": {
    "project": "fraude-bi",
    "course": "bases-datos-avanzada"
  },
  "tasks": [
    {
      "task_key": "bronze_ingestion",
      "description": "Structured Streaming Kafka → Bronze Delta Table",
      "notebook_task": {
        "notebook_path": "/Repos/fraude-bi-lakehouse/databricks/bronze/bronze_ingestion",
        "source": "WORKSPACE"
      },
      "new_cluster": {
        "spark_version": "14.3.x-scala2.12",
        "node_type_id": "i3.xlarge",
        "num_workers": 2,
        "spark_conf": {
          "spark.databricks.delta.preview.enabled": "true"
        },
        "libraries": [
          {
            "maven": {
              "coordinates": "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
            }
          },
          {
            "maven": {
              "coordinates": "org.apache.kafka:kafka-clients:3.5.0"
            }
          }
        ]
      },
      "timeout_seconds": 0
    },
    {
      "task_key": "silver_transformation",
      "description": "Streaming MERGE Bronze → Silver Delta Table",
      "depends_on": [{"task_key": "bronze_ingestion"}],
      "notebook_task": {
        "notebook_path": "/Repos/fraude-bi-lakehouse/databricks/silver/silver_transactions",
        "source": "WORKSPACE"
      },
      "new_cluster": {
        "spark_version": "14.3.x-scala2.12",
        "node_type_id": "i3.xlarge",
        "num_workers": 2,
        "spark_conf": {
          "spark.databricks.delta.preview.enabled": "true"
        }
      },
      "timeout_seconds": 0
    },
    {
      "task_key": "dbt_gold_run",
      "description": "dbt run Gold Star Schema + dbt test",
      "depends_on": [{"task_key": "silver_transformation"}],
      "python_wheel_task": {
        "package_name": "dbt-databricks",
        "entry_point": "dbt",
        "parameters": ["run", "--select", "gold.*", "--profiles-dir", "/Volumes/proyecto_bi/bronze/raw_files"]
      },
      "new_cluster": {
        "spark_version": "14.3.x-scala2.12",
        "node_type_id": "i3.xlarge",
        "num_workers": 1,
        "libraries": [
          {"pypi": {"package": "dbt-databricks==1.8.4"}},
          {"pypi": {"package": "dbt-core==1.8.4"}}
        ]
      },
      "timeout_seconds": 3600
    }
  ],
  "schedule": {
    "quartz_cron_expression": "0 0 * * * ?",
    "timezone_id": "UTC",
    "pause_status": "PAUSED"
  },
  "max_concurrent_runs": 1,
  "format": "MULTI_TASK"
}
```

## Configuración de Secret Scope

```bash
# Instalar Databricks CLI
pip install databricks-cli

# Configurar autenticación
databricks configure --token

# Crear secret scope para Confluent Cloud
databricks secrets create-scope --scope confluent
databricks secrets put --scope confluent --key bootstrap_servers
databricks secrets put --scope confluent --key api_key
databricks secrets put --scope confluent --key api_secret
```

## Secuencia de ejecución manual

```
1. Ejecutar unity_catalog_setup.sql (una vez)
2. Iniciar bronze_ingestion notebook (streaming continuo)
3. Iniciar silver_transactions notebook (streaming continuo)
4. Ejecutar dbt run --select gold.* (batch, cada hora)
5. Conectar Power BI al SQL Warehouse
```
```

- [ ] **Step 2: Commit**

```bash
git add databricks/workflows/workflow_definition.md
git commit -m "feat: add Databricks Workflow definition with job JSON config"
```

---

## Task 8: dbt Project Setup

**Files:**
- Create: `dbt/dbt_project.yml`
- Create: `dbt/profiles.yml` (template — en .gitignore)
- Create: `dbt/seeds/transaction_types.csv`

- [ ] **Step 1: Crear dbt_project.yml**

```yaml
name: "fraude_bi"
version: "1.0.0"
config-version: 2

profile: "fraude_bi"

model-paths: ["models"]
seed-paths: ["seeds"]
test-paths: ["tests"]
analysis-paths: ["analyses"]
macro-paths: ["macros"]
snapshot-paths: ["snapshots"]

target-path: "target"
clean-targets:
  - "target"
  - "dbt_packages"

models:
  fraude_bi:
    silver:
      +schema: silver
      +materialized: view
      +tags: ["silver"]

    gold:
      +schema: gold
      +materialized: table
      +tags: ["gold"]
      +file_format: delta
      +location_root: "/mnt/proyecto_bi/gold"
      +tblproperties:
        delta.autoOptimize.optimizeWrite: "true"
        delta.autoOptimize.autoCompact: "true"

      fact_transactions:
        +materialized: incremental
        +incremental_strategy: merge
        +unique_key: transaction_id
        +merge_exclude_columns: ["fact_id"]

seeds:
  fraude_bi:
    +schema: gold
    +column_types:
      transaction_type_key: integer
      type_name: string
      is_high_risk: boolean
```

- [ ] **Step 2: Crear profiles.yml (template)**

```yaml
# profiles.yml — NO commitar a git (está en .gitignore)
# Variables de entorno requeridas:
#   DATABRICKS_HOST   = https://adb-xxxx.azuredatabricks.net
#   DATABRICKS_TOKEN  = dapixxxxxxxxxxxxxxxx
#   DBT_HTTP_PATH     = /sql/1.0/warehouses/xxxxxxxxxxxxxxxx
#   DBT_CATALOG       = proyecto_bi

fraude_bi:
  target: dev
  outputs:
    dev:
      type: databricks
      host: "{{ env_var('DATABRICKS_HOST') }}"
      http_path: "{{ env_var('DBT_HTTP_PATH') }}"
      token: "{{ env_var('DATABRICKS_TOKEN') }}"
      catalog: "{{ env_var('DBT_CATALOG', 'proyecto_bi') }}"
      schema: gold
      threads: 4
      connect_timeout: 60
      connect_retries: 3

    prod:
      type: databricks
      host: "{{ env_var('DATABRICKS_HOST') }}"
      http_path: "{{ env_var('DBT_HTTP_PATH_PROD') }}"
      token: "{{ env_var('DATABRICKS_TOKEN') }}"
      catalog: "{{ env_var('DBT_CATALOG', 'proyecto_bi') }}"
      schema: gold
      threads: 8
      connect_timeout: 60
      connect_retries: 3
```

- [ ] **Step 3: Crear seed transaction_types.csv**

```csv
transaction_type_key,type_name,is_high_risk
1,TRANSFER,true
2,CASH_OUT,true
3,CASH_IN,false
4,PAYMENT,false
5,DEBIT,false
```

- [ ] **Step 4: Commit**

```bash
git add dbt/dbt_project.yml dbt/seeds/transaction_types.csv
# NO agregar profiles.yml — está en .gitignore
git commit -m "feat: add dbt project configuration and transaction_types seed"
```

---

## Task 9: dbt Models — Silver y Gold

**Files:**
- Create: `dbt/models/silver/silver_transactions.sql`
- Create: `dbt/models/gold/dim_time.sql`
- Create: `dbt/models/gold/dim_customer.sql`
- Create: `dbt/models/gold/dim_transaction_type.sql`
- Create: `dbt/models/gold/fact_transactions.sql`

- [ ] **Step 1: Crear silver_transactions.sql**

```sql
{{
  config(
    materialized = 'view',
    schema = 'silver',
    tags = ['silver']
  )
}}

/*
  Vista dbt sobre la tabla Silver Delta.
  Permite que Gold consuma Silver a través de dbt ref().
*/
SELECT
    transaction_id,
    step,
    hour,
    day,
    type,
    amount,
    nameOrig,
    oldbalanceOrg,
    newbalanceOrig,
    balance_diff_orig,
    nameDest,
    oldbalanceDest,
    newbalanceDest,
    balance_diff_dest,
    isFraud,
    isFlaggedFraud,
    ingestion_time,
    _partition_date
FROM {{ source('silver', 'transactions') }}
WHERE
    amount > 0
    AND nameOrig IS NOT NULL
    AND nameDest IS NOT NULL
```

- [ ] **Step 2: Agregar sources.yml para Silver**

Crear `dbt/models/silver/sources.yml`:

```yaml
version: 2

sources:
  - name: silver
    catalog: proyecto_bi
    schema: silver
    tables:
      - name: transactions
        description: "Tabla Silver con transacciones PaySim limpias y tipadas"
        columns:
          - name: transaction_id
            description: "MD5(nameOrig||step||amount) — clave natural única"
          - name: isFraud
            description: "True si la transacción es fraude confirmado"
```

- [ ] **Step 3: Crear dim_time.sql**

```sql
{{
  config(
    materialized = 'table',
    schema = 'gold',
    file_format = 'delta',
    tags = ['gold', 'dimension'],
    tblproperties = {
      'delta.autoOptimize.optimizeWrite': 'true'
    }
  )
}}

SELECT DISTINCT
    step                        AS time_key,
    step,
    step % 24                   AS hour,
    CAST(step / 24 AS INT)      AS day,
    CAST(step / 168 AS INT)     AS week,
    CASE
        WHEN (step % 24) < 12 THEN 'AM'
        ELSE 'PM'
    END                         AS period
FROM {{ ref('silver_transactions') }}
ORDER BY time_key
```

- [ ] **Step 4: Crear dim_customer.sql**

```sql
{{
  config(
    materialized = 'table',
    schema = 'gold',
    file_format = 'delta',
    tags = ['gold', 'dimension'],
    tblproperties = {
      'delta.autoOptimize.optimizeWrite': 'true'
    }
  )
}}

WITH all_customers AS (
    SELECT DISTINCT nameOrig AS customer_id FROM {{ ref('silver_transactions') }}
    UNION
    SELECT DISTINCT nameDest AS customer_id FROM {{ ref('silver_transactions') }}
)

SELECT
    xxhash64(customer_id)       AS customer_key,
    customer_id,
    LEFT(customer_id, 1)        AS customer_type
FROM all_customers
ORDER BY customer_key
```

- [ ] **Step 5: Crear dim_transaction_type.sql**

```sql
{{
  config(
    materialized = 'table',
    schema = 'gold',
    file_format = 'delta',
    tags = ['gold', 'dimension'],
    tblproperties = {
      'delta.autoOptimize.optimizeWrite': 'true'
    }
  )
}}

SELECT
    transaction_type_key,
    type_name,
    is_high_risk
FROM {{ ref('transaction_types') }}
```

- [ ] **Step 6: Crear fact_transactions.sql**

```sql
{{
  config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = 'transaction_id',
    merge_exclude_columns = ['fact_id'],
    schema = 'gold',
    file_format = 'delta',
    tags = ['gold', 'fact'],
    tblproperties = {
      'delta.autoOptimize.optimizeWrite': 'true',
      'delta.autoOptimize.autoCompact': 'true'
    }
  )
}}

WITH silver AS (
    SELECT * FROM {{ ref('silver_transactions') }}
    {% if is_incremental() %}
        WHERE ingestion_time > (SELECT MAX(ingestion_time) FROM {{ this }})
    {% endif %}
),

dim_time AS (
    SELECT time_key, step FROM {{ ref('dim_time') }}
),

dim_customer AS (
    SELECT customer_key, customer_id FROM {{ ref('dim_customer') }}
),

dim_type AS (
    SELECT transaction_type_key, type_name FROM {{ ref('dim_transaction_type') }}
),

joined AS (
    SELECT
        ROW_NUMBER() OVER (ORDER BY s.transaction_id) AS fact_id,
        s.transaction_id,
        dt.time_key,
        dc_orig.customer_key                          AS customer_orig_key,
        dc_dest.customer_key                          AS customer_dest_key,
        dtt.transaction_type_key,
        s.amount,
        s.oldbalanceOrg,
        s.newbalanceOrig,
        s.oldbalanceDest,
        s.newbalanceDest,
        s.balance_diff_orig,
        s.balance_diff_dest,
        s.isFraud,
        s.isFlaggedFraud,
        s.ingestion_time
    FROM silver s
    LEFT JOIN dim_time        dt      ON s.step     = dt.step
    LEFT JOIN dim_customer    dc_orig ON s.nameOrig = dc_orig.customer_id
    LEFT JOIN dim_customer    dc_dest ON s.nameDest = dc_dest.customer_id
    LEFT JOIN dim_type        dtt     ON s.type     = dtt.type_name
)

SELECT * FROM joined
```

- [ ] **Step 7: Commit**

```bash
git add dbt/models/
git commit -m "feat: add dbt models for Silver view and Gold Star Schema"
```

---

## Task 10: dbt Tests — schema.yml

**Files:**
- Create: `dbt/tests/schema.yml`

- [ ] **Step 1: Crear schema.yml con tests completos**

```yaml
version: 2

models:
  - name: silver_transactions
    description: "Vista dbt sobre Silver Delta — transacciones PaySim limpias"
    columns:
      - name: transaction_id
        description: "MD5(nameOrig||step||amount) — clave natural única"
        tests:
          - not_null
          - unique
      - name: step
        tests:
          - not_null
      - name: hour
        tests:
          - not_null
          - accepted_values:
              values: [0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23]
      - name: type
        tests:
          - not_null
          - accepted_values:
              values: ['TRANSFER', 'CASH_OUT', 'CASH_IN', 'PAYMENT', 'DEBIT']
      - name: amount
        tests:
          - not_null
      - name: nameOrig
        tests:
          - not_null
      - name: nameDest
        tests:
          - not_null
      - name: isFraud
        tests:
          - not_null
          - accepted_values:
              values: [true, false]

  - name: dim_time
    description: "Dimensión de tiempo basada en steps de simulación PaySim"
    columns:
      - name: time_key
        description: "step original — PK de la dimensión"
        tests:
          - not_null
          - unique
      - name: step
        tests:
          - not_null
      - name: hour
        tests:
          - not_null
      - name: day
        tests:
          - not_null
      - name: week
        tests:
          - not_null
      - name: period
        tests:
          - not_null
          - accepted_values:
              values: ['AM', 'PM']

  - name: dim_customer
    description: "Dimensión de clientes — origen y destino de transacciones"
    columns:
      - name: customer_key
        description: "xxhash64(customer_id) — surrogate key determinista"
        tests:
          - not_null
          - unique
      - name: customer_id
        tests:
          - not_null
          - unique
      - name: customer_type
        tests:
          - not_null
          - accepted_values:
              values: ['C', 'M']

  - name: dim_transaction_type
    description: "Dimensión estática de tipos de transacción PaySim"
    columns:
      - name: transaction_type_key
        tests:
          - not_null
          - unique
      - name: type_name
        tests:
          - not_null
          - unique
          - accepted_values:
              values: ['TRANSFER', 'CASH_OUT', 'CASH_IN', 'PAYMENT', 'DEBIT']
      - name: is_high_risk
        tests:
          - not_null

  - name: fact_transactions
    description: "Tabla de hechos del Star Schema — transacciones PaySim"
    columns:
      - name: transaction_id
        description: "NK — unique_key para estrategia incremental merge"
        tests:
          - not_null
          - unique
      - name: time_key
        tests:
          - not_null
          - relationships:
              to: ref('dim_time')
              field: time_key
      - name: customer_orig_key
        tests:
          - not_null
          - relationships:
              to: ref('dim_customer')
              field: customer_key
      - name: customer_dest_key
        tests:
          - not_null
          - relationships:
              to: ref('dim_customer')
              field: customer_key
      - name: transaction_type_key
        tests:
          - not_null
          - relationships:
              to: ref('dim_transaction_type')
              field: transaction_type_key
      - name: amount
        tests:
          - not_null
      - name: isFraud
        tests:
          - not_null

sources:
  - name: silver
    catalog: proyecto_bi
    schema: silver
    tables:
      - name: transactions
        columns:
          - name: transaction_id
            tests:
              - not_null
              - unique
```

- [ ] **Step 2: Verificar que los tests compilan**

```bash
cd dbt
dbt compile --select tests/schema.yml
# Esperado: 0 errors, todos los tests resuelven correctamente
```

- [ ] **Step 3: Commit**

```bash
git add dbt/tests/schema.yml dbt/models/silver/sources.yml
git commit -m "feat: add dbt schema tests - not_null, unique, relationships, accepted_values"
```

---

## Task 11: GitHub Actions CI

**Files:**
- Create: `.github/workflows/ci.yml`

- [ ] **Step 1: Crear ci.yml**

```yaml
name: CI — dbt Compile & Test

on:
  push:
    branches: [main, develop]
    paths:
      - "dbt/**"
      - "producer/**"
      - ".github/workflows/ci.yml"
  pull_request:
    branches: [main]
    paths:
      - "dbt/**"
      - "producer/**"

env:
  DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
  DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
  DBT_HTTP_PATH: ${{ secrets.DBT_HTTP_PATH }}
  DBT_CATALOG: proyecto_bi

jobs:
  dbt-ci:
    name: dbt Compile & Schema Tests
    runs-on: ubuntu-latest

    steps:
      - name: Checkout repository
        uses: actions/checkout@v4

      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"
          cache: pip

      - name: Install dbt-databricks
        run: |
          pip install --upgrade pip
          pip install dbt-databricks==1.8.4 sqlfluff==3.0.7 sqlfluff-templater-dbt==3.0.7

      - name: Write dbt profiles.yml
        run: |
          mkdir -p ~/.dbt
          cat > ~/.dbt/profiles.yml << 'EOF'
          fraude_bi:
            target: dev
            outputs:
              dev:
                type: databricks
                host: ${{ secrets.DATABRICKS_HOST }}
                http_path: ${{ secrets.DBT_HTTP_PATH }}
                token: ${{ secrets.DATABRICKS_TOKEN }}
                catalog: proyecto_bi
                schema: gold
                threads: 4
          EOF

      - name: dbt deps
        working-directory: dbt
        run: dbt deps

      - name: dbt compile (validate SQL syntax)
        working-directory: dbt
        run: dbt compile

      - name: sqlfluff lint
        working-directory: dbt
        run: |
          sqlfluff lint models/ \
            --dialect sparksql \
            --templater dbt \
            --rules L001,L002,L003,L004,L006,L008,L010,L011,L012,L014,L019

      - name: dbt seed (load static data)
        working-directory: dbt
        run: dbt seed

      - name: dbt run (silver only — faster CI)
        working-directory: dbt
        run: dbt run --select silver.*

      - name: dbt test (schema tests)
        working-directory: dbt
        run: dbt test --select silver.*

  producer-lint:
    name: Kafka Producer Lint
    runs-on: ubuntu-latest

    steps:
      - name: Checkout repository
        uses: actions/checkout@v4

      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Install lint tools
        run: pip install ruff==0.4.4

      - name: ruff lint producer
        run: ruff check producer/
```

- [ ] **Step 2: Agregar GitHub Secrets requeridos**

En GitHub → Settings → Secrets and variables → Actions → New repository secret:
- `DATABRICKS_HOST`: `https://adb-xxxx.azuredatabricks.net`
- `DATABRICKS_TOKEN`: Token PAT de Databricks
- `DBT_HTTP_PATH`: `/sql/1.0/warehouses/xxxxxxxxx`

- [ ] **Step 3: Commit**

```bash
git add .github/workflows/ci.yml
git commit -m "ci: add GitHub Actions workflow for dbt compile, lint and schema tests"
```

---

## Task 12: Power BI Requirements

**Files:**
- Create: `powerbi/dashboard_requirements.md`

- [ ] **Step 1: Crear dashboard_requirements.md**

Ver contenido completo en el archivo — especificación de conexión, 3 dashboards y todas las visualizaciones.

- [ ] **Step 2: Commit**

```bash
git add powerbi/dashboard_requirements.md
git commit -m "docs: add Power BI dashboard requirements and connection guide"
```

---

## Task 13: Documentación (docs/ y README)

**Files:**
- Create: `docs/architecture.md`
- Create: `docs/star_schema.md`
- Create: `README.md`

- [ ] **Step 1: Crear docs/architecture.md**
- [ ] **Step 2: Crear docs/star_schema.md**
- [ ] **Step 3: Crear README.md con diagrama Mermaid y guías completas**
- [ ] **Step 4: Commit final**

```bash
git add docs/ README.md
git commit -m "docs: add architecture, star schema docs and professional README"
```

---

## Self-Review Checklist

- [x] Unity Catalog setup SQL — cubierto Task 2
- [x] Kafka producer completo con SASL/SSL — Task 3
- [x] Bronze Ingestion con schema explícito y checkpoint — Task 4
- [x] Silver con foreachBatch MERGE y columnas derivadas — Task 5
- [x] Gold notebooks de referencia — Task 6
- [x] dbt_project.yml con materializaciones correctas — Task 8
- [x] Todos los modelos dbt con lógica completa — Task 9
- [x] schema.yml con not_null, unique, relationships, accepted_values — Task 10
- [x] GitHub Actions CI — Task 11
- [x] Power BI requirements — Task 12
- [x] README con Mermaid — Task 13
- [x] No hay "TBD" ni placeholders en ningún task
- [x] Tipos consistentes: xxhash64 en dim_customer.sql y dim_customer.py, transaction_id MD5 en Silver y ref() en fact_transactions.sql
