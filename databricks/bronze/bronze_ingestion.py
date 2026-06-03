# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Ingestion — PaySim Fraud Detection
# MAGIC
# MAGIC Lee eventos JSON desde Confluent Cloud Kafka y los persiste en la tabla
# MAGIC `proyecto_bi.bronze.transactions` usando Spark Structured Streaming.
# MAGIC
# MAGIC ## Arquitectura
# MAGIC ```
# MAGIC Confluent Cloud (paysim-transactions)
# MAGIC         ↓  SASL/SSL
# MAGIC Spark Structured Streaming
# MAGIC         ↓  Trigger: 30s | Mode: append
# MAGIC proyecto_bi.bronze.transactions (Delta Lake)
# MAGIC ```
# MAGIC
# MAGIC ## Cluster Requirements
# MAGIC - **Runtime:** Databricks 14.3 LTS (Spark 3.5, Scala 2.12)
# MAGIC - **Maven libraries** (agregar en Cluster Libraries):
# MAGIC   - `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0`
# MAGIC   - `org.apache.kafka:kafka-clients:3.5.0`
# MAGIC
# MAGIC ## Secret Scope Setup (ejecutar una vez en terminal)
# MAGIC ```bash
# MAGIC databricks secrets create-scope --scope confluent
# MAGIC databricks secrets put --scope confluent --key bootstrap_servers
# MAGIC databricks secrets put --scope confluent --key api_key
# MAGIC databricks secrets put --scope confluent --key api_secret
# MAGIC ```

# COMMAND ----------

# MAGIC %md ## 1. Imports y configuración

# COMMAND ----------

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

# ---------------------------------------------------------------------------
# Credenciales desde Databricks Secrets — NUNCA hardcodear en el notebook
# ---------------------------------------------------------------------------
BOOTSTRAP_SERVERS = dbutils.secrets.get(scope="confluent", key="bootstrap_servers")
API_KEY           = dbutils.secrets.get(scope="confluent", key="api_key")
API_SECRET        = dbutils.secrets.get(scope="confluent", key="api_secret")

# ---------------------------------------------------------------------------
# Constantes del pipeline
# ---------------------------------------------------------------------------
KAFKA_TOPIC     = "paysim-transactions"
CATALOG         = "proyecto_bi"
BRONZE_SCHEMA   = "bronze"
BRONZE_TABLE    = f"{CATALOG}.{BRONZE_SCHEMA}.transactions"
CHECKPOINT_PATH = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/checkpoints/transactions"

print(f"Target table  : {BRONZE_TABLE}")
print(f"Checkpoint    : {CHECKPOINT_PATH}")
print(f"Kafka topic   : {KAFKA_TOPIC}")

# COMMAND ----------

# MAGIC %md ## 2. Schema explícito del payload JSON
# MAGIC
# MAGIC Definir el schema explícitamente evita la inferencia costosa en streaming
# MAGIC y garantiza que errores de schema se detecten en ingestión, no en Silver.

# COMMAND ----------

PAYSIM_SCHEMA = StructType([
    StructField("step",           IntegerType(), True),
    StructField("type",           StringType(),  True),
    StructField("amount",         DoubleType(),  True),
    StructField("nameOrig",       StringType(),  True),
    StructField("oldbalanceOrg",  DoubleType(),  True),
    StructField("newbalanceOrig", DoubleType(),  True),
    StructField("nameDest",       StringType(),  True),
    StructField("oldbalanceDest", DoubleType(),  True),
    StructField("newbalanceDest", DoubleType(),  True),
    StructField("isFraud",        IntegerType(), True),
    StructField("isFlaggedFraud", IntegerType(), True),
])

# COMMAND ----------

# MAGIC %md ## 3. Crear tabla Bronze si no existe
# MAGIC
# MAGIC La tabla se crea también en `unity_catalog_setup.sql`.
# MAGIC Este bloque es idempotente — seguro ejecutar múltiples veces.

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")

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
    source            STRING         COMMENT 'Fuente: kafka-confluent',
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

print(f"✓ Table {BRONZE_TABLE} ready.")

# COMMAND ----------

# MAGIC %md ## 4. Configurar conexión a Confluent Cloud Kafka

# COMMAND ----------

SASL_JAAS = (
    "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
    f'username="{API_KEY}" '
    f'password="{API_SECRET}";'
)

kafka_options = {
    "kafka.bootstrap.servers":         BOOTSTRAP_SERVERS,
    "kafka.security.protocol":         "SASL_SSL",
    "kafka.sasl.mechanisms":           "PLAIN",
    "kafka.sasl.jaas.config":          SASL_JAAS,
    "subscribe":                       KAFKA_TOPIC,
    "startingOffsets":                 "latest",
    "failOnDataLoss":                  "false",
    "maxOffsetsPerTrigger":            "50000",
    "kafka.session.timeout.ms":        "45000",
    "kafka.request.timeout.ms":        "60000",
}

# COMMAND ----------

# MAGIC %md ## 5. Leer stream desde Kafka

# COMMAND ----------

raw_stream = (
    spark.readStream
    .format("kafka")
    .options(**kafka_options)
    .load()
)

print("Stream schema from Kafka:")
raw_stream.printSchema()

# COMMAND ----------

# MAGIC %md ## 6. Parsear payload JSON y enriquecer con metadatos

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

print("Parsed stream schema:")
parsed_stream.printSchema()

# COMMAND ----------

# MAGIC %md ## 7. Escribir a Bronze Delta Table (append)

# COMMAND ----------

bronze_query = (
    parsed_stream
    .writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="30 seconds")
    .toTable(BRONZE_TABLE)
)

print(f"✓ Streaming query started")
print(f"  ID      : {bronze_query.id}")
print(f"  Table   : {BRONZE_TABLE}")
print(f"  Trigger : 30 seconds")
print(f"  Mode    : append")

# COMMAND ----------

# MAGIC %md ## 8. Monitoreo del stream
# MAGIC
# MAGIC Ejecutar en celdas separadas sin detener el stream principal.

# COMMAND ----------

# Ver progreso del stream (ejecutar bajo demanda)
bronze_query.lastProgress

# COMMAND ----------

# Contar registros ingresados (ejecutar bajo demanda)
count = spark.table(BRONZE_TABLE).count()
fraud = spark.table(BRONZE_TABLE).filter(col("isFraud") == 1).count()
print(f"Bronze records : {count:,}")
print(f"Fraud records  : {fraud:,} ({fraud/count*100:.4f}% if count > 0 else 0)")

# COMMAND ----------

# Muestra de datos recientes
display(
    spark.table(BRONZE_TABLE)
    .orderBy(col("ingestion_time").desc())
    .limit(20)
)

# COMMAND ----------

# Para detener el stream (solo si es necesario):
# bronze_query.stop()
# print("Stream stopped.")
