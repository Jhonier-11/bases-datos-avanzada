# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Transformation — PaySim Fraud Detection
# MAGIC
# MAGIC Lee `proyecto_bi.bronze.transactions` en modo streaming y aplica:
# MAGIC
# MAGIC | Transformación | Detalle |
# MAGIC |----------------|---------|
# MAGIC | Limpieza | Filtra `amount > 0`, nameOrig/nameDest NOT NULL |
# MAGIC | Deduplicación | `dropDuplicates(["transaction_id"])` por micro-batch |
# MAGIC | Tipos | DOUBLE → DECIMAL(18,2), INT → BOOLEAN |
# MAGIC | Columnas derivadas | `hour`, `day`, `balance_diff_orig`, `balance_diff_dest`, `transaction_id` |
# MAGIC | Persistencia | MERGE incremental en `proyecto_bi.silver.transactions` |
# MAGIC
# MAGIC ## Arquitectura
# MAGIC ```
# MAGIC proyecto_bi.bronze.transactions (readStream Delta)
# MAGIC         ↓  foreachBatch
# MAGIC transform_to_silver() → dropDuplicates()
# MAGIC         ↓  MERGE ON transaction_id
# MAGIC proyecto_bi.silver.transactions (Delta Lake)
# MAGIC ```
# MAGIC
# MAGIC ## Cluster Requirements
# MAGIC - Databricks Runtime 14.3 LTS
# MAGIC - No se requieren librerías Maven adicionales (solo Delta Lake incluido en DBR)

# COMMAND ----------

# MAGIC %md ## 1. Imports y configuración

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

CATALOG         = "proyecto_bi"
BRONZE_TABLE    = f"{CATALOG}.bronze.transactions"
SILVER_TABLE    = f"{CATALOG}.silver.transactions"
CHECKPOINT_PATH = f"/Volumes/{CATALOG}/silver/checkpoints/transactions"

print(f"Source  : {BRONZE_TABLE}")
print(f"Target  : {SILVER_TABLE}")
print(f"Checkpoint: {CHECKPOINT_PATH}")

# COMMAND ----------

# MAGIC %md ## 2. Crear tabla Silver si no existe
# MAGIC
# MAGIC Idempotente — seguro ejecutar múltiples veces.

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
    transaction_id     STRING           COMMENT 'MD5(nameOrig||step||amount) — clave natural única',
    step               INT              COMMENT 'Paso de simulación PaySim',
    hour               INT              COMMENT 'Hora del día: step % 24 (rango 0-23)',
    day                INT              COMMENT 'Día de simulación: step DIV 24',
    type               STRING           COMMENT 'Tipo de transacción PaySim',
    amount             DECIMAL(18,2)    COMMENT 'Monto de la transacción',
    nameOrig           STRING           COMMENT 'ID del cliente que origina la transacción',
    oldbalanceOrg      DECIMAL(18,2)    COMMENT 'Balance del origen antes de la transacción',
    newbalanceOrig     DECIMAL(18,2)    COMMENT 'Balance del origen después de la transacción',
    balance_diff_orig  DECIMAL(18,2)    COMMENT 'newbalanceOrig - oldbalanceOrg',
    nameDest           STRING           COMMENT 'ID del cliente destinatario',
    oldbalanceDest     DECIMAL(18,2)    COMMENT 'Balance del destino antes de la transacción',
    newbalanceDest     DECIMAL(18,2)    COMMENT 'Balance del destino después de la transacción',
    balance_diff_dest  DECIMAL(18,2)    COMMENT 'newbalanceDest - oldbalanceDest',
    isFraud            BOOLEAN          COMMENT 'True si la transacción es fraude confirmado',
    isFlaggedFraud     BOOLEAN          COMMENT 'True si fue flaggeada por el sistema anti-fraude',
    ingestion_time     TIMESTAMP        COMMENT 'Timestamp de ingesta en la capa Bronze',
    _partition_date    DATE             COMMENT 'Fecha de partición física'
)
USING DELTA
PARTITIONED BY (_partition_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true',
    'delta.enableChangeDataFeed'       = 'true'
)
COMMENT 'Capa Silver: transacciones PaySim limpias, tipadas y deduplicadas'
""")

print(f"✓ Table {SILVER_TABLE} ready.")

# COMMAND ----------

# MAGIC %md ## 3. Función de transformación Bronze → Silver

# COMMAND ----------

def transform_to_silver(df: DataFrame) -> DataFrame:
    """
    Aplica todas las transformaciones de Bronze a Silver:
    - Filtros de calidad de datos
    - Generación de transaction_id (clave natural MD5)
    - Columnas derivadas de tiempo (hour, day)
    - Cast de tipos numéricos a DECIMAL(18,2)
    - Cast de flags INT a BOOLEAN
    - Columnas de diferencia de balance
    """
    return (
        df
        # ---------------------------------------------------------------
        # Filtros de calidad — descartar registros inválidos
        # ---------------------------------------------------------------
        .filter(col("amount") > 0)
        .filter(col("nameOrig").isNotNull())
        .filter(col("nameDest").isNotNull())
        .filter(col("type").isNotNull())
        .filter(col("step").isNotNull())
        # ---------------------------------------------------------------
        # Clave natural determinista: MD5(nameOrig || step || amount)
        # ---------------------------------------------------------------
        .withColumn(
            "transaction_id",
            md5(concat_ws("||",
                col("nameOrig"),
                col("step").cast("string"),
                col("amount").cast("string"),
            )),
        )
        # ---------------------------------------------------------------
        # Columnas derivadas de tiempo
        # ---------------------------------------------------------------
        .withColumn("hour", expr("step % 24"))
        .withColumn("day",  expr("CAST(step / 24 AS INT)"))
        # ---------------------------------------------------------------
        # Conversión de tipos numéricos
        # ---------------------------------------------------------------
        .withColumn("amount",         col("amount").cast(DecimalType(18, 2)))
        .withColumn("oldbalanceOrg",  col("oldbalanceOrg").cast(DecimalType(18, 2)))
        .withColumn("newbalanceOrig", col("newbalanceOrig").cast(DecimalType(18, 2)))
        .withColumn("oldbalanceDest", col("oldbalanceDest").cast(DecimalType(18, 2)))
        .withColumn("newbalanceDest", col("newbalanceDest").cast(DecimalType(18, 2)))
        # ---------------------------------------------------------------
        # Columnas derivadas de balance
        # ---------------------------------------------------------------
        .withColumn(
            "balance_diff_orig",
            (col("newbalanceOrig") - col("oldbalanceOrg")).cast(DecimalType(18, 2)),
        )
        .withColumn(
            "balance_diff_dest",
            (col("newbalanceDest") - col("oldbalanceDest")).cast(DecimalType(18, 2)),
        )
        # ---------------------------------------------------------------
        # Conversión INT → BOOLEAN para flags de fraude
        # ---------------------------------------------------------------
        .withColumn("isFraud",        col("isFraud").cast(BooleanType()))
        .withColumn("isFlaggedFraud", col("isFlaggedFraud").cast(BooleanType()))
        # ---------------------------------------------------------------
        # Selección final — orden de columnas del schema Silver
        # ---------------------------------------------------------------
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

# MAGIC %md ## 4. foreachBatch: MERGE incremental en Silver

# COMMAND ----------

def upsert_to_silver(micro_batch_df: DataFrame, batch_id: int) -> None:
    """
    Función foreachBatch que:
    1. Transforma el micro-batch Bronze → Silver
    2. Deduplica por transaction_id dentro del batch
    3. Hace MERGE en la tabla Silver (insert only — no updates esperados)
    """
    if micro_batch_df.isEmpty():
        print(f"Batch {batch_id}: empty, skipping.")
        return

    # Transformar
    transformed = transform_to_silver(micro_batch_df)

    # Deduplicar dentro del micro-batch
    deduped = transformed.dropDuplicates(["transaction_id"])
    batch_count = deduped.count()

    # MERGE contra Silver
    silver_delta = DeltaTable.forName(spark, SILVER_TABLE)

    (
        silver_delta.alias("target")
        .merge(
            deduped.alias("source"),
            "target.transaction_id = source.transaction_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(f"Batch {batch_id}: {batch_count:,} records merged into {SILVER_TABLE}")

# COMMAND ----------

# MAGIC %md ## 5. Leer Bronze stream y escribir a Silver

# COMMAND ----------

bronze_stream = (
    spark.readStream
    .format("delta")
    .option("ignoreChanges", "true")
    .table(BRONZE_TABLE)
)

silver_query = (
    bronze_stream
    .writeStream
    .format("delta")
    .foreachBatch(upsert_to_silver)
    .outputMode("update")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="60 seconds")
    .start()
)

print(f"✓ Silver streaming query started")
print(f"  ID        : {silver_query.id}")
print(f"  Source    : {BRONZE_TABLE}")
print(f"  Target    : {SILVER_TABLE}")
print(f"  Trigger   : 60 seconds")
print(f"  Pattern   : foreachBatch + MERGE")

# COMMAND ----------

# MAGIC %md ## 6. Métricas de calidad de datos

# COMMAND ----------

# Ejecutar bajo demanda para ver el estado actual de las capas
bronze_count = spark.table(BRONZE_TABLE).count()
silver_count = spark.table(SILVER_TABLE).count()
fraud_count  = spark.table(SILVER_TABLE).filter(col("isFraud") == True).count()
dedup_rate   = (bronze_count - silver_count) / bronze_count * 100 if bronze_count > 0 else 0

print("=" * 50)
print("Data Quality Metrics")
print("=" * 50)
print(f"Bronze records : {bronze_count:,}")
print(f"Silver records : {silver_count:,}")
print(f"Dedup rate     : {dedup_rate:.2f}%")
print(f"Fraud records  : {fraud_count:,}")
if silver_count > 0:
    print(f"Fraud rate     : {fraud_count/silver_count*100:.4f}%")

# COMMAND ----------

# Distribución por tipo de transacción
display(
    spark.table(SILVER_TABLE)
    .groupBy("type")
    .agg(
        {"isFraud": "sum", "amount": "sum", "transaction_id": "count"}
    )
    .withColumnRenamed("sum(isFraud)", "fraud_count")
    .withColumnRenamed("sum(amount)", "total_amount")
    .withColumnRenamed("count(transaction_id)", "total_count")
    .orderBy(col("total_count").desc())
)

# COMMAND ----------

# Para detener el stream (solo si es necesario):
# silver_query.stop()
# print("Silver stream stopped.")
