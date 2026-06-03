# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — fact_transactions (Referencia)
# MAGIC
# MAGIC Construye la tabla de hechos del Star Schema uniendo Silver con las
# MAGIC tres dimensiones del Gold para obtener las surrogate keys.
# MAGIC
# MAGIC > **Nota:** En producción, dbt construye esta tabla via `dbt/models/gold/fact_transactions.sql`
# MAGIC > con estrategia `incremental + merge`. Este notebook sirve para reconstrucción
# MAGIC > manual o carga inicial (full refresh).
# MAGIC
# MAGIC ## Star Schema
# MAGIC ```
# MAGIC                    dim_time
# MAGIC                       |
# MAGIC dim_customer ── fact_transactions ── dim_customer
# MAGIC  (orig)                |                (dest)
# MAGIC              dim_transaction_type
# MAGIC ```
# MAGIC
# MAGIC ## Modelo fact_transactions
# MAGIC | Columna | FK a |
# MAGIC |---------|------|
# MAGIC | time_key | dim_time.time_key |
# MAGIC | customer_orig_key | dim_customer.customer_key |
# MAGIC | customer_dest_key | dim_customer.customer_key |
# MAGIC | transaction_type_key | dim_transaction_type.transaction_type_key |

# COMMAND ----------

# MAGIC %md ## 1. Configuración

# COMMAND ----------

from pyspark.sql.functions import col, monotonically_increasing_id, xxhash64

CATALOG        = "proyecto_bi"
SILVER_TABLE   = f"{CATALOG}.silver.transactions"
DIM_TIME       = f"{CATALOG}.gold.dim_time"
DIM_CUSTOMER   = f"{CATALOG}.gold.dim_customer"
DIM_TYPE       = f"{CATALOG}.gold.dim_transaction_type"
FACT_TABLE     = f"{CATALOG}.gold.fact_transactions"

spark.sql(f"USE CATALOG {CATALOG}")
print(f"Building {FACT_TABLE}")
print(f"Sources: {SILVER_TABLE}, {DIM_TIME}, {DIM_CUSTOMER}, {DIM_TYPE}")

# COMMAND ----------

# MAGIC %md ## 2. Cargar tablas fuente

# COMMAND ----------

silver = spark.table(SILVER_TABLE)

dim_time = (
    spark.table(DIM_TIME)
    .select("time_key", "step")
)

dim_customer = spark.table(DIM_CUSTOMER).select("customer_key", "customer_id")

dim_type = (
    spark.table(DIM_TYPE)
    .select("transaction_type_key", col("type_name").alias("type"))
)

print(f"Silver rows       : {silver.count():,}")
print(f"dim_time rows     : {dim_time.count():,}")
print(f"dim_customer rows : {dim_customer.count():,}")
print(f"dim_type rows     : {dim_type.count()}")

# COMMAND ----------

# MAGIC %md ## 3. Construir fact_transactions via JOINs

# COMMAND ----------

# Alias de dim_customer para origen y destino (mismo table, dos roles)
dc_orig = dim_customer.toDF(*["customer_orig_key", "nameOrig_key"])
dc_dest = dim_customer.toDF(*["customer_dest_key", "nameDest_key"])

fact = (
    silver
    # --- JOIN dim_time ---
    .join(dim_time, on="step", how="left")
    # --- JOIN dim_customer (origen) ---
    .join(
        dc_orig,
        silver["nameOrig"] == dc_orig["nameOrig_key"],
        how="left",
    )
    # --- JOIN dim_customer (destino) ---
    .join(
        dc_dest,
        silver["nameDest"] == dc_dest["nameDest_key"],
        how="left",
    )
    # --- JOIN dim_transaction_type ---
    .join(dim_type, on="type", how="left")
    # --- Selección final ---
    .select(
        monotonically_increasing_id().alias("fact_id"),
        silver["transaction_id"],
        col("time_key"),
        col("customer_orig_key"),
        col("customer_dest_key"),
        col("transaction_type_key"),
        silver["amount"],
        silver["oldbalanceOrg"],
        silver["newbalanceOrig"],
        silver["oldbalanceDest"],
        silver["newbalanceDest"],
        silver["balance_diff_orig"],
        silver["balance_diff_dest"],
        silver["isFraud"],
        silver["isFlaggedFraud"],
        silver["ingestion_time"],
    )
)

total = fact.count()
fraud = fact.filter(col("isFraud") == True).count()
print(f"fact_transactions rows : {total:,}")
print(f"Fraud transactions     : {fraud:,} ({fraud/total*100:.4f}%)")

# COMMAND ----------

# MAGIC %md ## 4. Guardar como Delta Table en Gold

# COMMAND ----------

(
    fact.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .option("delta.autoOptimize.optimizeWrite", "true")
    .option("delta.autoOptimize.autoCompact", "true")
    .saveAsTable(FACT_TABLE)
)

print(f"✓ {FACT_TABLE} created.")

# COMMAND ----------

# MAGIC %md ## 5. Validar integridad referencial

# COMMAND ----------

# Verificar que transaction_id es único en fact
dup_facts = (
    spark.table(FACT_TABLE)
    .groupBy("transaction_id")
    .count()
    .filter(col("count") > 1)
    .count()
)
print(f"Duplicate transaction_ids in fact: {dup_facts} (expected: 0)")

# Verificar que no hay NULLs en FKs críticas
nulls_time = spark.table(FACT_TABLE).filter(col("time_key").isNull()).count()
nulls_orig = spark.table(FACT_TABLE).filter(col("customer_orig_key").isNull()).count()
nulls_type = spark.table(FACT_TABLE).filter(col("transaction_type_key").isNull()).count()

print(f"NULL time_key            : {nulls_time} (expected: 0)")
print(f"NULL customer_orig_key   : {nulls_orig} (expected: 0)")
print(f"NULL transaction_type_key: {nulls_type} (expected: 0)")

# COMMAND ----------

# MAGIC %md ## 6. Resumen del Star Schema

# COMMAND ----------

display(
    spark.table(FACT_TABLE)
    .join(dim_type.withColumnRenamed("type", "type_name2"), on="transaction_type_key")
    .groupBy("type_name2", "isFraud")
    .agg({"amount": "sum", "transaction_id": "count"})
    .withColumnRenamed("sum(amount)", "total_amount")
    .withColumnRenamed("count(transaction_id)", "total_count")
    .orderBy("type_name2", "isFraud")
)
