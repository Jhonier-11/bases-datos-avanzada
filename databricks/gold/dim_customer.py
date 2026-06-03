# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — dim_customer (Referencia)
# MAGIC
# MAGIC Construye la dimensión de clientes unificando orígenes y destinos de
# MAGIC `proyecto_bi.silver.transactions`. La surrogate key es determinista:
# MAGIC `xxhash64(customer_id)`.
# MAGIC
# MAGIC > **Nota:** En producción, dbt construye esta tabla via `dbt/models/gold/dim_customer.sql`.
# MAGIC > Este notebook sirve para reconstrucción manual, debugging o demostración académica.
# MAGIC
# MAGIC ## Modelo
# MAGIC | Columna | Tipo | Descripción |
# MAGIC |---------|------|-------------|
# MAGIC | customer_key | BIGINT | xxhash64(customer_id) — surrogate key determinista |
# MAGIC | customer_id | STRING | nameOrig o nameDest |
# MAGIC | customer_type | STRING | 'C' = cliente, 'M' = merchant |
# MAGIC
# MAGIC ## Convención de naming PaySim
# MAGIC - `C` prefijo: clientes individuales (ej. C1231006815)
# MAGIC - `M` prefijo: merchants / comercios (ej. M1979787155)

# COMMAND ----------

# MAGIC %md ## 1. Configuración

# COMMAND ----------

from pyspark.sql.functions import col, xxhash64

CATALOG              = "proyecto_bi"
SILVER_TABLE         = f"{CATALOG}.silver.transactions"
DIM_CUSTOMER_TABLE   = f"{CATALOG}.gold.dim_customer"

spark.sql(f"USE CATALOG {CATALOG}")
print(f"Building {DIM_CUSTOMER_TABLE} from {SILVER_TABLE}")

# COMMAND ----------

# MAGIC %md ## 2. Construir dim_customer

# COMMAND ----------

# Clientes origen
orig_customers = (
    spark.table(SILVER_TABLE)
    .select(col("nameOrig").alias("customer_id"))
    .distinct()
)

# Clientes destino
dest_customers = (
    spark.table(SILVER_TABLE)
    .select(col("nameDest").alias("customer_id"))
    .distinct()
)

# Unión completa sin duplicados
all_customers = orig_customers.union(dest_customers).distinct()

# Construir dimensión con surrogate key determinista
dim_customer = (
    all_customers
    .withColumn("customer_key", xxhash64(col("customer_id")))
    .withColumn(
        "customer_type",
        col("customer_id").substr(1, 1),
    )
    .select("customer_key", "customer_id", "customer_type")
    .orderBy("customer_key")
)

total = dim_customer.count()
print(f"dim_customer rows: {total:,}")
dim_customer.groupBy("customer_type").count().show()

# COMMAND ----------

# MAGIC %md ## 3. Guardar como Delta Table en Gold

# COMMAND ----------

(
    dim_customer.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .option("delta.autoOptimize.optimizeWrite", "true")
    .saveAsTable(DIM_CUSTOMER_TABLE)
)

print(f"✓ {DIM_CUSTOMER_TABLE} created with {spark.table(DIM_CUSTOMER_TABLE).count():,} rows")

# COMMAND ----------

# MAGIC %md ## 4. Validar integridad

# COMMAND ----------

# customer_key debe ser único (xxhash64 puede colisionar teóricamente, verificar)
duplicates = (
    spark.table(DIM_CUSTOMER_TABLE)
    .groupBy("customer_key")
    .count()
    .filter(col("count") > 1)
    .count()
)
print(f"Duplicate customer_keys: {duplicates} (expected: 0)")

# Distribución por tipo
display(spark.table(DIM_CUSTOMER_TABLE).groupBy("customer_type").count().orderBy("customer_type"))
