# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — dim_time (Referencia)
# MAGIC
# MAGIC Construye la dimensión de tiempo desde `proyecto_bi.silver.transactions`.
# MAGIC
# MAGIC > **Nota:** En producción, dbt construye esta tabla via `dbt/models/gold/dim_time.sql`.
# MAGIC > Este notebook sirve para reconstrucción manual, debugging o demostración académica.
# MAGIC
# MAGIC ## Modelo
# MAGIC | Columna | Tipo | Descripción |
# MAGIC |---------|------|-------------|
# MAGIC | time_key | INT | step original — PK |
# MAGIC | step | INT | Paso de simulación |
# MAGIC | hour | INT | step % 24 (0-23) |
# MAGIC | day | INT | step // 24 |
# MAGIC | week | INT | step // 168 |
# MAGIC | period | STRING | 'AM' si hour < 12, 'PM' si >= 12 |

# COMMAND ----------

# MAGIC %md ## 1. Configuración

# COMMAND ----------

from pyspark.sql.functions import col, expr, when

CATALOG         = "proyecto_bi"
SILVER_TABLE    = f"{CATALOG}.silver.transactions"
DIM_TIME_TABLE  = f"{CATALOG}.gold.dim_time"

spark.sql(f"USE CATALOG {CATALOG}")
print(f"Building {DIM_TIME_TABLE} from {SILVER_TABLE}")

# COMMAND ----------

# MAGIC %md ## 2. Construir dim_time

# COMMAND ----------

dim_time = (
    spark.table(SILVER_TABLE)
    .select(col("step"), col("hour"), col("day"))
    .distinct()
    .withColumn("time_key", col("step"))
    .withColumn("week", expr("CAST(step / 168 AS INT)"))
    .withColumn(
        "period",
        when(col("hour") < 12, "AM").otherwise("PM"),
    )
    .select("time_key", "step", "hour", "day", "week", "period")
    .orderBy("time_key")
)

print(f"dim_time rows: {dim_time.count():,}")
dim_time.show(10, truncate=False)

# COMMAND ----------

# MAGIC %md ## 3. Guardar como Delta Table en Gold

# COMMAND ----------

(
    dim_time.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .option("delta.autoOptimize.optimizeWrite", "true")
    .saveAsTable(DIM_TIME_TABLE)
)

print(f"✓ {DIM_TIME_TABLE} created with {spark.table(DIM_TIME_TABLE).count():,} rows")

# COMMAND ----------

# MAGIC %md ## 4. Validar integridad

# COMMAND ----------

# Verificar que time_key es único
duplicates = (
    spark.table(DIM_TIME_TABLE)
    .groupBy("time_key")
    .count()
    .filter(col("count") > 1)
    .count()
)
print(f"Duplicate time_keys: {duplicates} (expected: 0)")

# Verificar rango de hour
spark.table(DIM_TIME_TABLE).select("hour").summary("min", "max").show()

# Distribución de periodos
spark.table(DIM_TIME_TABLE).groupBy("period").count().show()
