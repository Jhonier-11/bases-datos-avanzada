# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — dim_transaction_type (Referencia)
# MAGIC
# MAGIC Dimensión estática de los 5 tipos de transacción del dataset PaySim.
# MAGIC En producción se carga desde el seed dbt `seeds/transaction_types.csv`.
# MAGIC
# MAGIC > **Nota:** En producción, dbt construye esta tabla via `dbt/models/gold/dim_transaction_type.sql`
# MAGIC > usando el seed `dbt/seeds/transaction_types.csv`.
# MAGIC
# MAGIC ## Modelo
# MAGIC | Columna | Tipo | Descripción |
# MAGIC |---------|------|-------------|
# MAGIC | transaction_type_key | INT | Surrogate key estática |
# MAGIC | type_name | STRING | Nombre del tipo PaySim |
# MAGIC | is_high_risk | BOOLEAN | True para TRANSFER y CASH_OUT |
# MAGIC
# MAGIC ## Tipos PaySim y riesgo de fraude
# MAGIC | Type | Risk | Razón |
# MAGIC |------|------|-------|
# MAGIC | TRANSFER | HIGH | Principal vector de fraude en PaySim |
# MAGIC | CASH_OUT | HIGH | Extracción de fondos fraudulentos |
# MAGIC | CASH_IN | LOW | Depósitos raramente fraudulentos |
# MAGIC | PAYMENT | LOW | Pagos a merchants |
# MAGIC | DEBIT | LOW | Débitos regulares |

# COMMAND ----------

# MAGIC %md ## 1. Configuración

# COMMAND ----------

from pyspark.sql import Row

CATALOG        = "proyecto_bi"
DIM_TYPE_TABLE = f"{CATALOG}.gold.dim_transaction_type"

spark.sql(f"USE CATALOG {CATALOG}")
print(f"Building {DIM_TYPE_TABLE}")

# COMMAND ----------

# MAGIC %md ## 2. Datos estáticos de la dimensión

# COMMAND ----------

transaction_types = [
    Row(transaction_type_key=1, type_name="TRANSFER",  is_high_risk=True),
    Row(transaction_type_key=2, type_name="CASH_OUT",  is_high_risk=True),
    Row(transaction_type_key=3, type_name="CASH_IN",   is_high_risk=False),
    Row(transaction_type_key=4, type_name="PAYMENT",   is_high_risk=False),
    Row(transaction_type_key=5, type_name="DEBIT",     is_high_risk=False),
]

dim_type = spark.createDataFrame(transaction_types)
dim_type.show(truncate=False)

# COMMAND ----------

# MAGIC %md ## 3. Guardar como Delta Table en Gold

# COMMAND ----------

(
    dim_type.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(DIM_TYPE_TABLE)
)

print(f"✓ {DIM_TYPE_TABLE} created with {spark.table(DIM_TYPE_TABLE).count()} rows")

# COMMAND ----------

# MAGIC %md ## 4. Validar contra Silver (todos los types en Silver deben tener match)

# COMMAND ----------

from pyspark.sql.functions import col

types_silver = (
    spark.table(f"{CATALOG}.silver.transactions")
    .select("type")
    .distinct()
)

types_dim = spark.table(DIM_TYPE_TABLE).select("type_name")

# Tipos en Silver sin match en la dimensión
unmatched = types_silver.join(
    types_dim,
    types_silver["type"] == types_dim["type_name"],
    how="left_anti",
)

unmatched_count = unmatched.count()
print(f"Unmatched types in Silver: {unmatched_count} (expected: 0)")
if unmatched_count > 0:
    unmatched.show()
