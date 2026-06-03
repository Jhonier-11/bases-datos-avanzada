# Design Spec: Fraud Detection Lakehouse — PaySim
**Date:** 2026-06-02  
**Author:** Senior Data Engineer / Databricks Architect  
**Status:** Approved

---

## 1. Objetivo

Construir un pipeline de detección de fraude financiero completo sobre Databricks Lakehouse Architecture, siguiendo la arquitectura Medallion (Bronze → Silver → Gold), usando el dataset PaySim como fuente de datos y Confluent Cloud Kafka como transporte de eventos. El proyecto es de carácter académico para la asignatura Bases de Datos Avanzada.

---

## 2. Decisiones de Diseño

| Decisión | Elección | Razón |
|----------|----------|-------|
| Entorno Databricks | Workspace completo (Trial/universidad) | Requiere Unity Catalog, SQL Warehouse y Structured Streaming |
| Kafka | Confluent Cloud free tier | SASL/SSL, gestionado, sin infraestructura local |
| Transformaciones Gold | dbt-databricks sobre SQL Warehouse | Separación de roles: ingeniería (PySpark) vs analítica (dbt/SQL) |
| Arquitectura | Medallion pura (no Lambda) | PaySim ~6M filas no justifica doble ruta batch+streaming |
| Gobernanza | Unity Catalog | Lineage, access control, y compatibilidad con Power BI DirectQuery |

---

## 3. Arquitectura General

```
CSV PaySim (Fraud.csv ~6M filas)
        ↓
kafka_producer.py (confluent-kafka, Python)
        ↓
Confluent Cloud Topic: paysim-transactions
  Partitions: 3 | Retention: 24h | Format: JSON | Auth: SASL/SSL
        ↓
Databricks Structured Streaming (bronze_ingestion.py)
  maven: spark-sql-kafka-0-10_2.12:3.5.0
  Trigger: processingTime=30s | Checkpoint: Unity Catalog Volume
        ↓
Bronze Delta Table (proyecto_bi.bronze.transactions)
  Append-only | raw JSON + ingestion_time + source | particionado por _partition_date
        ↓
silver_transactions.py (foreachBatch MERGE)
  Trigger: processingTime=60s | Deduplicación por transaction_id
        ↓
Silver Delta Table (proyecto_bi.silver.transactions)
  Tipada | columnas derivadas (hour, day, balance_diff) | MERGE incremental
        ↓
dbt-databricks (SQL Warehouse HTTP path)
  dbt run --select gold.*
        ↓
Gold Star Schema (proyecto_bi.gold.*)
  dim_time | dim_customer | dim_transaction_type | fact_transactions
        ↓
SQL Warehouse (serverless) → Power BI DirectQuery
```

---

## 4. Modelo de Datos

### 4.1 Bronze — `proyecto_bi.bronze.transactions`

| Columna | Tipo | Descripción |
|---------|------|-------------|
| raw_payload | STRING | JSON completo del evento Kafka |
| step | INT | Paso de simulación |
| type | STRING | Tipo de transacción |
| amount | DOUBLE | Monto |
| nameOrig | STRING | Cliente origen |
| oldbalanceOrg | DOUBLE | Balance previo origen |
| newbalanceOrig | DOUBLE | Balance posterior origen |
| nameDest | STRING | Cliente destino |
| oldbalanceDest | DOUBLE | Balance previo destino |
| newbalanceDest | DOUBLE | Balance posterior destino |
| isFraud | INT | Label de fraude |
| isFlaggedFraud | INT | Flag del sistema |
| ingestion_time | TIMESTAMP | Timestamp de ingesta |
| source | STRING | 'kafka-confluent' |
| _partition_date | DATE | Partición física |

### 4.2 Silver — `proyecto_bi.silver.transactions`

| Columna | Tipo | Descripción |
|---------|------|-------------|
| transaction_id | STRING | MD5(nameOrig + step + amount) — PK natural |
| step | INT | Paso de simulación |
| hour | INT | step % 24 |
| day | INT | step // 24 |
| type | STRING | Tipo de transacción |
| amount | DECIMAL(18,2) | Monto |
| nameOrig | STRING | Cliente origen |
| oldbalanceOrg | DECIMAL(18,2) | Balance previo origen |
| newbalanceOrig | DECIMAL(18,2) | Balance posterior origen |
| balance_diff_orig | DECIMAL(18,2) | newbalanceOrig - oldbalanceOrg |
| nameDest | STRING | Cliente destino |
| oldbalanceDest | DECIMAL(18,2) | Balance previo destino |
| newbalanceDest | DECIMAL(18,2) | Balance posterior destino |
| balance_diff_dest | DECIMAL(18,2) | newbalanceDest - oldbalanceDest |
| isFraud | BOOLEAN | Label de fraude |
| isFlaggedFraud | BOOLEAN | Flag del sistema |
| ingestion_time | TIMESTAMP | Timestamp de ingesta |
| _partition_date | DATE | Partición física |

### 4.3 Gold — Star Schema

**`dim_time`**
| Columna | Tipo | Descripción |
|---------|------|-------------|
| time_key | INT PK | step original |
| step | INT | Paso de simulación |
| hour | INT | step % 24 |
| day | INT | step // 24 |
| week | INT | step // 168 |
| period | STRING | 'AM' / 'PM' |

**`dim_customer`**
| Columna | Tipo | Descripción |
|---------|------|-------------|
| customer_key | BIGINT PK | xxhash64(customer_id) — surrogate key determinista |
| customer_id | STRING | nameOrig o nameDest |
| customer_type | STRING | 'C' cliente, 'M' merchant |

**`dim_transaction_type`**
| Columna | Tipo | Descripción |
|---------|------|-------------|
| transaction_type_key | INT PK | Surrogate key (seed) |
| type_name | STRING | TRANSFER, CASH_OUT, CASH_IN, PAYMENT, DEBIT |
| is_high_risk | BOOLEAN | true para TRANSFER y CASH_OUT |

**`fact_transactions`**
| Columna | Tipo | Descripción |
|---------|------|-------------|
| fact_id | BIGINT PK | row_number() OVER (ORDER BY transaction_id) en dbt |
| transaction_id | STRING | NK — unique_key dbt incremental |
| time_key | INT FK | → dim_time |
| customer_orig_key | BIGINT FK | → dim_customer |
| customer_dest_key | BIGINT FK | → dim_customer |
| transaction_type_key | INT FK | → dim_transaction_type |
| amount | DECIMAL(18,2) | Monto |
| oldbalanceOrg | DECIMAL(18,2) | |
| newbalanceOrig | DECIMAL(18,2) | |
| oldbalanceDest | DECIMAL(18,2) | |
| newbalanceDest | DECIMAL(18,2) | |
| balance_diff_orig | DECIMAL(18,2) | |
| balance_diff_dest | DECIMAL(18,2) | |
| isFraud | BOOLEAN | |
| isFlaggedFraud | BOOLEAN | |

---

## 5. Pipeline de Streaming

### 5.1 Bronze Ingestion

- **Trigger:** `processingTime = "30 seconds"`
- **Output mode:** `append`
- **Checkpoint:** `/Volumes/proyecto_bi/bronze/checkpoints/transactions`
- **Schema enforcement:** schema explícito definido en el notebook (no schema inference)
- **Transformaciones:** parse JSON, add `ingestion_time`, add `source`, add `_partition_date`

### 5.2 Silver Transformation

- **Trigger:** `processingTime = "60 seconds"`
- **Patrón:** `foreachBatch` → MERGE INTO silver_transactions
- **Deduplicación:** `dropDuplicates(["transaction_id"])` antes del MERGE
- **Filtros de calidad:** `amount > 0`, `nameOrig IS NOT NULL`, `nameDest IS NOT NULL`
- **Columnas derivadas:** `hour`, `day`, `balance_diff_orig`, `balance_diff_dest`, `transaction_id`
- **Checkpoint:** `/Volumes/proyecto_bi/silver/checkpoints/transactions`

### 5.3 Gold (dbt)

- **Materialización:** `dim_*` → `table`, `fact_transactions` → `incremental`
- **unique_key:** `transaction_id` en fact_transactions
- **Estrategia incremental:** `merge`
- **Tests:** `not_null`, `unique`, `relationships` en schema.yml
- **Ejecución:** Databricks Workflow Task (job scheduled cada hora)

---

## 6. Unity Catalog

```sql
CREATE CATALOG IF NOT EXISTS proyecto_bi;
CREATE SCHEMA IF NOT EXISTS proyecto_bi.bronze;
CREATE SCHEMA IF NOT EXISTS proyecto_bi.silver;
CREATE SCHEMA IF NOT EXISTS proyecto_bi.gold;
CREATE VOLUME IF NOT EXISTS proyecto_bi.bronze.checkpoints;
CREATE VOLUME IF NOT EXISTS proyecto_bi.bronze.raw_files;
CREATE VOLUME IF NOT EXISTS proyecto_bi.silver.checkpoints;
```

---

## 7. Orquestación — Databricks Workflow

```
Job: fraude_bi_pipeline
  Task 1: bronze_ingestion     [Cluster continuo, notebook streaming]
  Task 2: silver_transactions  [Depende de Task 1, notebook streaming]
  Task 3: dbt_gold_run         [Depende de Task 2, dbt CLI, cada hora]
    → dbt run --select gold.*
    → dbt test
```

---

## 8. Power BI

### Dashboard Ejecutivo (KPIs)
- Total Transactions (card)
- Fraud Transactions (card)
- Fraud Rate % (gauge)
- Total Amount (card)
- Fraud Amount (card)

### Dashboard Operacional
- Fraud by Hour (line chart — dim_time.hour)
- Fraud by Transaction Type (bar chart — dim_transaction_type.type_name)
- Fraud Trend by Day (area chart — dim_time.day)
- Top 10 Fraud Origin Customers (table — dim_customer)

### Dashboard Calidad de Datos
- Null Records by column (bar chart)
- Duplicate Records detected (card)
- Data Freshness (last ingestion_time — card)
- Records Processed by layer (Bronze / Silver / Gold — comparison bar)

---

## 9. Estructura del Repositorio

```
fraude-bi-lakehouse/
├── README.md
├── docs/
│   ├── architecture.md
│   ├── star_schema.md
│   └── superpowers/specs/
├── producer/
│   ├── kafka_producer.py
│   └── requirements.txt
├── databricks/
│   ├── bronze/
│   │   └── bronze_ingestion.py
│   ├── silver/
│   │   └── silver_transactions.py
│   ├── gold/
│   │   ├── dim_time.py
│   │   ├── dim_customer.py
│   │   ├── dim_transaction_type.py
│   │   └── fact_transactions.py
│   └── workflows/
│       └── workflow_definition.md
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── silver/
│   │   │   └── silver_transactions.sql
│   │   └── gold/
│   │       ├── dim_time.sql
│   │       ├── dim_customer.sql
│   │       ├── dim_transaction_type.sql
│   │       └── fact_transactions.sql
│   ├── seeds/
│   │   └── transaction_types.csv
│   └── tests/
│       └── schema.yml
├── powerbi/
│   └── dashboard_requirements.md
├── sample_data/
│   └── .gitkeep
└── .github/
    └── workflows/
        └── ci.yml
```

---

## 10. Tecnologías y Versiones

| Tecnología | Versión / Config |
|-----------|-----------------|
| Databricks Runtime | 14.3 LTS (Spark 3.5, Scala 2.12) |
| Delta Lake | 3.1 (incluido en DBR 14.3) |
| Spark Structured Streaming | 3.5.0 |
| kafka-clients maven | org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 |
| dbt-databricks | 1.8.x |
| confluent-kafka (Python) | 2.4.0 |
| Unity Catalog | Habilitado en workspace Trial |
| SQL Warehouse | Serverless (tipo Pro o Serverless) |
| Power BI | Desktop + DirectQuery |
| Python producer | 3.11+ |

---

## 11. Consideraciones de Seguridad

- Credenciales Confluent Cloud en Databricks Secrets (`dbutils.secrets.get`)
- SQL Warehouse HTTP path en dbt `profiles.yml` (no hardcodeado)
- `.gitignore` incluye `profiles.yml`, `.env`, archivos de credenciales
- Token PAT de Databricks para dbt via variable de entorno `DATABRICKS_TOKEN`
