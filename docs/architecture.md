# Arquitectura — Fraud Detection Lakehouse

## Visión General

Este proyecto implementa una arquitectura **Lakehouse Medallion** (Bronze → Silver → Gold)
para detección de fraude financiero en tiempo real, usando el dataset PaySim como fuente de datos simulados.

---

## Diagrama de Arquitectura Completa

```mermaid
flowchart TD
    subgraph SOURCE["Fuente de Datos"]
        CSV["PaySim\nFraud.csv\n~6.3M filas"]
    end

    subgraph PRODUCER["Producer (Local)"]
        KP["kafka_producer.py\nPython + confluent-kafka 2.4.0\nBatch: 100 registros / 10ms"]
    end

    subgraph KAFKA["Confluent Cloud (Kafka)"]
        TOPIC["Topic: paysim-transactions\nPartitions: 3\nRetention: 24h\nAuth: SASL/SSL"]
    end

    subgraph DATABRICKS["Databricks Workspace"]
        subgraph BRONZE_LAYER["Capa Bronze"]
            BN["bronze_ingestion.py\nSpark Structured Streaming\nTrigger: 30s | Mode: append\nSchema enforcement explícito"]
            BT[("proyecto_bi.bronze.transactions\nDelta Lake\nParticionado por _partition_date\nAppend-only | raw JSON")]
        end

        subgraph SILVER_LAYER["Capa Silver"]
            SN["silver_transactions.py\nforeachBatch + MERGE\nTrigger: 60s\nDeduplicación + tipos + derivadas"]
            ST[("proyecto_bi.silver.transactions\nDelta Lake\nCDC habilitado\nMERGE incremental")]
        end

        subgraph GOLD_LAYER["Capa Gold — Star Schema"]
            DBT["dbt-databricks 1.8.x\nSQL Warehouse Serverless\ndbt run --select gold.*"]
            DT[("dim_time\nDelta | table")]
            DC[("dim_customer\nDelta | table")]
            DTT[("dim_transaction_type\nDelta | table")]
            FT[("fact_transactions\nDelta | incremental\nmerge on transaction_id")]
        end

        subgraph ORCHESTRATION["Orquestación"]
            WF["Databricks Workflow\nfraude_bi_pipeline\nSchedule: cada hora"]
        end

        subgraph GOVERNANCE["Gobernanza"]
            UC["Unity Catalog\nproyecto_bi\nLineage | Access Control\nSchemas: bronze, silver, gold"]
        end
    end

    subgraph BI["Business Intelligence"]
        SQL["SQL Warehouse\nServerless\nDirectQuery endpoint"]
        PBI["Power BI Desktop\nDirectQuery\n3 Dashboards"]
    end

    subgraph CICD["CI/CD"]
        GH["GitHub Actions\ndbt compile\ndbt test\nsqlfluff lint\nruff lint"]
    end

    CSV --> KP
    KP --> TOPIC
    TOPIC --> BN
    BN --> BT
    BT --> SN
    SN --> ST
    ST --> DBT
    DBT --> DT & DC & DTT & FT
    FT --> SQL
    DT & DC & DTT --> SQL
    SQL --> PBI
    WF -.->|orquesta| BN & SN & DBT
    UC -.->|gobierna| BT & ST & DT & DC & DTT & FT
    GH -.->|valida| DBT
```

---

## Componentes del Pipeline

### 1. Kafka Producer (Local)

**Archivo:** `producer/kafka_producer.py`

Lee `Fraud.csv` fila por fila y publica cada registro como evento JSON al topic Confluent Cloud.

```
Input  : sample_data/Fraud.csv (6,362,620 filas)
Output : Confluent Cloud topic paysim-transactions
Format : JSON por evento
Key    : nameOrig (para particionado por cliente)
Auth   : SASL/SSL con API Key/Secret de Confluent
```

**Flujo interno del producer:**
```
CSV → DataFrame pandas → itertuples() → json.dumps() → Producer.produce()
                                                              ↓
                                             flush() cada 100 registros
```

### 2. Confluent Cloud Kafka

| Parámetro | Valor |
|-----------|-------|
| Tipo | Managed Kafka (free tier) |
| Topic | `paysim-transactions` |
| Particiones | 3 |
| Retención | 24 horas |
| Autenticación | SASL/SSL con API Key |
| Formato de mensaje | JSON (UTF-8) |

### 3. Bronze Ingestion (Spark Structured Streaming)

**Archivo:** `databricks/bronze/bronze_ingestion.py`

| Parámetro | Valor |
|-----------|-------|
| Runtime | Databricks 14.3 LTS (Spark 3.5) |
| Trigger | processingTime = 30 segundos |
| Output mode | append |
| Schema | Explícito (no inference) |
| Checkpoint | `/Volumes/proyecto_bi/bronze/checkpoints/` |
| Partición | `_partition_date` (fecha de ingesta) |
| Maven libs | spark-sql-kafka-0-10_2.12:3.5.0 |

**Transformaciones Bronze:**
- Parse JSON con schema explícito
- Agrega `ingestion_time = current_timestamp()`
- Agrega `source = 'kafka-confluent'`
- Agrega `_partition_date = to_date(current_timestamp())`

### 4. Silver Transformation (foreachBatch MERGE)

**Archivo:** `databricks/silver/silver_transactions.py`

| Parámetro | Valor |
|-----------|-------|
| Trigger | processingTime = 60 segundos |
| Patrón | foreachBatch + MERGE |
| Deduplicación | dropDuplicates(["transaction_id"]) |
| MERGE key | transaction_id |
| Checkpoint | `/Volumes/proyecto_bi/silver/checkpoints/` |

**Transformaciones Silver:**

| Transformación | Implementación |
|----------------|----------------|
| Clave natural | `MD5(nameOrig \|\| step \|\| amount)` |
| Hora del día | `step % 24` |
| Día | `step DIV 24` |
| Diferencia balance orig | `newbalanceOrig - oldbalanceOrg` |
| Diferencia balance dest | `newbalanceDest - oldbalanceDest` |
| Tipos numéricos | DOUBLE → DECIMAL(18,2) |
| Flags de fraude | INT → BOOLEAN |
| Filtros de calidad | amount > 0, nameOrig/nameDest NOT NULL |

### 5. Gold (dbt-databricks)

**Directorio:** `dbt/models/gold/`

Cuatro modelos SQL corriendo contra SQL Warehouse:

| Modelo | Materialización | Clave |
|--------|----------------|-------|
| `dim_time` | table | time_key = step |
| `dim_customer` | table | xxhash64(customer_id) |
| `dim_transaction_type` | table | seed CSV |
| `fact_transactions` | incremental merge | transaction_id |

### 6. SQL Warehouse + Power BI

- SQL Warehouse serverless actúa como query engine sobre Gold Delta Tables
- Power BI Desktop conecta via DirectQuery (datos siempre actualizados)
- Sin importación de datos — consultas en tiempo real al lakehouse

---

## Decisiones de Diseño

### ¿Por qué append-only en Bronze?
Bronze es la "fuente de verdad" inmutable del pipeline. Si algo falla en Silver o Gold,
se puede reprocesar desde Bronze. El append-only garantiza auditoría completa.

### ¿Por qué foreachBatch + MERGE en Silver?
Permite deduplicación a nivel de micro-batch y garantiza idempotencia.
Si el streaming se reinicia, el MERGE no duplica registros en Silver.

### ¿Por qué dbt solo para Gold?
Bronze y Silver usan PySpark porque requieren lógica de streaming (readStream/writeStream).
Gold es transformación analítica pura — ideal para SQL + dbt, más legible y testeable.

### ¿Por qué xxhash64 para dim_customer?
Determinista, rápido, distribuido. No requiere secuencia/autoincrement.
El mismo customer_id siempre produce la misma surrogate key, facilitando el MERGE en fact.

### ¿Por qué incremental + merge en fact_transactions?
Con 6M+ registros, full refresh cada hora es costoso. Incremental merge
filtra por ingestion_time > último max y hace MERGE en transaction_id.

---

## Flujo de Datos Completo

```
PaySim CSV (6.3M registros)
    ↓ kafka_producer.py (BATCH_SIZE=100, SLEEP=10ms)
    ↓ ~63,000 batches × 100 registros
Confluent Cloud [paysim-transactions topic, 3 particiones]
    ↓ readStream kafka (maxOffsetsPerTrigger=50,000)
    ↓ Trigger cada 30s
Bronze Delta [proyecto_bi.bronze.transactions]
    Schema: raw_payload + 11 campos + 3 metadatos
    Partición: _partition_date
    ↓ readStream delta (ignoreChanges=true)
    ↓ foreachBatch cada 60s
    ↓ MD5, tipos, derivadas, MERGE ON transaction_id
Silver Delta [proyecto_bi.silver.transactions]
    Schema: 18 columnas tipadas + derivadas
    CDC habilitado para dbt incremental
    ↓ dbt run --select gold.* (cada hora via Workflow)
    ↓ SQL Warehouse serverless
Gold Star Schema [proyecto_bi.gold.*]
    dim_time          (744 filas máx)
    dim_customer      (~X millones de clientes únicos)
    dim_transaction_type  (5 filas estáticas)
    fact_transactions (~6.3M filas, incremental)
    ↓ DirectQuery
Power BI (3 dashboards: Ejecutivo, Operacional, Calidad)
```

---

## Tecnologías y Versiones

| Componente | Tecnología | Versión |
|-----------|-----------|---------|
| Dataset | PaySim (Kaggle) | — |
| Message broker | Confluent Cloud Kafka | free tier |
| Kafka Python client | confluent-kafka | 2.4.0 |
| Compute | Databricks | Runtime 14.3 LTS |
| Processing engine | Apache Spark | 3.5.0 |
| Storage format | Delta Lake | 3.1 |
| kafka-clients Maven | spark-sql-kafka-0-10_2.12 | 3.5.0 |
| dbt adapter | dbt-databricks | 1.8.4 |
| Query engine | Databricks SQL Warehouse | Serverless |
| Governance | Unity Catalog | — |
| BI | Power BI Desktop | Latest |
| CI/CD | GitHub Actions | — |
| SQL Linter | sqlfluff | 3.0.7 |
| Python Linter | ruff | 0.4.4 |
