# Fraud Detection Lakehouse — PaySim

**Asignatura:** Bases de Datos Avanzada  
**Arquitectura:** Databricks Lakehouse — Medallion (Bronze → Silver → Gold)  
**Dataset:** [PaySim — Kaggle](https://www.kaggle.com/datasets/ealaxi/paysim1/data) (~6.3M transacciones financieras simuladas)

---

## Arquitectura

```mermaid
flowchart LR
    subgraph LOCAL["Local"]
        CSV["PaySim\nFraud.csv"]
        PROD["kafka_producer.py"]
    end

    subgraph CONFLUENT["Confluent Cloud"]
        TOPIC["paysim-transactions\nKafka Topic\nSASL/SSL"]
    end

    subgraph DATABRICKS["Databricks Workspace"]
        direction TB
        subgraph BRONZE["Bronze Layer"]
            B_NB["bronze_ingestion.py\nStructured Streaming\nTrigger: 30s"]
            B_TBL[("bronze.transactions\nDelta | Append-only")]
        end
        subgraph SILVER["Silver Layer"]
            S_NB["silver_transactions.py\nforeachBatch MERGE\nTrigger: 60s"]
            S_TBL[("silver.transactions\nDelta | CDC enabled")]
        end
        subgraph GOLD["Gold Layer — Star Schema"]
            DBT["dbt-databricks\nSQL Warehouse\ndbt run gold.*"]
            G1[("dim_time")]
            G2[("dim_customer")]
            G3[("dim_transaction_type")]
            G4[("fact_transactions\nincremental merge")]
        end
        UC["Unity Catalog\nproyecto_bi"]
        WF["Databricks Workflow\nfraude_bi_pipeline"]
    end

    subgraph BI["Business Intelligence"]
        SQL["SQL Warehouse\nServerless"]
        PBI["Power BI\nDirectQuery\n3 Dashboards"]
    end

    CSV --> PROD --> TOPIC
    TOPIC --> B_NB --> B_TBL
    B_TBL --> S_NB --> S_TBL
    S_TBL --> DBT --> G1 & G2 & G3 & G4
    G1 & G2 & G3 & G4 --> SQL --> PBI
    UC -.->|gobierna| B_TBL & S_TBL & G4
    WF -.->|orquesta| B_NB & S_NB & DBT
```

---

## Stack Tecnológico

| Capa | Tecnología | Versión |
|------|-----------|---------|
| Dataset | PaySim (Kaggle) | — |
| Message Broker | Confluent Cloud Kafka | free tier |
| Kafka Client | confluent-kafka (Python) | 2.4.0 |
| Compute | Databricks Runtime | 14.3 LTS (Spark 3.5) |
| Storage | Delta Lake | 3.1 |
| Streaming | Spark Structured Streaming | 3.5.0 |
| Analytics Transform | dbt-databricks | 1.8.4 |
| Query Engine | SQL Warehouse Serverless | — |
| Governance | Unity Catalog | — |
| BI | Power BI Desktop | Latest |
| CI/CD | GitHub Actions | — |

---

## Estructura del Repositorio

```
fraude-bi-lakehouse/
├── README.md
├── .gitignore
│
├── docs/
│   ├── architecture.md          # Arquitectura detallada + componentes
│   └── star_schema.md           # Modelo Star Schema + queries de ejemplo
│
├── producer/
│   ├── kafka_producer.py        # Producer Python para Confluent Cloud
│   ├── requirements.txt         # confluent-kafka, pandas, tqdm, dotenv
│   └── .env.example             # Template de variables de entorno
│
├── databricks/
│   ├── setup/
│   │   └── unity_catalog_setup.sql      # DDL: catalog, schemas, volumes
│   ├── bronze/
│   │   └── bronze_ingestion.py          # Streaming: Kafka → Bronze Delta
│   ├── silver/
│   │   └── silver_transactions.py       # Streaming: Bronze → Silver MERGE
│   ├── gold/
│   │   ├── dim_time.py                  # Referencia Gold: dim_time
│   │   ├── dim_customer.py              # Referencia Gold: dim_customer
│   │   ├── dim_transaction_type.py      # Referencia Gold: dim_transaction_type
│   │   └── fact_transactions.py         # Referencia Gold: fact_transactions
│   └── workflows/
│       └── workflow_definition.md       # Job JSON + instrucciones Databricks
│
├── dbt/
│   ├── dbt_project.yml                  # Config global dbt
│   ├── profiles.yml                     # Conexión SQL Warehouse (en .gitignore)
│   ├── seeds/
│   │   └── transaction_types.csv        # Datos estáticos dim_transaction_type
│   ├── models/
│   │   ├── silver/
│   │   │   ├── sources.yml              # Source: silver.transactions
│   │   │   └── silver_transactions.sql  # Vista sobre Silver Delta
│   │   └── gold/
│   │       ├── dim_time.sql             # Dimensión de tiempo
│   │       ├── dim_customer.sql         # Dimensión de clientes
│   │       ├── dim_transaction_type.sql # Dimensión de tipos (desde seed)
│   │       └── fact_transactions.sql    # Fact table (incremental merge)
│   └── tests/
│       └── schema.yml                   # Tests: not_null, unique, relationships
│
├── powerbi/
│   └── dashboard_requirements.md        # Spec de 3 dashboards + medidas DAX
│
├── sample_data/
│   └── .gitkeep                         # Coloca Fraud.csv aquí (no en git)
│
└── .github/
    └── workflows/
        └── ci.yml                       # CI: dbt compile, lint, tests
```

---

## Requisitos

### Local (Kafka Producer)

- Python 3.11+
- Cuenta Confluent Cloud (free tier)
- Dataset PaySim descargado de Kaggle

### Databricks

- Workspace con Unity Catalog habilitado (Trial o institucional)
- SQL Warehouse serverless
- Databricks Runtime 14.3 LTS
- Secret scope `confluent` configurado

### BI

- Power BI Desktop (Windows)
- Token PAT de Databricks para conexión DirectQuery

---

## Instalación y Ejecución

### Paso 1: Dataset

```bash
# Descargar Fraud.csv desde:
# https://www.kaggle.com/datasets/ealaxi/paysim1/data
# Colocar en:
sample_data/Fraud.csv
```

### Paso 2: Confluent Cloud

```bash
# 1. Crear cuenta en https://confluent.cloud
# 2. Crear un cluster (Basic, free tier)
# 3. Crear topic: paysim-transactions (3 particiones)
# 4. Crear API Key en Clients > API Keys
# 5. Copiar bootstrap.servers, API key y secret
```

### Paso 3: Kafka Producer (Local)

```bash
cd producer

# Crear entorno virtual
python -m venv .venv
.venv\Scripts\activate     # Windows
# source .venv/bin/activate  # Linux/Mac

# Instalar dependencias
pip install -r requirements.txt

# Configurar credenciales
cp .env.example .env
# Editar .env con tus credenciales de Confluent Cloud

# Publicar eventos (tarda ~20-30 minutos para 6.3M registros)
python kafka_producer.py ../sample_data/Fraud.csv
```

### Paso 4: Unity Catalog (Databricks)

```sql
-- Ejecutar en un notebook Databricks como Admin:
-- Copiar y pegar contenido de: databricks/setup/unity_catalog_setup.sql
```

### Paso 5: Secret Scope (Databricks)

```bash
# En terminal con Databricks CLI configurado:
databricks secrets create-scope --scope confluent
databricks secrets put --scope confluent --key bootstrap_servers
databricks secrets put --scope confluent --key api_key
databricks secrets put --scope confluent --key api_secret
```

### Paso 6: Bronze Ingestion (Databricks)

```
1. Ir a Repos en Databricks → Add Repo → URL de este repositorio
2. Abrir: databricks/bronze/bronze_ingestion.py
3. Adjuntar al cluster con Maven libs:
   - org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0
   - org.apache.kafka:kafka-clients:3.5.0
4. Ejecutar todas las celdas
5. El stream queda corriendo (trigger cada 30s)
```

### Paso 7: Silver Transformation (Databricks)

```
1. Abrir: databricks/silver/silver_transactions.py
2. Adjuntar a un cluster DBR 14.3 LTS
3. Ejecutar todas las celdas
4. El stream queda corriendo (trigger cada 60s, foreachBatch MERGE)
```

### Paso 8: dbt — Gold Star Schema

#### Instalación local de dbt

```bash
pip install dbt-databricks==1.8.4

# Configurar profiles.yml (NO commitar)
cp dbt/profiles.yml dbt/profiles.yml  # ya existe como template
# Editar con tu DATABRICKS_HOST, DBT_HTTP_PATH y DATABRICKS_TOKEN
```

#### Variables de entorno dbt

```bash
# Windows PowerShell
$env:DATABRICKS_HOST = "https://adb-xxxx.azuredatabricks.net"
$env:DATABRICKS_TOKEN = "dapixxxxxxxxxxx"
$env:DBT_HTTP_PATH = "/sql/1.0/warehouses/xxxxxxxxxx"
$env:DBT_CATALOG = "proyecto_bi"
```

#### Ejecutar dbt

```bash
cd dbt

# Cargar datos estáticos de dim_transaction_type
dbt seed

# Construir Star Schema completo
dbt run --select gold.*

# Ejecutar tests de integridad
dbt test

# Ver documentación
dbt docs generate
dbt docs serve
```

### Paso 9: SQL Warehouse — Queries de Verificación

```sql
-- Verificar conteos por capa
SELECT 'bronze' AS layer, COUNT(*) AS records FROM proyecto_bi.bronze.transactions
UNION ALL
SELECT 'silver', COUNT(*) FROM proyecto_bi.silver.transactions
UNION ALL
SELECT 'gold_fact', COUNT(*) FROM proyecto_bi.gold.fact_transactions;

-- Fraud Rate general
SELECT
    COUNT(*) AS total,
    SUM(CASE WHEN isFraud THEN 1 ELSE 0 END) AS fraud,
    ROUND(SUM(CASE WHEN isFraud THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 4) AS fraud_rate_pct
FROM proyecto_bi.gold.fact_transactions;
```

### Paso 10: Power BI

```
1. Abrir Power BI Desktop
2. Inicio → Obtener datos → Azure Databricks
3. Server: adb-xxxx.azuredatabricks.net
4. HTTP path: /sql/1.0/warehouses/xxxxxxxxxx
5. Autenticación: Token
6. Seleccionar tablas Gold: fact_transactions, dim_*
7. Modo: DirectQuery
8. Configurar relaciones según docs/star_schema.md
9. Crear medidas DAX según powerbi/dashboard_requirements.md
10. Construir 3 dashboards: Ejecutivo, Operacional, Calidad
```

---

## Databricks Workflow (Orquestación)

```bash
# Crear workflow via CLI (requiere Databricks CLI configurado):
databricks jobs create --json-file databricks/workflows/job_config.json

# O seguir las instrucciones en:
# databricks/workflows/workflow_definition.md
```

El workflow `fraude_bi_pipeline` orquesta:
1. `bronze_ingestion` — streaming continuo
2. `silver_transformation` — streaming continuo (depende de bronze)
3. `dbt_gold_run` — batch horario (depende de silver)

---

## CI/CD (GitHub Actions)

El workflow `.github/workflows/ci.yml` ejecuta en cada push:

| Job | Qué hace |
|-----|----------|
| `dbt-ci` | dbt compile + sqlfluff lint + dbt seed + dbt test (silver) |
| `producer-lint` | ruff lint/format del producer Python |
| `repo-structure` | Verifica que todos los archivos requeridos existen |

### Secrets requeridos en GitHub

```
Settings → Secrets and variables → Actions → New repository secret:
  DATABRICKS_HOST   = https://adb-xxxx.azuredatabricks.net
  DATABRICKS_TOKEN  = dapixxxxxxxx
  DBT_HTTP_PATH     = /sql/1.0/warehouses/xxxxxxxx
```

---

## Dataset PaySim — Descripción

| Columna | Tipo | Descripción |
|---------|------|-------------|
| `step` | INT | Unidad de tiempo (1 step = 1 hora). Máximo 744 (31 días) |
| `type` | STRING | TRANSFER, CASH_OUT, CASH_IN, PAYMENT, DEBIT |
| `amount` | FLOAT | Monto de la transacción |
| `nameOrig` | STRING | ID del cliente que inicia la transacción |
| `oldbalanceOrg` | FLOAT | Balance previo del origen |
| `newbalanceOrig` | FLOAT | Balance posterior del origen |
| `nameDest` | STRING | ID del cliente destinatario |
| `oldbalanceDest` | FLOAT | Balance previo del destino |
| `newbalanceDest` | FLOAT | Balance posterior del destino |
| `isFraud` | INT | 1 si es fraude real (label del dataset) |
| `isFlaggedFraud` | INT | 1 si fue flaggeada por el sistema anti-fraude |

**Estadísticas del dataset:**
- Total de transacciones: ~6,362,620
- Transacciones fraudulentas: ~8,213 (~0.13%)
- Solo TRANSFER y CASH_OUT tienen fraude real
- Período de simulación: 31 días (744 horas)

---

## Documentación Adicional

| Documento | Descripción |
|-----------|-------------|
| [`docs/architecture.md`](docs/architecture.md) | Arquitectura detallada de todos los componentes |
| [`docs/star_schema.md`](docs/star_schema.md) | Star Schema, descripciones de tablas y queries de ejemplo |
| [`databricks/workflows/workflow_definition.md`](databricks/workflows/workflow_definition.md) | Configuración del Databricks Workflow |
| [`powerbi/dashboard_requirements.md`](powerbi/dashboard_requirements.md) | Especificación de dashboards Power BI y medidas DAX |

---

## Referencias

- [Databricks Lakehouse Reference Architecture — FSI Fraud](https://github.com/databricks-industry-solutions/lakehouse-fsi-fraud)
- [PaySim Dataset — Kaggle](https://www.kaggle.com/datasets/ealaxi/paysim1/data)
- [dbt-databricks Documentation](https://docs.getdbt.com/docs/core/connect-data-platform/databricks-setup)
- [Confluent Cloud Quickstart](https://docs.confluent.io/cloud/current/get-started/index.html)
- [Databricks Structured Streaming + Kafka](https://docs.databricks.com/structured-streaming/kafka.html)
- [Delta Lake Documentation](https://docs.delta.io/latest/index.html)
- [Unity Catalog Best Practices](https://docs.databricks.com/data-governance/unity-catalog/index.html)
