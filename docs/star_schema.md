# Star Schema — Fraud Detection Gold Layer

## Descripción

El Gold Layer implementa un **Star Schema** clásico con una tabla de hechos central
(`fact_transactions`) y cuatro dimensiones. Este modelo está optimizado para consultas
analíticas en Power BI via SQL Warehouse.

---

## Diagrama del Star Schema

```mermaid
erDiagram
    fact_transactions {
        BIGINT fact_id PK
        STRING transaction_id UK
        INT time_key FK
        BIGINT customer_orig_key FK
        BIGINT customer_dest_key FK
        INT transaction_type_key FK
        DECIMAL amount
        DECIMAL oldbalanceOrg
        DECIMAL newbalanceOrig
        DECIMAL oldbalanceDest
        DECIMAL newbalanceDest
        DECIMAL balance_diff_orig
        DECIMAL balance_diff_dest
        BOOLEAN isFraud
        BOOLEAN isFlaggedFraud
        TIMESTAMP ingestion_time
    }

    dim_time {
        INT time_key PK
        INT step
        INT hour
        INT day
        INT week
        STRING period
    }

    dim_customer {
        BIGINT customer_key PK
        STRING customer_id
        STRING customer_type
    }

    dim_transaction_type {
        INT transaction_type_key PK
        STRING type_name
        BOOLEAN is_high_risk
    }

    fact_transactions }o--|| dim_time : "time_key"
    fact_transactions }o--|| dim_customer : "customer_orig_key"
    fact_transactions }o--|| dim_customer : "customer_dest_key"
    fact_transactions }o--|| dim_transaction_type : "transaction_type_key"
```

---

## Descripción de Tablas

### fact_transactions

Tabla central del Star Schema. Cada fila representa una transacción financiera del dataset PaySim.

| Columna | Tipo | Nullable | Descripción |
|---------|------|----------|-------------|
| `fact_id` | BIGINT | No | Surrogate key: `ROW_NUMBER() OVER (ORDER BY transaction_id)` |
| `transaction_id` | STRING | No | Natural key: `MD5(nameOrig\|\|step\|\|amount)`. unique_key del merge dbt |
| `time_key` | INT | No | FK → `dim_time.time_key` (= step) |
| `customer_orig_key` | BIGINT | No | FK → `dim_customer.customer_key` (cliente origen) |
| `customer_dest_key` | BIGINT | No | FK → `dim_customer.customer_key` (cliente destino) |
| `transaction_type_key` | INT | No | FK → `dim_transaction_type.transaction_type_key` |
| `amount` | DECIMAL(18,2) | No | Monto de la transacción |
| `oldbalanceOrg` | DECIMAL(18,2) | Yes | Balance previo del cliente origen |
| `newbalanceOrig` | DECIMAL(18,2) | Yes | Balance posterior del cliente origen |
| `oldbalanceDest` | DECIMAL(18,2) | Yes | Balance previo del cliente destino |
| `newbalanceDest` | DECIMAL(18,2) | Yes | Balance posterior del cliente destino |
| `balance_diff_orig` | DECIMAL(18,2) | Yes | `newbalanceOrig - oldbalanceOrg` |
| `balance_diff_dest` | DECIMAL(18,2) | Yes | `newbalanceDest - oldbalanceDest` |
| `isFraud` | BOOLEAN | No | True si la transacción es fraude confirmado |
| `isFlaggedFraud` | BOOLEAN | No | True si fue flaggeada por el sistema |
| `ingestion_time` | TIMESTAMP | No | Timestamp de ingesta (para incremental dbt) |

**Estrategia dbt:** `incremental + merge` sobre `transaction_id`.
En cada run, solo procesa registros cuyo `ingestion_time > MAX(ingestion_time)` en la tabla actual.

---

### dim_time

Dimensión de tiempo basada en los pasos de simulación de PaySim.
PaySim simula **744 steps** (31 días × 24 horas), por lo que esta dimensión tiene máximo 744 filas.

| Columna | Tipo | PK | Descripción |
|---------|------|-----|-------------|
| `time_key` | INT | Si | step original — clave de la dimensión |
| `step` | INT | | Paso de simulación PaySim (1 step = 1 hora) |
| `hour` | INT | | Hora del día: `step % 24` (rango 0-23) |
| `day` | INT | | Día de simulación: `CAST(step / 24 AS INT)` (rango 0-30) |
| `week` | INT | | Semana: `CAST(step / 168 AS INT)` (rango 0-4) |
| `period` | STRING | | 'AM' si hour < 12, 'PM' si hour >= 12 |

**Nota:** `time_key = step` — no se necesita hash porque step es naturalmente único.
La granularidad es horaria (no tiene fecha real ya que PaySim usa steps relativos).

---

### dim_customer

Dimensión de clientes. Unifica todos los `nameOrig` y `nameDest` únicos de PaySim.

| Columna | Tipo | PK | Descripción |
|---------|------|-----|-------------|
| `customer_key` | BIGINT | Si | `xxhash64(customer_id)` — surrogate key determinista |
| `customer_id` | STRING | | ID del cliente (nameOrig o nameDest de PaySim) |
| `customer_type` | STRING | | Primer carácter del ID: 'C' (cliente) o 'M' (merchant) |

**Convención de naming PaySim:**
- `C` + dígitos: cliente individual (ej. `C1231006815`)
- `M` + dígitos: merchant/comercio (ej. `M1979787155`)

**Por qué xxhash64:**
- Determinista: mismo `customer_id` → misma `customer_key` siempre
- No requiere secuencia/autoincrement → ejecutable en paralelo en Spark
- 64 bits → colisiones prácticamente imposibles

**Rol doble en fact_transactions:**
`dim_customer` aparece dos veces en la estrella (como origen y como destino).
En Power BI, se configura una relación activa (customer_orig) y una inactiva (customer_dest),
usando `USERELATIONSHIP()` en las medidas que necesiten el destino.

---

### dim_transaction_type

Dimensión estática con los 5 tipos de transacción de PaySim.
Cargada desde el seed dbt (`seeds/transaction_types.csv`).

| Columna | Tipo | PK | Descripción |
|---------|------|-----|-------------|
| `transaction_type_key` | INT | Si | Surrogate key estática (1-5) |
| `type_name` | STRING | | Nombre del tipo: TRANSFER, CASH_OUT, CASH_IN, PAYMENT, DEBIT |
| `is_high_risk` | BOOLEAN | | True para TRANSFER y CASH_OUT |

**Datos de la dimensión:**

| Key | Type | High Risk | Razón |
|-----|------|-----------|-------|
| 1 | TRANSFER | ✓ | Principal vector de fraude en PaySim. Fraude real posible |
| 2 | CASH_OUT | ✓ | Extracción de fondos fraudulentos. Fraude real posible |
| 3 | CASH_IN | — | Depósitos. Raramente fraudulentos |
| 4 | PAYMENT | — | Pagos a merchants. Raramente fraudulentos |
| 5 | DEBIT | — | Débitos regulares. Raramente fraudulentos |

> En PaySim, **solo TRANSFER y CASH_OUT** tienen registros con `isFraud = 1`.
> Los demás tipos nunca son etiquetados como fraude en el dataset original.

---

## Queries de Ejemplo sobre el Star Schema

### Fraud Rate por Tipo de Transacción

```sql
SELECT
    t.type_name,
    t.is_high_risk,
    COUNT(*)                                          AS total_transactions,
    SUM(CASE WHEN f.isFraud THEN 1 ELSE 0 END)       AS fraud_count,
    ROUND(
        SUM(CASE WHEN f.isFraud THEN 1 ELSE 0 END) * 100.0 / COUNT(*),
        4
    )                                                 AS fraud_rate_pct,
    SUM(f.amount)                                     AS total_amount,
    SUM(CASE WHEN f.isFraud THEN f.amount ELSE 0 END) AS fraud_amount
FROM proyecto_bi.gold.fact_transactions f
JOIN proyecto_bi.gold.dim_transaction_type t
    ON f.transaction_type_key = t.transaction_type_key
GROUP BY t.type_name, t.is_high_risk
ORDER BY fraud_rate_pct DESC;
```

### Fraude por Hora del Día

```sql
SELECT
    dt.hour,
    dt.period,
    COUNT(*)                                          AS total_transactions,
    SUM(CASE WHEN f.isFraud THEN 1 ELSE 0 END)       AS fraud_count,
    ROUND(
        SUM(CASE WHEN f.isFraud THEN 1 ELSE 0 END) * 100.0 / COUNT(*),
        4
    )                                                 AS fraud_rate_pct
FROM proyecto_bi.gold.fact_transactions f
JOIN proyecto_bi.gold.dim_time dt
    ON f.time_key = dt.time_key
GROUP BY dt.hour, dt.period
ORDER BY dt.hour;
```

### Top 10 Clientes Origen con Mayor Monto de Fraude

```sql
SELECT
    c.customer_id,
    c.customer_type,
    COUNT(*)            AS fraud_transactions,
    SUM(f.amount)       AS fraud_amount,
    AVG(f.amount)       AS avg_fraud_amount
FROM proyecto_bi.gold.fact_transactions f
JOIN proyecto_bi.gold.dim_customer c
    ON f.customer_orig_key = c.customer_key
WHERE f.isFraud = TRUE
GROUP BY c.customer_id, c.customer_type
ORDER BY fraud_amount DESC
LIMIT 10;
```

### Resumen Ejecutivo del Star Schema

```sql
SELECT
    COUNT(*)                                                AS total_transactions,
    SUM(CASE WHEN isFraud THEN 1 ELSE 0 END)               AS fraud_transactions,
    ROUND(
        SUM(CASE WHEN isFraud THEN 1 ELSE 0 END) * 100.0 / COUNT(*),
        4
    )                                                       AS fraud_rate_pct,
    SUM(amount)                                             AS total_amount,
    SUM(CASE WHEN isFraud THEN amount ELSE 0 END)           AS fraud_amount,
    ROUND(
        SUM(CASE WHEN isFraud THEN amount ELSE 0 END) * 100.0 / SUM(amount),
        4
    )                                                       AS fraud_amount_rate_pct,
    MAX(ingestion_time)                                     AS last_ingestion
FROM proyecto_bi.gold.fact_transactions;
```

---

## Lineage del Star Schema

```
PaySim CSV (Fraud.csv)
    ↓ kafka_producer.py
Confluent Cloud Kafka
    ↓ bronze_ingestion.py (Spark Structured Streaming)
proyecto_bi.bronze.transactions
    ↓ silver_transactions.py (foreachBatch MERGE)
proyecto_bi.silver.transactions
    ├──→ dbt: dim_time.sql          → proyecto_bi.gold.dim_time
    ├──→ dbt: dim_customer.sql      → proyecto_bi.gold.dim_customer
    ├──→ seeds/transaction_types.csv → proyecto_bi.gold.dim_transaction_type
    └──→ dbt: fact_transactions.sql → proyecto_bi.gold.fact_transactions
                                          (JOIN dim_time + dim_customer×2 + dim_transaction_type)
```
