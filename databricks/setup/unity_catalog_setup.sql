-- ============================================================
-- Unity Catalog Setup — Fraud Detection Lakehouse
-- Proyecto: Bases de Datos Avanzada — PaySim Fraud Detection
--
-- Ejecutar en un notebook Databricks con permisos de Metastore Admin
-- o Account Admin. Ejecutar UNA SOLA VEZ por workspace.
-- ============================================================

-- ============================================================
-- 1. CATALOG
-- ============================================================
CREATE CATALOG IF NOT EXISTS proyecto_bi
  COMMENT 'Proyecto académico: Fraud Detection con PaySim — Bases de Datos Avanzada';

USE CATALOG proyecto_bi;

-- ============================================================
-- 2. SCHEMAS (capas Medallion)
-- ============================================================
CREATE SCHEMA IF NOT EXISTS proyecto_bi.bronze
  COMMENT 'Capa Bronze: raw data ingestada desde Kafka sin transformaciones. Append-only.';

CREATE SCHEMA IF NOT EXISTS proyecto_bi.silver
  COMMENT 'Capa Silver: datos limpios, tipados, deduplicados y con columnas derivadas.';

CREATE SCHEMA IF NOT EXISTS proyecto_bi.gold
  COMMENT 'Capa Gold: Star Schema optimizado para BI y reportes en Power BI.';

-- ============================================================
-- 3. VOLUMES (para checkpoints de Structured Streaming)
-- ============================================================
CREATE VOLUME IF NOT EXISTS proyecto_bi.bronze.checkpoints
  COMMENT 'Checkpoints del streaming Kafka → Bronze Delta';

CREATE VOLUME IF NOT EXISTS proyecto_bi.bronze.raw_files
  COMMENT 'Archivos raw para reprocesamiento manual si es necesario';

CREATE VOLUME IF NOT EXISTS proyecto_bi.silver.checkpoints
  COMMENT 'Checkpoints del streaming Bronze → Silver Delta (MERGE)';

-- ============================================================
-- 4. VERIFICACIÓN
-- ============================================================
SHOW SCHEMAS IN proyecto_bi;
SHOW VOLUMES IN proyecto_bi.bronze;
SHOW VOLUMES IN proyecto_bi.silver;

-- ============================================================
-- 5. GRANTS — ajustar según usuarios del workspace
-- ============================================================
-- Descomentar y ajustar los grupos según el workspace universitario:

-- GRANT USE CATALOG ON CATALOG proyecto_bi TO `data-engineers`;

-- GRANT USE SCHEMA, CREATE TABLE, CREATE VOLUME
--   ON SCHEMA proyecto_bi.bronze TO `data-engineers`;

-- GRANT USE SCHEMA, CREATE TABLE, CREATE VOLUME
--   ON SCHEMA proyecto_bi.silver TO `data-engineers`;

-- GRANT USE SCHEMA, CREATE TABLE
--   ON SCHEMA proyecto_bi.gold TO `data-engineers`;

-- GRANT USE SCHEMA, SELECT
--   ON SCHEMA proyecto_bi.gold TO `analysts`;

-- ============================================================
-- 6. TABLA BRONZE — crear previamente (también en el notebook)
-- ============================================================
CREATE TABLE IF NOT EXISTS proyecto_bi.bronze.transactions (
    raw_payload       STRING         COMMENT 'JSON completo del evento Kafka',
    step              INT            COMMENT 'Paso de simulación PaySim (1 step = 1 hora)',
    type              STRING         COMMENT 'Tipo de transacción: TRANSFER, CASH_OUT, etc.',
    amount            DOUBLE         COMMENT 'Monto de la transacción en unidades monetarias',
    nameOrig          STRING         COMMENT 'ID del cliente que inicia la transacción',
    oldbalanceOrg     DOUBLE         COMMENT 'Balance previo del origen',
    newbalanceOrig    DOUBLE         COMMENT 'Balance posterior del origen',
    nameDest          STRING         COMMENT 'ID del cliente destinatario',
    oldbalanceDest    DOUBLE         COMMENT 'Balance previo del destino',
    newbalanceDest    DOUBLE         COMMENT 'Balance posterior del destino',
    isFraud           INT            COMMENT '1 si la transacción es fraude confirmado, 0 si no',
    isFlaggedFraud    INT            COMMENT '1 si fue flaggeada como posible fraude por el sistema',
    ingestion_time    TIMESTAMP      COMMENT 'Timestamp de ingesta en Databricks',
    source            STRING         COMMENT 'Fuente del dato: kafka-confluent',
    _partition_date   DATE           COMMENT 'Fecha de partición física'
)
USING DELTA
PARTITIONED BY (_partition_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true',
    'delta.columnMapping.mode'         = 'name'
)
COMMENT 'Capa Bronze: raw events from Confluent Cloud Kafka — append only, no transformations';

-- ============================================================
-- 7. TABLA SILVER — crear previamente (también en el notebook)
-- ============================================================
CREATE TABLE IF NOT EXISTS proyecto_bi.silver.transactions (
    transaction_id     STRING           COMMENT 'MD5(nameOrig||step||amount) — clave natural única',
    step               INT              COMMENT 'Paso de simulación PaySim',
    hour               INT              COMMENT 'Hora del día: step % 24 (0-23)',
    day                INT              COMMENT 'Día de simulación: step DIV 24',
    type               STRING           COMMENT 'Tipo de transacción',
    amount             DECIMAL(18,2)    COMMENT 'Monto de la transacción',
    nameOrig           STRING           COMMENT 'ID del cliente origen',
    oldbalanceOrg      DECIMAL(18,2)    COMMENT 'Balance previo del origen',
    newbalanceOrig     DECIMAL(18,2)    COMMENT 'Balance posterior del origen',
    balance_diff_orig  DECIMAL(18,2)    COMMENT 'newbalanceOrig - oldbalanceOrg',
    nameDest           STRING           COMMENT 'ID del cliente destino',
    oldbalanceDest     DECIMAL(18,2)    COMMENT 'Balance previo del destino',
    newbalanceDest     DECIMAL(18,2)    COMMENT 'Balance posterior del destino',
    balance_diff_dest  DECIMAL(18,2)    COMMENT 'newbalanceDest - oldbalanceDest',
    isFraud            BOOLEAN          COMMENT 'True si la transacción es fraude confirmado',
    isFlaggedFraud     BOOLEAN          COMMENT 'True si fue flaggeada por el sistema',
    ingestion_time     TIMESTAMP        COMMENT 'Timestamp de ingesta Bronze original',
    _partition_date    DATE             COMMENT 'Fecha de partición física'
)
USING DELTA
PARTITIONED BY (_partition_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true',
    'delta.enableChangeDataFeed'       = 'true',
    'delta.columnMapping.mode'         = 'name'
)
COMMENT 'Capa Silver: datos limpios, tipados y deduplicados de PaySim';

-- ============================================================
-- 8. VERIFICACIÓN FINAL
-- ============================================================
DESCRIBE TABLE EXTENDED proyecto_bi.bronze.transactions;
DESCRIBE TABLE EXTENDED proyecto_bi.silver.transactions;
