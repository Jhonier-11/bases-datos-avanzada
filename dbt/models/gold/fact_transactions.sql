{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='transaction_id',
        merge_exclude_columns=['fact_id'],
        schema='gold',
        file_format='delta',
        tags=['gold', 'fact', 'incremental'],
        description='Tabla de hechos del Star Schema. Carga incremental con merge en transaction_id.',
        tblproperties={
            'delta.autoOptimize.optimizeWrite': 'true',
            'delta.autoOptimize.autoCompact': 'true',
            'delta.enableChangeDataFeed': 'true'
        }
    )
}}

/*
  fact_transactions — Tabla central del Star Schema.

  Estrategia: incremental + merge
  - unique_key: transaction_id (MD5 determinista desde Silver)
  - En cada run dbt, solo procesa registros nuevos (ingestion_time > max en tabla)
  - merge_exclude_columns: fact_id excluido del merge para no sobreescribir la PK

  JOINs:
  - dim_time          → por step
  - dim_customer (x2) → por nameOrig (origen) y nameDest (destino)
  - dim_transaction_type → por type
*/

WITH silver AS (
    SELECT *
    FROM {{ ref('silver_transactions') }}

    {% if is_incremental() %}
        -- En ejecuciones incrementales: solo nuevos registros
        WHERE ingestion_time > (
            SELECT COALESCE(MAX(ingestion_time), '1900-01-01')
            FROM {{ this }}
        )
    {% endif %}
),

dim_time AS (
    SELECT time_key, step
    FROM {{ ref('dim_time') }}
),

dim_customer AS (
    SELECT customer_key, customer_id
    FROM {{ ref('dim_customer') }}
),

dim_type AS (
    SELECT transaction_type_key, type_name
    FROM {{ ref('dim_transaction_type') }}
),

joined AS (
    SELECT
        -- Surrogate key de la fact table
        ROW_NUMBER() OVER (ORDER BY s.transaction_id)   AS fact_id,

        -- Natural key (merge key)
        s.transaction_id,

        -- Foreign Keys a dimensiones
        dt.time_key,
        dc_orig.customer_key                            AS customer_orig_key,
        dc_dest.customer_key                            AS customer_dest_key,
        dtt.transaction_type_key,

        -- Medidas de la transacción
        s.amount,
        s.oldbalanceOrg,
        s.newbalanceOrig,
        s.oldbalanceDest,
        s.newbalanceDest,
        s.balance_diff_orig,
        s.balance_diff_dest,

        -- Indicadores de fraude
        s.isFraud,
        s.isFlaggedFraud,

        -- Metadata de auditoría
        s.ingestion_time

    FROM silver s

    LEFT JOIN dim_time      dt
        ON s.step     = dt.step

    LEFT JOIN dim_customer  dc_orig
        ON s.nameOrig = dc_orig.customer_id

    LEFT JOIN dim_customer  dc_dest
        ON s.nameDest = dc_dest.customer_id

    LEFT JOIN dim_type      dtt
        ON s.type     = dtt.type_name
)

SELECT * FROM joined
