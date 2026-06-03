{{
    config(
        materialized='table',
        schema='gold',
        file_format='delta',
        tags=['gold', 'dimension'],
        description='Dimensión de clientes: unifica clientes origen y destino de PaySim. Surrogate key determinista con xxhash64.',
        tblproperties={
            'delta.autoOptimize.optimizeWrite': 'true',
            'delta.autoOptimize.autoCompact': 'true'
        }
    )
}}

/*
  dim_customer — Dimensión de clientes.

  Une todos los customer IDs únicos (origen + destino).
  PaySim naming convention:
  - Prefijo 'C': clientes individuales (Customer)
  - Prefijo 'M': merchants / comercios (Merchant)

  customer_key usa xxhash64() — función nativa SparkSQL:
  - Determinista: el mismo customer_id siempre produce la misma key
  - No requiere secuencia — puede ejecutarse en paralelo
  - 64 bits — colisiones prácticamente imposibles con este volumen de datos
*/

WITH all_customers AS (
    SELECT DISTINCT nameOrig AS customer_id
    FROM {{ ref('silver_transactions') }}

    UNION

    SELECT DISTINCT nameDest AS customer_id
    FROM {{ ref('silver_transactions') }}
)

SELECT
    xxhash64(customer_id)   AS customer_key,
    customer_id,
    LEFT(customer_id, 1)    AS customer_type

FROM all_customers

ORDER BY customer_key
