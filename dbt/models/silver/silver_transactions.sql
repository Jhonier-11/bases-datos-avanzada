{{
    config(
        materialized='view',
        schema='silver',
        tags=['silver', 'streaming'],
        description='Vista dbt sobre la tabla Silver Delta. Permite que los modelos Gold consuman Silver via ref().'
    )
}}

/*
  Vista dbt sobre proyecto_bi.silver.transactions.
  Aplica filtros de calidad adicionales para garantizar que Gold
  solo consume datos válidos. La deduplicación ya ocurrió en PySpark.
*/

SELECT
    transaction_id,
    step,
    hour,
    day,
    type,
    amount,
    nameOrig,
    oldbalanceOrg,
    newbalanceOrig,
    balance_diff_orig,
    nameDest,
    oldbalanceDest,
    newbalanceDest,
    balance_diff_dest,
    isFraud,
    isFlaggedFraud,
    ingestion_time,
    _partition_date

FROM {{ source('silver', 'transactions') }}

WHERE
    amount       > 0
    AND nameOrig IS NOT NULL
    AND nameDest IS NOT NULL
    AND type     IS NOT NULL
    AND step     IS NOT NULL
