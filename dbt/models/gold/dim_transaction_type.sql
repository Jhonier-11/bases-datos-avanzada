{{
    config(
        materialized='table',
        schema='gold',
        file_format='delta',
        tags=['gold', 'dimension', 'seed'],
        description='Dimensión estática de tipos de transacción PaySim. Cargada desde el seed transaction_types.csv.',
        tblproperties={
            'delta.autoOptimize.optimizeWrite': 'true'
        }
    )
}}

/*
  dim_transaction_type — Dimensión estática de tipos de transacción.

  Fuente: seed dbt (seeds/transaction_types.csv)
  Los 5 tipos de transacción en PaySim:
  - TRANSFER  → HIGH RISK: principal vector de fraude (isFraud puede ser 1)
  - CASH_OUT  → HIGH RISK: extracción de fondos fraudulentos
  - CASH_IN   → LOW RISK : depósitos, raramente fraudulentos
  - PAYMENT   → LOW RISK : pagos a merchants
  - DEBIT     → LOW RISK : débitos regulares

  En PaySim, solo TRANSFER y CASH_OUT tienen isFraud = 1.
*/

SELECT
    transaction_type_key,
    type_name,
    is_high_risk

FROM {{ ref('transaction_types') }}

ORDER BY transaction_type_key
