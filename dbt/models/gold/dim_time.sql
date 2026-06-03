{{
    config(
        materialized='table',
        schema='gold',
        file_format='delta',
        tags=['gold', 'dimension'],
        description='Dimensión de tiempo basada en los steps de simulación PaySim. Granularidad: 1 step = 1 hora.',
        tblproperties={
            'delta.autoOptimize.optimizeWrite': 'true',
            'delta.autoOptimize.autoCompact': 'true'
        }
    )
}}

/*
  dim_time — Dimensión de tiempo para el Star Schema.

  PaySim simula 744 steps (31 días × 24 horas).
  time_key = step (clave natural directa, no se necesita hash porque step es único).

  Columnas derivadas:
  - hour  : step % 24           → hora del día (0-23)
  - day   : step DIV 24         → día de simulación (0-30)
  - week  : step DIV 168        → semana de simulación (0-4)
  - period: 'AM' si hour < 12   → período del día
*/

SELECT DISTINCT
    step                            AS time_key,
    step,
    step % 24                       AS hour,
    CAST(step / 24 AS INT)          AS day,
    CAST(step / 168 AS INT)         AS week,
    CASE
        WHEN (step % 24) < 12 THEN 'AM'
        ELSE 'PM'
    END                             AS period

FROM {{ ref('silver_transactions') }}

ORDER BY time_key
