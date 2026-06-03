# Databricks Workflow — fraude_bi_pipeline

## Descripción

Orquestador del pipeline completo de detección de fraude PaySim.
Coordina tres tasks en secuencia: Bronze streaming → Silver streaming → dbt Gold batch.

## Secuencia de Ejecución

```
bronze_ingestion (continuo)
        ↓
silver_transformation (continuo, depende de bronze)
        ↓
dbt_gold_run (batch cada hora, depende de silver)
```

---

## Opción A: Crear via Databricks CLI (Recomendado)

### 1. Instalar Databricks CLI

```bash
pip install databricks-cli
databricks configure --token
# Ingresar: host (https://adb-xxxx.azuredatabricks.net) y token PAT
```

### 2. Crear el Job

```bash
databricks jobs create --json-file databricks/workflows/job_config.json
```

### 3. job_config.json

```json
{
  "name": "fraude_bi_pipeline",
  "tags": {
    "project": "fraude-bi-lakehouse",
    "course": "bases-datos-avanzada",
    "dataset": "paysim"
  },
  "tasks": [
    {
      "task_key": "bronze_ingestion",
      "description": "Structured Streaming: Confluent Cloud Kafka → Bronze Delta Table",
      "notebook_task": {
        "notebook_path": "/Repos/fraude-bi-lakehouse/databricks/bronze/bronze_ingestion",
        "source": "WORKSPACE"
      },
      "new_cluster": {
        "spark_version": "14.3.x-scala2.12",
        "node_type_id": "i3.xlarge",
        "num_workers": 2,
        "spark_conf": {
          "spark.databricks.delta.preview.enabled": "true",
          "spark.sql.adaptive.enabled": "true"
        },
        "libraries": [
          {
            "maven": {
              "coordinates": "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
              "exclusions": ["org.apache.kafka:kafka-clients"]
            }
          },
          {
            "maven": {
              "coordinates": "org.apache.kafka:kafka-clients:3.5.0"
            }
          }
        ]
      },
      "timeout_seconds": 0,
      "max_retries": 1,
      "min_retry_interval_millis": 60000
    },
    {
      "task_key": "silver_transformation",
      "description": "Streaming MERGE: Bronze Delta → Silver Delta (foreachBatch)",
      "depends_on": [
        {"task_key": "bronze_ingestion"}
      ],
      "notebook_task": {
        "notebook_path": "/Repos/fraude-bi-lakehouse/databricks/silver/silver_transactions",
        "source": "WORKSPACE"
      },
      "new_cluster": {
        "spark_version": "14.3.x-scala2.12",
        "node_type_id": "i3.xlarge",
        "num_workers": 2,
        "spark_conf": {
          "spark.databricks.delta.preview.enabled": "true",
          "spark.databricks.delta.merge.enableLowShuffle": "true",
          "spark.sql.adaptive.enabled": "true"
        }
      },
      "timeout_seconds": 0,
      "max_retries": 1,
      "min_retry_interval_millis": 60000
    },
    {
      "task_key": "dbt_gold_run",
      "description": "dbt run Gold Star Schema + dbt test (batch horario)",
      "depends_on": [
        {"task_key": "silver_transformation"}
      ],
      "notebook_task": {
        "notebook_path": "/Repos/fraude-bi-lakehouse/databricks/workflows/dbt_runner",
        "source": "WORKSPACE"
      },
      "new_cluster": {
        "spark_version": "14.3.x-scala2.12",
        "node_type_id": "i3.xlarge",
        "num_workers": 1,
        "libraries": [
          {"pypi": {"package": "dbt-databricks==1.8.4"}},
          {"pypi": {"package": "dbt-core==1.8.4"}}
        ]
      },
      "timeout_seconds": 3600,
      "max_retries": 2,
      "min_retry_interval_millis": 300000
    }
  ],
  "schedule": {
    "quartz_cron_expression": "0 0 * * * ?",
    "timezone_id": "UTC",
    "pause_status": "PAUSED"
  },
  "max_concurrent_runs": 1,
  "format": "MULTI_TASK",
  "email_notifications": {
    "on_failure": ["tu-email@universidad.edu"],
    "no_alert_for_skipped_runs": true
  }
}
```

---

## Opción B: Crear via UI de Databricks

1. Ir a **Workflows** en el sidebar izquierdo
2. Hacer click en **Create Job**
3. Nombrar el job: `fraude_bi_pipeline`

### Task 1: bronze_ingestion

| Campo | Valor |
|-------|-------|
| Task name | `bronze_ingestion` |
| Type | Notebook |
| Source | Workspace |
| Path | `/Repos/fraude-bi-lakehouse/databricks/bronze/bronze_ingestion` |
| Cluster | New cluster — DBR 14.3 LTS, 2 workers i3.xlarge |
| Libraries | Maven: `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0` |
| Timeout | None (streaming continuo) |

### Task 2: silver_transformation

| Campo | Valor |
|-------|-------|
| Task name | `silver_transformation` |
| Depends on | `bronze_ingestion` |
| Type | Notebook |
| Path | `/Repos/fraude-bi-lakehouse/databricks/silver/silver_transactions` |
| Cluster | New cluster — DBR 14.3 LTS, 2 workers i3.xlarge |
| Timeout | None (streaming continuo) |

### Task 3: dbt_gold_run

| Campo | Valor |
|-------|-------|
| Task name | `dbt_gold_run` |
| Depends on | `silver_transformation` |
| Type | Notebook |
| Path | `/Repos/fraude-bi-lakehouse/databricks/workflows/dbt_runner` |
| Cluster | New cluster — DBR 14.3 LTS, 1 worker i3.xlarge |
| Libraries (PyPI) | `dbt-databricks==1.8.4`, `dbt-core==1.8.4` |
| Timeout | 3600 segundos |

---

## dbt_runner Notebook

Crear el notebook `/Repos/fraude-bi-lakehouse/databricks/workflows/dbt_runner` con:

```python
# Databricks notebook source
import subprocess
import sys

# Ejecutar dbt seed, run y test desde el notebook
dbt_cmd = [
    sys.executable, "-m", "dbt",
    "--profiles-dir", "/Volumes/proyecto_bi/bronze/raw_files",
    "--project-dir", "/Repos/fraude-bi-lakehouse/dbt",
]

cmds = [
    dbt_cmd + ["seed"],
    dbt_cmd + ["run", "--select", "gold.*"],
    dbt_cmd + ["test", "--select", "gold.*"],
]

for cmd in cmds:
    print(f"Running: {' '.join(cmd)}")
    result = subprocess.run(cmd, capture_output=True, text=True)
    print(result.stdout)
    if result.returncode != 0:
        print(result.stderr, file=sys.stderr)
        raise Exception(f"dbt command failed: {' '.join(cmd)}")

print("✓ dbt Gold pipeline completed successfully")
```

---

## Configuración de Secret Scope (Confluent Cloud)

```bash
# 1. Crear scope
databricks secrets create-scope --scope confluent

# 2. Agregar credenciales (solicitar valor interactivamente)
databricks secrets put --scope confluent --key bootstrap_servers
databricks secrets put --scope confluent --key api_key
databricks secrets put --scope confluent --key api_secret

# 3. Verificar
databricks secrets list --scope confluent
```

---

## Schedule

El job está configurado con schedule `PAUSED`. Para activarlo:

```bash
databricks jobs update --job-id <JOB_ID> --json '{
  "schedule": {
    "quartz_cron_expression": "0 0 * * * ?",
    "timezone_id": "UTC",
    "pause_status": "UNPAUSED"
  }
}'
```

Formato cron: `0 0 * * * ?` = cada hora en punto (UTC).
