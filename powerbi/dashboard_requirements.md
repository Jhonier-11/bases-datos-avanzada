# Power BI — Dashboard Requirements
## Proyecto: Fraud Detection Lakehouse — PaySim

---

## Conexión al SQL Warehouse

### Tipo de conexión
**DirectQuery** sobre SQL Warehouse serverless de Databricks.
DirectQuery garantiza que Power BI siempre consulte datos actuales del Gold Delta Lake.

### Pasos de configuración

1. Abrir **Power BI Desktop**
2. Ir a **Inicio → Obtener datos → Azure Databricks**
3. Ingresar la URL del servidor:
   - `adb-xxxx.azuredatabricks.net`
4. Ingresar el **HTTP path** del SQL Warehouse:
   - `sql/1.0/warehouses/xxxxxxxxxxxxxxxx`
5. Autenticación: **Token personal de acceso (PAT)**
6. Seleccionar el catálogo: `proyecto_bi`
7. Seleccionar el schema: `gold`
8. Importar las tablas:
   - `fact_transactions`
   - `dim_time`
   - `dim_customer`
   - `dim_transaction_type`
9. Modo de conectividad: **DirectQuery**

### Modelo de relaciones en Power BI

```
fact_transactions
  ├── [time_key] ────────────────→ dim_time [time_key]
  ├── [customer_orig_key] ───────→ dim_customer [customer_key]
  ├── [customer_dest_key] ───────→ dim_customer [customer_key]
  └── [transaction_type_key] ───→ dim_transaction_type [transaction_type_key]
```

> Nota: fact_transactions tiene DOS relaciones con dim_customer (origen y destino).
> En Power BI, marcar una como activa (customer_orig_key) y la otra como inactiva,
> usando USERELATIONSHIP() en las medidas que necesiten el destino.

---

## Medidas DAX Base

Crear las siguientes medidas en Power BI antes de construir los dashboards:

```dax
-- Total de transacciones
Total Transactions = COUNTROWS(fact_transactions)

-- Total de transacciones fraudulentas
Fraud Transactions = CALCULATE(COUNTROWS(fact_transactions), fact_transactions[isFraud] = TRUE())

-- Tasa de fraude
Fraud Rate % = DIVIDE([Fraud Transactions], [Total Transactions], 0) * 100

-- Monto total
Total Amount = SUM(fact_transactions[amount])

-- Monto fraudulento
Fraud Amount = CALCULATE(SUM(fact_transactions[amount]), fact_transactions[isFraud] = TRUE())

-- Monto promedio fraudulento
Avg Fraud Amount = CALCULATE(AVERAGE(fact_transactions[amount]), fact_transactions[isFraud] = TRUE())

-- Tasa de monto fraudulento
Fraud Amount Rate % = DIVIDE([Fraud Amount], [Total Amount], 0) * 100
```

---

## Dashboard 1: Ejecutivo (Executive Summary)

**Audiencia:** Gerencia, directivos
**Propósito:** Vista de alto nivel de la situación de fraude

### Página: Executive Summary

#### Sección superior — KPIs (Cards)

| Tarjeta | Medida | Formato |
|---------|--------|---------|
| Total Transactions | `Total Transactions` | Número entero con separador de miles |
| Fraud Transactions | `Fraud Transactions` | Número entero — color rojo |
| Fraud Rate | `Fraud Rate %` | Porcentaje con 4 decimales (ej: 0.1290%) |
| Total Amount | `Total Amount` | Moneda con símbolo $ |
| Fraud Amount | `Fraud Amount` | Moneda con símbolo $ — color rojo |

#### Sección central — Visualizaciones principales

**1. Gauge — Fraud Rate**
- Valor: `Fraud Rate %`
- Mínimo: 0%
- Máximo: 5%
- Target: 0.5% (umbral de alerta)
- Color: verde < 0.5%, amarillo 0.5-1%, rojo > 1%

**2. Donut Chart — Transacciones por Tipo**
- Leyenda: `dim_transaction_type[type_name]`
- Valores: `Total Transactions`
- Detalle al hover: Fraud Rate % por tipo

**3. Bar Chart — Monto Fraude vs Normal por Tipo**
- Eje X: `dim_transaction_type[type_name]`
- Valores: `Total Amount` (apilado)
  - Segmento: isFraud (True/False)
- Color: rojo para fraude, azul para normal

**4. KPI Card — High Risk Transactions**
```dax
High Risk Transactions =
CALCULATE(
    [Fraud Transactions],
    dim_transaction_type[is_high_risk] = TRUE()
)
```

#### Sección inferior — Tabla resumen

| Columna | Fuente |
|---------|--------|
| Transaction Type | `dim_transaction_type[type_name]` |
| Is High Risk | `dim_transaction_type[is_high_risk]` |
| Total Transactions | `Total Transactions` |
| Fraud Transactions | `Fraud Transactions` |
| Fraud Rate % | `Fraud Rate %` |
| Total Amount | `Total Amount` |
| Fraud Amount | `Fraud Amount` |

---

## Dashboard 2: Operacional (Fraud Operations)

**Audiencia:** Analistas de fraude, equipo de operaciones
**Propósito:** Identificar patrones temporales y de comportamiento en el fraude

### Página: Fraud by Time

**1. Line Chart — Fraud by Hour of Day**
- Eje X: `dim_time[hour]` (0-23)
- Eje Y primario: `Fraud Transactions`
- Eje Y secundario: `Fraud Rate %`
- Título: "Fraud Distribution by Hour of Day"
- Insight esperado: fraude concentrado en horas nocturnas (0-4 AM)

**2. Area Chart — Fraud Trend by Day**
- Eje X: `dim_time[day]` (0-30)
- Eje Y: `Fraud Transactions`
- Línea de referencia: promedio diario de fraude
- Título: "Fraud Trend Over Simulation Period"

**3. Heatmap Matrix — Hour vs Day Fraud Intensity**
- Filas: `dim_time[day]`
- Columnas: `dim_time[hour]`
- Valores: `Fraud Transactions`
- Color: escala de calor (blanco → naranja → rojo)

### Página: Fraud by Transaction Type

**1. Bar Chart — Fraud by Transaction Type**
- Eje Y: `dim_transaction_type[type_name]`
- Eje X: `Fraud Transactions`
- Color: usar `dim_transaction_type[is_high_risk]` para colorear
- Ordenado por Fraud Transactions descendente

**2. Scatter Plot — Amount vs Fraud Rate by Type**
- Eje X: `Total Amount` (escala logarítmica)
- Eje Y: `Fraud Rate %`
- Tamaño: `Total Transactions`
- Leyenda: `dim_transaction_type[type_name]`

**3. Waterfall Chart — Fraud Amount by Type**
- Categoría: `dim_transaction_type[type_name]`
- Valores: `Fraud Amount`
- Título: "Contribution of Each Transaction Type to Total Fraud Amount"

### Página: Top Fraud Customers

**1. Table — Top 20 Fraud Origin Customers**

```dax
-- Activar relación con customer_orig_key
Fraud Orig Count =
CALCULATE(
    [Fraud Transactions],
    USERELATIONSHIP(fact_transactions[customer_orig_key], dim_customer[customer_key])
)
```

| Columna | Descripción |
|---------|-------------|
| Customer ID | `dim_customer[customer_id]` |
| Customer Type | `dim_customer[customer_type]` |
| Fraud Transactions | `Fraud Orig Count` |
| Fraud Amount | Calculado con USERELATIONSHIP |
| Avg Fraud Amount | Calculado con USERELATIONSHIP |

**2. Bar Chart — Fraud by Customer Type (C vs M)**
- Eje X: `dim_customer[customer_type]`
- Eje Y: `Fraud Transactions`
- Título: "Fraud Count: Clients vs Merchants"

**3. TreeMap — Fraud Amount by Origin Customer (Top 50)**
- Grupo: `dim_customer[customer_id]` (filtrado top 50)
- Valores: `Fraud Amount` usando USERELATIONSHIP

---

## Dashboard 3: Calidad de Datos (Data Quality)

**Audiencia:** Ingenieros de datos, arquitectos
**Propósito:** Monitorear la salud del pipeline Bronze → Silver → Gold

### Medidas de calidad DAX

```dax
-- Registros en Bronze (requiere tabla adicional o medida calculada)
-- Conectar también a bronze.transactions para estas métricas

-- Freshness: tiempo desde la última ingesta
Data Freshness Minutes =
DATEDIFF(
    MAX(fact_transactions[ingestion_time]),
    NOW(),
    MINUTE
)

-- Registros Gold
Gold Records = COUNTROWS(fact_transactions)

-- Registros Silver (conectar a silver via otra conexión DirectQuery)
-- Silver Records = COUNTROWS(silver_transactions)

-- Tasa de conversión Bronze → Silver
-- Dedup Rate % = DIVIDE([Silver Records], [Bronze Records], 0) * 100
```

### Visualizaciones

**1. Card — Data Freshness**
- Valor: `Data Freshness Minutes`
- Formato: "X minutos" o "X horas"
- Color condicional: verde < 10 min, amarillo 10-60 min, rojo > 60 min

**2. Card — Gold Records**
- Valor: `Gold Records`
- Subtítulo: "fact_transactions total rows"

**3. Card — Last Ingestion Time**
- Valor: `MAX(fact_transactions[ingestion_time])`
- Formato: DD/MM/YYYY HH:MM:SS

**4. Bar Chart — Records by Pipeline Layer**

Crear tabla de resumen manual o via query directa:
```
| Layer  | Records    |
|--------|------------|
| Bronze | X,XXX,XXX  |
| Silver | X,XXX,XXX  |
| Gold   | X,XXX,XXX  |
```

**5. Line Chart — Ingestion Timeline**
- Eje X: `fact_transactions[ingestion_time]` (agrupado por hora)
- Eje Y: Conteo de registros por hora de ingesta
- Título: "Records Ingested per Hour"

**6. Table — Data Quality Checks**

```
| Check                    | Status | Count |
|--------------------------|--------|-------|
| NULL transaction_id      | ✓ OK   | 0     |
| NULL amount              | ✓ OK   | 0     |
| NULL nameOrig            | ✓ OK   | 0     |
| Negative amount          | ✓ OK   | 0     |
| Invalid type             | ✓ OK   | 0     |
| Duplicate transaction_id | ✓ OK   | 0     |
```

Implementar con medidas DAX:
```dax
NULL Transaction IDs =
COUNTROWS(FILTER(fact_transactions, ISBLANK(fact_transactions[transaction_id])))

NULL Amounts =
COUNTROWS(FILTER(fact_transactions, ISBLANK(fact_transactions[amount])))

Negative Amounts =
COUNTROWS(FILTER(fact_transactions, fact_transactions[amount] <= 0))

Duplicate Transaction IDs =
COUNTROWS(fact_transactions) - DISTINCTCOUNT(fact_transactions[transaction_id])
```

---

## Filtros Globales (Slicers)

Agregar en todas las páginas:

| Slicer | Campo | Tipo |
|--------|-------|------|
| Período | `dim_time[period]` | Dropdown |
| Tipo de transacción | `dim_transaction_type[type_name]` | Multi-select |
| Alto riesgo | `dim_transaction_type[is_high_risk]` | Toggle |
| Día de simulación | `dim_time[day]` | Slider (rango) |
| Hora del día | `dim_time[hour]` | Slider (rango) |

---

## Configuración Recomendada

| Parámetro | Valor |
|-----------|-------|
| Frecuencia de actualización | Cada hora (alineado con dbt Gold) |
| Modo de conexión | DirectQuery |
| Zona horaria | UTC |
| Formato de moneda | $ (dólar, sin decimales para totales) |
| Formato de porcentaje | 4 decimales para Fraud Rate |
| Tema de color | Rojo para fraude, azul para normal |
| Font | Segoe UI |

---

## Publicación en Power BI Service

```
1. Power BI Desktop → Publicar → Seleccionar workspace
2. En Power BI Service:
   - Configurar credenciales del gateway de datos (si aplica)
   - Configurar actualización programada: cada hora
   - Compartir dashboard con usuarios del proyecto
3. Crear una App de Power BI para distribución al equipo
```
