# Databricks notebook source
# MAGIC %md
# MAGIC # Telemetría · Notebook 3 — Oro: funciones de ventana
# MAGIC **Lee:** `plata.lecturas` · **Escribe:** `oro.ultima_lectura_dispositivo`, `oro.tendencia_lecturas`, `oro.resumen_10_minutos`
# MAGIC
# MAGIC Se recalcula completo desde plata en cada ejecución (`CREATE OR REPLACE TABLE … AS SELECT`): es idempotente.
# MAGIC
# MAGIC | Tabla | Qué calcula | Técnica |
# MAGIC |---|---|---|
# MAGIC | `ultima_lectura_dispositivo` | La lectura más reciente de cada sensor | `ROW_NUMBER() … QUALIFY … = 1` |
# MAGIC | `tendencia_lecturas` | Por lectura: temperatura anterior, cambio y media móvil de las últimas 4 del mismo sensor | `LAG`, `AVG(...) OVER (… ROWS BETWEEN 3 PRECEDING AND CURRENT ROW)` |
# MAGIC | `resumen_10_minutos` | Por sensor y bloque de 10 minutos: lecturas, temperatura promedio, máxima y lecturas en alerta | `GROUP BY DispositivoId, window(FechaLectura, '10 minutes')` |

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
catalogo = dbutils.widgets.get("catalogo").strip()
print("Catálogo:", catalogo)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · `oro.ultima_lectura_dispositivo`
# MAGIC `QUALIFY` filtra por el resultado de una función de ventana (como `HAVING` para `GROUP BY`).
# MAGIC **Qué esperar:** 4 filas, una por sensor.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.oro.ultima_lectura_dispositivo (
  DispositivoId  STRING    COMMENT 'Sensor',
  LecturaId      STRING    COMMENT 'Lectura más reciente del sensor',
  FechaLectura   TIMESTAMP COMMENT 'Momento de la lectura más reciente',
  Temperatura    DOUBLE    COMMENT 'Temperatura de la lectura más reciente (°C)',
  Humedad        DOUBLE    COMMENT 'Humedad de la lectura más reciente (%)',
  EstadoTermico  STRING    COMMENT 'Alerta o Normal'
)
COMMENT 'Última lectura de cada sensor'
AS
SELECT DispositivoId, LecturaId, FechaLectura, Temperatura, Humedad, EstadoTermico
FROM {catalogo}.plata.lecturas
QUALIFY row_number() OVER (PARTITION BY DispositivoId ORDER BY FechaLectura DESC, LecturaId DESC) = 1
""")
display(spark.sql(f"SELECT * FROM {catalogo}.oro.ultima_lectura_dispositivo ORDER BY DispositivoId"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · `oro.tendencia_lecturas`
# MAGIC - `LAG(Temperatura)`: la temperatura de la lectura **anterior** del mismo sensor (`NULL` en la primera).
# MAGIC - `ROWS BETWEEN 3 PRECEDING AND CURRENT ROW`: la ventana es la lectura actual y las 3 anteriores (4 en total).

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.oro.tendencia_lecturas (
  DispositivoId        STRING    COMMENT 'Sensor',
  LecturaId            STRING    COMMENT 'Lectura',
  FechaLectura         TIMESTAMP COMMENT 'Momento de la lectura',
  Temperatura          DOUBLE    COMMENT 'Temperatura de la lectura (°C)',
  TemperaturaAnterior  DOUBLE    COMMENT 'Temperatura de la lectura anterior del mismo sensor; NULL en la primera',
  CambioTemperatura    DOUBLE    COMMENT 'Temperatura - TemperaturaAnterior',
  MediaMovil4          DOUBLE    COMMENT 'Promedio de las últimas 4 lecturas del sensor (incluida esta)'
)
COMMENT 'Tendencia de temperatura por sensor'
AS
SELECT DispositivoId, LecturaId, FechaLectura, Temperatura,
       lag(Temperatura) OVER (PARTITION BY DispositivoId ORDER BY FechaLectura, LecturaId)  AS TemperaturaAnterior,
       round(Temperatura - lag(Temperatura) OVER (PARTITION BY DispositivoId ORDER BY FechaLectura, LecturaId), 2)
                                                                                         AS CambioTemperatura,
       round(avg(Temperatura) OVER (PARTITION BY DispositivoId ORDER BY FechaLectura, LecturaId
                                    ROWS BETWEEN 3 PRECEDING AND CURRENT ROW), 2)        AS MediaMovil4
FROM {catalogo}.plata.lecturas
""")
display(spark.sql(f"SELECT * FROM {catalogo}.oro.tendencia_lecturas ORDER BY DispositivoId, FechaLectura LIMIT 20"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · `oro.resumen_10_minutos`
# MAGIC `window(FechaLectura, '10 minutes')` agrupa las lecturas en bloques fijos de 10 minutos (08:00–08:10, 08:10–08:20…)
# MAGIC y devuelve un `struct` con `start` y `end`.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.oro.resumen_10_minutos (
  DispositivoId       STRING    COMMENT 'Sensor',
  InicioBloque        TIMESTAMP COMMENT 'Inicio del bloque de 10 minutos',
  FinBloque           TIMESTAMP COMMENT 'Fin del bloque de 10 minutos',
  Lecturas            BIGINT    COMMENT 'Lecturas del sensor en el bloque',
  TemperaturaPromedio DOUBLE    COMMENT 'Temperatura promedio en el bloque (°C)',
  TemperaturaMaxima   DOUBLE    COMMENT 'Temperatura máxima en el bloque (°C)',
  LecturasEnAlerta    BIGINT    COMMENT 'Lecturas con EstadoTermico = Alerta'
)
COMMENT 'Resumen por sensor y bloque de 10 minutos'
AS
SELECT DispositivoId,
       window(FechaLectura, '10 minutes').start  AS InicioBloque,
       window(FechaLectura, '10 minutes').end    AS FinBloque,
       count(*)                                  AS Lecturas,
       round(avg(Temperatura), 2)                AS TemperaturaPromedio,
       max(Temperatura)                          AS TemperaturaMaxima,
       count_if(EstadoTermico = 'Alerta')        AS LecturasEnAlerta
FROM {catalogo}.plata.lecturas
GROUP BY DispositivoId, window(FechaLectura, '10 minutes')
""")
display(spark.sql(f"SELECT * FROM {catalogo}.oro.resumen_10_minutos ORDER BY DispositivoId, InicioBloque"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Validación final del producto (sección 4.7 del taller)
# MAGIC **Qué esperar:** bronce 200 · plata 160 (40 por sensor) · 65 en alerta · `ultima_lectura_dispositivo` 4 filas.

# COMMAND ----------

display(spark.sql(f"""
SELECT 'bronce.lecturas' AS Tabla, CAST(count(*) AS STRING) AS Resultado FROM {catalogo}.bronce.lecturas
UNION ALL SELECT 'plata.lecturas', CAST(count(*) AS STRING) FROM {catalogo}.plata.lecturas
UNION ALL SELECT 'plata.lecturas por sensor', concat_ws(' | ', collect_list(concat(DispositivoId, ': ', n)))
          FROM (SELECT DispositivoId, count(*) AS n FROM {catalogo}.plata.lecturas GROUP BY DispositivoId ORDER BY DispositivoId)
UNION ALL SELECT 'Lecturas en Alerta (> 30 °C)', CAST(count_if(EstadoTermico = 'Alerta') AS STRING) FROM {catalogo}.plata.lecturas
UNION ALL SELECT 'oro.ultima_lectura_dispositivo', CAST(count(*) AS STRING) FROM {catalogo}.oro.ultima_lectura_dispositivo
"""))
