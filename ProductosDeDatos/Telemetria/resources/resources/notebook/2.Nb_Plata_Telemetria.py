# Databricks notebook source
# MAGIC %md
# MAGIC # Telemetría · Notebook 2 — Plata: `foreachBatch` + `MERGE`
# MAGIC **Lee:** `bronce.lecturas` (como stream) · **Escribe:** `plata.lecturas`
# MAGIC
# MAGIC `spark.readStream.table(...)` lee bronce como stream: con su **propio checkpoint**, cada ejecución solo ve las filas
# MAGIC que llegaron a bronce desde la anterior. `foreachBatch` entrega cada micro-batch como un DataFrame normal, así
# MAGIC podemos limpiar y hacer un `MERGE` (que un stream no permite directamente).
# MAGIC
# MAGIC | Regla | Qué hace |
# MAGIC |---|---|
# MAGIC | Limpieza | `DispositivoId` en minúscula y sin espacios; `FechaLectura` a `TIMESTAMP`; `Temperatura` y `Humedad` a `DOUBLE` |
# MAGIC | Se descarta | Temperatura vacía o fuera de −40 a 80 °C |
# MAGIC | Duplicados | Dentro del micro-batch, una fila por `LecturaId`; contra la tabla, `MERGE … WHEN NOT MATCHED THEN INSERT` |
# MAGIC | Columna calculada | `EstadoTermico` = `Alerta` si la temperatura pasa de 30 °C; si no, `Normal` |

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
catalogo = dbutils.widgets.get("catalogo").strip()

tabla_bronce     = f"{catalogo}.bronce.lecturas"
tabla_plata      = f"{catalogo}.plata.lecturas"
checkpoint_plata = f"/Volumes/{catalogo}/bronce/checkpoints/plata_lecturas"
print("Lee:", tabla_bronce, "| Escribe:", tabla_plata, "| Checkpoint:", checkpoint_plata)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · La función que procesa cada micro-batch
# MAGIC - `batch_df`: las filas nuevas de bronce de este micro-batch. `batch_id`: número del micro-batch.
# MAGIC - `F.expr("try_cast(...)")` y `try_to_timestamp`: si un valor no se puede convertir queda `NULL` **sin fallar**
# MAGIC   (serverless trabaja en modo ANSI).
# MAGIC - `dropDuplicates(["LecturaId"])`: la lectura duplicada dentro del archivo.
# MAGIC - `MERGE` por `LecturaId`: la lectura reenviada del archivo anterior (ya está en plata) no se inserta otra vez.
# MAGIC - Se usa `batch_df.sparkSession` para que la vista temporal y el `MERGE` corran en la misma sesión del micro-batch.

# COMMAND ----------

from pyspark.sql import functions as F

def procesar_lote(batch_df, batch_id):
    limpio = (batch_df
        .select(
            F.trim("lectura_id").alias("LecturaId"),
            F.lower(F.regexp_replace("dispositivo_id", r"\s", "")).alias("DispositivoId"),
            F.expr("try_to_timestamp(trim(fecha_lectura))").alias("FechaLectura"),
            F.expr("try_cast(trim(temperatura) AS DOUBLE)").alias("Temperatura"),
            F.expr("try_cast(trim(humedad) AS DOUBLE)").alias("Humedad"),
            F.col("_archivo").alias("Archivo"))
        .filter(F.col("LecturaId").isNotNull())
        .filter(F.col("Temperatura").isNotNull() & F.col("Temperatura").between(-40, 80))   # se descartan
        .dropDuplicates(["LecturaId"])                                                      # duplicados del micro-batch
        .withColumn("EstadoTermico", F.when(F.col("Temperatura") > 30, "Alerta").otherwise("Normal")))

    limpio.createOrReplaceTempView("vw_lecturas_lote")
    batch_df.sparkSession.sql(f"""
        MERGE INTO {tabla_plata} AS t
        USING vw_lecturas_lote AS s
        ON t.LecturaId = s.LecturaId
        WHEN NOT MATCHED THEN
          INSERT (LecturaId, DispositivoId, FechaLectura, Temperatura, Humedad, EstadoTermico, Archivo, FechaProceso)
          VALUES (s.LecturaId, s.DispositivoId, s.FechaLectura, s.Temperatura, s.Humedad, s.EstadoTermico, s.Archivo, current_timestamp())
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · El stream: bronce → plata
# MAGIC **Qué esperar:** por cada archivo nuevo, 16 lecturas en plata. Si lo ejecutas otra vez sin archivos nuevos: 0.

# COMMAND ----------

filas_antes = spark.table(tabla_plata).count()

consulta = (spark.readStream
                 .table(tabla_bronce)
            .writeStream
                 .foreachBatch(procesar_lote)
                 .option("checkpointLocation", checkpoint_plata)
                 .trigger(availableNow=True)
                 .start())

consulta.awaitTermination()

filas_despues = spark.table(tabla_plata).count()
print(f"Lecturas nuevas en plata: {filas_despues - filas_antes} | Total: {filas_despues}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Verificar
# MAGIC **Qué esperar con los 10 archivos:** 160 lecturas (40 por sensor), 20 descartadas y 65 en `Alerta`.

# COMMAND ----------

display(spark.sql(f"""
  SELECT DispositivoId, count(*) AS Lecturas, count_if(EstadoTermico = 'Alerta') AS EnAlerta
  FROM {tabla_plata} GROUP BY DispositivoId ORDER BY DispositivoId
"""))

# COMMAND ----------

display(spark.sql(f"""
  SELECT (SELECT count(*) FROM {tabla_plata})                                           AS LecturasPlata,
         (SELECT count(DISTINCT lectura_id) FROM {tabla_bronce}) - (SELECT count(*) FROM {tabla_plata}) AS Descartadas,
         (SELECT count_if(EstadoTermico = 'Alerta') FROM {tabla_plata})                AS EnAlerta
"""))
