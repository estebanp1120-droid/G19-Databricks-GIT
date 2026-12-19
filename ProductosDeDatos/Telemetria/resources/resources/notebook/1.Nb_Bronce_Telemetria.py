# Databricks notebook source
# MAGIC %md
# MAGIC # Telemetría · Notebook 1 — Bronce: stream de archivos con `availableNow`
# MAGIC **Lee:** `/Volumes/<catalogo>/landing/<volumen>/` (archivos `lecturas_NNN.csv`) · **Escribe:** `bronce.lecturas`
# MAGIC
# MAGIC | Parte | Qué hace |
# MAGIC |---|---|
# MAGIC | `readStream.format("csv").schema(...)` | Lee la carpeta como una **tabla que crece**: cada archivo nuevo son filas nuevas. Un stream de archivos exige esquema explícito (`StructType`); todo `STRING`, como llega |
# MAGIC | `_archivo`, `_fecha_ingesta` | Columnas de control: archivo de origen y momento de la carga |
# MAGIC | `checkpointLocation` | Carpeta en `bronce.checkpoints` donde el stream recuerda **qué archivos ya leyó**: cada archivo entra una sola vez aunque el job corra muchas veces |
# MAGIC | `trigger(availableNow=True)` | Procesa todo lo pendiente y **termina**. Es el único trigger de streaming que admite serverless (`processingTime` falla) |
# MAGIC | `awaitTermination()` | Espera a que termine para que la tarea del job no acabe antes de tiempo |

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen", "eventos", "Volumen de llegada")

catalogo = dbutils.widgets.get("catalogo").strip()
volumen  = dbutils.widgets.get("volumen").strip()

ruta_eventos      = f"/Volumes/{catalogo}/landing/{volumen}/"
tabla_bronce      = f"{catalogo}.bronce.lecturas"
checkpoint_bronce = f"/Volumes/{catalogo}/bronce/checkpoints/bronce_lecturas"
print("Lee:", ruta_eventos, "| Escribe:", tabla_bronce, "| Checkpoint:", checkpoint_bronce)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Esquema explícito (`StructType`)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

lecturas_schema = StructType([
    StructField("lectura_id",     StringType(), nullable=True),
    StructField("dispositivo_id", StringType(), nullable=True),
    StructField("fecha_lectura",  StringType(), nullable=True),
    StructField("temperatura",    StringType(), nullable=True),
    StructField("humedad",        StringType(), nullable=True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · El stream: volumen → bronce
# MAGIC **Qué esperar:** la primera vez, 20 filas por cada archivo del volumen. Si lo ejecutas otra vez sin archivos nuevos: 0.

# COMMAND ----------

filas_antes = spark.table(tabla_bronce).count() if spark.catalog.tableExists(tabla_bronce) else 0

consulta = (spark.readStream
                 .format("csv")
                 .option("header", "true")
                 .option("pathGlobFilter", "lecturas_*.csv")
                 .schema(lecturas_schema)
                 .load(ruta_eventos)
                 .withColumn("_archivo", F.col("_metadata.file_name"))
                 .withColumn("_fecha_ingesta", F.current_timestamp())
            .writeStream
                 .option("checkpointLocation", checkpoint_bronce)
                 .trigger(availableNow=True)
                 .toTable(tabla_bronce))

consulta.awaitTermination()

filas_despues = spark.table(tabla_bronce).count()
print(f"Filas nuevas en bronce: {filas_despues - filas_antes} | Total: {filas_despues}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Revisar
# MAGIC **Qué esperar con los 10 archivos:** 200 filas, 20 por archivo (incluidos duplicados y errores).

# COMMAND ----------

display(spark.sql(f"SELECT _archivo, count(*) AS Filas FROM {tabla_bronce} GROUP BY _archivo ORDER BY _archivo"))
