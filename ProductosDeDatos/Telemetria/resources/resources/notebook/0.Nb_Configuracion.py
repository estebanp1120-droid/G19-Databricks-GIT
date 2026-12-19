# Databricks notebook source
# MAGIC %md
# MAGIC # Telemetría · Notebook 0 — Configuración
# MAGIC **Producto de datos:** Telemetría (real time, trigger de llegada de archivo) · **Lee:** nada · **Escribe:** catálogo, schemas, volúmenes y la tabla de plata
# MAGIC
# MAGIC Se puede ejecutar varias veces: todo usa `IF NOT EXISTS`.
# MAGIC
# MAGIC | Objeto | Nombre | Para qué |
# MAGIC |---|---|---|
# MAGIC | Catálogo | `telemetria` (widget `catalogo`) | Todo el producto |
# MAGIC | Schemas | `landing`, `bronce`, `plata`, `oro` | Un schema por capa |
# MAGIC | Volumen | `telemetria.landing.eventos` (widget `volumen`) | Llegan los `lecturas_NNN.csv`; el job se dispara cuando llega uno |
# MAGIC | Volumen | `telemetria.bronce.checkpoints` | Cada stream guarda aquí **hasta dónde leyó** (una carpeta por stream) |
# MAGIC | Tabla | `plata.lecturas` | Se crea con esquema explícito: el *schema enforcement* de Delta rechaza escrituras que no coincidan |
# MAGIC
# MAGIC `bronce.lecturas` la crea el stream del notebook 1 la primera vez. Las de oro las crea el notebook 3.

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen", "eventos", "Volumen de llegada")

catalogo = dbutils.widgets.get("catalogo").strip()
volumen  = dbutils.widgets.get("volumen").strip()
print("Catálogo:", catalogo, "| Volumen:", f"/Volumes/{catalogo}/landing/{volumen}/")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Catálogo, schemas y volúmenes

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo} COMMENT 'Producto de datos Telemetría: lecturas de sensores de temperatura'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.landing COMMENT 'Landing: llegada de los archivos de lecturas'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.bronce  COMMENT 'Bronce: lecturas tal como llegan y checkpoints de los streams'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.plata   COMMENT 'Plata: lecturas limpias, válidas y sin duplicados'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.oro     COMMENT 'Oro: métricas por dispositivo'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.{volumen} COMMENT 'Llegada de archivos lecturas_NNN.csv (dispara el job)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.bronce.checkpoints COMMENT 'Checkpoints de los streams bronce y plata'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Tabla `plata.lecturas` (PascalCase, tipos y COMMENT)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.lecturas (
  LecturaId      STRING    NOT NULL COMMENT 'Llave de la lectura; cada lectura se guarda una sola vez',
  DispositivoId  STRING    COMMENT 'Sensor en minúscula y sin espacios (sensor-01 … sensor-04)',
  FechaLectura   TIMESTAMP COMMENT 'Momento de la lectura',
  Temperatura    DOUBLE    COMMENT 'Temperatura en °C (entre -40 y 80)',
  Humedad        DOUBLE    COMMENT 'Humedad relativa en %',
  EstadoTermico  STRING    COMMENT 'Alerta si la temperatura pasa de 30 °C; si no, Normal',
  Archivo        STRING    COMMENT 'Archivo de origen',
  FechaProceso   TIMESTAMP COMMENT 'Auditoría: momento en que se escribió en plata'
)
COMMENT 'Lecturas de sensores limpias, válidas y sin duplicados'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Comprobar
# MAGIC **Qué esperar:** los volúmenes `eventos` y `checkpoints` y la tabla `lecturas` en plata.

# COMMAND ----------

display(spark.sql(f"SHOW VOLUMES IN {catalogo}.landing"))
display(spark.sql(f"SHOW VOLUMES IN {catalogo}.bronce"))
display(spark.sql(f"SHOW TABLES IN {catalogo}.plata"))
