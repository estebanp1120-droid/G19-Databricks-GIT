# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("catalogo", "comercial", "Catálogo")
dbutils.widgets.text("volumen", "archivos", "Volumen de llegada")

catalogo = dbutils.widgets.get("catalogo").strip()
volumen  = dbutils.widgets.get("volumen").strip()
ruta_volumen = f"/Volumes/{catalogo}/landing/{volumen}"
print("Catálogo:", catalogo, "| Volumen:", ruta_volumen)

# COMMAND ----------

tablas = ["clientes", "productos", "ventas"]

def archivos_en_bronce(tabla):
    columnas = spark.table(f"{catalogo}.bronce.{tabla}").columns
    if "_archivo" not in columnas:          # tabla recién creada, todavía sin esquema
        return 0
    return spark.sql(f"SELECT count(DISTINCT _archivo) AS n FROM {catalogo}.bronce.{tabla}").first()["n"]

antes = {t: archivos_en_bronce(t) for t in tablas}
print("Archivos en bronce antes:", antes)

# COMMAND ----------

for tabla in tablas:
    resultado = spark.sql(f"""
        COPY INTO {catalogo}.bronce.{tabla}
        FROM (
          SELECT *,
                 _metadata.file_name  AS _archivo,
                 current_timestamp()  AS _fecha_ingesta
          FROM '{ruta_volumen}/{tabla}/'
        )
        FILEFORMAT = CSV
        PATTERN = '{tabla}_*.csv'
        FORMAT_OPTIONS ('header' = 'true', 'mergeSchema' = 'true')
        COPY_OPTIONS ('mergeSchema' = 'true')
    """)
    print(f"bronce.{tabla}:")
    display(resultado)

# COMMAND ----------

despues = {t: archivos_en_bronce(t) for t in tablas}
archivos_cargados = sum(despues[t] - antes[t] for t in tablas)

dbutils.jobs.taskValues.set(key="archivos_cargados", value=archivos_cargados)
print("Archivos en bronce después:", despues, "| Archivos nuevos cargados:", archivos_cargados)

# COMMAND ----------

display(spark.sql(f"""
  SELECT 'clientes'  AS Tabla, count(*) AS Filas, count(DISTINCT _archivo) AS Archivos FROM {catalogo}.bronce.clientes
  UNION ALL
  SELECT 'productos', count(*), count(DISTINCT _archivo) FROM {catalogo}.bronce.productos
  UNION ALL
  SELECT 'ventas',    count(*), count(DISTINCT _archivo) FROM {catalogo}.bronce.ventas
"""))

# COMMAND ----------

display(spark.sql(f"DESCRIBE TABLE {catalogo}.bronce.productos"))
