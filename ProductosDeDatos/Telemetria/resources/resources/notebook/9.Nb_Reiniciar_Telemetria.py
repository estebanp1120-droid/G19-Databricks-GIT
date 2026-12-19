# Databricks notebook source
# MAGIC %md
# MAGIC # Telemetría · Notebook 9 — Reiniciar
# MAGIC Borra lo que creó el producto Telemetría para volver a empezar.
# MAGIC
# MAGIC | `alcance` | Qué borra | Qué hacer después |
# MAGIC |---|---|---|
# MAGIC | `plata_oro` | Schemas `plata` y `oro` y el **checkpoint de plata** | Ejecuta `0` y luego `2` → `3`: plata vuelve a leer todo bronce desde el principio |
# MAGIC | `todo` | El catálogo completo: tablas, **checkpoints** y los **CSV** del volumen | Ejecuta `0` y vuelve a subir los archivos uno por uno. Usa archivos que el trigger no haya visto o vuelve a crear el trigger |
# MAGIC
# MAGIC > Sin borrar el checkpoint, un stream «recuerda» lo que ya leyó y no vuelve a procesarlo.
# MAGIC > No se borra nada hasta que escribas `SI` en el widget `confirmar`. Pausa antes el trigger del job.

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.dropdown("alcance", "plata_oro", ["plata_oro", "todo"], "Qué borrar")
dbutils.widgets.text("confirmar", "NO", "Escribe SI para confirmar")

catalogo  = dbutils.widgets.get("catalogo").strip()
alcance   = dbutils.widgets.get("alcance")
confirmar = dbutils.widgets.get("confirmar").strip().upper()
print("Catálogo:", catalogo, "| Alcance:", alcance, "| Confirmado:", confirmar == "SI")

# COMMAND ----------

if confirmar != "SI":
    raise Exception("No se borró nada: escribe SI en el widget 'confirmar' y vuelve a ejecutar.")

if alcance == "todo":
    spark.sql(f"DROP CATALOG IF EXISTS {catalogo} CASCADE")
    print("Borrado: catálogo", catalogo)
else:
    for schema in ["plata", "oro"]:
        spark.sql(f"DROP SCHEMA IF EXISTS {catalogo}.{schema} CASCADE")
        print("Borrado:", f"{catalogo}.{schema}")
    dbutils.fs.rm(f"/Volumes/{catalogo}/bronce/checkpoints/plata_lecturas", True)
    print("Borrado: checkpoint de plata")

# COMMAND ----------

# MAGIC %md
# MAGIC Vuelve a poner `confirmar` en `NO` y ejecuta `0.Nb_Configuracion`.
