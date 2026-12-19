# Databricks notebook source
# MAGIC %md
# MAGIC # Comercial · Notebook 9 — Reiniciar
# MAGIC Borra lo que creó el producto Comercial para volver a empezar.
# MAGIC
# MAGIC | `alcance` | Qué borra | Qué hacer después |
# MAGIC |---|---|---|
# MAGIC | `plata_oro` | Schemas `plata` y `oro` (incluida la marca de agua) | Ejecuta `0` y el job: plata vuelve a procesar **todo bronce** en orden |
# MAGIC | `bronce_plata_oro` | Además el schema `bronce` (así `COPY INTO` olvida los archivos cargados). Los CSV del volumen **no** se borran | Ejecuta `0` y el job: recarga todo lo que esté en el volumen |
# MAGIC | `todo` | El catálogo completo, **incluidos los CSV** del volumen | Ejecuta `0` y vuelve a subir los archivos día por día |
# MAGIC
# MAGIC > `DROP … CASCADE` no se puede deshacer. No se borra nada hasta que escribas `SI` en el widget `confirmar`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
dbutils.widgets.dropdown("alcance", "plata_oro", ["plata_oro", "bronce_plata_oro", "todo"], "Qué borrar")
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
    schemas = ["plata", "oro"] + (["bronce"] if alcance == "bronce_plata_oro" else [])
    for schema in schemas:
        spark.sql(f"DROP SCHEMA IF EXISTS {catalogo}.{schema} CASCADE")
        print("Borrado:", f"{catalogo}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC Vuelve a poner `confirmar` en `NO` y ejecuta `0.Nb_Configuracion`.
