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

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo} COMMENT 'Producto de datos Comercial: clientes, productos y ventas (batch)'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.landing COMMENT 'Landing: zona de llegada de los archivos CSV'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.bronce  COMMENT 'Bronce: el dato tal como llega, con columnas de control'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.plata   COMMENT 'Plata: datos limpios, sin duplicados y con historial SCD2'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.oro     COMMENT 'Oro: métricas de negocio listas para consumir'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.{volumen} COMMENT 'Llegada diaria de clientes, productos y ventas'")

# COMMAND ----------

for carpeta in ["clientes", "productos", "ventas"]:
    dbutils.fs.mkdirs(f"{ruta_volumen}/{carpeta}/")
    print("Carpeta lista:", f"{ruta_volumen}/{carpeta}/")

# COMMAND ----------

for tabla in ["clientes", "productos", "ventas"]:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {catalogo}.bronce.{tabla}")
    print("Tabla lista:", f"{catalogo}.bronce.{tabla}")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.clientes (
  ClienteId     STRING    NOT NULL COMMENT 'Llave de negocio del cliente (ej. C003)',
  Nombre        STRING    COMMENT 'Nombre completo con Mayúscula Inicial',
  Email         STRING    COMMENT 'Correo en minúscula; NULL si no tenía @',
  Ciudad        STRING    COMMENT 'Ciudad del cliente con Mayúscula Inicial',
  Segmento      STRING    COMMENT 'Segmento del cliente con Mayúscula Inicial',
  FechaInicio   TIMESTAMP COMMENT 'fecha_actualizacion de la fila que creó esta versión',
  FechaFin      TIMESTAMP COMMENT 'FechaInicio de la versión siguiente; NULL si es la vigente',
  EsActual      BOOLEAN   COMMENT 'true solo en la versión vigente',
  Archivo       STRING    COMMENT 'Archivo de origen que creó esta versión',
  FechaProceso  TIMESTAMP COMMENT 'Auditoría: momento en que se escribió en plata'
)
COMMENT 'Clientes limpios con historial SCD tipo 2'
""")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.productos (
  ProductoId    STRING        NOT NULL COMMENT 'Llave de negocio del producto',
  Nombre        STRING        COMMENT 'Nombre del producto con Mayúscula Inicial',
  Categoria     STRING        COMMENT 'Categoría con Mayúscula Inicial',
  Precio        DECIMAL(12,2) COMMENT 'Precio unitario (mayor que 0)',
  FechaInicio   TIMESTAMP     COMMENT 'fecha_actualizacion de la fila que creó esta versión',
  FechaFin      TIMESTAMP     COMMENT 'FechaInicio de la versión siguiente; NULL si es la vigente',
  EsActual      BOOLEAN       COMMENT 'true solo en la versión vigente',
  Archivo       STRING        COMMENT 'Archivo de origen que creó esta versión',
  FechaProceso  TIMESTAMP     COMMENT 'Auditoría: momento en que se escribió en plata'
)
COMMENT 'Productos limpios con historial SCD tipo 2'
""")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.ventas (
  VentaId         STRING        NOT NULL COMMENT 'Llave de la venta; una venta no se inserta dos veces',
  FechaVenta      TIMESTAMP     COMMENT 'Momento de la venta',
  ClienteId       STRING        COMMENT 'Cliente que compró (existe en plata.clientes en la fecha de la venta)',
  ProductoId      STRING        COMMENT 'Producto vendido (existe en plata.productos en la fecha de la venta)',
  Cantidad        INT           COMMENT 'Unidades vendidas (mayor que 0)',
  PrecioUnitario  DECIMAL(12,2) COMMENT 'Precio del producto vigente en la fecha de la venta',
  Monto           DECIMAL(14,2) COMMENT 'Cantidad * PrecioUnitario',
  Archivo         STRING        COMMENT 'Archivo de origen de la venta',
  FechaProceso    TIMESTAMP     COMMENT 'Auditoría: momento en que se escribió en plata'
)
COMMENT 'Ventas limpias, sin duplicados, valorizadas con el precio vigente'
""")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.control_procesamiento (
  Tabla         STRING    NOT NULL COMMENT 'Tabla de plata: clientes, productos o ventas',
  Archivo       STRING    NOT NULL COMMENT 'Nombre del archivo de bronce ya procesado',
  FechaArchivo  DATE      COMMENT 'Fecha AAAAMMDD tomada del nombre del archivo',
  FechaProceso  TIMESTAMP COMMENT 'Momento en que plata procesó el archivo'
)
COMMENT 'Marca de agua de plata: archivos ya procesados por tabla'
""")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalogo}"))
display(spark.sql(f"SHOW VOLUMES IN {catalogo}.landing"))
display(dbutils.fs.ls(ruta_volumen))
display(spark.sql(f"SHOW TABLES IN {catalogo}.plata"))
