# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo").strip()

tabla_bronce  = f"{catalogo}.bronce.productos"
tabla_plata   = f"{catalogo}.plata.productos"
tabla_control = f"{catalogo}.plata.control_procesamiento"
print("Bronce:", tabla_bronce, "| Plata:", tabla_plata)

# COMMAND ----------

bronce_tiene_marca = "marca" in spark.table(tabla_bronce).columns
plata_tiene_marca  = "Marca" in spark.table(tabla_plata).columns
print("Bronce trae marca:", bronce_tiene_marca, "| Plata tiene Marca:", plata_tiene_marca)

if bronce_tiene_marca and not plata_tiene_marca:
    spark.sql(f"ALTER TABLE {tabla_plata} ADD COLUMNS (Marca STRING COMMENT 'Marca del producto con Mayúscula Inicial; NULL antes del 6 de noviembre')")
    plata_tiene_marca = True
    print("Columna Marca agregada a plata")

columna_marca = "initcap(trim(marca))" if bronce_tiene_marca else "CAST(NULL AS STRING)"

# COMMAND ----------

pendientes = [r["_archivo"] for r in spark.sql(f"""
    SELECT DISTINCT b._archivo,
           to_date(regexp_extract(b._archivo, '([0-9]{{8}})', 1), 'yyyyMMdd') AS FechaArchivo
    FROM {tabla_bronce} AS b
    LEFT ANTI JOIN {tabla_control} AS c
      ON c.Tabla = 'productos' AND c.Archivo = b._archivo
    ORDER BY FechaArchivo
""").collect()]

print("Archivos pendientes:", pendientes)

# COMMAND ----------

atributos = ["Nombre", "Categoria", "Precio"] + (["Marca"] if plata_tiene_marca else [])
hay_cambio = "NOT (" + " AND ".join(f"t.{c} <=> s.{c}" for c in atributos) + ")"
columnas   = ["ProductoId"] + atributos + ["FechaInicio", "FechaFin", "EsActual", "Archivo", "FechaProceso"]
valores    = ["s.ProductoId"] + [f"s.{c}" for c in atributos] + ["s.FechaInicio", "NULL", "true", "s.Archivo", "current_timestamp()"]
print("Se comparan:", hay_cambio)

for archivo in pendientes:
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW vw_productos_dia AS
        WITH limpio AS (
          SELECT trim(producto_id)                                  AS ProductoId,
                 initcap(trim(nombre))                              AS Nombre,
                 initcap(trim(categoria))                           AS Categoria,
                 try_cast(trim(precio) AS DECIMAL(12,2))            AS Precio,
                 {columna_marca}                                    AS Marca,
                 try_to_timestamp(trim(fecha_actualizacion))        AS FechaInicio,
                 _archivo                                           AS Archivo
          FROM {tabla_bronce}
          WHERE _archivo = '{archivo}'
            AND nullif(trim(producto_id), '') IS NOT NULL
        )
        SELECT * EXCEPT (n)
        FROM (SELECT *, row_number() OVER (PARTITION BY ProductoId ORDER BY FechaInicio DESC) AS n
              FROM limpio
              WHERE Precio > 0)                                     -- se descartan precios <= 0 o inválidos
        WHERE n = 1
    """)

    resultado = spark.sql(f"""
        MERGE INTO {tabla_plata} AS t
        USING (
          SELECT ProductoId AS Llave, * FROM vw_productos_dia                         -- a) todos
          UNION ALL
          SELECT NULL AS Llave, s.*                                                  -- b) los que cambiaron
          FROM vw_productos_dia AS s
          JOIN {tabla_plata} AS t ON t.ProductoId = s.ProductoId AND t.EsActual
          WHERE {hay_cambio}
        ) AS s
        ON t.ProductoId = s.Llave AND t.EsActual
        WHEN MATCHED AND {hay_cambio} THEN
          UPDATE SET EsActual = false, FechaFin = s.FechaInicio
        WHEN NOT MATCHED THEN
          INSERT ({", ".join(columnas)}) VALUES ({", ".join(valores)})
    """).first()

    spark.sql(f"""
        INSERT INTO {tabla_control} (Tabla, Archivo, FechaArchivo, FechaProceso)
        VALUES ('productos', '{archivo}',
                to_date(regexp_extract('{archivo}', '([0-9]{{8}})', 1), 'yyyyMMdd'), current_timestamp())
    """)
    print(f"{archivo}: cerradas={resultado['num_updated_rows']} | insertadas={resultado['num_inserted_rows']}")

# COMMAND ----------

display(spark.sql(f"""
  SELECT (SELECT count(*) FROM {tabla_plata})                AS Versiones,
         (SELECT count(*) FROM {tabla_plata} WHERE EsActual) AS Vigentes,
         (SELECT count_if(coalesce(try_cast(trim(precio) AS DECIMAL(12,2)), 0) <= 0) FROM {tabla_bronce}) AS Descartadas
"""))

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {tabla_plata} WHERE EsActual ORDER BY ProductoId"))
