# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo").strip()

tabla_bronce   = f"{catalogo}.bronce.ventas"
tabla_plata    = f"{catalogo}.plata.ventas"
tabla_clientes = f"{catalogo}.plata.clientes"
tabla_product  = f"{catalogo}.plata.productos"
tabla_control  = f"{catalogo}.plata.control_procesamiento"

# COMMAND ----------

pendientes = [r["_archivo"] for r in spark.sql(f"""
    SELECT DISTINCT b._archivo,
           to_date(regexp_extract(b._archivo, '([0-9]{{8}})', 1), 'yyyyMMdd') AS FechaArchivo
    FROM {tabla_bronce} AS b
    LEFT ANTI JOIN {tabla_control} AS c
      ON c.Tabla = 'ventas' AND c.Archivo = b._archivo
    ORDER BY FechaArchivo
""").collect()]

print("Archivos pendientes:", pendientes)

# COMMAND ----------

for archivo in pendientes:
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW vw_ventas_dia AS
        WITH limpio AS (
          SELECT trim(venta_id)                         AS VentaId,
                 try_to_timestamp(trim(fecha_venta))    AS FechaVenta,
                 trim(cliente_id)                       AS ClienteId,
                 trim(producto_id)                      AS ProductoId,
                 try_cast(trim(cantidad) AS INT)        AS Cantidad,
                 _archivo                               AS Archivo
          FROM {tabla_bronce}
          WHERE _archivo = '{archivo}'
        ),
        unico AS (                                       -- una fila por VentaId dentro del archivo
          SELECT * EXCEPT (n)
          FROM (SELECT *, row_number() OVER (PARTITION BY VentaId ORDER BY FechaVenta DESC) AS n FROM limpio)
          WHERE n = 1 AND VentaId IS NOT NULL AND Cantidad > 0      -- se descartan cantidades <= 0
        )
        SELECT v.VentaId, v.FechaVenta, v.ClienteId, v.ProductoId, v.Cantidad,
               p.Precio                                   AS PrecioUnitario,
               CAST(v.Cantidad * p.Precio AS DECIMAL(14,2)) AS Monto,
               v.Archivo
        FROM unico AS v
        JOIN {tabla_clientes} AS c                       -- cliente vigente en la fecha de la venta
          ON  c.ClienteId = v.ClienteId
          AND c.FechaInicio <= v.FechaVenta AND (c.FechaFin IS NULL OR v.FechaVenta < c.FechaFin)
        JOIN {tabla_product} AS p                        -- producto (y precio) vigente en la fecha de la venta
          ON  p.ProductoId = v.ProductoId
          AND p.FechaInicio <= v.FechaVenta AND (p.FechaFin IS NULL OR v.FechaVenta < p.FechaFin)
    """)

    resultado = spark.sql(f"""
        MERGE INTO {tabla_plata} AS t
        USING vw_ventas_dia AS s
        ON t.VentaId = s.VentaId
        WHEN NOT MATCHED THEN
          INSERT (VentaId, FechaVenta, ClienteId, ProductoId, Cantidad, PrecioUnitario, Monto, Archivo, FechaProceso)
          VALUES (s.VentaId, s.FechaVenta, s.ClienteId, s.ProductoId, s.Cantidad, s.PrecioUnitario, s.Monto, s.Archivo, current_timestamp())
    """).first()

    spark.sql(f"""
        INSERT INTO {tabla_control} (Tabla, Archivo, FechaArchivo, FechaProceso)
        VALUES ('ventas', '{archivo}',
                to_date(regexp_extract('{archivo}', '([0-9]{{8}})', 1), 'yyyyMMdd'), current_timestamp())
    """)
    print(f"{archivo}: insertadas={resultado['num_inserted_rows']}")

# COMMAND ----------

display(spark.sql(f"""
  SELECT (SELECT count(*) FROM {tabla_plata})                                         AS Ventas,
         (SELECT count(DISTINCT trim(venta_id)) FROM {tabla_bronce})
           - (SELECT count(*) FROM {tabla_plata})                                     AS Descartadas,
         (SELECT sum(Monto) FROM {tabla_plata})                                       AS MontoTotal
"""))
