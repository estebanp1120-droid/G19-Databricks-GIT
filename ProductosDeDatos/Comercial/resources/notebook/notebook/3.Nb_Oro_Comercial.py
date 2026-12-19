# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo").strip()
print("Catálogo:", catalogo)

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.oro.ventas_diarias
COMMENT 'Métricas diarias de ventas'
AS
SELECT to_date(FechaVenta)                                             AS Fecha,
       count(*)                                                        AS NumeroVentas,
       sum(Cantidad)                                                   AS Unidades,
       CAST(sum(Monto) AS DECIMAL(18,2))                               AS MontoTotal,
       CAST(sum(Monto) / count(*) AS DECIMAL(18,2))                    AS TicketPromedio,
       CAST(sum(sum(Monto)) OVER (ORDER BY to_date(FechaVenta)) AS DECIMAL(18,2)) AS MontoAcumulado
FROM {catalogo}.plata.ventas
GROUP BY to_date(FechaVenta)
""")
display(spark.sql(f"SELECT * FROM {catalogo}.oro.ventas_diarias ORDER BY Fecha"))

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.oro.ventas_por_ciudad
COMMENT 'Ventas por ciudad del cliente y su participación'
AS
WITH ventas_ciudad AS (
  SELECT c.Ciudad, v.Monto
  FROM {catalogo}.plata.ventas AS v
  JOIN {catalogo}.plata.clientes AS c
    ON  c.ClienteId = v.ClienteId
    AND c.FechaInicio <= v.FechaVenta AND (c.FechaFin IS NULL OR v.FechaVenta < c.FechaFin)
)
SELECT Ciudad,
       count(*)                                                       AS NumeroVentas,
       CAST(sum(Monto) AS DECIMAL(18,2))                              AS MontoTotal,
       CAST(sum(Monto) * 100 / sum(sum(Monto)) OVER () AS DECIMAL(5,2)) AS Participacion
FROM ventas_ciudad
GROUP BY Ciudad
""")
display(spark.sql(f"SELECT * FROM {catalogo}.oro.ventas_por_ciudad ORDER BY MontoTotal DESC"))


# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.oro.ranking_productos
COMMENT 'Ranking de productos por monto vendido'
AS
WITH por_producto AS (
  SELECT ProductoId, sum(Cantidad) AS Unidades, CAST(sum(Monto) AS DECIMAL(18,2)) AS Monto
  FROM {catalogo}.plata.ventas
  GROUP BY ProductoId
)
SELECT CAST(dense_rank() OVER (ORDER BY v.Monto DESC) AS INT) AS Puesto,
       v.ProductoId, p.Nombre, p.Categoria, v.Unidades, v.Monto
FROM por_producto AS v
JOIN {catalogo}.plata.productos AS p ON p.ProductoId = v.ProductoId AND p.EsActual
""")
display(spark.sql(f"SELECT * FROM {catalogo}.oro.ranking_productos ORDER BY Puesto"))


# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.oro.clientes_top
COMMENT 'Clientes ordenados por monto comprado dentro de su ciudad'
AS
WITH por_cliente AS (
  SELECT ClienteId, count(*) AS Compras, CAST(sum(Monto) AS DECIMAL(18,2)) AS Monto
  FROM {catalogo}.plata.ventas
  GROUP BY ClienteId
)
SELECT c.Ciudad,
       CAST(row_number() OVER (PARTITION BY c.Ciudad ORDER BY v.Monto DESC) AS INT) AS PuestoEnCiudad,
       c.ClienteId, c.Nombre, c.Segmento, v.Compras, v.Monto
FROM por_cliente AS v
JOIN {catalogo}.plata.clientes AS c ON c.ClienteId = v.ClienteId AND c.EsActual
""")
display(spark.sql(f"SELECT * FROM {catalogo}.oro.clientes_top ORDER BY Ciudad, PuestoEnCiudad"))


# COMMAND ----------

display(spark.sql(f"""
SELECT 'bronce.clientes'  AS Tabla, CAST(count(*) AS STRING) AS Resultado FROM {catalogo}.bronce.clientes
UNION ALL SELECT 'bronce.productos', CAST(count(*) AS STRING) FROM {catalogo}.bronce.productos
UNION ALL SELECT 'bronce.ventas',    CAST(count(*) AS STRING) FROM {catalogo}.bronce.ventas
UNION ALL SELECT 'plata.clientes (versiones / vigentes)',  concat(count(*), ' / ', count_if(EsActual)) FROM {catalogo}.plata.clientes
UNION ALL SELECT 'plata.productos (versiones / vigentes)', concat(count(*), ' / ', count_if(EsActual)) FROM {catalogo}.plata.productos
UNION ALL SELECT 'plata.ventas (ventas / monto)', concat(count(*), ' / ', sum(Monto)) FROM {catalogo}.plata.ventas
UNION ALL SELECT 'oro.ventas_diarias (filas)', CAST(count(*) AS STRING) FROM {catalogo}.oro.ventas_diarias
UNION ALL SELECT 'oro.ranking_productos (top 3)', concat_ws(' | ', collect_list(concat(Nombre, ' ', Unidades, ' (', Monto, ')')))
          FROM (SELECT * FROM {catalogo}.oro.ranking_productos WHERE Puesto <= 3 ORDER BY Puesto)
UNION ALL SELECT 'oro.ventas_por_ciudad (primera)', max_by(Ciudad, MontoTotal) FROM {catalogo}.oro.ventas_por_ciudad
"""))
