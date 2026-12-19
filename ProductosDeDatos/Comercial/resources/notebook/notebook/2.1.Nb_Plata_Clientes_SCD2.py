# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo").strip()

tabla_bronce  = f"{catalogo}.bronce.clientes"
tabla_plata   = f"{catalogo}.plata.clientes"
tabla_control = f"{catalogo}.plata.control_procesamiento"
print("Bronce:", tabla_bronce, "| Plata:", tabla_plata)

# COMMAND ----------

pendientes = [r["_archivo"] for r in spark.sql(f"""
    SELECT DISTINCT b._archivo,
           to_date(regexp_extract(b._archivo, '([0-9]{{8}})', 1), 'yyyyMMdd') AS FechaArchivo
    FROM {tabla_bronce} AS b
    LEFT ANTI JOIN {tabla_control} AS c
      ON c.Tabla = 'clientes' AND c.Archivo = b._archivo
    ORDER BY FechaArchivo
""").collect()]

print("Archivos pendientes:", pendientes)

# COMMAND ----------

hay_cambio = """NOT (t.Nombre <=> s.Nombre AND t.Email <=> s.Email
                AND t.Ciudad <=> s.Ciudad AND t.Segmento <=> s.Segmento)"""

for archivo in pendientes:
    # 3.1 Limpieza y duplicados del día
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW vw_clientes_dia AS
        WITH limpio AS (
          SELECT trim(cliente_id)                                          AS ClienteId,
                 initcap(trim(nombre))                                     AS Nombre,
                 CASE WHEN lower(trim(email)) LIKE '%@%' THEN lower(trim(email)) END AS Email,
                 initcap(trim(ciudad))                                     AS Ciudad,
                 initcap(trim(segmento))                                   AS Segmento,
                 try_to_timestamp(trim(fecha_actualizacion))               AS FechaInicio,
                 _archivo                                                  AS Archivo
          FROM {tabla_bronce}
          WHERE _archivo = '{archivo}'
            AND nullif(trim(cliente_id), '') IS NOT NULL                   -- se descartan filas sin cliente_id
        )
        SELECT * EXCEPT (n)
        FROM (SELECT *, row_number() OVER (PARTITION BY ClienteId ORDER BY FechaInicio DESC) AS n FROM limpio)
        WHERE n = 1                                                         -- gana la más reciente del día
    """)

    # 3.2 MERGE SCD2 con fuente duplicada
    resultado = spark.sql(f"""
        MERGE INTO {tabla_plata} AS t
        USING (
          SELECT ClienteId AS Llave, * FROM vw_clientes_dia                          -- a) todos
          UNION ALL
          SELECT NULL AS Llave, s.*                                                  -- b) los que cambiaron
          FROM vw_clientes_dia AS s
          JOIN {tabla_plata} AS t ON t.ClienteId = s.ClienteId AND t.EsActual
          WHERE {hay_cambio}
        ) AS s
        ON t.ClienteId = s.Llave AND t.EsActual
        WHEN MATCHED AND {hay_cambio} THEN
          UPDATE SET EsActual = false, FechaFin = s.FechaInicio                      -- cierra la versión vigente
        WHEN NOT MATCHED THEN
          INSERT (ClienteId, Nombre, Email, Ciudad, Segmento, FechaInicio, FechaFin, EsActual, Archivo, FechaProceso)
          VALUES (s.ClienteId, s.Nombre, s.Email, s.Ciudad, s.Segmento, s.FechaInicio, NULL, true, s.Archivo, current_timestamp())
    """).first()

    # 3.3 Registrar el archivo como procesado (marca de agua)
    spark.sql(f"""
        INSERT INTO {tabla_control} (Tabla, Archivo, FechaArchivo, FechaProceso)
        VALUES ('clientes', '{archivo}',
                to_date(regexp_extract('{archivo}', '([0-9]{{8}})', 1), 'yyyyMMdd'), current_timestamp())
    """)
    print(f"{archivo}: cerradas={resultado['num_updated_rows']} | insertadas={resultado['num_inserted_rows']}")

# COMMAND ----------

display(spark.sql(f"""
  SELECT (SELECT count(*) FROM {tabla_plata})                                       AS Versiones,
         (SELECT count(*) FROM {tabla_plata} WHERE EsActual)                         AS Vigentes,
         (SELECT count_if(nullif(trim(cliente_id), '') IS NULL) FROM {tabla_bronce}) AS Descartadas
"""))

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {tabla_plata} WHERE ClienteId = 'C002' ORDER BY FechaInicio"))
