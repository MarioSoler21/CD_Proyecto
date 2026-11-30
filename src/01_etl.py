"""
01_etl.py — ETL en PySpark con arquitectura Medallion (Bronze → Silver → Gold)

BRONZE  : ingesta cruda de los CSV (real + sintético + precios), sin transformar,
          con metadatos de ingesta (_archivo, _ingestado_en, Origen).
SILVER  : limpieza y estandarización
          - trim / mayúsculas / sin tildes en textos
          - normalización de Departamento (' Cortes', 'Intibuca', 'Isla de la Bahia', 'SA')
          - imputación de Departamento y Propietario con la moda del cliente
          - Estado nulo → 'SIN REGISTRO'
          - extracción de código de cliente "(231) PULPERIA ..." → 231
          - categoría y marca del producto (regex sobre el nombre)
          - lead time de entrega y banderas de calidad (lead negativo, cantidad atípica)
          - precio vigente: REAL (public.producto_precio) cuando existe, ESTIMADO como
            respaldo (as-of join por fecha) → columna Precio_Fuente = REAL | ESTIMADO
          - ID_Cliente = ID real de la app cuando se conoce (Supabase); si no, hash del nombre
SILVER genera además un reporte de calidad de datos (JSON) para el documento.
GOLD    : modelo estrella → dim_cliente, dim_producto, dim_fecha, fact_pedido_linea,
          fact_pedido, agg_semanal_producto, agg_semanal_categoria
          + _meta.json (fuente, fecha de corte, cobertura de precios reales) para los pasos 02–07

Uso:
    python src/01_etl.py --fuente supabase                 # producción (requiere 00_extraer_supabase.py)
    python src/01_etl.py --fuente csv --con-sintetico      # entregable académico (export CSV + 3 años simulados)
"""
from __future__ import annotations

import argparse
from datetime import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import BRONZE, GOLD, RAW, SILVER, escribir_meta, get_spark, guardar, leer, write_json

ap = argparse.ArgumentParser(description="ETL Medallion de Diprocar")
ap.add_argument("--fuente", choices=["supabase", "csv"],
                default="supabase" if (BRONZE / "supabase_pedidos").exists() else "csv",
                help="supabase = bronze/supabase_pedidos (00_extraer_supabase.py); csv = export manual en data/raw")
ap.add_argument("--con-sintetico", action="store_true",
                help="Agrega la historia sintética 2023-12 → 2026-07 (solo para el entregable; apagado en producción)")
ap.add_argument("--csv-real", default="pedidos_reales_2026-07_2026-11.csv", help="nombre del export en data/raw")
ARGS = ap.parse_args()

spark = get_spark("diprocar-etl")

# ============================================================================ #
# BRONZE
# ============================================================================ #
schema_pedidos = T.StructType([
    T.StructField("ID_Pedido", T.LongType()),
    T.StructField("Fecha_Creacion", T.StringType()),
    T.StructField("Fecha_Entrega", T.StringType()),
    T.StructField("Tipo_Pedido", T.StringType()),
    T.StructField("Estado", T.StringType()),
    T.StructField("Cliente", T.StringType()),
    T.StructField("Propietario", T.StringType()),
    T.StructField("Departamento", T.StringType()),
    T.StructField("Vendedor", T.StringType()),
    T.StructField("ID_Producto", T.LongType()),
    T.StructField("Producto", T.StringType()),
    T.StructField("Unidad_Medida", T.StringType()),
    T.StructField("Cantidad", T.DoubleType()),
    T.StructField("Notas", T.StringType()),
])

reader = (spark.read.option("header", True).option("multiLine", True)
          .option("escape", '"').option("encoding", "UTF-8"))

# columnas extra que solo trae la extracción directa de Supabase (en CSV quedan nulas)
COLS_APP = {"ID_Cliente_App": T.LongType(), "ID_Vendedor_App": T.LongType(), "ID_Ruta_App": T.LongType(),
            "Marca_App": T.StringType(), "Categoria_App": T.StringType(), "Familia_App": T.StringType()}


def con_cols_app(frame):
    for c, t in COLS_APP.items():
        frame = frame.withColumn(c, F.col(c).cast(t) if c in frame.columns else F.lit(None).cast(t))
    return frame


if ARGS.fuente == "supabase":
    real = leer(spark, BRONZE / "supabase_pedidos")
    real = real.select(*[F.col(f.name).cast(f.dataType) for f in schema_pedidos.fields],
                       *[F.col(c) for c in COLS_APP], F.lit("REAL").alias("Origen"))
else:
    real = (reader.schema(schema_pedidos).csv(str(RAW / ARGS.csv_real))
            .withColumn("Origen", F.lit("REAL")))
real = con_cols_app(real)
# el BOM (﻿) del export real puede pegarse al primer header; lo limpiamos
real = real.toDF(*[c.replace("﻿", "") for c in real.columns])

bronze = real
if ARGS.con_sintetico:
    sint = (reader.schema(T.StructType(schema_pedidos.fields + [T.StructField("Origen", T.StringType())]))
            .csv(str(RAW / "pedidos_sinteticos_2023-12_2026-07.csv")))
    bronze = bronze.unionByName(con_cols_app(sint).select(real.columns))

precios_est = (spark.read.option("header", True).option("inferSchema", True)
               .csv(str(RAW / "catalogo_precios_estimados.csv")))
if ARGS.fuente == "supabase" and (BRONZE / "supabase_precios").exists():
    precios_reales = leer(spark, BRONZE / "supabase_precios")
else:
    precios_reales = spark.createDataFrame([], "ID_Producto long, Precio_Unitario_HNL double, Vigente_Desde string")

bronze = (bronze.withColumn("_fuente", F.lit(ARGS.fuente))
          .withColumn("_ingestado_en", F.current_timestamp()))
guardar(bronze, BRONZE / "pedidos")
guardar(precios_est, BRONZE / "precios")
guardar(precios_reales, BRONZE / "precios_reales")
bronze = leer(spark, BRONZE / "pedidos")
n_bronze = bronze.count()
print(f"[BRONZE] fuente={ARGS.fuente} sintetico={ARGS.con_sintetico} filas: {n_bronze:,}")

# ============================================================================ #
# SILVER
# ============================================================================ #
def limpiar_texto(c):
    """trim + mayúsculas + quitar tildes + colapsar espacios."""
    c = F.upper(F.trim(c))
    c = F.translate(c, "ÁÉÍÓÚÜ", "AEIOUU")
    return F.regexp_replace(c, r"\s+", " ")


calidad = {"filas_bronze": n_bronze}

df = bronze
for col in ["Tipo_Pedido", "Estado", "Cliente", "Propietario", "Departamento",
            "Vendedor", "Producto", "Unidad_Medida"]:
    df = df.withColumn(col, F.when(F.trim(F.col(col)) == "", None).otherwise(F.trim(F.col(col))))

df = (df.withColumn("Fecha_Creacion", F.to_date("Fecha_Creacion"))
        .withColumn("Fecha_Entrega", F.to_date("Fecha_Entrega"))
        .withColumn("Cliente", limpiar_texto(F.col("Cliente")))
        .withColumn("Propietario", limpiar_texto(F.col("Propietario")))
        .withColumn("Producto", limpiar_texto(F.col("Producto")))
        .withColumn("Vendedor", F.initcap(F.trim(F.col("Vendedor"))))
        .withColumn("Notas", F.when(F.trim(F.col("Notas")) == "", None).otherwise(F.trim("Notas"))))

# --- Departamento -------------------------------------------------------------
depto_raw_distintos = df.select("Departamento").distinct().count()
DEPTOS_VALIDOS = ["ATLANTIDA", "CHOLUTECA", "COLON", "COMAYAGUA", "COPAN", "CORTES",
                  "EL PARAISO", "FRANCISCO MORAZAN", "GRACIAS A DIOS", "INTIBUCA",
                  "ISLAS DE LA BAHIA", "LA PAZ", "LEMPIRA", "OCOTEPEQUE", "OLANCHO",
                  "SANTA BARBARA", "VALLE", "YORO"]
d = limpiar_texto(F.col("Departamento"))
d = (F.when(d.isin("ISLA DE LA BAHIA", "ISLAS DE LA BAHIA", "ROATAN"), "ISLAS DE LA BAHIA")
       .when(d.isin("FCO MORAZAN", "FCO. MORAZAN"), "FRANCISCO MORAZAN")
       .otherwise(d))
df = df.withColumn("Departamento_Limpio", F.when(d.isin(DEPTOS_VALIDOS), d))
calidad["departamento_variantes_originales"] = depto_raw_distintos
calidad["departamento_corregidos_por_formato"] = df.filter(
    F.col("Departamento").isNotNull() & (F.col("Departamento") != F.col("Departamento_Limpio"))).count()
calidad["departamento_invalidos_o_nulos"] = df.filter(F.col("Departamento_Limpio").isNull()).count()

w_cli = Window.partitionBy("Cliente")


def moda_por_cliente(frame, col, out):
    """Valor más frecuente (no nulo) de `col` por cliente."""
    cnt = (frame.filter(F.col(col).isNotNull()).groupBy("Cliente", col).count()
           .withColumn("rk", F.row_number().over(Window.partitionBy("Cliente")
                                                  .orderBy(F.desc("count"), F.asc(col))))
           .filter("rk = 1").select("Cliente", F.col(col).alias(out)))
    return frame.join(cnt, "Cliente", "left")


df = moda_por_cliente(df, "Departamento_Limpio", "_depto_moda")
df = df.withColumn("Departamento_Imputado", F.col("Departamento_Limpio").isNull() & F.col("_depto_moda").isNotNull())
df = df.withColumn("Departamento", F.coalesce("Departamento_Limpio", "_depto_moda", F.lit("NO ESPECIFICADO")))
calidad["departamento_imputados_con_moda_cliente"] = df.filter("Departamento_Imputado").count()

# --- Propietario --------------------------------------------------------------
calidad["propietario_nulos"] = df.filter(F.col("Propietario").isNull()).count()
df = moda_por_cliente(df, "Propietario", "_prop_moda")
df = df.withColumn("Propietario", F.coalesce("Propietario", "_prop_moda", F.lit("NO REGISTRADO")))

# --- Estado -------------------------------------------------------------------
calidad["estado_nulos"] = df.filter(F.col("Estado").isNull()).count()
df = df.withColumn("Estado", F.coalesce(F.upper("Estado"), F.lit("SIN REGISTRO")))

# --- Cliente: código y nombre limpio -----------------------------------------
df = (df.withColumn("Codigo_Cliente", F.regexp_extract("Cliente", r"^\((\d+)\)", 1))
        .withColumn("Codigo_Cliente", F.when(F.col("Codigo_Cliente") == "", None).otherwise(F.col("Codigo_Cliente")))
        .withColumn("Nombre_Cliente", F.trim(F.regexp_replace("Cliente", r"^\(\d+\)\s*", ""))))

# ID_Cliente (string): el ID real de la app cuando se conoce. Las filas sin ID (export CSV o
# historia sintética) lo heredan por nombre de cliente; si no hay match (clientes sintéticos
# "perdidos" o fuente CSV) se usa un hash estable con prefijo "h" → nunca choca con un ID real.
mapa_id = (df.filter(F.col("ID_Cliente_App").isNotNull())
             .groupBy("Cliente").agg(F.max_by("ID_Cliente_App", "Fecha_Creacion").alias("_id_por_nombre")))
df = (df.join(mapa_id, "Cliente", "left")
        .withColumn("ID_Cliente", F.coalesce(F.col("ID_Cliente_App").cast("string"),
                                             F.col("_id_por_nombre").cast("string"),
                                             F.concat(F.lit("h"), F.substring(F.sha2(F.col("Cliente"), 256), 1, 12))))
        .withColumn("ID_Cliente_Es_App", F.col("ID_Cliente").rlike(r"^\d+$")))
calidad["lineas_con_id_cliente_app"] = df.filter("ID_Cliente_Es_App").count()

# --- Producto: categoría y marca ---------------------------------------------
p = F.col("Producto")
df = df.withColumn("Categoria", F.when(p.rlike(r"^POLLO|CHORIPOLLO|MENUDO"), "POLLO")
                                 .when(p.rlike(r"^CERDO"), "CERDO")
                                 .when(p.rlike(r"^RES"), "RES")
                                 .when(p.rlike(r"^PAPA"), "PAPA / CONGELADOS")
                                 .when(p.rlike(r"CHORIZO|SALCHICHA|MORTADELA|JAMON|CHORICUARTA|BACON|TOCINO|SALAMI|PEPPERONI|BOLOGNA|PASTRAMI"), "EMBUTIDOS")
                                 .otherwise("OTROS"))
MARCAS = ["DELICIA", "PALADINI", "NORTENO", "NORTEÑO", "IBP", "OLYMEL", "GOLDEN PAPS", "TOLEDO",
          "DIPROCAR", "POPULAR", "REY", "EURO", "EMPACADORA", "CORTIJO", "SMITHFIELD", "TYSON"]
marca = F.lit(None).cast("string")
for m in reversed(MARCAS):
    marca = F.when(p.contains(m), F.lit(m.replace("Ñ", "N"))).otherwise(marca)
df = df.withColumn("Marca", F.coalesce(marca, F.when(p.contains("IMPORT"), "IMPORTADO"), F.lit("OTRA")))

# --- Fechas, lead time y banderas --------------------------------------------
df = (df.withColumn("Lead_Time_Dias", F.datediff("Fecha_Entrega", "Fecha_Creacion"))
        .withColumn("Flag_Lead_Negativo", F.col("Lead_Time_Dias") < 0))
calidad["lead_time_negativo"] = df.filter("Flag_Lead_Negativo").count()
calidad["cantidad_no_positiva_eliminadas"] = df.filter(F.col("Cantidad") <= 0).count()
df = df.filter(F.col("Cantidad") > 0)

# atípicos: |z| > 3.5 sobre log(cantidad) por producto (se marcan, no se borran)
w_p = Window.partitionBy("ID_Producto")
df = (df.withColumn("_lq", F.log1p("Cantidad"))
        .withColumn("_z", F.try_divide(F.col("_lq") - F.avg("_lq").over(w_p), F.stddev("_lq").over(w_p)))
        .withColumn("Flag_Cantidad_Atipica", F.coalesce(F.abs("_z") > 3.5, F.lit(False))))
calidad["cantidades_atipicas_marcadas"] = df.filter("Flag_Cantidad_Atipica").count()

# --- Duplicados ---------------------------------------------------------------
antes = df.count()
df = df.dropDuplicates(["ID_Pedido", "ID_Producto", "Cantidad"])
calidad["duplicados_eliminados"] = antes - df.count()

# --- Precio vigente: REAL si existe, ESTIMADO como respaldo -------------------
# as-of join: para cada línea se toma el precio con mayor Vigente_Desde ≤ Fecha_Creacion.
# Si la línea es anterior al primer precio conocido del producto se usa el primero
# (evita perder líneas por un catálogo que arrancó tarde).
def precio_vigente(lineas, precios, out):
    p = (precios.select(F.col("ID_Producto").cast("long").alias("ID_Producto"),
                        F.to_date("Vigente_Desde").alias("_vd"),
                        F.col("Precio_Unitario_HNL").cast("double").alias("_precio"))
                .filter(F.col("_precio").isNotNull() & F.col("_vd").isNotNull()))
    claves = lineas.select("ID_Producto", "Fecha_Creacion").distinct()
    cand = claves.join(p, "ID_Producto")
    w = Window.partitionBy("ID_Producto", "Fecha_Creacion")
    elegido = (cand.withColumn("_ok", F.col("_vd") <= F.col("Fecha_Creacion"))
                   .withColumn("_rk", F.row_number().over(
                       w.orderBy(F.desc("_ok"), F.when(F.col("_ok"), F.col("_vd")).desc_nulls_last(), F.asc("_vd"))))
                   .filter("_rk = 1").select("ID_Producto", "Fecha_Creacion", F.col("_precio").alias(out)))
    return lineas.join(elegido, ["ID_Producto", "Fecha_Creacion"], "left")


df = precio_vigente(df, leer(spark, BRONZE / "precios_reales"), "_precio_real")
df = precio_vigente(df, leer(spark, BRONZE / "precios"), "_precio_est")
df = (df.withColumn("Precio_Fuente", F.when(F.col("_precio_real").isNotNull(), "REAL")
                                      .when(F.col("_precio_est").isNotNull(), "ESTIMADO"))
        .withColumn("Precio_Unitario_HNL", F.coalesce("_precio_real", "_precio_est"))
        # se conserva el nombre de columna histórico: es el monto con el mejor precio disponible
        .withColumn("Monto_Estimado_HNL", F.round(F.col("Cantidad") * F.col("Precio_Unitario_HNL"), 2)))
calidad["lineas_sin_precio"] = df.filter(F.col("Precio_Unitario_HNL").isNull()).count()
calidad["precio_fuente"] = {(r["Precio_Fuente"] or "SIN PRECIO"): r["n"]
                            for r in df.groupBy("Precio_Fuente").agg(F.count("*").alias("n")).collect()}

# --- Huecos de registro: rachas ≥ 7 días sin NINGÚN pedido en el sistema ------
# (los IDs de pedido son continuos a través del hueco → no se borraron pedidos,
#  simplemente no se registraron en la app durante ese período)
df.filter("Origen = 'REAL'").select("Fecha_Creacion").createOrReplaceTempView("v_real")
huecos = spark.sql("""
    WITH dias AS (
        SELECT explode(sequence((SELECT min(Fecha_Creacion) FROM v_real),
                                (SELECT max(Fecha_Creacion) FROM v_real), interval 1 day)) AS d),
    marcados AS (
        SELECT d, CASE WHEN d IN (SELECT DISTINCT Fecha_Creacion FROM v_real) THEN 1 ELSE 0 END AS con_pedido
        FROM dias),
    grupos AS (
        SELECT d, con_pedido, SUM(con_pedido) OVER (ORDER BY d) AS g FROM marcados)
    SELECT MIN(d) AS Desde, MAX(d) AS Hasta, COUNT(*) AS Dias
    FROM grupos WHERE con_pedido = 0 GROUP BY g HAVING COUNT(*) >= 7 ORDER BY Desde
""")
guardar(huecos, GOLD / "periodos_sin_registro")
calidad["periodos_sin_registro"] = [{"desde": str(r["Desde"]), "hasta": str(r["Hasta"]), "dias": r["Dias"]}
                                    for r in huecos.collect()]
ids = [r[0] for r in df.filter("Origen = 'REAL'").select("ID_Pedido").distinct().orderBy("ID_Pedido").collect()]
calidad["ids_pedido_faltantes_en_secuencia"] = int((ids[-1] - ids[0] + 1) - len(ids)) if ids else 0

silver = df.drop(*[c for c in df.columns if c.startswith("_")], "Departamento_Limpio")
guardar(silver, SILVER / "pedido_linea", ["Origen"])
silver = leer(spark, SILVER / "pedido_linea")
calidad["filas_silver"] = silver.count()
calidad["pedidos"] = silver.select("ID_Pedido").distinct().count()
calidad["clientes"] = silver.select("ID_Cliente").distinct().count()
calidad["productos"] = silver.select("ID_Producto").distinct().count()
rng_fechas = silver.agg(F.min("Fecha_Creacion"), F.max("Fecha_Creacion")).first()
calidad["fecha_min"], calidad["fecha_max"] = str(rng_fechas[0]), str(rng_fechas[1])
calidad["por_origen"] = {r["Origen"]: {"lineas": r["lineas"], "pedidos": r["pedidos"]}
                         for r in silver.groupBy("Origen").agg(F.count("*").alias("lineas"),
                                                               F.countDistinct("ID_Pedido").alias("pedidos")).collect()}
calidad["generado_en"] = datetime.now().isoformat(timespec="seconds")
write_json("calidad_datos", calidad)
print(f"[SILVER] filas: {calidad['filas_silver']:,} | pedidos: {calidad['pedidos']:,}")

# ============================================================================ #
# GOLD
# ============================================================================ #
dim_producto = (silver.groupBy("ID_Producto")
                .agg(F.first("Producto").alias("Producto"), F.first("Unidad_Medida").alias("Unidad_Medida"),
                     F.first("Categoria").alias("Categoria"), F.first("Marca").alias("Marca"),
                     F.min("Fecha_Creacion").alias("Primera_Venta"), F.max("Fecha_Creacion").alias("Ultima_Venta")))

w_ult = Window.partitionBy("ID_Cliente").orderBy(F.desc("Fecha_Creacion"))
dim_cliente = (silver.withColumn("rk", F.row_number().over(w_ult)).filter("rk = 1")
               .select("ID_Cliente", "ID_Cliente_Es_App", "Cliente", "Nombre_Cliente", "Codigo_Cliente",
                       "Departamento", "Vendedor", "ID_Vendedor_App", "Propietario", "Origen")
               .join(silver.groupBy("ID_Cliente").agg(F.min("Fecha_Creacion").alias("Primer_Pedido"),
                                                      F.max("Fecha_Creacion").alias("Ultimo_Pedido")),
                     "ID_Cliente"))

fechas = spark.sql("SELECT explode(sequence(to_date('2023-12-01'), to_date('2027-03-31'), interval 1 day)) AS Fecha")
SEMANA_SANTA = [("2024-03-24", "2024-03-31"), ("2025-04-13", "2025-04-20"),
                ("2026-03-29", "2026-04-05"), ("2027-03-21", "2027-03-28")]
ss = F.lit(False)
for a, b in SEMANA_SANTA:
    ss = ss | F.col("Fecha").between(F.lit(a).cast("date"), F.lit(b).cast("date"))
dim_fecha = (fechas.withColumn("Anio", F.year("Fecha")).withColumn("Mes", F.month("Fecha"))
             .withColumn("Semana_Inicio", F.date_trunc("week", "Fecha").cast("date"))
             .withColumn("Dia_Semana", F.dayofweek("Fecha"))
             .withColumn("Es_Semana_Santa", ss)
             .withColumn("Es_Temporada_Navidad", (F.month("Fecha") == 12) & (F.dayofmonth("Fecha") <= 24))
             .withColumn("Es_Feria_Juniana", (F.month("Fecha") == 6) & (F.dayofmonth("Fecha") >= 15))
             .withColumn("Es_Fiestas_Patrias", (F.month("Fecha") == 9) & F.dayofmonth("Fecha").between(10, 15)))

fact_linea = silver.select("ID_Pedido", "Fecha_Creacion", "Fecha_Entrega", "ID_Cliente", "ID_Producto",
                           "Tipo_Pedido", "Estado", "Departamento", "Vendedor", "Cantidad",
                           "Precio_Unitario_HNL", "Precio_Fuente", "Monto_Estimado_HNL", "Lead_Time_Dias",
                           "Flag_Cantidad_Atipica", "Origen", "Categoria")
fact_pedido = (fact_linea.groupBy("ID_Pedido", "Fecha_Creacion", "Fecha_Entrega", "ID_Cliente", "Tipo_Pedido",
                                  "Estado", "Departamento", "Vendedor", "Origen")
               .agg(F.count("*").alias("N_Lineas"), F.sum("Monto_Estimado_HNL").alias("Monto_Estimado_HNL"),
                    F.max("Lead_Time_Dias").alias("Lead_Time_Dias")))

semana = F.date_trunc("week", "Fecha_Creacion").cast("date").alias("Semana")
agg_sem_prod = (fact_linea.groupBy(semana, "ID_Producto")
                .agg(F.sum("Cantidad").alias("Cantidad"), F.sum("Monto_Estimado_HNL").alias("Monto_HNL"),
                     F.countDistinct("ID_Pedido").alias("Pedidos")))
agg_sem_cat = (fact_linea.groupBy(semana, "Categoria")
               .agg(F.sum("Monto_Estimado_HNL").alias("Monto_HNL"), F.countDistinct("ID_Pedido").alias("Pedidos")))

for name, frame in {"dim_producto": dim_producto, "dim_cliente": dim_cliente, "dim_fecha": dim_fecha,
                    "fact_pedido_linea": fact_linea, "fact_pedido": fact_pedido,
                    "agg_semanal_producto": agg_sem_prod, "agg_semanal_categoria": agg_sem_cat}.items():
    guardar(frame, GOLD / name)
    print(f"[GOLD] {name}: {leer(spark, GOLD / name).count():,}")

# ---- metadatos de la corrida (los leen 02–07 vía common.FECHA_CORTE / leer_meta) ----
reales = silver.filter("Origen = 'REAL'")
r = reales.agg(F.min("Fecha_Creacion").alias("ini"), F.max("Fecha_Creacion").alias("fin"),
               F.avg((F.col("Precio_Fuente") == "REAL").cast("int")).alias("pct_real")).first()
meta = {
    "fuente": ARGS.fuente, "con_sintetico": ARGS.con_sintetico,
    "fecha_corte": str(r["fin"]), "fecha_inicio_real": str(r["ini"]),
    "fecha_inicio_datos": calidad["fecha_min"],
    "pct_lineas_precio_real": round(float(r["pct_real"] or 0) * 100, 1),
    # el dashboard muestra el aviso de "montos aproximados" mientras haya precios estimados
    "precio_fuente": "REAL" if (r["pct_real"] or 0) >= 0.999 else "ESTIMADO",
    "generado_en": calidad["generado_en"],
}
escribir_meta(meta)
print(f"[META] {meta}")

spark.stop()
