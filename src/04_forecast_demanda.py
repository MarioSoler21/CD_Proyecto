"""
04_forecast_demanda.py — Series de tiempo: pronóstico semanal de demanda (12 semanas)

Series:
  * TOTAL ventas estimadas (HNL)
  * Ventas por categoría (HNL)
  * Cantidad por producto para el TOP 25 de productos (en su propia unidad de medida)

Cada serie se modela en paralelo con Spark `groupBy().applyInPandas()` (patrón de
"forecasting a escala"): dentro de cada grupo se comparan 4 modelos en un holdout
de las últimas 12 semanas y se elige el de menor WAPE:
  1. Naive estacional (misma semana del año anterior)
  2. Media móvil 4 semanas
  3. Holt (tendencia amortiguada, sin estacionalidad)
  4. Holt-Winters aditivo (tendencia amortiguada + estacionalidad 52 semanas)
Luego se reentrena el ganador con toda la historia y se pronostican 12 semanas con
intervalo del 80% basado en el error del holdout.

Salida para Inventario: punto de reorden y compra sugerida por producto, con nivel de
confianza (ALTA/MEDIA/BAJA) derivado del WAPE de la serie.

Las fechas (inicio de la serie, semana de corte, ventanas) se derivan de la fecha de corte
que calcula el ETL, para que el job semanal no dependa de literales.
Con historia corta (< 1 año, p. ej. producción sin datos sintéticos) el naive estacional y
Holt-Winters se descartan solos y el holdout se acorta a ~1/3 de la serie (mín. 4 semanas).
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T

from datetime import date, timedelta

from common import GOLD, corte_date, dias_antes, get_spark, guardar, leer, leer_huecos, leer_meta, lunes_de, rows_to_dicts, write_json

H = 12            # semanas de pronóstico y de holdout
Z80 = 1.2816      # intervalo 80%
Z_SERVICIO = 1.65  # nivel de servicio 95% para stock de seguridad
LEAD_TIME_PROVEEDOR_SEM = 1.0
TOP_N = 25

_ini = date.fromisoformat(leer_meta().get("fecha_inicio_datos") or "2023-12-01")
SEM_INI = lunes_de(_ini) + (timedelta(days=7) if _ini.weekday() else timedelta(0))  # primera semana completa
SEM_FIN = lunes_de(corte_date())                                                    # semana del corte

spark = get_spark("diprocar-forecast")
lin = leer(spark, GOLD / "fact_pedido_linea")
dim_p = leer(spark, GOLD / "dim_producto")

lin = lin.withColumn("Semana", F.date_trunc("week", "Fecha_Creacion").cast("date"))
lin = lin.filter(F.col("Semana") >= F.lit(SEM_INI.isoformat()).cast("date"))  # primera semana completa

top = (lin.filter(F.col("Fecha_Creacion") >= F.lit(dias_antes(365)).cast("date"))
          .groupBy("ID_Producto").agg(F.countDistinct("ID_Pedido").alias("n"))
          .orderBy(F.desc("n")).limit(TOP_N))

total = lin.groupBy("Semana").agg(F.sum("Monto_Estimado_HNL").alias("y")) \
           .withColumn("serie", F.lit("TOTAL")).withColumn("tipo", F.lit("TOTAL_HNL"))
cat = lin.groupBy("Semana", "Categoria").agg(F.sum("Monto_Estimado_HNL").alias("y")) \
         .withColumn("serie", F.col("Categoria")).withColumn("tipo", F.lit("CATEGORIA_HNL")).drop("Categoria")
prod = (lin.join(top, "ID_Producto").groupBy("Semana", "ID_Producto").agg(F.sum("Cantidad").alias("y"))
           .withColumn("serie", F.col("ID_Producto").cast("string")).withColumn("tipo", F.lit("PRODUCTO_CANTIDAD"))
           .drop("ID_Producto"))
series = total.unionByName(cat).unionByName(prod)

# completar semanas sin ventas con 0
semanas = spark.sql(f"SELECT explode(sequence(to_date('{SEM_INI}'), to_date('{SEM_FIN}'), interval 7 days)) AS Semana")
claves = series.select("serie", "tipo").distinct()
series = (claves.crossJoin(semanas).join(series, ["serie", "tipo", "Semana"], "left")
          .fillna(0.0, ["y"]))
# semanas que tocan un período sin registro → faltante (se imputan, no se evalúan)
HUECOS = leer_huecos(spark)
faltante = F.lit(False)
for desde, hasta in HUECOS:
    faltante = faltante | ((F.col("Semana") <= F.lit(hasta)) & (F.date_add("Semana", 6) >= F.lit(desde)))
series = series.withColumn("faltante", faltante).repartition("serie")

OUT_SCHEMA = T.StructType([
    T.StructField("serie", T.StringType()), T.StructField("tipo", T.StringType()),
    T.StructField("Semana", T.DateType()), T.StructField("conjunto", T.StringType()),
    T.StructField("modelo", T.StringType()), T.StructField("y", T.DoubleType()),
    T.StructField("yhat", T.DoubleType()), T.StructField("li", T.DoubleType()),
    T.StructField("ls", T.DoubleType()), T.StructField("elegido", T.BooleanType()),
])


def pronosticar(pdf: pd.DataFrame) -> pd.DataFrame:
    from statsmodels.tsa.holtwinters import ExponentialSmoothing

    warnings.filterwarnings("ignore")
    pdf = pdf.sort_values("Semana").reset_index(drop=True)
    y_obs = pdf["y"].astype(float).where(~pdf["faltante"].astype(bool))
    # imputación de semanas sin registro: interpolación lineal (para poder ajustar los modelos)
    y = y_obs.interpolate(limit_direction="both").to_numpy()
    valido = ~pdf["faltante"].astype(bool).to_numpy()
    fechas = pd.to_datetime(pdf["Semana"])
    serie, tipo = pdf["serie"].iloc[0], pdf["tipo"].iloc[0]

    def m_naive_est(hist, h):
        if len(hist) < 52:
            raise ValueError("historia < 52 semanas")
        return np.array([hist[len(hist) - 52 + i] if len(hist) - 52 + i < len(hist) else hist[-1] for i in range(h)])

    def m_media(hist, h):
        return np.repeat(hist[-4:].mean(), h)

    def m_holt(hist, h):
        return ExponentialSmoothing(hist, trend="add", damped_trend=True, seasonal=None,
                                    initialization_method="estimated").fit().forecast(h)

    def m_hw(hist, h):
        if len(hist) < 104:
            raise ValueError("Holt-Winters con estacionalidad anual necesita ≥ 2 años")
        return ExponentialSmoothing(hist, trend="add", damped_trend=True, seasonal="add",
                                    seasonal_periods=52, initialization_method="estimated").fit().forecast(h)

    modelos = {"Naive estacional": m_naive_est, "Media movil 4s": m_media,
               "Holt amortiguado": m_holt, "Holt-Winters": m_hw}
    hh = min(H, max(4, len(y) // 3))          # holdout adaptativo para series cortas
    train, test = y[:-hh], y[-hh:]
    filas, wape = [], {}
    for nombre, fn in modelos.items():
        try:
            pred = np.clip(np.asarray(fn(train, hh), dtype=float), 0, None)
        except Exception:
            continue
        if not np.all(np.isfinite(pred)):
            continue
        ok = valido[-hh:]
        wape[nombre] = np.abs(test[ok] - pred[ok]).sum() / max(np.abs(test[ok]).sum(), 1e-9)
        for i in range(hh):
            if ok[i]:  # solo semanas observadas entran a la evaluación
                filas.append((serie, tipo, fechas.iloc[len(train) + i].date(), "holdout", nombre,
                              float(test[i]), float(pred[i]), None, None, False))
    mejor = min(wape, key=wape.get) if wape else "Media movil 4s"
    filas = [f[:-1] + (f[4] == mejor,) for f in filas]
    err = np.array([f[5] - f[6] for f in filas if f[4] == mejor])
    sigma = float(np.sqrt(np.mean(err ** 2))) if len(err) else float(np.std(y))

    fut = np.clip(np.asarray(modelos[mejor](y, H), dtype=float), 0, None)
    for i in range(len(y)):
        # en el histórico las semanas imputadas se exportan con real = None y el valor imputado en yhat
        filas.append((serie, tipo, fechas.iloc[i].date(), "historico", mejor,
                      float(y[i]) if valido[i] else None, None if valido[i] else float(y[i]), None, None, True))
    for i in range(H):
        f = (fechas.iloc[-1] + pd.Timedelta(weeks=i + 1)).date()
        banda = Z80 * sigma * np.sqrt(1 + i / 4)  # la incertidumbre crece con el horizonte
        filas.append((serie, tipo, f, "futuro", mejor, None, float(fut[i]),
                      float(max(fut[i] - banda, 0)), float(fut[i] + banda), True))
    out = pd.DataFrame(filas, columns=[f.name for f in OUT_SCHEMA.fields])
    for c in ("y", "yhat", "li", "ls"):
        out[c] = pd.to_numeric(out[c], errors="coerce").astype("float64")
    out["elegido"] = out["elegido"].astype(bool)
    return out


res = series.groupBy("serie", "tipo").applyInPandas(pronosticar, schema=OUT_SCHEMA).cache()
FIN_3S = (SEM_FIN + timedelta(weeks=3)).isoformat()
INI_ULT4 = (SEM_FIN - timedelta(weeks=3)).isoformat()
guardar(res, GOLD / "ml_forecast")
res = leer(spark, GOLD / "ml_forecast").cache()

# ---------- métricas por serie y modelo ------------------------------------------
met = (res.filter("conjunto = 'holdout'")
       .groupBy("serie", "tipo", "modelo")
       .agg((F.sum(F.abs(F.col("y") - F.col("yhat"))) / F.sum(F.abs("y"))).alias("WAPE"),
            F.sqrt(F.avg((F.col("y") - F.col("yhat")) ** 2)).alias("RMSE"),
            F.max(F.col("elegido").cast("int")).alias("elegido")))
guardar(met, GOLD / "ml_forecast_metricas")
met_pd = met.toPandas()
comparativa = (met_pd.groupby("modelo")
               .agg(series_ganadas=("elegido", "sum"), wape_mediana=("WAPE", "median"))
               .reset_index().sort_values("wape_mediana"))
print(comparativa.round(3).to_string(index=False))
print(met_pd[met_pd.elegido == 1].sort_values("WAPE")[["serie", "tipo", "modelo", "WAPE"]].round(3).to_string(index=False))

# ---------- recomendación de inventario por producto ------------------------------
fut = res.filter("conjunto = 'futuro' AND tipo = 'PRODUCTO_CANTIDAD'")
sig = (res.filter("conjunto = 'holdout' AND elegido AND tipo = 'PRODUCTO_CANTIDAD'")
          .groupBy("serie").agg(F.sqrt(F.avg((F.col("y") - F.col("yhat")) ** 2)).alias("sigma_sem")))
ult4 = (res.filter("conjunto = 'historico' AND tipo = 'PRODUCTO_CANTIDAD'")
           .filter(F.col("Semana") >= F.lit(INI_ULT4).cast("date"))
           .groupBy("serie").agg(F.avg("y").alias("Promedio_Ult_4_Sem")))
inv = (fut.groupBy("serie")
          .agg(F.sum(F.when(F.col("Semana") <= F.lit(FIN_3S).cast("date"), F.col("yhat"))).alias("Demanda_Prox_3_Sem"),
               F.sum("yhat").alias("Demanda_Prox_12_Sem"),
               F.first("modelo").alias("Modelo"))
          .join(sig, "serie").join(ult4, "serie")
          .withColumn("Stock_Seguridad", Z_SERVICIO * F.col("sigma_sem") * F.sqrt(F.lit(LEAD_TIME_PROVEEDOR_SEM)))
          .withColumn("Punto_Reorden", F.col("Demanda_Prox_12_Sem") / H * LEAD_TIME_PROVEEDOR_SEM + F.col("Stock_Seguridad"))
          .withColumn("Variacion_vs_Ult_4_Sem_Pct",
                      F.try_divide(F.col("Demanda_Prox_3_Sem") / 3 - F.col("Promedio_Ult_4_Sem"), F.col("Promedio_Ult_4_Sem")) * 100)
          .join(dim_p.select(F.col("ID_Producto").cast("string").alias("serie"), "Producto", "Unidad_Medida", "Categoria"), "serie")
          .join(met.filter("elegido = 1").select("serie", "WAPE"), "serie")
          .select(F.col("serie").cast("long").alias("ID_Producto"), "Producto", "Categoria", "Unidad_Medida", "Modelo",
                  F.round("WAPE", 3).alias("WAPE"), F.round("Promedio_Ult_4_Sem", 1).alias("Promedio_Ult_4_Sem"),
                  F.round("Demanda_Prox_3_Sem", 0).alias("Demanda_Prox_3_Sem"),
                  F.round("Demanda_Prox_12_Sem", 0).alias("Demanda_Prox_12_Sem"),
                  F.round("Stock_Seguridad", 0).alias("Stock_Seguridad"),
                  F.round("Punto_Reorden", 0).alias("Punto_Reorden"),
                  F.round("Variacion_vs_Ult_4_Sem_Pct", 1).alias("Variacion_vs_Ult_4_Sem_Pct"))
          .withColumn("Confianza", F.when(F.col("WAPE") <= 0.35, "ALTA")
                                    .when(F.col("WAPE") <= 0.6, "MEDIA").otherwise("BAJA")))
guardar(inv, GOLD / "ml_inventario_sugerido")

nombres = {str(r["ID_Producto"]): r["Producto"] for r in dim_p.select("ID_Producto", "Producto").collect()}
series_out = []
for (serie, tipo), g in res.filter("conjunto IN ('historico','futuro')").toPandas().groupby(["serie", "tipo"]):
    g = g.sort_values("Semana")
    m = met_pd[(met_pd.serie == serie) & (met_pd.elegido == 1)].iloc[0]
    series_out.append({
        "serie": serie, "tipo": tipo, "nombre": nombres.get(serie, serie), "modelo": m["modelo"],
        "wape": round(float(m["WAPE"]), 4),
        "puntos": [{"semana": str(r.Semana), "real": None if pd.isna(r.y) else round(r.y, 2),
                    "imputado": None if (r.conjunto == "futuro" or pd.isna(r.yhat)) else round(r.yhat, 2),
                    "pronostico": None if (r.conjunto != "futuro" or pd.isna(r.yhat)) else round(r.yhat, 2),
                    "li": None if pd.isna(r.li) else round(r.li, 2),
                    "ls": None if pd.isna(r.ls) else round(r.ls, 2)} for r in g.itertuples()
                   if r.conjunto == "futuro" or r.Semana >= date.fromisoformat(dias_antes(545))],
    })

write_json("forecast", {
    "horizonte_semanas": H, "holdout_semanas": H,
    "semanas_imputadas_por_hueco": [{"desde": str(a), "hasta": str(b)} for a, b in HUECOS],
    "metodo": "Selección automática por serie (WAPE en holdout) entre 4 modelos; ejecución paralela con applyInPandas",
    "comparativa_modelos": [{k: (round(v, 4) if isinstance(v, float) else v) for k, v in r.items()}
                            for r in comparativa.to_dict("records")],
    "metricas_series": [{k: (round(v, 4) if isinstance(v, float) else v) for k, v in r.items()}
                        for r in met_pd.to_dict("records")],
    "series": series_out,
    "inventario_sugerido": rows_to_dicts(inv.orderBy(F.desc("Demanda_Prox_3_Sem"))),
    "supuestos_inventario": {"lead_time_proveedor_semanas": LEAD_TIME_PROVEEDOR_SEM, "nivel_servicio": "95% (z=1.65)"},
})
spark.stop()
