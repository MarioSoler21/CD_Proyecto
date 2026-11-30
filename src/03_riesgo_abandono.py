"""
03_riesgo_abandono.py — Predicción de riesgo de inactividad de clientes (clasificación)

Pregunta de negocio: ¿qué clientes activos NO van a volver a pedir en los próximos
45 días si nadie hace nada?  → lista de llamadas para los vendedores.

Diseño (sin fuga de información):
  * Snapshots quincenales desde (inicio de datos + 90 días). En cada snapshot t se toman los clientes
    con ≥1 pedido en los 90 días previos.
  * Features calculadas SOLO con datos ≤ t (recencia, frecuencias 30/90/180,
    monto, intervalo medio y su desviación, ratio recencia/intervalo, tendencia,
    variedad, antigüedad, % pedidos por App).
  * Etiqueta: 1 si el cliente no hace ningún pedido en (t, t+45].
  * Split temporal: prueba = snapshots de los últimos ~9 meses (corte − 271 días; con el
    corte 2026-11-27 equivale a 2026-03-01), o el último 30% si la historia es más corta.
  * Si no hay suficientes snapshots etiquetados (p. ej. producción con solo meses reales),
    se usa la regla de negocio como score y se reporta así (no se inventa un modelo).
  * Modelos: Regresión Logística (baseline interpretable) vs Gradient-Boosted Trees.
  * Baseline de negocio: regla "recencia > 1.5 × intervalo habitual".
"""
from __future__ import annotations

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.sql import Window
from pyspark.sql import functions as F

from datetime import date, timedelta

from common import USAR_ARROW, FECHA_CORTE, GOLD, dias_antes, get_spark, guardar, leer, leer_huecos, leer_meta, rows_to_dicts, write_json

HORIZONTE = 45
MIN_FILAS, MIN_POSITIVOS = 200, 20   # mínimo para entrenar/evaluar un modelo
spark = get_spark("diprocar-riesgo")

ped = (leer(spark, GOLD / "fact_pedido")
       .select("ID_Cliente", "ID_Pedido", F.col("Fecha_Creacion").alias("f"), "Monto_Estimado_HNL",
               (F.col("Tipo_Pedido") == "App").cast("int").alias("es_app")))
lin = leer(spark, GOLD / "fact_pedido_linea").select("ID_Cliente", F.col("Fecha_Creacion").alias("f"), "ID_Producto")
dim_cli = leer(spark, GOLD / "dim_cliente")

# intervalo entre pedidos consecutivos (para cadencia). Si el intervalo cruza un
# período sin registro en el sistema, se le restan esos días (no fue el cliente
# quien dejó de pedir, fue la app la que no se usó).
HUECOS = leer_huecos(spark)
w = Window.partitionBy("ID_Cliente").orderBy("f")
ped = ped.withColumn("f_prev", F.lag("f").over(w)).withColumn("gap", F.datediff("f", "f_prev"))
for desde, hasta in HUECOS:
    dias = (hasta - desde).days + 1
    cruza = (F.col("f_prev") < F.lit(desde)) & (F.col("f") > F.lit(hasta))
    ped = ped.withColumn("gap", F.when(cruza, F.col("gap") - dias).otherwise(F.col("gap")))
ped = ped.drop("f_prev")
primer = ped.groupBy("ID_Cliente").agg(F.min("f").alias("primer_pedido"))

inicio_datos = date.fromisoformat(leer_meta().get("fecha_inicio_datos") or "2023-12-01")
SNAP_INI = max((inicio_datos + timedelta(days=90)).isoformat(), "2024-06-01")
SNAP_FIN = dias_antes(HORIZONTE)
if SNAP_INI <= SNAP_FIN:
    snap_labeled = spark.sql(
        f"SELECT explode(sequence(to_date('{SNAP_INI}'), to_date('{SNAP_FIN}'), interval 14 days)) AS t")
else:
    snap_labeled = spark.sql("SELECT CAST(NULL AS DATE) AS t").filter("t IS NOT NULL")
snap_actual = spark.sql(f"SELECT to_date('{FECHA_CORTE}') AS t")


def construir(snaps, con_etiqueta=True):
    j = snaps.crossJoin(ped)
    hist = j.filter(F.col("f") <= F.col("t"))
    feats = (hist.groupBy("t", "ID_Cliente").agg(
        F.datediff(F.first("t"), F.max("f")).alias("recencia"),
        F.sum(F.when(F.col("f") > F.date_sub("t", 30), 1).otherwise(0)).alias("frec_30"),
        F.sum(F.when(F.col("f") > F.date_sub("t", 90), 1).otherwise(0)).alias("frec_90"),
        F.sum(F.when(F.col("f") > F.date_sub("t", 180), 1).otherwise(0)).alias("frec_180"),
        F.sum(F.when(F.col("f") > F.date_sub("t", 90), F.col("Monto_Estimado_HNL")).otherwise(0)).alias("monto_90"),
        F.avg(F.when(F.col("f") > F.date_sub("t", 180), F.col("gap"))).alias("intervalo_medio"),
        F.stddev(F.when(F.col("f") > F.date_sub("t", 180), F.col("gap"))).alias("intervalo_std"),
        F.avg(F.when(F.col("f") > F.date_sub("t", 90), F.col("es_app"))).alias("pct_app"),
        F.count("*").alias("pedidos_totales"),
    ).filter("frec_90 >= 1"))
    var = (snaps.crossJoin(lin).filter((F.col("f") <= F.col("t")) & (F.col("f") > F.date_sub("t", 90)))
           .groupBy("t", "ID_Cliente").agg(F.countDistinct("ID_Producto").alias("variedad_90")))
    feats = (feats.join(var, ["t", "ID_Cliente"], "left").join(primer, "ID_Cliente")
             .withColumn("antiguedad", F.datediff("t", "primer_pedido"))
             .withColumn("intervalo_medio", F.coalesce("intervalo_medio", F.lit(90.0)))
             .withColumn("intervalo_std", F.coalesce("intervalo_std", F.lit(0.0)))
             .withColumn("ratio_recencia", F.try_divide(F.col("recencia"), F.greatest(F.col("intervalo_medio"), F.lit(1.0))))
             .withColumn("tendencia", F.try_divide(F.col("frec_30") * 3.0, F.col("frec_90").cast("double")))
             .withColumn("pct_app", F.coalesce("pct_app", F.lit(0.0)))
             .fillna(0, ["variedad_90"]).drop("primer_pedido"))
    if con_etiqueta:
        fut = (snaps.crossJoin(ped).filter((F.col("f") > F.col("t")) & (F.col("f") <= F.date_add("t", HORIZONTE)))
               .groupBy("t", "ID_Cliente").agg(F.count("*").alias("pedidos_futuros")))
        feats = (feats.join(fut, ["t", "ID_Cliente"], "left")
                 .withColumn("label", F.when(F.col("pedidos_futuros").isNull(), 1.0).otherwise(0.0))
                 .drop("pedidos_futuros"))
    return feats


# descartar snapshots cuya ventana de etiqueta (t, t+H] toca un período sin registro:
# ahí "no pidió" significa "no se registró", y contaminaría la etiqueta.
for desde, hasta in HUECOS:
    snap_labeled = snap_labeled.filter(~((F.col("t") < F.lit(hasta)) & (F.date_add("t", HORIZONTE) >= F.lit(desde))))
data = construir(snap_labeled).cache()
FEATS = ["recencia", "frec_30", "frec_90", "frec_180", "monto_90", "intervalo_medio", "intervalo_std",
         "ratio_recencia", "tendencia", "pct_app", "variedad_90", "antiguedad", "pedidos_totales"]
data = data.withColumn("monto_90", F.log1p("monto_90"))

# split temporal: prueba = últimos ~9 meses; si la historia es corta, el último 30% de snapshots
ts = sorted(r["t"] for r in data.select("t").distinct().collect())
SPLIT = dias_antes(271)
if ts and not (ts[0].isoformat() < SPLIT <= ts[-1].isoformat()
               and sum(t.isoformat() < SPLIT for t in ts) >= 0.5 * len(ts)):
    SPLIT = ts[int(len(ts) * 0.7)].isoformat() if len(ts) >= 4 else (ts[-1] + timedelta(days=1)).isoformat()
train = data.filter(F.col("t") < F.lit(SPLIT).cast("date"))
test = data.filter(F.col("t") >= F.lit(SPLIT).cast("date"))
n_tr, n_te = train.count(), test.count()
tasa_tr = (train.agg(F.avg("label")).first()[0] or 0.0) if n_tr else 0.0
tasa_te = (test.agg(F.avg("label")).first()[0] or 0.0) if n_te else 0.0
pos_tr, pos_te = round(tasa_tr * n_tr), round(tasa_te * n_te)
print(f"split={SPLIT} train={n_tr:,} (tasa={tasa_tr:.2%})  test={n_te:,} (tasa={tasa_te:.2%})")
SUFICIENTE = (n_tr >= MIN_FILAS and n_te >= MIN_FILAS // 4 and MIN_POSITIVOS <= pos_tr < n_tr
              and 1 <= pos_te < n_te)

asm = VectorAssembler(inputCols=FEATS, outputCol="raw")


def entrenar_lr(frame):
    return Pipeline(stages=[asm, StandardScaler(inputCol="raw", outputCol="features"),
                            LogisticRegression(featuresCol="features", regParam=0.01, maxIter=100)]).fit(frame)


def entrenar_gbt(frame):
    return Pipeline(stages=[VectorAssembler(inputCols=FEATS, outputCol="features"),
                            GBTClassifier(featuresCol="features", maxDepth=4, maxIter=80, stepSize=0.08,
                                          subsamplingRate=0.8, seed=7)]).fit(frame)


REGLA = "Regla negocio (recencia/intervalo)"
if not SUFICIENTE:
    print(f"⚠ datos insuficientes para entrenar (train={n_tr}, positivos={pos_tr}, test={n_te}) → {REGLA}")
lr = entrenar_lr(train) if SUFICIENTE else None
gbt = entrenar_gbt(train) if SUFICIENTE else None

roc = BinaryClassificationEvaluator(metricName="areaUnderROC")
pr = BinaryClassificationEvaluator(metricName="areaUnderPR")


def metricas(pred, nombre, score_col="p1"):
    pred = pred.withColumn("p1", vector_to_array("probability")[1]) if "probability" in pred.columns else pred
    m = {"modelo": nombre, "auc_roc": roc.evaluate(pred), "auc_pr": pr.evaluate(pred)}
    # precisión/recall con umbral 0.5 y precision@top20%
    tp = pred.filter((F.col(score_col) >= 0.5) & (F.col("label") == 1)).count()
    fp = pred.filter((F.col(score_col) >= 0.5) & (F.col("label") == 0)).count()
    fn = pred.filter((F.col(score_col) < 0.5) & (F.col("label") == 1)).count()
    m["precision"] = tp / (tp + fp) if tp + fp else 0.0
    m["recall"] = tp / (tp + fn) if tp + fn else 0.0
    m["f1"] = 2 * m["precision"] * m["recall"] / (m["precision"] + m["recall"]) if m["precision"] + m["recall"] else 0.0
    q = pred.approxQuantile(score_col, [0.8], 0.001)[0]
    top = pred.filter(F.col(score_col) >= q)
    m["precision_top20"] = top.agg(F.avg("label")).first()[0]
    m["matriz_confusion"] = {"tp": tp, "fp": fp, "fn": fn,
                             "tn": pred.filter((F.col(score_col) < 0.5) & (F.col("label") == 0)).count()}
    return {k: (round(v, 4) if isinstance(v, float) else v) for k, v in m.items()}


# baseline de negocio: score = ratio recencia/intervalo escalado a [0,1]
base = (test.withColumn("p1", F.least(F.col("ratio_recencia") / 3.0, F.lit(1.0)))
            .withColumn("rawPrediction", F.col("p1")))
to_vec = F.udf(lambda p: Vectors.dense([1 - p, p]), VectorUDT())
base = base.withColumn("rawPrediction", to_vec("p1"))

actual = construir(snap_actual, con_etiqueta=False).withColumn("monto_90", F.log1p("monto_90"))
if SUFICIENTE:
    resultados = [metricas(base, REGLA), metricas(lr.transform(test), "Regresión Logística"),
                  metricas(gbt.transform(test), "Gradient-Boosted Trees")]
    for r in resultados:
        print(r)
    ganador = max(resultados[1:], key=lambda r: r["auc_pr"])
    imp = sorted(zip(FEATS, gbt.stages[-1].featureImportances.toArray()), key=lambda x: -x[1])
    coefs = sorted(zip(FEATS, lr.stages[-1].coefficients.toArray()), key=lambda x: -abs(x[1]))
    # reentrenar el modelo ganador con TODOS los snapshots etiquetados y puntuar el snapshot actual
    modelo_full = (entrenar_gbt if ganador["modelo"].startswith("Gradient") else entrenar_lr)(data)
    if not USAR_ARROW:  # guardar el modelo MLlib necesita Hadoop nativo (no en Windows); no lo usa otro paso
        modelo_full.write().overwrite().save(str(GOLD.parent / "models" / "riesgo_abandono"))
    puntuado = modelo_full.transform(actual).withColumn(
        "Prob_Inactividad", F.round(vector_to_array("probability")[1], 4))
else:
    # sin historia suficiente: score = recencia / (3 × intervalo habitual), acotado a [0, 1]
    resultados = [metricas(base, REGLA)] if n_te and 0 < pos_te < n_te else []
    ganador = {"modelo": REGLA}
    imp, coefs = [], []
    puntuado = actual.withColumn("Prob_Inactividad",
                                 F.round(F.least(F.col("ratio_recencia") / 3.0, F.lit(1.0)), 4))
print("→ modelo elegido:", ganador["modelo"])

score = (puntuado
         .join(dim_cli.select("ID_Cliente", "Nombre_Cliente", "Departamento", "Vendedor", "Origen"), "ID_Cliente")
         .withColumn("Nivel_Riesgo", F.when(F.col("Prob_Inactividad") >= 0.6, "ALTO")
                     .when(F.col("Prob_Inactividad") >= 0.35, "MEDIO").otherwise("BAJO"))
         .withColumn("Monto_90d_HNL", F.round(F.expm1("monto_90"), 2))
         .withColumn("Valor_En_Riesgo_HNL", F.round(F.col("Monto_90d_HNL") / 3 * F.col("Prob_Inactividad"), 2))
         .select("ID_Cliente", "Nombre_Cliente", "Departamento", "Vendedor", "Prob_Inactividad", "Nivel_Riesgo",
                 F.col("recencia").alias("Dias_Sin_Pedir"), F.round("intervalo_medio", 1).alias("Intervalo_Habitual_Dias"),
                 F.col("frec_90").alias("Pedidos_90d"), "Monto_90d_HNL", "Valor_En_Riesgo_HNL"))
guardar(score, GOLD / "ml_riesgo_clientes")

resumen = score.groupBy("Nivel_Riesgo").agg(F.count("*").alias("Clientes"),
                                            F.round(F.sum("Valor_En_Riesgo_HNL"), 2).alias("Valor_Mensual_En_Riesgo_HNL"))
write_json("riesgo_abandono", {
    "snapshots_excluidos_por_hueco": [{"desde": str(a), "hasta": str(b)} for a, b in HUECOS],
    "pregunta": f"¿Qué clientes activos no harán ningún pedido en los próximos {HORIZONTE} días?",
    "horizonte_dias": HORIZONTE, "fecha_corte": FECHA_CORTE,
    "entrenamiento": {"snapshots_hasta": (date.fromisoformat(SPLIT) - timedelta(days=1)).isoformat(),
                      "filas": n_tr, "tasa_positivos": round(tasa_tr, 4)},
    "prueba": {"snapshots_desde": SPLIT, "filas": n_te, "tasa_positivos": round(tasa_te, 4)},
    "metricas": resultados, "modelo_elegido": ganador["modelo"], "datos_suficientes": SUFICIENTE,
    "importancia_variables": [{"variable": k, "importancia": round(float(v), 4)} for k, v in imp],
    "coeficientes_logistica": [{"variable": k, "coef": round(float(v), 4)} for k, v in coefs],
    "resumen": rows_to_dicts(resumen),
    "clientes": rows_to_dicts(score.orderBy(F.desc("Valor_En_Riesgo_HNL")), 4),
})
score.orderBy(F.desc("Valor_En_Riesgo_HNL")).show(10, truncate=30)
spark.stop()
