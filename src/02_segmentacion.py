"""
02_segmentacion.py — Segmentación de clientes RFM con K-Means (Spark MLlib)

Variables por cliente (ventana: últimos 365 días a la fecha de corte):
  Recencia (días desde el último pedido), Frecuencia (pedidos), Monto (HNL estimado),
  Ticket promedio, Variedad (productos distintos), Antigüedad (días como cliente)
Se aplica log1p + StandardScaler y se elige k ∈ [3..6] con el coeficiente Silhouette.
Los clusters se nombran automáticamente según sus centroides.
"""
from __future__ import annotations

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from common import FECHA_CORTE, GOLD, get_spark, guardar, leer, rows_to_dicts, write_json

spark = get_spark("diprocar-segmentacion")
corte = F.lit(FECHA_CORTE).cast("date")

lineas = leer(spark, GOLD / "fact_pedido_linea")
pedidos = leer(spark, GOLD / "fact_pedido")
dim_cli = leer(spark, GOLD / "dim_cliente")

ventana = pedidos.filter(F.col("Fecha_Creacion") > F.date_sub(corte, 365))
rfm = (ventana.groupBy("ID_Cliente")
       .agg(F.datediff(corte, F.max("Fecha_Creacion")).alias("Recencia"),
            F.countDistinct("ID_Pedido").alias("Frecuencia"),
            F.sum("Monto_Estimado_HNL").alias("Monto"),
            F.avg("Monto_Estimado_HNL").alias("Ticket_Promedio"))
       .join(lineas.filter(F.col("Fecha_Creacion") > F.date_sub(corte, 365))
                   .groupBy("ID_Cliente").agg(F.countDistinct("ID_Producto").alias("Variedad")), "ID_Cliente")
       .join(dim_cli.select("ID_Cliente", "Nombre_Cliente", "Departamento", "Vendedor",
                            F.datediff(corte, "Primer_Pedido").alias("Antiguedad")), "ID_Cliente"))

feats = ["Recencia", "Frecuencia", "Monto", "Ticket_Promedio", "Variedad"]
for c in feats:
    rfm = rfm.withColumn(f"log_{c}", F.log1p(F.col(c).cast("double")))
# orden + 1 partición: la inicialización k-means|| depende del orden de las filas; así el
# resultado no cambia según cuántos núcleos tenga la máquina (laptop vs. CI).
rfm = rfm.orderBy("ID_Cliente").coalesce(1).cache()

assembler = VectorAssembler(inputCols=[f"log_{c}" for c in feats], outputCol="raw")
scaler = StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
evaluator = ClusteringEvaluator(featuresCol="features", metricName="silhouette")

resultados_k = []
candidatos = []
n_clientes = rfm.count()
for k in range(3, max(4, min(7, n_clientes))):  # k < n_clientes (bases chicas en producción)
    model = Pipeline(stages=[assembler, scaler, KMeans(k=k, seed=7, maxIter=50)]).fit(rfm)
    pred = model.transform(rfm)
    sil = evaluator.evaluate(pred)
    inercia = model.stages[-1].summary.trainingCost
    resultados_k.append({"k": k, "silhouette": round(sil, 4), "inercia": round(inercia, 2)})
    print(f"k={k}  silhouette={sil:.4f}  inercia={inercia:.1f}")
    candidatos.append((k, sil, model, pred))

# Regla de negocio: preferimos 4–5 segmentos (accionables para un equipo de ventas)
# siempre que su silhouette esté a ≤ 0.05 del mejor k evaluado.
mejor_sil = max(c[1] for c in candidatos)
accionables = [c for c in candidatos if c[0] in (4, 5) and c[1] >= mejor_sil - 0.05]
mejor = max(accionables, key=lambda c: c[1]) if accionables else max(candidatos, key=lambda c: c[1])

k, sil, model, pred = mejor
print(f"→ k elegido = {k} (silhouette {sil:.3f})")

perfil = (pred.groupBy("prediction")
          .agg(F.count("*").alias("Clientes"), F.avg("Recencia").alias("Recencia"),
               F.avg("Frecuencia").alias("Frecuencia"), F.avg("Monto").alias("Monto"),
               F.avg("Ticket_Promedio").alias("Ticket_Promedio"), F.avg("Variedad").alias("Variedad"),
               F.sum("Monto").alias("Monto_Total"))
          .toPandas())

# ---- nombrar clusters a partir de los centroides -------------------------------
perfil["r_rank"] = perfil["Recencia"].rank()            # 1 = más reciente
perfil["m_rank"] = perfil["Monto"].rank(ascending=False)  # 1 = mayor monto
perfil["f_rank"] = perfil["Frecuencia"].rank(ascending=False)
nombres = {}
restantes = set(perfil["prediction"])


def asignar(cond_idx, nombre):
    if cond_idx in restantes:
        nombres[cond_idx] = nombre
        restantes.discard(cond_idx)


asignar(perfil.loc[perfil["Recencia"].idxmax(), "prediction"], "Inactivos / Perdidos")
cand = perfil[perfil["prediction"].isin(restantes)]
asignar(cand.loc[cand["Monto"].idxmax(), "prediction"], "Clientes Clave (VIP)")
cand = perfil[perfil["prediction"].isin(restantes)]
if len(cand):
    asignar(cand.loc[cand["Recencia"].idxmax(), "prediction"], "En Riesgo")
cand = perfil[perfil["prediction"].isin(restantes)]
if len(cand):
    asignar(cand.loc[cand["Frecuencia"].idxmax(), "prediction"], "Recurrentes Medianos")
for i, idx in enumerate(sorted(restantes)):
    cand = perfil[perfil["prediction"] == idx].iloc[0]
    nombres[idx] = "Ocasionales" if i == 0 else f"Ocasionales {i + 1}"

ACCIONES = {
    "Clientes Clave (VIP)": "Atención prioritaria, crédito preferente, nunca dejar sin stock sus productos top.",
    "Recurrentes Medianos": "Cross-selling con el recomendador para subir ticket; plantillas de pedido en la App.",
    "En Riesgo": "Llamada del vendedor esta semana + promoción de reactivación en su producto más comprado.",
    "Inactivos / Perdidos": "Campaña de win-back; investigar motivo (precio, servicio, competencia).",
    "Ocasionales": "Migrarlos a la App (pedido por link) y ofrecer combos de entrada.",
}
perfil["Segmento"] = perfil["prediction"].map(nombres)
perfil["Accion_Recomendada"] = perfil["Segmento"].map(lambda s: ACCIONES.get(s.split(" ")[0] if s.startswith("Ocasionales") else s, ACCIONES["Ocasionales"]))
total = perfil["Monto_Total"].sum()
perfil["Pct_Ingreso"] = perfil["Monto_Total"] / total * 100

map_df = spark.createDataFrame(perfil[["prediction", "Segmento"]])
clientes_seg = (pred.join(map_df, "prediction")
                .select("ID_Cliente", "Nombre_Cliente", "Departamento", "Vendedor", "Segmento",
                        "Recencia", "Frecuencia", F.round("Monto", 2).alias("Monto"),
                        F.round("Ticket_Promedio", 2).alias("Ticket_Promedio"), "Variedad", "Antiguedad"))
guardar(clientes_seg, GOLD / "ml_segmentos_clientes")

write_json("segmentacion", {
    "metodo": "K-Means sobre RFM (log1p + StandardScaler), Spark MLlib",
    "ventana_dias": 365, "fecha_corte": FECHA_CORTE,
    "k_elegido": k, "silhouette": round(sil, 4), "evaluacion_k": resultados_k,
    "segmentos": [
        {k_: (round(v, 2) if isinstance(v, float) else v) for k_, v in r.items()}
        for r in perfil.drop(columns=["r_rank", "m_rank", "f_rank", "prediction"])
                       .sort_values("Monto_Total", ascending=False).to_dict("records")],
    "clientes": rows_to_dicts(clientes_seg.orderBy(F.desc("Monto"))),
})
print(perfil[["Segmento", "Clientes", "Recencia", "Frecuencia", "Monto", "Pct_Ingreso"]].round(1).to_string())
spark.stop()
