"""
05_recomendador.py — Recomendación de productos (Market Basket Analysis con FP-Growth)

1. Reglas de asociación entre productos a partir de las canastas (pedidos) de los
   últimos 12 meses → "los clientes que piden X también piden Y" (soporte, confianza, lift).
2. Recomendaciones por cliente:
   a) CROSS-SELL: se aplica el modelo FP-Growth a la canasta de 90 días de cada cliente;
      se recomiendan los consecuentes que todavía NO compra.
   b) PRODUCTO OLVIDADO: productos que el cliente pide en ≥ 50% de sus últimos 10
      pedidos pero que no venían en su último pedido → recordatorio en la App.
Evaluación offline: se entrena con pedidos hasta corte − 31 días (2026-10-27 en el entregable) y se mide si las
recomendaciones aparecen en compras del cliente después de esa fecha (hit-rate / precision@5),
comparado contra recomendar los productos más vendidos (popularidad).
"""
from __future__ import annotations

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import FECHA_CORTE, GOLD, dias_antes, get_spark, guardar, leer, rows_to_dicts, write_json

MIN_SUPPORT, MIN_CONF, TOP_K = 0.03, 0.35, 5
spark = get_spark("diprocar-recomendador")
corte = F.lit(FECHA_CORTE).cast("date")
lin = leer(spark, GOLD / "fact_pedido_linea")
dim_p = leer(spark, GOLD / "dim_producto").select("ID_Producto", "Producto", "Categoria")
dim_c = leer(spark, GOLD / "dim_cliente").select("ID_Cliente", "Nombre_Cliente", "Vendedor")


def canastas(desde, hasta):
    return (lin.filter((F.col("Fecha_Creacion") > desde) & (F.col("Fecha_Creacion") <= hasta))
               .groupBy("ID_Pedido").agg(F.collect_set("ID_Producto").alias("items")))


def entrenar(desde, hasta):
    return FPGrowth(itemsCol="items", minSupport=MIN_SUPPORT, minConfidence=MIN_CONF).fit(canastas(desde, hasta))


def recomendar(model, desde, hasta, k=TOP_K):
    """Recomendaciones cross-sell por cliente usando su canasta en (desde, hasta]."""
    hist = (lin.filter((F.col("Fecha_Creacion") > desde) & (F.col("Fecha_Creacion") <= hasta))
               .groupBy("ID_Cliente").agg(F.collect_set("ID_Producto").alias("items")))
    reglas = model.associationRules.withColumn("consecuente", F.col("consequent")[0])
    # puntaje de cada consecuente = máx(lift × confianza) entre reglas cuyo antecedente ⊆ canasta
    cand = (hist.crossJoin(F.broadcast(reglas))
                .filter(F.size(F.array_except("antecedent", "items")) == 0)
                .filter(~F.array_contains("items", F.col("consecuente")))
                .groupBy("ID_Cliente", "consecuente")
                .agg(F.max(F.col("lift") * F.col("confidence")).alias("score"),
                     F.max("confidence").alias("confianza"), F.max("lift").alias("lift")))
    w = Window.partitionBy("ID_Cliente").orderBy(F.desc("score"))
    return cand.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= k)


# ---------------- evaluación offline (split temporal) ----------------------------
SPLIT_EVAL = dias_antes(31)  # con el corte 2026-11-27 del entregable = 2026-10-27
split = F.lit(SPLIT_EVAL).cast("date")
m_eval = entrenar(F.date_sub(split, 365), split)
recs_eval = recomendar(m_eval, F.date_sub(split, 90), split)
futuro = (lin.filter(F.col("Fecha_Creacion") > split).select("ID_Cliente", F.col("ID_Producto").alias("consecuente"))
             .distinct().withColumn("compro", F.lit(1)))
ev = recs_eval.join(futuro, ["ID_Cliente", "consecuente"], "left").fillna(0, ["compro"])
prec_fp = ev.agg(F.avg("compro")).first()[0] or 0.0
hit_fp = ev.groupBy("ID_Cliente").agg(F.max("compro").alias("hit")).agg(F.avg("hit")).first()[0] or 0.0
clientes_eval = recs_eval.select("ID_Cliente").distinct()

# baseline: top-5 más vendidos que el cliente aún no compra
populares = (lin.filter((F.col("Fecha_Creacion") > F.date_sub(split, 365)) & (F.col("Fecha_Creacion") <= split))
                .groupBy("ID_Producto").agg(F.countDistinct("ID_Pedido").alias("n")).orderBy(F.desc("n")).limit(40))
ya = (lin.filter((F.col("Fecha_Creacion") > F.date_sub(split, 90)) & (F.col("Fecha_Creacion") <= split))
         .select("ID_Cliente", "ID_Producto").distinct().withColumn("ya", F.lit(1)))
base = (clientes_eval.crossJoin(populares).join(ya, ["ID_Cliente", "ID_Producto"], "left").filter(F.col("ya").isNull())
        .withColumn("rank", F.row_number().over(Window.partitionBy("ID_Cliente").orderBy(F.desc("n"))))
        .filter(F.col("rank") <= TOP_K).withColumnRenamed("ID_Producto", "consecuente")
        .join(futuro, ["ID_Cliente", "consecuente"], "left").fillna(0, ["compro"]))
prec_pop = base.agg(F.avg("compro")).first()[0] or 0.0
hit_pop = base.groupBy("ID_Cliente").agg(F.max("compro").alias("hit")).agg(F.avg("hit")).first()[0] or 0.0
print(f"FP-Growth  precision@{TOP_K}={prec_fp:.3f} hit-rate={hit_fp:.3f}")
print(f"Popularidad precision@{TOP_K}={prec_pop:.3f} hit-rate={hit_pop:.3f}")

# ---------------- modelo final (últimos 12 meses) ----------------------------------
model = entrenar(F.date_sub(corte, 365), corte)
n_canastas = canastas(F.date_sub(corte, 365), corte).count()
nombre = dim_p.withColumnRenamed("ID_Producto", "pid")
reglas = (model.associationRules
          .filter((F.size("antecedent") <= 2) & (F.col("lift") > 1.2))
          .withColumn("ant1", F.col("antecedent")[0]).withColumn("ant2", F.get("antecedent", 1))
          .withColumn("cons", F.col("consequent")[0])
          .join(nombre.select(F.col("pid").alias("ant1"), F.col("Producto").alias("Antecedente_1")), "ant1")
          .join(nombre.select(F.col("pid").alias("ant2"), F.col("Producto").alias("Antecedente_2")), "ant2", "left")
          .join(nombre.select(F.col("pid").alias("cons"), F.col("Producto").alias("Consecuente")), "cons")
          .select(F.concat_ws(" + ", "Antecedente_1", "Antecedente_2").alias("Si_Pide"), F.col("Consecuente").alias("Recomendar"),
                  F.round("support", 4).alias("Soporte"), F.round("confidence", 3).alias("Confianza"),
                  F.round("lift", 2).alias("Lift"))
          .orderBy(F.desc("Lift"), F.desc("Confianza")))
guardar(reglas, GOLD / "ml_reglas_asociacion")
n_reglas = reglas.count()

cross = (recomendar(model, F.date_sub(corte, 90), corte)
         .join(nombre.select(F.col("pid").alias("consecuente"), "Producto", "Categoria"), "consecuente")
         .withColumn("Tipo", F.lit("CROSS-SELL"))
         .select("ID_Cliente", F.col("consecuente").alias("ID_Producto"), "Producto", "Categoria", "Tipo",
                 F.round("confianza", 3).alias("Confianza"), F.round("lift", 2).alias("Lift"), "rank"))

# producto olvidado
def productos_olvidados(hasta):
    """Productos en ≥50% de los últimos 10 pedidos del cliente (≤ hasta) que no vinieron en el último."""
    pedidos_cli = lin.filter(F.col("Fecha_Creacion") <= hasta).select("ID_Cliente", "ID_Pedido", "Fecha_Creacion").distinct()
    w_ult = Window.partitionBy("ID_Cliente").orderBy(F.desc("Fecha_Creacion"), F.desc("ID_Pedido"))
    ult10 = pedidos_cli.withColumn("n", F.row_number().over(w_ult)).filter("n <= 10")
    n_ped = ult10.groupBy("ID_Cliente").agg(F.count("*").alias("n_ped")).filter("n_ped >= 4")
    frec = (lin.join(ult10, ["ID_Cliente", "ID_Pedido", "Fecha_Creacion"]).groupBy("ID_Cliente", "ID_Producto")
               .agg(F.countDistinct("ID_Pedido").alias("veces")).join(n_ped, "ID_Cliente")
               .withColumn("Frecuencia_Habitual", F.col("veces") / F.col("n_ped")).filter("Frecuencia_Habitual >= 0.5"))
    ultimo = (lin.join(ult10.filter("n = 1"), ["ID_Cliente", "ID_Pedido", "Fecha_Creacion"])
                 .select("ID_Cliente", "ID_Producto").withColumn("en_ultimo", F.lit(1)))
    return (frec.join(ultimo, ["ID_Cliente", "ID_Producto"], "left").filter(F.col("en_ultimo").isNull())
                .withColumn("rank", F.row_number().over(Window.partitionBy("ID_Cliente").orderBy(F.desc("Frecuencia_Habitual"))))
                .filter("rank <= 3"))


# evaluación: ¿el cliente pidió el producto "olvidado" en los 30 días siguientes?
olv_eval = productos_olvidados(split)
fut30 = (lin.filter((F.col("Fecha_Creacion") > split) & (F.col("Fecha_Creacion") <= F.date_add(split, 30)))
            .select("ID_Cliente", "ID_Producto").distinct().withColumn("compro", F.lit(1)))
ev_olv = olv_eval.join(fut30, ["ID_Cliente", "ID_Producto"], "left").fillna(0, ["compro"])
prec_olv = ev_olv.agg(F.avg("compro")).first()[0] or 0.0
n_olv_eval = ev_olv.count()
print(f"Producto olvidado: {n_olv_eval} alertas, {prec_olv:.1%} se recompraron en ≤30 días")

activos_90 = lin.filter(F.col("Fecha_Creacion") > F.date_sub(corte, 90)).select("ID_Cliente").distinct()
olvidados = (productos_olvidados(corte).join(activos_90, "ID_Cliente").join(dim_p, "ID_Producto")
             .withColumn("Tipo", F.lit("PRODUCTO OLVIDADO"))
             .select("ID_Cliente", "ID_Producto", "Producto", "Categoria", "Tipo",
                     F.round("Frecuencia_Habitual", 3).alias("Confianza"), F.lit(None).cast("double").alias("Lift"), "rank"))

recs = cross.unionByName(olvidados).join(dim_c, "ID_Cliente")
guardar(recs, GOLD / "ml_recomendaciones_cliente")

write_json("recomendador", {
    "metodo": "FP-Growth (Spark MLlib) + regla de producto olvidado",
    "parametros": {"min_support": MIN_SUPPORT, "min_confidence": MIN_CONF, "top_k": TOP_K,
                   "ventana_canastas_dias": 365},
    "canastas_entrenamiento": n_canastas, "reglas_totales": n_reglas,
    "evaluacion": {"split": SPLIT_EVAL, "fp_growth": {"precision_at_k": round(prec_fp, 4), "hit_rate": round(hit_fp, 4)},
                   "popularidad": {"precision_at_k": round(prec_pop, 4), "hit_rate": round(hit_pop, 4)},
                   "producto_olvidado": {"alertas": n_olv_eval, "recompra_30d": round(prec_olv, 4)}},
    # para mostrar: reglas 1→1 sin repetir el mismo par, ordenadas por lift
    "reglas": rows_to_dicts(reglas.filter(~F.col("Si_Pide").contains(" + "))
                                  .dropDuplicates(["Si_Pide", "Recomendar"]).orderBy(F.desc("Lift")).limit(40), 4),
    "recomendaciones": rows_to_dicts(recs.orderBy("Nombre_Cliente", "Tipo", "rank"), 3),
})
reglas.show(10, truncate=45)
print("reglas:", n_reglas, "| recs:", recs.count())
spark.stop()
