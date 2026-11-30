"""
06_export_dashboard.py — KPIs + EDA y empaquetado de todo en JSON para el dashboard React.

Genera en output/dashboard_data/:
  eda.json        KPIs y agregados del análisis exploratorio
  dashboard.json  un solo archivo con TODO (eda + modelos + calidad) → lo consume React
y copia dashboard.json a dashboard/public/data/ si existe la carpeta del frontend.
"""
from __future__ import annotations

import json
import shutil
from datetime import datetime

from pyspark.sql import functions as F

from common import EXPORT, FECHA_CORTE, GOLD, ROOT, corte_date, get_spark, guardar, leer, leer_meta, rows_to_dicts, write_json

spark = get_spark("diprocar-export")
corte = F.lit(FECHA_CORTE).cast("date")
lin = leer(spark, GOLD / "fact_pedido_linea")
ped = leer(spark, GOLD / "fact_pedido")
dim_c = leer(spark, GOLD / "dim_cliente")
dim_p = leer(spark, GOLD / "dim_producto")

u12 = F.col("Fecha_Creacion") > F.date_sub(corte, 365)
u90 = F.col("Fecha_Creacion") > F.date_sub(corte, 90)
p12, l12 = ped.filter(u12), lin.filter(u12)
prev12 = ped.filter((F.col("Fecha_Creacion") <= F.date_sub(corte, 365)) & (F.col("Fecha_Creacion") > F.date_sub(corte, 730)))

k = p12.agg(F.count("*").alias("pedidos"), F.sum("Monto_Estimado_HNL").alias("ventas"),
            F.avg("Monto_Estimado_HNL").alias("ticket"), F.countDistinct("ID_Cliente").alias("clientes"),
            F.avg((F.col("Lead_Time_Dias") <= 1).cast("int")).alias("entrega_24h"),
            F.avg("Lead_Time_Dias").alias("lead")).first()
kp = prev12.agg(F.count("*").alias("pedidos"), F.sum("Monto_Estimado_HNL").alias("ventas")).first()
real = ped.filter("Origen = 'REAL'")
MES_CORTE = corte_date().replace(day=1)
app = real.filter(F.col("Fecha_Creacion") >= F.lit(MES_CORTE.isoformat()).cast("date")) \
          .agg(F.avg((F.col("Tipo_Pedido") == "App").cast("int"))).first()[0]


def crec(actual, previo):
    """% de crecimiento; None si no hay período previo con datos (p. ej. producción sin sintéticos)."""
    return round((actual / previo - 1) * 100, 1) if actual is not None and previo else None


def r2(v, n=2):
    return round(v, n) if v is not None else None


kpis = {
    "fecha_corte": FECHA_CORTE,
    "ventas_12m_hnl": r2(k["ventas"]), "pedidos_12m": k["pedidos"],
    "crec_ventas_vs_12m_previos_pct": crec(k["ventas"], kp["ventas"]),
    "crec_pedidos_vs_12m_previos_pct": crec(k["pedidos"], kp["pedidos"]),
    "ticket_promedio_hnl": r2(k["ticket"]), "clientes_12m": k["clientes"],
    "clientes_activos_90d": ped.filter(u90).select("ID_Cliente").distinct().count(),
    "pct_entrega_24h": r2((k["entrega_24h"] or 0) * 100, 1), "lead_time_promedio_dias": r2(k["lead"]),
    # % de pedidos por App en el mes del corte
    "mes_pedidos_app": MES_CORTE.strftime("%Y-%m"),
    "pct_pedidos_app_mes": round((app or 0) * 100, 1),
    "pct_pedidos_app_nov_2026": round((app or 0) * 100, 1),  # alias: lo usa el dashboard del entregable
}

mes = F.date_format("Fecha_Creacion", "yyyy-MM").alias("mes")
mensual = (ped.groupBy(mes).agg(F.count("*").alias("pedidos"), F.round(F.sum("Monto_Estimado_HNL"), 2).alias("ventas_hnl"),
                                F.countDistinct("ID_Cliente").alias("clientes"),
                                F.sum((F.col("Origen") == "REAL").cast("int")).alias("pedidos_reales"),
                                F.sum((F.col("Tipo_Pedido") == "App").cast("int")).alias("pedidos_app"))
              .orderBy("mes"))
por_depto = (p12.groupBy("Departamento").agg(F.count("*").alias("pedidos"), F.round(F.sum("Monto_Estimado_HNL"), 2).alias("ventas_hnl"),
                                             F.countDistinct("ID_Cliente").alias("clientes"))
                .orderBy(F.desc("ventas_hnl")))
por_cat = (l12.groupBy("Categoria").agg(F.round(F.sum("Monto_Estimado_HNL"), 2).alias("ventas_hnl"),
                                        F.countDistinct("ID_Pedido").alias("pedidos")).orderBy(F.desc("ventas_hnl")))
cat_mes = (lin.groupBy(mes, "Categoria").agg(F.round(F.sum("Monto_Estimado_HNL"), 2).alias("ventas_hnl")).orderBy("mes"))
top_prod = (l12.groupBy("ID_Producto").agg(F.round(F.sum("Monto_Estimado_HNL"), 2).alias("ventas_hnl"),
                                           F.sum("Cantidad").alias("cantidad"), F.countDistinct("ID_Pedido").alias("pedidos"))
               .join(dim_p.select("ID_Producto", "Producto", "Categoria", "Unidad_Medida"), "ID_Producto")
               .orderBy(F.desc("ventas_hnl")).limit(15))
top_cli = (p12.groupBy("ID_Cliente").agg(F.round(F.sum("Monto_Estimado_HNL"), 2).alias("ventas_hnl"), F.count("*").alias("pedidos"))
              .join(dim_c.select("ID_Cliente", "Nombre_Cliente", "Departamento"), "ID_Cliente")
              .orderBy(F.desc("ventas_hnl")).limit(15))
# Pareto: % de clientes que generan el 80% de las ventas
pareto = p12.groupBy("ID_Cliente").agg(F.sum("Monto_Estimado_HNL").alias("v")).toPandas().sort_values("v", ascending=False)
pareto["acum"] = pareto["v"].cumsum() / pareto["v"].sum()
pct_cli_80 = round(((pareto["acum"] <= 0.8).sum() + 1) / len(pareto) * 100, 1) if len(pareto) else None
dia_sem = (p12.groupBy(F.date_format("Fecha_Creacion", "E").alias("dia"), F.dayofweek("Fecha_Creacion").alias("n"))
              .agg(F.count("*").alias("pedidos")).orderBy("n"))

eda = {"kpis": kpis, "pareto_pct_clientes_80_ventas": pct_cli_80,
       "mensual": rows_to_dicts(mensual), "por_departamento": rows_to_dicts(por_depto),
       "por_categoria": rows_to_dicts(por_cat), "categoria_mensual": rows_to_dicts(cat_mes),
       "top_productos": rows_to_dicts(top_prod), "top_clientes": rows_to_dicts(top_cli),
       "dia_semana": rows_to_dicts(dia_sem)}
write_json("eda", eda)

meta = leer_meta()
bundle = {"generado_en": datetime.now().isoformat(timespec="seconds"), "fecha_corte": FECHA_CORTE,
          # la UI muestra el aviso de "montos aproximados" cuando precio_fuente = ESTIMADO
          "meta": {"fuente": meta.get("fuente", "csv"), "con_sintetico": meta.get("con_sintetico", True),
                   "precio_fuente": meta.get("precio_fuente", "ESTIMADO"),
                   "pct_lineas_precio_real": meta.get("pct_lineas_precio_real", 0.0),
                   "fecha_inicio_real": meta.get("fecha_inicio_real")},
          "eda": eda}
for name in ["calidad_datos", "segmentacion", "riesgo_abandono", "forecast", "recomendador"]:
    with open(EXPORT / f"{name}.json", encoding="utf-8") as f:
        bundle[name] = json.load(f)
dest = write_json("dashboard", bundle)
front = ROOT / "dashboard" / "public" / "data"
if (ROOT / "dashboard").exists():
    front.mkdir(parents=True, exist_ok=True)
    shutil.copy(dest, front / "dashboard.json")
print(json.dumps(kpis, indent=2, ensure_ascii=False))
print("Pareto: el", pct_cli_80, "% de los clientes genera el 80% de las ventas")
print("→", dest, f"({dest.stat().st_size / 1024:.0f} KB)")
spark.stop()
