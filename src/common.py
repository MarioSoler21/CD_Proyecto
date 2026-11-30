"""Utilidades compartidas: SparkSession, rutas, metadatos de la corrida y helpers."""
from __future__ import annotations

import json
import os
import shutil
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
LAKE = ROOT / "data" / "lakehouse"          # bronze / silver / gold en Parquet
BRONZE, SILVER, GOLD = LAKE / "bronze", LAKE / "silver", LAKE / "gold"
EXPORT = ROOT / "output" / "dashboard_data"  # JSON que consume el dashboard React
for p in (BRONZE, SILVER, GOLD, EXPORT):
    p.mkdir(parents=True, exist_ok=True)

# Metadatos que escribe 01_etl.py (fuente, fecha de corte, cobertura de precios reales…)
META_PATH = GOLD / "_meta.json"

# Zona horaria del negocio (Honduras = UTC-6 todo el año, sin horario de verano)
TZ_NEGOCIO = "America/Tegucigalpa"


def leer_meta() -> dict:
    if META_PATH.exists():
        with open(META_PATH, encoding="utf-8") as f:
            return json.load(f)
    return {}


def escribir_meta(meta: dict) -> None:
    with open(META_PATH, "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2, default=str)


# Fecha de corte del análisis = último día con pedidos reales (la calcula el ETL).
# Se puede forzar con la variable de entorno FECHA_CORTE (YYYY-MM-DD).
# El literal es solo el respaldo histórico del entregable (export del 2026-11-27).
FECHA_CORTE: str = os.environ.get("FECHA_CORTE") or leer_meta().get("fecha_corte") or "2026-11-27"


def corte_date() -> date:
    return date.fromisoformat(FECHA_CORTE)


def dias_antes(n: int, desde: str | None = None) -> str:
    """Fecha ISO `n` días antes del corte (o de `desde`)."""
    base = date.fromisoformat(desde) if desde else corte_date()
    return (base - timedelta(days=n)).isoformat()


def lunes_de(d: date) -> date:
    """Lunes de la semana de `d` (igual que date_trunc('week') en Spark)."""
    return d - timedelta(days=d.weekday())


def get_spark(app: str = "diprocar-cd2"):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.appName(app)
             .master(os.environ.get("SPARK_MASTER", "local[*]"))
             .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "3g"))
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.session.timeZone", TZ_NEGOCIO)
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# En Windows, Spark necesita winutils.exe/HADOOP_HOME para escribir Parquet. Para no depender de eso
# (ni de Docker), ahí el Parquet se lee/escribe con pyarrow y Spark recibe/entrega tablas Arrow.
# En Linux/CI (o si HADOOP_HOME está configurado) se usa el writer nativo de Spark.
USAR_ARROW = os.name == "nt" and not os.environ.get("HADOOP_HOME")


def guardar(df, path, partition_by: list[str] | None = None) -> None:
    """Escribe un DataFrame de Spark como Parquet (overwrite)."""
    path = Path(path)
    if not USAR_ARROW:
        w = df.write.mode("overwrite")
        if partition_by:
            w = w.partitionBy(*partition_by)
        w.parquet(str(path))
        return
    import pyarrow.parquet as pq
    shutil.rmtree(path, ignore_errors=True)
    tabla = df.toArrow()
    if partition_by:
        pq.write_to_dataset(tabla, str(path), partition_cols=list(partition_by))
    else:
        path.mkdir(parents=True, exist_ok=True)
        pq.write_table(tabla, str(path / "part-00000.parquet"))


def leer(spark, path):
    """Lee una carpeta Parquet (con o sin particiones Hive) como DataFrame de Spark."""
    if not USAR_ARROW:
        return spark.read.parquet(str(path))
    import pyarrow as pa
    import pyarrow.parquet as pq
    tabla = pq.read_table(str(path))
    for i, campo in enumerate(tabla.schema):   # columnas de partición llegan como dictionary
        if pa.types.is_dictionary(campo.type):
            tabla = tabla.set_column(i, campo.name, tabla.column(i).cast(campo.type.value_type))
    # materializar en memoria de Spark y cortar el linaje: si no, cada acción posterior vuelve a
    # serializar la tabla Arrow completa dentro del plan y el driver se queda sin memoria.
    return spark.createDataFrame(tabla).localCheckpoint(eager=True)


def write_json(name: str, obj) -> Path:
    path = EXPORT / f"{name}.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2, default=str)
    return path


def rows_to_dicts(df, round_to: int = 2):
    """Spark DF pequeño → lista de dicts JSON-friendly (redondea floats)."""
    out = []
    for r in df.collect():
        d = r.asDict(recursive=True)
        for k, v in d.items():
            if isinstance(v, float):
                d[k] = round(v, round_to)
        out.append(d)
    return out


def leer_huecos(spark):
    """Períodos sin registro detectados por el ETL → lista de (desde, hasta) como date."""
    df = leer(spark, GOLD / "periodos_sin_registro")
    return [(r["Desde"], r["Hasta"]) for r in df.collect()]


def confianza_por_wape(wape: float | None) -> str:
    """Misma regla que el dashboard: ≤35% Alta, ≤60% Media, resto Baja."""
    if wape is None:
        return "BAJA"
    return "ALTA" if wape <= 0.35 else "MEDIA" if wape <= 0.6 else "BAJA"
