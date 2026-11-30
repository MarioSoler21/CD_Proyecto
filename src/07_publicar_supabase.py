"""
07_publicar_supabase.py — Publica los resultados del pipeline en el esquema `analytics` de Supabase

Tablas (versionadas por fecha_corte; ver supabase/migrations/*_analytics.sql en el repo de la app):
    analytics.kpis_snapshot          dashboard.json completo (payload jsonb)
    analytics.riesgo_cliente         probabilidad de inactividad a 45 días por cliente
    analytics.segmento_cliente       segmento K-Means RFM por cliente
    analytics.forecast_producto      pronóstico semanal (12 semanas) por producto top
    analytics.inventario_sugerido    demanda 3 semanas, stock de seguridad, punto de reorden, confianza
    analytics.recomendacion_cliente  PRODUCTO OLVIDADO / CROSS-SELL por cliente

Idempotencia: todo va en UNA transacción. Para la fecha_corte de esta corrida se hace
INSERT … ON CONFLICT DO UPDATE y luego se eliminan solo las filas de ESA MISMA fecha_corte que
ya no aparecen en el resultado (p. ej. un cliente que salió de la lista al re-procesar el mismo
corte). Las versiones de otros cortes nunca se tocan, y analytics.recomendacion_evento (lo que
escribe la app) no se toca jamás.

Solo se publican clientes con ID real de la app (ID_Cliente numérico). Con --fuente csv los
clientes se identifican por hash y no hay nada que publicar por cliente → se avisa y se publica
solo el snapshot de KPIs (salvo --solo-validar).

Credenciales SOLO por variable de entorno:
    SUPABASE_ANALYTICS_DB_URL  postgresql://analytics_rw:<pass>@<host>:5432/postgres?sslmode=require
                               (rol con escritura únicamente en el esquema analytics)

Uso:
    python src/07_publicar_supabase.py                 # publica
    python src/07_publicar_supabase.py --solo-validar  # arma y valida las filas sin conectarse
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sys
from dataclasses import dataclass
from datetime import date

import pandas as pd

from common import EXPORT, FECHA_CORTE, GOLD, confianza_por_wape

NIVELES = {"ALTO", "MEDIO", "BAJO"}
TIPOS_REC = {"PRODUCTO OLVIDADO", "CROSS-SELL"}
CONFIANZAS = {"ALTA", "MEDIA", "BAJA"}


@dataclass
class Tabla:
    nombre: str
    columnas: list[str]
    pk: list[str]
    filas: pd.DataFrame


def leer(nombre: str) -> pd.DataFrame:
    ruta = GOLD / nombre
    if not ruta.exists():
        sys.exit(f"✖ Falta {ruta}. Corre antes los pasos 01–06.")
    return pd.read_parquet(ruta)


def solo_clientes_app(df: pd.DataFrame, col: str = "ID_Cliente") -> pd.DataFrame:
    ok = df[col].astype(str).str.fullmatch(r"\d+")
    return df[ok].assign(cliente_id=lambda d: d[col].astype(int))


def num(v):
    """float/None JSON-safe (NaN → None)."""
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) or math.isinf(f) else f


def construir(fecha_corte: date) -> list[Tabla]:
    # ---------- riesgo ----------
    r = solo_clientes_app(leer("ml_riesgo_clientes"))
    riesgo = pd.DataFrame({
        "fecha_corte": fecha_corte, "cliente_id": r["cliente_id"],
        "prob_inactividad": r["Prob_Inactividad"].map(num),
        "nivel": r["Nivel_Riesgo"],
        "dias_sin_pedir": r["Dias_Sin_Pedir"].astype("Int64"),
        "intervalo_habitual": r["Intervalo_Habitual_Dias"].map(num),
        "valor_en_riesgo": r["Valor_En_Riesgo_HNL"].map(num),
    })

    # ---------- segmentos ----------
    s = solo_clientes_app(leer("ml_segmentos_clientes"))
    segmento = pd.DataFrame({"fecha_corte": fecha_corte, "cliente_id": s["cliente_id"], "segmento": s["Segmento"]})

    # ---------- forecast por producto (solo semanas futuras de las series de producto) ----------
    fc = leer("ml_forecast")
    met = leer("ml_forecast_metricas")
    met = met[(met["tipo"] == "PRODUCTO_CANTIDAD") & (met["elegido"] == 1)][["serie", "WAPE"]]
    fut = fc[(fc["tipo"] == "PRODUCTO_CANTIDAD") & (fc["conjunto"] == "futuro")].merge(met, on="serie", how="left")
    forecast = pd.DataFrame({
        "fecha_corte": fecha_corte, "producto_id": fut["serie"].astype(int),
        "semana": pd.to_datetime(fut["Semana"]).dt.date,
        "pronostico": fut["yhat"].map(num), "li": fut["li"].map(num), "ls": fut["ls"].map(num),
        "modelo": fut["modelo"], "wape": fut["WAPE"].map(num),
    })

    # ---------- inventario sugerido ----------
    inv = leer("ml_inventario_sugerido")
    inventario = pd.DataFrame({
        "fecha_corte": fecha_corte, "producto_id": inv["ID_Producto"].astype(int),
        "demanda_3s": inv["Demanda_Prox_3_Sem"].map(num),
        "demanda_12s": inv["Demanda_Prox_12_Sem"].map(num),
        "stock_seguridad": inv["Stock_Seguridad"].map(num),
        "punto_reorden": inv["Punto_Reorden"].map(num),
        "modelo": inv["Modelo"], "wape": inv["WAPE"].map(num),
        "confianza": inv["Confianza"] if "Confianza" in inv else inv["WAPE"].map(confianza_por_wape),
    })

    # ---------- recomendaciones ----------
    rc = solo_clientes_app(leer("ml_recomendaciones_cliente"))
    recomendacion = pd.DataFrame({
        "fecha_corte": fecha_corte, "cliente_id": rc["cliente_id"], "producto_id": rc["ID_Producto"].astype(int),
        "tipo": rc["Tipo"], "confianza": rc["Confianza"].map(num), "lift": rc["Lift"].map(num),
        "rank": rc["rank"].astype(int),
    })

    return [
        Tabla("riesgo_cliente", list(riesgo.columns), ["fecha_corte", "cliente_id"], riesgo),
        Tabla("segmento_cliente", list(segmento.columns), ["fecha_corte", "cliente_id"], segmento),
        Tabla("forecast_producto", list(forecast.columns), ["fecha_corte", "producto_id", "semana"], forecast),
        Tabla("inventario_sugerido", list(inventario.columns), ["fecha_corte", "producto_id"], inventario),
        Tabla("recomendacion_cliente", list(recomendacion.columns),
              ["fecha_corte", "cliente_id", "producto_id", "tipo"], recomendacion),
    ]


def validar(tablas: list[Tabla]) -> None:
    """Mismas reglas que los CHECK de la migración: falla antes de abrir la transacción."""
    errores = []
    for t in tablas:
        dup = t.filas.duplicated(subset=t.pk).sum()
        if dup:
            errores.append(f"{t.nombre}: {dup} filas con PK duplicada {t.pk}")
    by = {t.nombre: t.filas for t in tablas}
    if not set(by["riesgo_cliente"]["nivel"]).issubset(NIVELES):
        errores.append("riesgo_cliente.nivel fuera de ALTO/MEDIO/BAJO")
    p = by["riesgo_cliente"]["prob_inactividad"].dropna()
    if ((p < 0) | (p > 1)).any():
        errores.append("riesgo_cliente.prob_inactividad fuera de [0,1]")
    if not set(by["recomendacion_cliente"]["tipo"]).issubset(TIPOS_REC):
        errores.append("recomendacion_cliente.tipo inválido")
    if not set(by["inventario_sugerido"]["confianza"]).issubset(CONFIANZAS):
        errores.append("inventario_sugerido.confianza inválida")
    if errores:
        sys.exit("✖ Validación falló:\n  - " + "\n  - ".join(errores))


def upsert(cur, t: Tabla, fecha_corte: date) -> tuple[int, int]:
    from psycopg import sql

    tabla = sql.Identifier("analytics", t.nombre)
    tmp = sql.Identifier(f"_tmp_{t.nombre}")
    cols = sql.SQL(", ").join(map(sql.Identifier, t.columnas))
    cur.execute(sql.SQL("CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP").format(tmp, tabla))
    filas = t.filas.astype(object).where(pd.notna(t.filas), None).itertuples(index=False, name=None)
    with cur.copy(sql.SQL("COPY {} ({}) FROM STDIN").format(tmp, cols)) as cp:
        for f in filas:
            cp.write_row(f)
    no_pk = [c for c in t.columnas if c not in t.pk]
    cur.execute(sql.SQL(
        "INSERT INTO {t} ({cols}) SELECT {cols} FROM {tmp} "
        "ON CONFLICT ({pk}) DO UPDATE SET {sets}, publicado_en = now()").format(
        t=tabla, cols=cols, tmp=tmp, pk=sql.SQL(", ").join(map(sql.Identifier, t.pk)),
        sets=sql.SQL(", ").join(sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in no_pk)))
    n_upsert = cur.rowcount
    pk_sin_fecha = [c for c in t.pk if c != "fecha_corte"]
    cur.execute(sql.SQL(
        "DELETE FROM {t} x WHERE x.fecha_corte = %s AND NOT EXISTS "
        "(SELECT 1 FROM {tmp} n WHERE {cond})").format(
        t=tabla, tmp=tmp,
        cond=sql.SQL(" AND ").join(sql.SQL("n.{c} = x.{c}").format(c=sql.Identifier(c)) for c in pk_sin_fecha)),
        (fecha_corte,))
    return n_upsert, cur.rowcount


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--solo-validar", action="store_true", help="arma y valida las filas sin conectarse")
    args = ap.parse_args()

    fecha_corte = date.fromisoformat(FECHA_CORTE)
    with open(EXPORT / "dashboard.json", encoding="utf-8") as f:
        payload = json.load(f)
    tablas = construir(fecha_corte)
    validar(tablas)
    for t in tablas:
        print(f"[PUBLICAR] {t.nombre}: {len(t.filas):,} filas")
    if all(len(t.filas) == 0 for t in tablas if "cliente_id" in t.columnas):
        print("⚠ Ningún cliente tiene ID de la app (¿--fuente csv?). Solo se publicarán KPIs y producto.")
    if args.solo_validar:
        print("✔ Validación OK (no se publicó nada)")
        return

    url = os.environ.get("SUPABASE_ANALYTICS_DB_URL")
    if not url:
        sys.exit("✖ Falta SUPABASE_ANALYTICS_DB_URL (rol con escritura solo en el esquema analytics).")
    import psycopg
    from psycopg.types.json import Jsonb

    with psycopg.connect(url, connect_timeout=20, prepare_threshold=None,
                         application_name="diprocar-analytics-publish") as conn:
        with conn.transaction(), conn.cursor() as cur:
            # el snapshot va primero: las demás tablas tienen FK a analytics.kpis_snapshot(fecha_corte)
            cur.execute(
                "INSERT INTO analytics.kpis_snapshot (fecha_corte, payload) VALUES (%s, %s) "
                "ON CONFLICT (fecha_corte) DO UPDATE SET payload = EXCLUDED.payload, publicado_en = now()",
                (fecha_corte, Jsonb(payload)))
            for t in tablas:
                n_up, n_del = upsert(cur, t, fecha_corte)
                print(f"[PUBLICAR] analytics.{t.nombre}: {n_up:,} upsert · {n_del:,} obsoletas del mismo corte")
    print(f"✔ Publicado fecha_corte={fecha_corte}")


if __name__ == "__main__":
    main()
