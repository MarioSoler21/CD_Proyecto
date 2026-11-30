"""
00_extraer_supabase.py — Ingesta directa desde la base de datos de la app (Supabase/Postgres)

Reemplaza el export CSV manual. Lee pedidos + detalle + clientes + productos + vendedores
y la tabla de precios reales (public.producto_precio, si existe) y los deja en la capa
BRONZE como Parquet, con las MISMAS columnas que produce /api/admin/export:

    ID_Pedido, Fecha_Creacion, Fecha_Entrega, Tipo_Pedido, Estado, Cliente, Propietario,
    Departamento, Vendedor, ID_Producto, Producto, Unidad_Medida, Cantidad, Notas

más llaves reales de la app para poder publicar resultados por cliente/producto:

    ID_Cliente_App, ID_Vendedor_App, ID_Ruta_App, Marca_App, Categoria_App, Familia_App

Por qué psycopg y no JDBC: el volumen es pequeño (decenas de miles de líneas), evita
descargar el driver JDBC en cada corrida de CI y permite abrir la sesión en modo
SOLO LECTURA. Spark sigue haciendo todo el procesamiento desde 01_etl.py.

Credenciales SOLO por variables de entorno:
    SUPABASE_DB_URL   postgresql://analytics_ro:<pass>@<host>:5432/postgres?sslmode=require
                      (usuario de solo lectura; ver supabase/migrations en el repo de la app)
    ANALYTICS_DESDE   opcional, YYYY-MM-DD (por defecto 2026-07-01 = LIVE_FROM de la app)
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timezone

import pandas as pd

from common import BRONZE, TZ_NEGOCIO

DESDE = os.environ.get("ANALYTICS_DESDE", "2026-07-01")

SQL_PEDIDOS = f"""
SELECT
    p."ID_Pedido"                                                   AS "ID_Pedido",
    to_char((p."Fecha_Creacion" AT TIME ZONE '{TZ_NEGOCIO}')::date, 'YYYY-MM-DD') AS "Fecha_Creacion",
    to_char(p."Fecha_Entrega", 'YYYY-MM-DD')                        AS "Fecha_Entrega",
    p."Tipo_Pedido"                                                 AS "Tipo_Pedido",
    p.estado                                                        AS "Estado",
    c."Codigo"                                                      AS "Cliente",
    c.propietario                                                   AS "Propietario",
    c.departamento                                                  AS "Departamento",
    v.nombre                                                        AS "Vendedor",
    d."ID_Producto"                                                 AS "ID_Producto",
    pr."Nombre_Producto"                                            AS "Producto",
    pr."Unidad_Medida"                                              AS "Unidad_Medida",
    d."Cantidad"::double precision                                  AS "Cantidad",
    p.notas                                                         AS "Notas",
    c."ID_Cliente"                                                  AS "ID_Cliente_App",
    c.vendedor_id                                                   AS "ID_Vendedor_App",
    c.id_ruta                                                       AS "ID_Ruta_App",
    pr."Marca"                                                      AS "Marca_App",
    pr."Categoria"                                                  AS "Categoria_App",
    pr."Familia"                                                    AS "Familia_App"
FROM public."Pedido" p
JOIN public."Detalle_Pedido" d ON d."ID_Pedido" = p."ID_Pedido"
JOIN public."Clientes"       c ON c."ID_Cliente" = p."ID_Cliente"
JOIN public."Producto"      pr ON pr."ID_Producto" = d."ID_Producto"
LEFT JOIN public."Vendedores" v ON v.id = c.vendedor_id
WHERE p."Fecha_Creacion" >= (%(desde)s::date)::timestamp AT TIME ZONE '{TZ_NEGOCIO}'
ORDER BY p."ID_Pedido", d."ID_Producto"
"""

SQL_PRECIOS = """
SELECT "ID_Producto", precio_hnl::double precision AS "Precio_Unitario_HNL",
       to_char(vigente_desde, 'YYYY-MM-DD') AS "Vigente_Desde"
FROM public.producto_precio
"""

INT_COLS = ["ID_Pedido", "ID_Producto", "ID_Cliente_App", "ID_Vendedor_App", "ID_Ruta_App"]


def conectar():
    import psycopg

    url = os.environ.get("SUPABASE_DB_URL")
    if not url:
        sys.exit("✖ Falta la variable de entorno SUPABASE_DB_URL (usuario de solo lectura).")
    conn = psycopg.connect(url, connect_timeout=20, prepare_threshold=None,  # compatible con el pooler de Supabase
                           application_name="diprocar-analytics-extract")
    conn.read_only = True  # cualquier escritura accidental falla en el servidor
    return conn


def leer(conn, sql: str, params: dict | None = None) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(sql, params or {})
        cols = [c.name for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def tabla_existe(conn, nombre: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (nombre,))
        return bool(cur.fetchone()[0])


def main() -> None:
    with conectar() as conn:
        pedidos = leer(conn, SQL_PEDIDOS, {"desde": DESDE})
        if tabla_existe(conn, "public.producto_precio"):
            precios = leer(conn, SQL_PRECIOS)
        else:
            print("⚠ public.producto_precio no existe todavía → se usarán solo precios estimados")
            precios = pd.DataFrame(columns=["ID_Producto", "Precio_Unitario_HNL", "Vigente_Desde"])

    if pedidos.empty:
        sys.exit(f"✖ La consulta no devolvió pedidos desde {DESDE}. Revisa SUPABASE_DB_URL / permisos.")

    for c in INT_COLS:
        pedidos[c] = pd.to_numeric(pedidos[c], errors="coerce").astype("Int64")
    pedidos["Cantidad"] = pd.to_numeric(pedidos["Cantidad"], errors="coerce").astype("float64")
    texto = [c for c in pedidos.columns if c not in INT_COLS + ["Cantidad"]]
    pedidos[texto] = pedidos[texto].astype("string")
    pedidos["Origen"] = "REAL"
    pedidos["_extraido_en"] = datetime.now(timezone.utc).isoformat(timespec="seconds")

    precios["ID_Producto"] = pd.to_numeric(precios["ID_Producto"], errors="coerce").astype("Int64")
    precios["Precio_Unitario_HNL"] = pd.to_numeric(precios["Precio_Unitario_HNL"], errors="coerce").astype("float64")
    precios["Vigente_Desde"] = precios["Vigente_Desde"].astype("string")

    for nombre, df in {"supabase_pedidos": pedidos, "supabase_precios": precios}.items():
        destino = BRONZE / nombre
        destino.mkdir(parents=True, exist_ok=True)
        for viejo in destino.glob("*.parquet"):
            viejo.unlink()
        df.to_parquet(destino / "part-0000.parquet", index=False)

    print(f"[EXTRACT] {len(pedidos):,} líneas · {pedidos['ID_Pedido'].nunique():,} pedidos · "
          f"{pedidos['ID_Cliente_App'].nunique():,} clientes · {pedidos['ID_Producto'].nunique():,} productos · "
          f"{pedidos['Fecha_Creacion'].min()} → {pedidos['Fecha_Creacion'].max()}")
    print(f"[EXTRACT] precios reales: {len(precios):,} filas ({precios['ID_Producto'].nunique():,} productos)")


if __name__ == "__main__":
    main()
