"""
Carga el export CSV real en un Postgres local que imita Supabase (tests/fixtures/supabase_base.sql
+ la migración del esquema analytics), para probar 00_extraer_supabase.py y 07_publicar_supabase.py
sin tocar producción.

    docker run -d --name diprocar-pg -e POSTGRES_PASSWORD=postgres -p 55432:5432 postgres:15
    python tests/cargar_fixture_supabase.py \
        --admin-url postgresql://postgres:postgres@localhost:55432/postgres \
        --migracion ../ruta/al/repo-app/supabase/migrations/20261129000001_analytics.sql

Crea además los usuarios de prueba analytics_ro / analytics_rw (contraseña "test") y precios reales
para ~1/3 de los productos (el resto queda con precio estimado → prueba Precio_Fuente mixto).
"""
from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd
import psycopg

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--admin-url", required=True)
    ap.add_argument("--migracion", required=True, type=Path)
    ap.add_argument("--csv", default=str(ROOT / "data" / "raw" / "pedidos_reales_2026-07_2026-11.csv"))
    args = ap.parse_args()

    d = pd.read_csv(args.csv, encoding="utf-8-sig", dtype={"Notas": "string", "Estado": "string"})
    est = pd.read_csv(ROOT / "data" / "raw" / "catalogo_precios_estimados.csv")

    with psycopg.connect(args.admin_url, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("drop schema if exists analytics cascade")
        cur.execute('drop table if exists public.producto_precio, public."Detalle_Pedido", public."Pedido", '
                    'public."Clientes", public."Producto", public."Rutas", public."Vendedores" cascade')
        cur.execute((ROOT / "tests" / "fixtures" / "supabase_base.sql").read_text(encoding="utf-8"))

        vend = sorted(d["Vendedor"].dropna().unique())
        for i, v in enumerate(vend, 1):
            cur.execute('insert into public."Vendedores"(id, nombre, email) values (%s,%s,%s)',
                        (i, v, f"vendedor{i}@example.test"))
        vid = {v: i for i, v in enumerate(vend, 1)}

        cli = d.sort_values("Fecha_Creacion").groupby("Cliente").last().reset_index()
        for i, r in enumerate(cli.itertuples(), 1):
            cur.execute('insert into public."Clientes"("ID_Cliente","Codigo",propietario,departamento,vendedor_id,token) '
                        'values (%s,%s,%s,%s,%s,%s)',
                        (i, r.Cliente, None if pd.isna(r.Propietario) else r.Propietario,
                         None if pd.isna(r.Departamento) else r.Departamento, vid.get(r.Vendedor), f"tok{i:04d}"))
        cid = {c: i for i, c in enumerate(cli["Cliente"], 1)}

        prod = d.groupby("ID_Producto").agg(Producto=("Producto", "first"), Unidad=("Unidad_Medida", "first")).reset_index()
        with cur.copy('copy public."Producto"("ID_Producto","Nombre_Producto","Unidad_Medida") from stdin') as cp:
            for r in prod.itertuples():
                cp.write_row((int(r.ID_Producto), r.Producto, r.Unidad or "UNIDAD"))

        ped = d.drop_duplicates("ID_Pedido")
        with cur.copy('copy public."Pedido"("ID_Pedido","ID_Cliente","Fecha_Creacion","Fecha_Entrega",'
                      '"Tipo_Pedido",notas,estado) from stdin') as cp:
            for r in ped.itertuples():
                # 10:00 hora Honduras (UTC-6) → prueba la conversión de zona horaria de la extracción
                cp.write_row((int(r.ID_Pedido), cid[r.Cliente], f"{r.Fecha_Creacion} 10:00:00-06",
                              r.Fecha_Entrega, r.Tipo_Pedido,
                              None if pd.isna(r.Notas) else r.Notas, None if pd.isna(r.Estado) else r.Estado))
        with cur.copy('copy public."Detalle_Pedido"("ID_Pedido","ID_Producto","Cantidad") from stdin') as cp:
            for r in d.itertuples():
                cp.write_row((int(r.ID_Pedido), int(r.ID_Producto), r.Cantidad))

        cur.execute(args.migracion.read_text(encoding="utf-8"))

        # precios "reales" para 1 de cada 3 productos (último precio estimado + 10%)
        ult = est.sort_values("Vigente_Desde").groupby("ID_Producto").last().reset_index()
        ult = ult[ult["ID_Producto"].isin(prod["ID_Producto"])].iloc[::3]
        for r in ult.itertuples():
            cur.execute('insert into public.producto_precio("ID_Producto", precio_hnl, vigente_desde) values (%s,%s,%s)',
                        (int(r.ID_Producto), round(r.Precio_Unitario_HNL * 1.1, 2), "2026-07-01"))

        for user, grupo in (("analytics_ro", "analytics_reader"), ("analytics_rw", "analytics_writer")):
            cur.execute(f"drop role if exists {user}")
            cur.execute(f"create role {user} login password 'test' in role {grupo}")

        cur.execute('select count(*) from public."Pedido"')
        n_ped = cur.fetchone()[0]
        print(f"✔ fixture: {len(vend)} vendedores · {len(cli)} clientes · {len(prod)} productos · "
              f"{n_ped} pedidos · {len(d)} líneas · {len(ult)} precios reales")


if __name__ == "__main__":
    main()
