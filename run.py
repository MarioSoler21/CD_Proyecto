"""
Diprocar Insights — corre todo el pipeline con un solo comando.

    python run.py                  Supabase → ETL → modelos → publica en el esquema analytics
    python run.py --sin-publicar   igual, pero no escribe en Supabase (solo valida)
    python run.py --demo           entregable académico: export CSV + historia sintética (sin Supabase)

La conexión se toma del archivo .env (ver .env.example) o de las variables de entorno:
    SUPABASE_DB_URL            lectura (si falta, usa DATABASE_URL, la misma de la app)
    SUPABASE_ANALYTICS_DB_URL  escritura en analytics (si falta, usa la de lectura)

Requisitos: Python 3.10+, Java 17+ y `pip install -r requirements.txt`. No hace falta Docker ni
winutils: en Windows el Parquet se escribe con pyarrow (ver common.guardar).
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def cargar_env() -> None:
    """Lee .env (KEY=valor por línea) sin pisar variables ya definidas."""
    archivo = ROOT / ".env"
    if not archivo.exists():
        return
    for linea in archivo.read_text(encoding="utf-8").splitlines():
        linea = linea.strip()
        if not linea or linea.startswith("#") or "=" not in linea:
            continue
        k, v = linea.split("=", 1)
        if not os.environ.get(k.strip()):
            os.environ[k.strip()] = v.strip().strip('"').strip("'")


def paso(script: str, *args: str) -> None:
    print(f"\n──── {script} {' '.join(args)}".rstrip(), flush=True)
    t0 = time.time()
    r = subprocess.run([sys.executable, str(ROOT / "src" / f"{script}.py"), *args], cwd=ROOT)
    if r.returncode != 0:
        sys.exit(f"✖ Falló {script} (código {r.returncode}). Revisa el mensaje de arriba.")
    print(f"     ✓ {time.time() - t0:.0f} s", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--demo", action="store_true", help="CSV + historia sintética, sin Supabase")
    ap.add_argument("--sin-publicar", action="store_true", help="no escribir resultados en Supabase")
    ap.add_argument("--regenerar", action="store_true", help="(--demo) regenerar la historia sintética")
    a = ap.parse_args()

    cargar_env()
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    lectura = os.environ.get("SUPABASE_DB_URL") or os.environ.get("DATABASE_URL")
    if lectura:
        os.environ["SUPABASE_DB_URL"] = lectura
        if not os.environ.get("SUPABASE_ANALYTICS_DB_URL"):
            os.environ["SUPABASE_ANALYTICS_DB_URL"] = lectura

    t0 = time.time()
    if a.demo:
        if a.regenerar or not (ROOT / "data/raw/pedidos_sinteticos_2023-12_2026-07.csv").exists():
            paso("00b_generar_sintetico")
        paso("01_etl", "--fuente", "csv", "--con-sintetico")
    else:
        if not lectura:
            sys.exit("✖ Falta la conexión a Supabase. Copia .env.example a .env y pega tu DATABASE_URL\n"
                     "  (Supabase → Connect → Session pooler).")
        paso("00_extraer_supabase")
        paso("01_etl", "--fuente", "supabase")

    for s in ("02_segmentacion", "03_riesgo_abandono", "04_forecast_demanda", "05_recomendador", "06_export_dashboard"):
        paso(s)

    if not a.demo:
        paso("07_publicar_supabase", *(["--solo-validar"] if a.sin_publicar else []))

    print(f"\n✔ Listo en {(time.time() - t0) / 60:.1f} min → output/dashboard_data/dashboard.json")


if __name__ == "__main__":
    main()
