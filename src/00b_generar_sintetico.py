"""
00b_generar_sintetico.py
-----------------------
Genera historia SINTÉTICA de pedidos de Diprocar (2023-12-01 → día antes del
primer pedido real) aprendiendo los patrones del export real (jul–nov 2026):

  * frecuencia de compra por cliente (pedidos/semana)
  * canasta típica por cliente (probabilidad de cada producto + cantidad)
  * distribución por día de semana y lead time de entrega
  * "suciedad" real de los datos (departamentos mal escritos, nulos)

Además agrega:
  * estacionalidad hondureña (Diciembre/Navidad, Semana Santa, Feria Juniana,
    Fiestas Patrias) por categoría
  * crecimiento del negocio (+~12% anual)
  * clientes históricos que se perdieron (churn) para entrenar el modelo de riesgo
  * catálogo de precios ESTIMADOS (el export real no trae precios) con inflación

Todo lo generado lleva Origen = 'SINTETICO'. Es reproducible (seed fija).

Uso:  python src/00b_generar_sintetico.py
"""
from __future__ import annotations

import re
from pathlib import Path

import numpy as np
import pandas as pd

SEED = 42
rng = np.random.default_rng(SEED)

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
REAL_CSV = RAW / "pedidos_reales_2026-07_2026-11.csv"
OUT_PEDIDOS = RAW / "pedidos_sinteticos_2023-12_2026-07.csv"
OUT_PRECIOS = RAW / "catalogo_precios_estimados.csv"

HIST_START = pd.Timestamp("2023-12-01")
N_CLIENTES_PERDIDOS = 45          # clientes que compraron en el pasado y se fueron
CRECIMIENTO_ANUAL = 0.12          # crecimiento del volumen de negocio
INFLACION_ANUAL = 0.05            # inflación aprox. de alimentos en Honduras

# --------------------------------------------------------------------------- #
# 1. Aprender del dato real
# --------------------------------------------------------------------------- #
real = pd.read_csv(REAL_CSV, encoding="utf-8-sig")
real["Fecha_Creacion"] = pd.to_datetime(real["Fecha_Creacion"])
real["Fecha_Entrega"] = pd.to_datetime(real["Fecha_Entrega"])
REAL_START = real["Fecha_Creacion"].min()
REAL_END = real["Fecha_Creacion"].max()
HIST_END = REAL_START - pd.Timedelta(days=1)

hdr = real.drop_duplicates("ID_Pedido")

# Día de semana (0=lunes)
dow_w = hdr["Fecha_Creacion"].dt.dayofweek.value_counts(normalize=True).reindex(range(7), fill_value=0.0)
dow_w = (dow_w / dow_w.mean()).to_numpy()  # multiplicador relativo (media 1)

# Lead time de entrega
lead = (hdr["Fecha_Entrega"] - hdr["Fecha_Creacion"]).dt.days.clip(lower=0)
lead_vals = lead.value_counts(normalize=True)

# Producto: primera aparición y cantidades globales
prod = (real.groupby(["ID_Producto", "Producto", "Unidad_Medida"], as_index=False)
            .agg(primera=("Fecha_Creacion", "min"), n=("ID_Pedido", "nunique"),
                 qmed=("Cantidad", "median")))
prod = prod.sort_values("n", ascending=False).drop_duplicates("ID_Producto")
# productos que aparecen por primera vez muy tarde → lanzamientos recientes
prod["lanzamiento_reciente"] = prod["primera"] >= pd.Timestamp("2026-10-01")
prod_hist = prod[~prod["lanzamiento_reciente"]]


def categoria(nombre: str) -> str:
    n = nombre.upper()
    if n.startswith("POLLO") or "CHORIPOLLO" in n or "MENUDO" in n:
        return "POLLO"
    if n.startswith("CERDO"):
        return "CERDO"
    if n.startswith("RES"):
        return "RES"
    if n.startswith("PAPA"):
        return "PAPA / CONGELADOS"
    if any(k in n for k in ["CHORIZO", "SALCHICHA", "MORTADELA", "JAMON", "CHORICUARTA",
                            "BACON", "TOCINO", "SALAMI", "PEPPERONI", "BOLOGNA", "PASTRAMI"]):
        return "EMBUTIDOS"
    return "OTROS"


prod["Categoria"] = prod["Producto"].map(categoria)
cat_of = dict(zip(prod["ID_Producto"], prod["Categoria"]))

# Cliente: frecuencia, atributos "sucios" tal cual vienen, canasta
# Días SIN operación registrada (huecos ≥ 7 días sin ningún pedido en el sistema).
# En el export real hay uno: 2026-09-17 → 2026-10-13. No deben contar como "semanas
# activas" o se subestima la frecuencia real de cada cliente.
dias_con_pedido = set(hdr["Fecha_Creacion"].dt.normalize())
todos = pd.date_range(REAL_START, REAL_END, freq="D")
hueco, huecos = [], []
for dday in todos:
    if dday in dias_con_pedido:
        if len(hueco) >= 7:
            huecos.append((hueco[0], hueco[-1]))
        hueco = []
    else:
        hueco.append(dday)
dias_sin_operacion = {dd for a, b in huecos for dd in pd.date_range(a, b)}

cli = (hdr.groupby("Cliente")
          .agg(n_ped=("ID_Pedido", "nunique"), primera=("Fecha_Creacion", "min"),
               ultima=("Fecha_Creacion", "max"))
          .reset_index())
cli["semanas_activo"] = [max(sum(1 for dd in pd.date_range(p0, REAL_END) if dd not in dias_sin_operacion) / 7, 2)
                         for p0 in cli["primera"]]
cli["lam_semana"] = cli["n_ped"] / cli["semanas_activo"]

basket = (real.groupby(["Cliente", "ID_Producto"])
              .agg(veces=("ID_Pedido", "nunique"),
                   logq_mu=("Cantidad", lambda s: np.log(s.clip(lower=1)).mean()),
                   logq_sd=("Cantidad", lambda s: np.log(s.clip(lower=1)).std(ddof=0)))
              .reset_index()
              .merge(cli[["Cliente", "n_ped"]], on="Cliente"))
basket["p"] = basket["veces"] / basket["n_ped"]
basket["logq_sd"] = basket["logq_sd"].fillna(0.35).clip(0.15, 0.9)
basket = basket[basket["ID_Producto"].isin(prod_hist["ID_Producto"])]


def moda_raw(s: pd.Series):
    s = s.dropna()
    return s.mode().iloc[0] if len(s) else None


attrs = (real.groupby("Cliente")
             .agg(Propietario=("Propietario", moda_raw), Vendedor=("Vendedor", moda_raw))
             .reset_index())
# Para departamento conservamos las variantes sucias reales de cada cliente
dept_variants = real.groupby("Cliente")["Departamento"].apply(lambda s: s.tolist()).to_dict()

# --------------------------------------------------------------------------- #
# 2. Calendario: estacionalidad + tendencia
# --------------------------------------------------------------------------- #
SEMANA_SANTA = [("2024-03-24", "2024-03-31"), ("2025-04-13", "2025-04-20"),
                ("2026-03-29", "2026-04-05")]
MES_FACTOR = {1: 0.82, 2: 0.90, 3: 0.97, 4: 0.95, 5: 1.00, 6: 1.06,
              7: 1.00, 8: 1.00, 9: 1.08, 10: 0.95, 11: 1.04, 12: 1.28}

dias = pd.date_range(HIST_START, HIST_END, freq="D")
cal = pd.DataFrame({"fecha": dias})
cal["dow"] = cal["fecha"].dt.dayofweek
cal["mes"] = cal["fecha"].dt.month
cal["f_mes"] = cal["mes"].map(MES_FACTOR)
cal["semana_santa"] = False
for a, b in SEMANA_SANTA:
    cal.loc[cal["fecha"].between(a, b), "semana_santa"] = True
cal["navidad_pico"] = (cal["mes"] == 12) & cal["fecha"].dt.day.between(14, 24)
cal["feria_juniana"] = (cal["mes"] == 6) & cal["fecha"].dt.day.between(15, 30)
cal["fiestas_patrias"] = (cal["mes"] == 9) & cal["fecha"].dt.day.between(10, 15)
anios_atras = (REAL_START - cal["fecha"]).dt.days / 365.25
cal["f_tend"] = (1 + CRECIMIENTO_ANUAL) ** (-anios_atras)
cal["f_total"] = (cal["f_mes"] * cal["f_tend"] * dow_w[cal["dow"]]
                  * np.where(cal["semana_santa"], 0.72, 1.0)
                  * np.where(cal["navidad_pico"], 1.20, 1.0)
                  * np.where(cal["fiestas_patrias"], 1.10, 1.0))


def factor_cantidad(categoria_: str, row) -> float:
    """Efecto estacional sobre la CANTIDAD por categoría."""
    f = 1.0
    if row.navidad_pico:
        f *= {"CERDO": 1.70, "EMBUTIDOS": 1.30, "RES": 1.15}.get(categoria_, 1.05)
    elif row.mes == 12:
        f *= {"CERDO": 1.25, "EMBUTIDOS": 1.12}.get(categoria_, 1.0)
    if row.semana_santa:
        f *= {"CERDO": 0.70, "RES": 0.70, "EMBUTIDOS": 0.85}.get(categoria_, 0.95)
    if row.feria_juniana:
        f *= {"POLLO": 1.15, "EMBUTIDOS": 1.12}.get(categoria_, 1.05)
    return f


# --------------------------------------------------------------------------- #
# 3. Definir universo de clientes históricos
# --------------------------------------------------------------------------- #
NOMBRES_TIPO = ["PULPERIA", "MINI SUPER", "COMEDOR", "RESTAURANTE", "CARNICERIA",
                "POLLERIA", "BODEGA", "SUPERMERCADO", "DISTRIBUIDORA", "MERENDERO",
                "CAFETERIA", "ABARROTERIA"]
NOMBRES_PROPIOS = ["LA BENDICION", "EL BUEN SABOR", "DON CHEPE", "LOS ANGELES", "SAN JOSE",
                   "LA ESPERANZA", "EL PROGRESO", "LA ECONOMICA", "DOÑA MARY", "EL REY",
                   "LA FE", "SANTA LUCIA", "LOS PINOS", "EL CENTRO", "LA PROVIDENCIA",
                   "DOS HERMANOS", "EL MANANTIAL", "LA PERLA", "EL TRIUNFO", "MI TIERRA",
                   "SAN MIGUEL", "LA COLONIA", "EL MERCADITO", "SHADDAI", "EBEN EZER",
                   "LA CEIBITA", "LOS LAURELES", "EL PARAISO", "LA CANASTA", "CHIQUITA"]
APELLIDOS = ["MEJIA", "LOPEZ", "HERNANDEZ", "MARTINEZ", "RODRIGUEZ", "REYES", "CRUZ",
             "FLORES", "GARCIA", "MORALES", "ORTIZ", "PAZ", "ZELAYA", "BANEGAS", "CASTRO"]
NOMBRES_PERSONA = ["MARIA", "JOSE", "ANA", "CARLOS", "ROSA", "LUIS", "KAREN", "JUAN",
                   "DANIA", "OSCAR", "MIRIAN", "WILMER", "SANDRA", "ELVIN", "GLORIA"]

clientes_plan = []  # (cliente, perfil_cliente_real, alta, baja, lam, origen_cliente)
for r in cli.itertuples():
    if r.primera >= pd.Timestamp("2026-09-01"):
        continue  # cliente nuevo de verdad: no tiene historia previa
    if rng.random() < 0.55:
        alta = HIST_START
    else:
        alta = HIST_START + pd.Timedelta(days=int(rng.integers(0, (HIST_END - HIST_START).days - 30)))
    # ramp-up: clientes viejos compraban un poco distinto
    lam = r.lam_semana * rng.uniform(0.75, 1.15)
    clientes_plan.append((r.Cliente, r.Cliente, alta, HIST_END, lam, "REAL"))

perfiles_reales = cli[cli["n_ped"] >= 4]["Cliente"].tolist()
usados = set(cli["Cliente"])
for i in range(N_CLIENTES_PERDIDOS):
    while True:
        tipo = rng.choice(NOMBRES_TIPO)
        if rng.random() < 0.5:
            nombre = f"{tipo} {rng.choice(NOMBRES_PROPIOS)}"
        else:
            nombre = f"{tipo} {rng.choice(NOMBRES_PERSONA)} {rng.choice(APELLIDOS)}"
        if nombre not in usados:
            usados.add(nombre)
            break
    perfil = rng.choice(perfiles_reales)
    alta = HIST_START + pd.Timedelta(days=int(rng.integers(0, 500)))
    vida = int(rng.integers(90, 600))
    baja = min(alta + pd.Timedelta(days=vida), HIST_END - pd.Timedelta(days=45))
    if baja <= alta + pd.Timedelta(days=30):
        baja = alta + pd.Timedelta(days=60)
    lam = cli.set_index("Cliente").loc[perfil, "lam_semana"] * rng.uniform(0.5, 1.0)
    clientes_plan.append((nombre, perfil, alta, baja, lam, "SINTETICO_PERDIDO"))

# atributos para clientes perdidos
VEND_DIST = real.drop_duplicates("ID_Pedido")["Vendedor"].value_counts(normalize=True)

# --------------------------------------------------------------------------- #
# 4. Simular pedidos
# --------------------------------------------------------------------------- #
lead_choices = lead_vals.index.to_numpy()
lead_p = lead_vals.to_numpy()
basket_by_cli = {c: g for c, g in basket.groupby("Cliente")}
attrs_idx = attrs.set_index("Cliente")

rows = []
next_id = 9_000_001
f_total = cal["f_total"].to_numpy()
cal_records = list(cal.itertuples(index=False))

for cliente, perfil, alta, baja, lam, origen_cli in clientes_plan:
    g = basket_by_cli.get(perfil)
    if g is None or g.empty:
        continue
    mask = (cal["fecha"] >= alta).to_numpy() & (cal["fecha"] <= baja).to_numpy()
    # clientes perdidos van bajando su frecuencia los últimos 60 días antes de irse
    decay = np.ones(len(cal))
    if origen_cli == "SINTETICO_PERDIDO":
        dias_a_baja = (baja - cal["fecha"]).dt.days.to_numpy()
        decay = np.where((dias_a_baja >= 0) & (dias_a_baja < 60), 0.35 + 0.65 * dias_a_baja / 60, 1.0)
    p_dia = np.clip(lam / 7 * f_total * decay, 0, 0.95) * mask
    dias_pedido = np.nonzero(rng.random(len(cal)) < p_dia)[0]

    if origen_cli == "REAL":
        prop = attrs_idx.loc[perfil, "Propietario"]
        vend = attrs_idx.loc[perfil, "Vendedor"]
        deptos = dept_variants.get(perfil, ["CORTES"])
    else:
        prop = f"{rng.choice(NOMBRES_PERSONA)} {rng.choice(APELLIDOS)} {rng.choice(APELLIDOS)}"
        vend = rng.choice(VEND_DIST.index, p=VEND_DIST.values)
        deptos = dept_variants.get(perfil, ["CORTES"])

    pids = g["ID_Producto"].to_numpy()
    ps = g["p"].to_numpy()
    mus = g["logq_mu"].to_numpy()
    sds = g["logq_sd"].to_numpy()

    for d in dias_pedido:
        crow = cal_records[d]
        incl = rng.random(len(pids)) < np.clip(ps * rng.uniform(0.8, 1.2), 0, 1)
        if not incl.any():
            incl[np.argmax(ps)] = True
        fc = crow.fecha
        le = int(rng.choice(lead_choices, p=lead_p))
        depto = deptos[int(rng.integers(0, len(deptos)))]
        if rng.random() < 0.002:
            depto = None
        estado = "Despachado" if rng.random() > 0.04 else None
        prop_i = prop if rng.random() > 0.03 else None
        for pid, mu, sd in zip(pids[incl], mus[incl], sds[incl]):
            q = np.exp(rng.normal(mu, sd)) * factor_cantidad(cat_of[pid], crow)
            q = max(1, int(round(q)))
            if q >= 50:
                q = int(round(q / 5) * 5)
            rows.append((next_id, fc, fc + pd.Timedelta(days=le), "Manual", estado, cliente,
                         prop_i, depto, vend, int(pid), q, origen_cli))
        next_id += 1

sint = pd.DataFrame(rows, columns=["ID_Pedido", "Fecha_Creacion", "Fecha_Entrega", "Tipo_Pedido",
                                   "Estado", "Cliente", "Propietario", "Departamento", "Vendedor",
                                   "ID_Producto", "Cantidad", "Origen_Cliente"])
# reordenar IDs cronológicamente (como haría una secuencia en Postgres)
orden = (sint.drop_duplicates("ID_Pedido").sort_values(["Fecha_Creacion", "ID_Pedido"])["ID_Pedido"])
remap = dict(zip(orden, range(9_000_001, 9_000_001 + len(orden))))
sint["ID_Pedido"] = sint["ID_Pedido"].map(remap)
sint = sint.merge(prod[["ID_Producto", "Producto", "Unidad_Medida"]], on="ID_Producto", how="left")
sint["Notas"] = ""
sint["Origen"] = "SINTETICO"
sint = sint[["ID_Pedido", "Fecha_Creacion", "Fecha_Entrega", "Tipo_Pedido", "Estado", "Cliente",
             "Propietario", "Departamento", "Vendedor", "ID_Producto", "Producto", "Unidad_Medida",
             "Cantidad", "Notas", "Origen", "Origen_Cliente"]].sort_values(["ID_Pedido", "ID_Producto"])
sint["Fecha_Creacion"] = sint["Fecha_Creacion"].dt.strftime("%Y-%m-%d")
sint["Fecha_Entrega"] = sint["Fecha_Entrega"].dt.strftime("%Y-%m-%d")
sint.to_csv(OUT_PEDIDOS, index=False, encoding="utf-8")

# --------------------------------------------------------------------------- #
# 5. Catálogo de precios ESTIMADOS (HNL) con historia trimestral
# --------------------------------------------------------------------------- #
def _num(pattern: str, s: str):
    m = re.search(pattern, s)
    return float(m.group(1).replace(",", ".")) if m else None


PRECIO_LB = {"POLLO": 38.0, "CERDO": 72.0, "RES": 88.0, "EMBUTIDOS": 58.0,
             "PAPA / CONGELADOS": 26.0, "OTROS": 50.0}


def precio_base(nombre: str, unidad: str, cat: str) -> float:
    n = nombre.upper()
    gramos = _num(r"(\d+(?:[.,]\d+)?)\s*G\b", n)
    libras = _num(r"(\d+(?:[.,]\d+)?)\s*-?\s*\d*\s*LBS", n)
    m_cajas = re.search(r"(\d+)\s*X\s*(\d+(?:\.\d+)?)\s*LBS", n)
    if m_cajas:
        libras = float(m_cajas.group(1)) * float(m_cajas.group(2))
    lb = PRECIO_LB[cat]
    if unidad == "LIBRA":
        return lb
    if unidad == "UNIDAD":
        if gramos:
            return round(gramos / 453.6 * lb * 1.2, 2)  # empaque al detalle
        return 45.0
    if unidad in ("CAJA", "SACO"):
        if libras and libras > 3:
            return round(libras * lb * 0.95, 2)
        return 1450.0 if unidad == "CAJA" else 1600.0
    if unidad == "CESTA":
        return 950.0
    if unidad == "BOLSA":
        return 135.0 if not gramos else round(gramos / 453.6 * lb * 1.3, 2)
    return 100.0


prod["precio_2026"] = [precio_base(n, u, c) * rng.uniform(0.92, 1.08)
                       for n, u, c in zip(prod["Producto"], prod["Unidad_Medida"], prod["Categoria"])]
trimestres = pd.date_range(HIST_START.to_period("Q").start_time, REAL_END, freq="QS")
filas = []
for r in prod.itertuples():
    for t in trimestres:
        anios = (pd.Timestamp("2026-10-01") - t).days / 365.25
        p = r.precio_2026 / (1 + INFLACION_ANUAL) ** anios
        filas.append((r.ID_Producto, r.Producto, r.Categoria, r.Unidad_Medida,
                      t.strftime("%Y-%m-%d"), round(p, 2)))
precios = pd.DataFrame(filas, columns=["ID_Producto", "Producto", "Categoria", "Unidad_Medida",
                                       "Vigente_Desde", "Precio_Unitario_HNL"])
precios.to_csv(OUT_PRECIOS, index=False, encoding="utf-8")

print(f"Pedidos sintéticos: {sint['ID_Pedido'].nunique():,} | líneas: {len(sint):,} "
      f"| clientes: {sint['Cliente'].nunique()} | {HIST_START.date()} → {HIST_END.date()}")
print(f"Precios: {len(precios):,} filas para {prod.shape[0]} productos")
