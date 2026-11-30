# Diprocar Insights — Ciencia de Datos II (Proyecto Final)

Componente de ciencia de datos para **Diprocar**, la plataforma web de pedidos B2B (Next.js + Supabase) que usa una distribuidora de cárnicos y embutidos en Honduras. El pipeline toma los pedidos que ya registra la app y los convierte en **decisiones**: qué comprar, a qué cliente llamar, qué recomendarle y en quién enfocarse.

```
 App Diprocar (Supabase)        PySpark (Medallion)                        Modelos (Spark MLlib + statsmodels)           Salida
 ──────────────────────  ─►  bronze ─► silver ─► gold (estrella)  ─►  K-Means · GBT/LogReg · Holt-Winters · FP-Growth  ─►  dashboard.json ─► React
   export CSV de pedidos       ingesta   limpieza   dims + facts         segmentos · riesgo · forecast · recomendaciones        (o tablas en Supabase)
```

## Problemas que resuelve

| # | Problema del negocio | Técnica (rúbrica) | Decisión que habilita | Dónde vive en la app |
|---|---|---|---|---|
| 1 | Se compra inventario "a ojo" y hay quiebres en temporada (Navidad) | **Series de tiempo** (selección automática entre 4 modelos por serie) | Cuánto pedir al proveedor y punto de reorden por producto | Módulo Inventario |
| 2 | Clientes dejan de pedir y nadie se da cuenta hasta semanas después | **Clasificación** (GBT vs Regresión Logística) | Lista semanal de llamadas para cada vendedor | `/mis-clientes`, `/dashboard` |
| 3 | Todos los clientes se atienden igual aunque el 16% genera el 80% de las ventas | **Segmentación** K-Means sobre RFM | Prioridad de atención, crédito, campañas por segmento | `/admin` |
| 4 | El ticket promedio no crece; los clientes olvidan productos habituales | **Recomendación** FP-Growth + "producto olvidado" | Sugerencias en el link de pedido del cliente | `/pedido/[token]` |
| 5 | Los datos de la app llegan sucios (16 formas de escribir "Cortes", 33% sin estado) | **ETL automatizado** en PySpark | Reporte de calidad y reglas de captura en la app | Proceso semanal |

## Datos

- **Reales:** export de la app, 2026-07-06 → 2026-11-27 (1,827 pedidos, 98 clientes, 221 productos).
- **Sintéticos:** 2023-12-01 → 2026-07-05 (~12 mil pedidos), generados con los patrones reales para tener **3 años** de historia (estacionalidad, crecimiento, clientes perdidos). Ver `docs/diccionario_datos.md`.
- **Precios estimados:** el export CSV no trae precios (en producción se usa `public.producto_precio` cuando existe, columna `Precio_Fuente`); se estimaron por categoría y presentación. **Los montos en lempiras son aproximados.**
- Hallazgo de calidad: **no hay ningún pedido registrado del 2026-09-17 al 2026-10-13** (27 días) aunque los IDs son continuos → la app no se usó en ese período. El pipeline lo detecta solo y lo trata como dato faltante (no como "cero ventas").

## Cómo correrlo

Requisitos: Python 3.10+, **Java 17+**. No hace falta Docker (en Windows el Parquet se escribe con pyarrow, sin winutils).

```bash
pip install -r requirements.txt
copy .env.example .env          # y pega tu DATABASE_URL de Supabase (la misma de la app)

python run.py                   # Supabase → ETL → modelos → publica en analytics.*   (≈ 4–5 min)
python run.py --sin-publicar    # igual, pero sin escribir en Supabase
python run.py --demo            # entregable académico: CSV + historia sintética, sin Supabase
```

`DATABASE_URL`: Supabase → *Connect → Session pooler* (IPv4; el host directo `db.<ref>.supabase.co` solo tiene IPv6). Opcional y más seguro: usuarios separados `SUPABASE_DB_URL` (solo lectura) y `SUPABASE_ANALYTICS_DB_URL` (escritura solo en `analytics`); ver `.env.example`.

Dashboard React local (opcional): `cd dashboard && npm install && npm run dev` → http://localhost:5173.

### Qué hace `run.py`

```
 Supabase (public.*) ─► 00 extraer ─► 01 ETL bronze/silver/gold ─► 02 segmentos · 03 riesgo · 04 forecast · 05 recomendador ─► 06 dashboard.json ─► 07 publicar ─► analytics.*
```

Re-correr el mismo corte es seguro: `07` hace upsert por `fecha_corte` en una transacción y nunca toca otros cortes ni `analytics.recomendacion_evento`.

### Una sola vez en Supabase

Correr en el SQL editor las migraciones del repo de la app: `supabase/migrations/20261129000001_analytics.sql` (esquema `analytics` + RLS) y `20261129000002_inventario.sql`. Sin esto `07` falla al publicar (usa `--sin-publicar` mientras tanto).

### Automático cada semana (GitHub Actions)

`.github/workflows/analytics.yml` corre `python run.py` los lunes 5:00 a. m. (Honduras) y a mano desde *Actions → Run workflow*. Solo hay que agregar el secreto `DATABASE_URL` en *Settings → Secrets and variables → Actions*.

### En la app (repo `Diprocar/mvp`, rama `feat/analytics-insights`)

| Dónde | Qué muestra | API (valida rol del JWT) |
|---|---|---|
| `/admin/insights` (Admin) | las 6 pestañas del dashboard + Inventario | `/api/analytics/snapshot`, `/api/analytics/inventario` |
| `/mis-clientes` (Vendedor) | columna Riesgo + card "Llamar esta semana" (solo sus clientes) | `/api/analytics/riesgo` |
| `/pedido/[token]` (Cliente) | "¿Olvidaste algo?" y "Otros clientes también piden"; registra mostrada/agregada/descartada | `/api/pedido-recomendaciones[/evento]` |
| `/dashboard` | clientes en riesgo ALTO, valor mensual en riesgo, % pedidos por App | `/api/analytics/kpis` |

```bash
npm run typecheck && npm test      # mappers (Zod) + permisos por rol
npm run test:e2e                   # Playwright: bloque de recomendaciones en /pedido/[token]
```

## Estructura

```
run.py                         ← corre todo
.env.example                   conexión a Supabase
data/raw/                      export real + datos sintéticos + precios estimados
data/lakehouse/{bronze,silver,gold}/   Parquet (se genera al correr)
src/00_extraer_supabase.py     ingesta directa desde Supabase (producción)
src/00b_generar_sintetico.py   historia sintética de 3 años
src/01_etl.py                  ETL Medallion + reporte de calidad
src/02_segmentacion.py         K-Means RFM (k por silhouette)
src/03_riesgo_abandono.py      clasificación de inactividad a 45 días
src/04_forecast_demanda.py     forecast semanal (applyInPandas) + inventario sugerido
src/05_recomendador.py         FP-Growth + producto olvidado, con evaluación offline
src/06_export_dashboard.py     KPIs/EDA y dashboard.json
src/07_publicar_supabase.py    upsert de resultados en el esquema analytics
tests/                         fixture de Postgres para probar sin tocar producción
.github/workflows/analytics.yml  job semanal
output/dashboard_data/*.json   salidas para el dashboard
dashboard/                     React + Vite + Recharts
docs/diccionario_datos.md
CLAUDE_CODE_PROMPT.md          prompt para integrarlo dentro del repo de Diprocar
```

## Resultados (corte 2026-11-27)

**Pronóstico de demanda** — holdout de 12 semanas (sin contar las semanas sin registro)
- Ventas totales: WAPE **18.6%** · Pollo 13.6% · Cerdo 19.0% · Papa/congelados 19.6%
- Productos top 25: WAPE mediano **29.6%**; los de demanda muy irregular quedan marcados con confianza baja
- Ningún modelo gana siempre (Holt amortiguado y naive estacional ganan 11 series cada uno) → justifica la selección automática por serie

**Riesgo de inactividad (45 días)** — split temporal, prueba desde 2026-03-01
| Modelo | AUC-ROC | AUC-PR | Precisión top 20% |
|---|---|---|---|
| Regla de negocio (recencia ÷ intervalo) | 0.693 | 0.352 | 30.7% |
| Regresión Logística | 0.887 | 0.499 | 41.2% |
| **Gradient-Boosted Trees** | **0.881** | **0.565** | **40.7%** |

Variables más importantes: recencia, antigüedad, intervalo habitual entre pedidos, monto de 90 días, pedidos históricos.

**Segmentación** — k = 4 (silhouette 0.452): 33 clientes VIP generan el **89.6%** del ingreso; 34 clientes "En riesgo" llevan ~100 días sin pedir.

**Recomendador** — evaluación offline desde 2026-10-27
- "¿Olvidaste…?": **42.5%** de las alertas se recompraron en ≤ 30 días
- Cross-sell FP-Growth: precisión@5 de 5.6% vs 4.7% recomendando lo más vendido (+19%)

## Limitaciones

1. 3 años de historia son **simulados** a partir de 5 meses reales: las métricas validan el método, no el negocio. Con más meses reales hay que re-entrenar y re-evaluar.
2. Precios estimados → montos aproximados.
3. El hueco de sep–oct 2026 reduce el período real útil para evaluar.
4. Sin datos de inventario real, costos ni márgenes → la compra sugerida no optimiza costo.
5. Cross-sell apenas supera al baseline: con 221 productos y pocos clientes, las canastas son muy repetitivas.

## Futuras mejoras

- Cargar precios reales de los ~150 productos que aún no tienen (hoy solo 74) para que `Precio_Fuente` pase a REAL.
- Usar precios, facturas y pagos reales: agregar riesgo de mora (CxC) al modelo de clientes.
- Ya se registra qué recomendaciones se muestran/agregan/descartan (`analytics.recomendacion_evento`): falta el análisis A/B de impacto en ticket.
- Optimización de rutas de despacho por departamento.
- Consultas en lenguaje natural sobre los datos vía MCP.
