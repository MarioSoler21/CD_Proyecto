# Prompt para Claude Code — integrar "Diprocar Insights" en la app

> Uso: copia la carpeta `diprocar-cd2/` dentro del repo de Diprocar como `analytics/` (o déjala como repo aparte y ajusta las rutas), abre Claude Code en la raíz del repo de Diprocar y pega todo lo que está debajo de la línea.

---

Quiero integrar un componente de ciencia de datos en esta app (Diprocar: pedidos B2B, Next.js 16 App Router + TypeScript, Tailwind, TanStack Query, Supabase/Postgres, auth por JWT en cookie con roles Cliente, Vendedor, Despacho, Operador Bodega, Admin). Es mi proyecto final de Ciencia de Datos II y también tiene que quedar como funcionalidad real del producto.

En `analytics/` ya existe un pipeline PySpark que funciona con un CSV exportado:
- `analytics/src/01_etl.py` → ETL Medallion (bronze/silver/gold en Parquet) + reporte de calidad
- `02_segmentacion.py` (K-Means RFM), `03_riesgo_abandono.py` (GBT, inactividad a 45 días), `04_forecast_demanda.py` (forecast semanal con applyInPandas + punto de reorden), `05_recomendador.py` (FP-Growth + "producto olvidado"), `06_export_dashboard.py` (genera `output/dashboard_data/dashboard.json`)
- `analytics/dashboard/` → dashboard React + Vite + Recharts que lee ese JSON (pestañas: Resumen, Pronóstico e inventario, Clientes en riesgo, Segmentos, Recomendaciones, Calidad de datos)
- Lee `analytics/README.md` y `analytics/docs/diccionario_datos.md` antes de empezar.

## Antes de escribir código
1. Inspecciona el esquema real de Supabase (migraciones / tipos generados): tablas de pedido, detalle de pedido, cliente, producto (¿tiene precio?), vendedor, ruta, inventario, factura. Dime cómo mapean a las columnas del CSV (`ID_Pedido, Fecha_Creacion, Fecha_Entrega, Tipo_Pedido, Estado, Cliente, Propietario, Departamento, Vendedor, ID_Producto, Producto, Unidad_Medida, Cantidad, Notas`).
2. Propón el plan (archivos a crear/modificar) y espera mi OK.

## Parte A — Pipeline conectado a Supabase (ETL automatizado)
1. `analytics/src/00_extraer_supabase.py`: lee pedidos + detalle + clientes + productos **con precio real** desde Postgres (JDBC de Spark con `org.postgresql:postgresql` vía `spark.jars.packages`, o psycopg → Parquet si JDBC complica). Credenciales solo por variables de entorno (`SUPABASE_DB_URL`, usuario de solo lectura). Escribe en `data/lakehouse/bronze/` con el mismo esquema que hoy produce el CSV.
2. Modifica `01_etl.py` para que use el precio real cuando exista y el estimado solo como respaldo (columna `Precio_Fuente = REAL|ESTIMADO`). Mantén la detección de períodos sin registro.
3. Mantén la historia sintética como opción (`--con-sintetico`), apagada por defecto en producción.
4. `analytics/src/07_publicar_supabase.py`: escribe los resultados en un esquema `analytics` (upsert idempotente por `fecha_corte`):
   - `analytics.kpis_snapshot (fecha_corte date pk, payload jsonb)` — el `dashboard.json` completo
   - `analytics.riesgo_cliente (fecha_corte, cliente_id, prob_inactividad, nivel, dias_sin_pedir, intervalo_habitual, valor_en_riesgo)`
   - `analytics.segmento_cliente (fecha_corte, cliente_id, segmento)`
   - `analytics.forecast_producto (fecha_corte, producto_id, semana, pronostico, li, ls, modelo, wape)`
   - `analytics.inventario_sugerido (fecha_corte, producto_id, demanda_3s, stock_seguridad, punto_reorden, confianza)`
   - `analytics.recomendacion_cliente (fecha_corte, cliente_id, producto_id, tipo, confianza, lift, rank)`
   - `analytics.recomendacion_evento (id, cliente_id, producto_id, tipo, evento in ('mostrada','agregada','descartada'), pedido_id, created_at)` ← para medir impacto real
5. Migración SQL para ese esquema con RLS: lectura solo Admin; Vendedor solo ve riesgo/segmento/recomendaciones de **sus** clientes; Cliente solo sus recomendaciones vía el token de `/pedido/[token]` (resuelto en el server, nunca expuesto al browser con service role).
6. GitHub Action `.github/workflows/analytics.yml`: cron semanal (lunes 5:00 a. m. hora Honduras = 11:00 UTC) + `workflow_dispatch`; setup Java 17 + Python 3.11, cache de pip, corre `00 → 07`, sube `dashboard.json` como artefacto. Si prefieres n8n (ya tengo n8n en Railway), dime cómo dispararlo desde ahí.

## Parte B — UI dentro de la app
1. Página `/admin/insights` (solo Admin): porta las 6 pestañas de `analytics/dashboard/src/views/*` a componentes del App Router con Tailwind y TanStack Query, leyendo de `/api/analytics/snapshot` (último `kpis_snapshot`). Conserva: tokens de color, tooltips, botón "Ver tabla" en cada gráfico, badges de riesgo con ícono + texto, aviso de datos estimados cuando `Precio_Fuente = ESTIMADO`.
2. `/mis-clientes` (Vendedor): columna "Riesgo" con badge y orden por valor en riesgo; card "Llamar esta semana" con los clientes ALTO/MEDIO del vendedor y sus productos habituales.
3. `/pedido/[token]` (Cliente, sin login): bloque "¿Olvidaste algo?" con hasta 3 productos (tipo PRODUCTO OLVIDADO) y "Otros clientes también piden" (CROSS-SELL), con botón para agregar al pedido. Registra `mostrada` / `agregada` / `descartada` en `analytics.recomendacion_evento`. Que no rompa el flujo si no hay recomendaciones.
4. Módulo de Inventario: junto al punto de reorden actual, mostrar "Punto de reorden sugerido", demanda de las próximas 3 semanas y badge de confianza; alerta cuando stock actual < punto sugerido.
5. `/dashboard`: 3 KPIs nuevos (clientes en riesgo ALTO, valor mensual en riesgo, % pedidos por App) con link a `/admin/insights`.

## Reglas
- TypeScript estricto, validación con Zod de todo lo que venga de `analytics.*`.
- Nada de service role en el cliente. Todo acceso pasa por route handlers que validan el rol del JWT.
- Tests: unit tests de los mappers y de la lógica de permisos; un test e2e del bloque de recomendaciones en `/pedido/[token]`.
- No borres datos (la app usa audit log); las tablas de analytics se versionan por `fecha_corte`.
- Al final, actualiza `analytics/README.md` con cómo correr todo local y en CI, y dame un resumen de los cambios.
