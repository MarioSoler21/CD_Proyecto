# Diccionario de datos

## 1. Fuente original: export de pedidos de la app Diprocar (`data/raw/pedidos_reales_2026-07_2026-11.csv`)

Granularidad: **una fila por línea de pedido** (pedido × producto). 16,991 líneas · 1,827 pedidos · 98 clientes · 221 productos · 2026-07-06 → 2026-11-27.

| Campo | Tipo | Descripción | Problemas encontrados |
|---|---|---|---|
| ID_Pedido | int | Correlativo del pedido | 116 IDs faltantes en la secuencia (borrados/borradores) |
| Fecha_Creacion | fecha | Día en que se registró el pedido | Hueco de 27 días sin pedidos (2026-09-17 → 2026-10-13) |
| Fecha_Entrega | fecha | Día programado de entrega | — |
| Tipo_Pedido | texto | `Manual` (capturado por vendedor/admin) o `App` (cliente por link) | App aparece desde oct-2026 |
| Estado | texto | `Despachado` o vacío | 5,611 líneas (33%) sin estado |
| Cliente | texto | Nombre del negocio; algunos con código `(231) PULPERIA…` | Mayúsculas/minúsculas mezcladas |
| Propietario | texto | Dueño del negocio | 593 nulos |
| Departamento | texto | Departamento de Honduras | 16 variantes: `' Cortes'`, `'Cortes'`, `'CORTES'`, `'Intibuca'`, `'SA'`, `'Isla de la Bahia'`, nulos |
| Vendedor | texto | Vendedor asignado | — |
| ID_Producto | int | Código del producto | — |
| Producto | texto | Descripción comercial (incluye presentación y marca) | Marca y categoría embebidas en el texto |
| Unidad_Medida | texto | UNIDAD, LIBRA, CAJA, SACO, BOLSA, CESTA | Las cantidades no son sumables entre unidades |
| Cantidad | número | Cantidad pedida en su unidad | Distribución muy sesgada (1 → 4,000) |
| Notas | texto | Notas libres del pedido | 72% vacío |

**No trae precios** → se construyó `catalogo_precios_estimados.csv` (ver abajo).

## 2. Datos generados

### `pedidos_sinteticos_2023-12_2026-07.csv`
Mismas columnas que el export + `Origen = SINTETICO` y `Origen_Cliente` (`REAL` = cliente existente con historia simulada, `SINTETICO_PERDIDO` = cliente histórico que dejó de comprar). Generado por `src/00b_generar_sintetico.py` (seed 42) aprendiendo del export real:
- frecuencia de compra de cada cliente (sin contar el hueco de registro) y su canasta (probabilidad de cada producto + cantidad log-normal)
- día de semana y lead time de entrega reales
- estacionalidad hondureña por categoría: Navidad (cerdo +70%, embutidos +30% del 14 al 24 dic), Semana Santa (cerdo/res −30%), Feria Juniana, Fiestas Patrias, enero bajo
- crecimiento del negocio de 12% anual y 45 clientes que se pierden (con frecuencia decreciente antes de irse)
- la misma "suciedad" que el dato real (variantes de departamento, ~4% estado nulo, ~3% propietario nulo)

### `catalogo_precios_estimados.csv`
| Campo | Descripción |
|---|---|
| ID_Producto, Producto, Categoria, Unidad_Medida | Producto |
| Vigente_Desde | Inicio del trimestre de vigencia |
| Precio_Unitario_HNL | Precio estimado por unidad de medida (L/lb por categoría × peso de la presentación), con 5% de inflación anual hacia atrás |

> ⚠️ Reemplazar por la tabla real de precios de Diprocar (Supabase) para que los montos sean reales.

## 3. Capa Silver (`data/lakehouse/silver/pedido_linea`, particionada por `Origen`)

Columnas del export limpias + :

| Campo nuevo | Regla |
|---|---|
| ID_Cliente | `sha2(Cliente)` truncado a 12 caracteres (llave estable) |
| Codigo_Cliente / Nombre_Cliente | se separa el `(231)` del nombre |
| Departamento | normalizado al catálogo de 18 departamentos; inválidos → moda del cliente → `NO ESPECIFICADO` |
| Departamento_Imputado | bandera |
| Propietario | nulos → moda del cliente → `NO REGISTRADO` |
| Estado | nulo → `SIN REGISTRO` |
| Categoria | POLLO, CERDO, RES, EMBUTIDOS, PAPA / CONGELADOS, OTROS (regex sobre `Producto`) |
| Marca | DELICIA, PALADINI, NORTENO, IBP, OLYMEL, … (regex) |
| Lead_Time_Dias | `Fecha_Entrega − Fecha_Creacion` |
| Flag_Lead_Negativo, Flag_Cantidad_Atipica | controles de calidad (|z| > 3.5 sobre log(cantidad) por producto) |
| Precio_Unitario_HNL, Monto_Estimado_HNL | join al precio vigente del trimestre |
| Origen | REAL / SINTETICO |

## 4. Capa Gold (modelo estrella)

| Tabla | Grano | Uso |
|---|---|---|
| dim_cliente | cliente | atributos + primer/último pedido |
| dim_producto | producto | categoría, marca, unidad, primera/última venta |
| dim_fecha | día | banderas de Semana Santa, Navidad, Feria Juniana, Fiestas Patrias |
| fact_pedido_linea | línea | hechos de detalle |
| fact_pedido | pedido | n° líneas, monto, lead time |
| agg_semanal_producto / agg_semanal_categoria | semana × producto/categoría | series de tiempo |
| periodos_sin_registro | período | huecos ≥ 7 días sin pedidos en el sistema |
| ml_segmentos_clientes | cliente | segmento K-Means |
| ml_riesgo_clientes | cliente | probabilidad de inactividad 45 días |
| ml_forecast | serie × semana | histórico, holdout y pronóstico |
| ml_inventario_sugerido | producto | stock de seguridad y punto de reorden |
| ml_reglas_asociacion | regla | FP-Growth |
| ml_recomendaciones_cliente | cliente × producto | cross-sell y producto olvidado |
