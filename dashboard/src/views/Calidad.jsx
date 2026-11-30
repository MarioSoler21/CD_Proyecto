import React from 'react'
import { Card, DataTable } from '../ui.jsx'
import { int } from '../format.js'

export default function Calidad({ data }) {
  const c = data.calidad_datos
  const filas = [
    ['Filas ingeridas (bronze)', c.filas_bronze, 'Real + sintético'],
    ['Variantes de "Departamento" en origen', c.departamento_variantes_originales, "' Cortes', 'Cortes', 'CORTES', 'Intibuca', 'SA'…"],
    ['Departamentos corregidos por formato', c.departamento_corregidos_por_formato, 'trim + mayúsculas + sin tildes + catálogo de 18 deptos.'],
    ['Departamentos inválidos o nulos', c.departamento_invalidos_o_nulos, 'p. ej. "SA"'],
    ['… imputados con la moda del cliente', c.departamento_imputados_con_moda_cliente, 'el resto queda como NO ESPECIFICADO'],
    ['Propietario nulo', c.propietario_nulos, 'imputado con la moda del cliente'],
    ['Estado nulo', c.estado_nulos, "→ 'SIN REGISTRO'"],
    ['Cantidades atípicas (|z| > 3.5 en log)', c.cantidades_atipicas_marcadas, 'se marcan, no se borran'],
    ['Duplicados eliminados', c.duplicados_eliminados, ''],
    ['IDs de pedido faltantes en la secuencia (real)', c.ids_pedido_faltantes_en_secuencia, 'pedidos borrados o borradores no guardados'],
    ['Filas finales (silver)', c.filas_silver, `${int(c.pedidos)} pedidos · ${c.clientes} clientes · ${c.productos} productos`],
  ].map(([regla, valor, nota]) => ({ regla, valor, nota }))

  return (
    <div className="grid">
      <Card title="Reporte de calidad del ETL (PySpark · Bronze → Silver → Gold)" sub={`Generado ${c.generado_en} · datos ${c.fecha_min} → ${c.fecha_max}`}>
        <DataTable rows={filas} max={600} columns={[
          { key: 'regla', label: 'Control' }, { key: 'valor', label: 'Filas', num: true, render: int }, { key: 'nota', label: 'Tratamiento' }]} />
      </Card>
      <div className="grid g2">
        <Card title="Origen de los datos">
          <DataTable rows={Object.entries(c.por_origen).map(([o, v]) => ({ o, ...v }))} columns={[
            { key: 'o', label: 'Origen' }, { key: 'pedidos', label: 'Pedidos', num: true, render: int }, { key: 'lineas', label: 'Líneas', num: true, render: int }]} />
          <p className="small muted">REAL = export de la app Diprocar (jul–nov 2026). SINTETICO = historia dic-2023 → jul-2026 generada con los patrones reales (frecuencia y canasta por cliente, estacionalidad hondureña, crecimiento, clientes perdidos). Los precios son estimados.</p>
        </Card>
        <Card title="Períodos sin registro en el sistema">
          <DataTable rows={c.periodos_sin_registro} columns={[
            { key: 'desde', label: 'Desde' }, { key: 'hasta', label: 'Hasta' }, { key: 'dias', label: 'Días', num: true }]} />
          <p className="small muted">Los IDs de pedido son continuos a través del hueco: no se borraron pedidos, no se registraron. En el pronóstico esas semanas se imputan y no se usan para evaluar; en el modelo de riesgo se excluyen de las etiquetas.</p>
        </Card>
      </div>
    </div>
  )
}
