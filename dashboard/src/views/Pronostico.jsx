import React, { useMemo, useState } from 'react'
import { Area, CartesianGrid, ComposedChart, Line, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { AXIS, Card, DataTable, GRID, Legend, Tip, useTableToggle } from '../ui.jsx'
import { hnl, int, num, pct, shortDate } from '../format.js'

function Conf({ wape }) {
  const [n, cls] = wape <= 0.35 ? ['Alta', 'BAJO'] : wape <= 0.6 ? ['Media', 'MEDIO'] : ['Baja', 'ALTO']
  return <span className={`badge ${cls}`}>{n}</span>
}

const TIPO_LABEL = { TOTAL_HNL: 'Total', CATEGORIA_HNL: 'Categoría', PRODUCTO_CANTIDAD: 'Producto' }

export default function Pronostico({ data }) {
  const fc = data.forecast
  const opciones = useMemo(() => [...fc.series].sort((a, b) =>
    Object.keys(TIPO_LABEL).indexOf(a.tipo) - Object.keys(TIPO_LABEL).indexOf(b.tipo) || a.nombre.localeCompare(b.nombre)), [fc])
  const [sel, setSel] = useState('TOTAL')
  const [tabla, btn] = useTableToggle()
  const s = fc.series.find((x) => x.serie === sel)
  const esMonto = s.tipo !== 'PRODUCTO_CANTIDAD'
  const unidad = esMonto ? 'L' : (fc.inventario_sugerido.find((i) => String(i.ID_Producto) === s.serie)?.Unidad_Medida || '')
  const fmt = (v) => (esMonto ? hnl(v) : `${int(v)} ${unidad.toLowerCase()}`)

  const puntos = useMemo(() => {
    const p = s.puntos.map((d) => ({ ...d, banda: d.li != null ? [d.li, d.ls] : null }))
    // une la línea de pronóstico con el último valor real
    const iUlt = p.findLastIndex((d) => d.real != null)
    if (iUlt >= 0) p[iUlt] = { ...p[iUlt], pronostico: p[iUlt].real, banda: [p[iUlt].real, p[iUlt].real] }
    return p
  }, [s])

  return (
    <div className="grid">
      <Card title="Pronóstico semanal de demanda — próximas 12 semanas"
            sub={`Modelo elegido para esta serie: ${s.modelo} · error en holdout (WAPE) ${pct(s.wape * 100)}`} right={btn}>
        <div className="filters">
          <label>Serie
            <select value={sel} onChange={(e) => setSel(e.target.value)}>
              {opciones.map((o) => <option key={o.serie} value={o.serie}>{TIPO_LABEL[o.tipo]} · {o.nombre}</option>)}
            </select>
          </label>
        </div>
        {tabla ? (
          <DataTable rows={puntos} columns={[
            { key: 'semana', label: 'Semana' }, { key: 'real', label: 'Real', num: true, render: (v) => (v == null ? '' : fmt(v)) },
            { key: 'imputado', label: 'Imputado', num: true, render: (v) => (v == null ? '' : fmt(v)) },
            { key: 'pronostico', label: 'Pronóstico', num: true, render: (v) => (v == null ? '' : fmt(v)) },
            { key: 'li', label: 'Mín. 80%', num: true, render: (v) => (v == null ? '' : fmt(v)) },
            { key: 'ls', label: 'Máx. 80%', num: true, render: (v) => (v == null ? '' : fmt(v)) }]} />
        ) : (
          <>
            <ResponsiveContainer width="100%" height={320}>
              <ComposedChart data={puntos} margin={{ top: 8, right: 16, left: 8, bottom: 0 }}>
                <CartesianGrid {...GRID} />
                <XAxis dataKey="semana" {...AXIS} tickFormatter={shortDate} minTickGap={32} />
                <YAxis {...AXIS} axisLine={false} tickFormatter={(v) => (esMonto ? hnl(v) : num(v))} width={70} />
                <Tooltip content={<Tip fmt={fmt} labelFmt={(l) => `Semana del ${shortDate(l)}`} />} />
                <Area dataKey="banda" name="Intervalo 80%" stroke="none" fill="var(--band)" fillOpacity={0.6} isAnimationActive={false} />
                <Line isAnimationActive={false} dataKey="real" name="Real" stroke="var(--s1)" strokeWidth={2} dot={false} connectNulls={false} />
                <Line isAnimationActive={false} dataKey="imputado" name="Imputado (sin registro)" stroke="var(--ink-2)" strokeWidth={2} strokeDasharray="2 3" dot={false} />
                <Line isAnimationActive={false} dataKey="pronostico" name="Pronóstico" stroke="var(--s2)" strokeWidth={2} strokeDasharray="6 4" dot={{ r: 3 }} />
              </ComposedChart>
            </ResponsiveContainer>
            <Legend items={[{ label: 'Real', color: 'var(--s1)' }, { label: 'Pronóstico', color: 'var(--s2)' },
                            { label: 'Intervalo 80%', color: 'var(--band)' }, { label: 'Semanas sin registro (imputadas)', color: 'var(--ink-2)' }]} />
          </>
        )}
      </Card>

      <Card title="Compra sugerida por producto" sub={`Top productos · lead time proveedor ${fc.supuestos_inventario.lead_time_proveedor_semanas} semana · nivel de servicio ${fc.supuestos_inventario.nivel_servicio}`}>
          <DataTable rows={fc.inventario_sugerido} columns={[
            { key: 'Producto', label: 'Producto', render: (v, r) => <a href="#" onClick={(e) => { e.preventDefault(); setSel(String(r.ID_Producto)) }}>{v}</a> },
            { key: 'Unidad_Medida', label: 'Unidad' },
            { key: 'Promedio_Ult_4_Sem', label: 'Prom. últ. 4 sem', num: true, render: int },
            { key: 'Demanda_Prox_3_Sem', label: 'Demanda próx. 3 sem', num: true, render: int },
            { key: 'Variacion_vs_Ult_4_Sem_Pct', label: 'Var.', num: true, render: (v) => (v == null ? '—' : `${v > 0 ? '+' : ''}${pct(v, 0)}`) },
            { key: 'Stock_Seguridad', label: 'Stock seguridad', num: true, render: int },
            { key: 'Punto_Reorden', label: 'Punto de reorden', num: true, render: int },
            { key: 'WAPE', label: 'Error (WAPE)', num: true, render: (v) => pct(v * 100, 0) },
            { key: 'WAPE', id: 'conf', label: 'Confianza', render: (v) => <Conf wape={v} /> }]} />
          <p className="small muted">Confianza baja (WAPE &gt; 60%) = demanda muy irregular: usar el pronóstico solo como referencia y validar con el vendedor.</p>
        </Card>
      <div className="grid g2">
        <Card title="¿Qué modelo funciona mejor?" sub="Cada serie se evalúa en las últimas 12 semanas (sin contar las semanas sin registro) y se queda con el de menor WAPE.">
          <DataTable rows={fc.comparativa_modelos} columns={[
            { key: 'modelo', label: 'Modelo' }, { key: 'series_ganadas', label: 'Series donde ganó', num: true },
            { key: 'wape_mediana', label: 'WAPE mediano', num: true, render: (v) => pct(v * 100) }]} />
          <p className="small muted">WAPE = Σ|real − pronóstico| / Σ real. Un WAPE de 20% significa que el error semanal equivale a una quinta parte del volumen.</p>
        </Card>
      </div>
    </div>
  )
}
