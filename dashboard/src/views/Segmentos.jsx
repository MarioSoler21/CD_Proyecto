import React, { useState } from 'react'
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { AXIS, Card, DataTable, GRID, SERIES, Tip } from '../ui.jsx'
import { hnl, int, num, pct } from '../format.js'

export default function Segmentos({ data }) {
  const seg = data.segmentacion
  // el color sigue al segmento (orden fijo por ingreso), no al filtro
  const color = Object.fromEntries(seg.segmentos.map((s, i) => [s.Segmento, SERIES[i]]))
  const [filtro, setFiltro] = useState('Todos')
  const filas = seg.clientes.filter((c) => filtro === 'Todos' || c.Segmento === filtro)

  return (
    <div className="grid">
      <Card title="Segmentación de clientes (K-Means sobre RFM)"
            sub={`${seg.segmentos.length} segmentos · silhouette ${num(seg.silhouette, 3)} · ventana ${seg.ventana_dias} días al ${seg.fecha_corte}`}>
        <div className="grid g3">
          {seg.segmentos.map((s) => (
            <div key={s.Segmento} className="card seg-card" style={{ '--c': color[s.Segmento] }}>
              <div style={{ display: 'flex', justifyContent: 'space-between' }}>
                <b>{s.Segmento}</b><span className="muted">{int(s.Clientes)} clientes</span>
              </div>
              <div className="big">{pct(s.Pct_Ingreso)} <span className="muted small">del ingreso</span></div>
              <div className="small muted">
                Último pedido hace {num(s.Recencia, 0)} días · {num(s.Frecuencia, 0)} pedidos/año · ticket {hnl(s.Ticket_Promedio)}
              </div>
              <p className="small" style={{ marginBottom: 0 }}><b>Acción:</b> {s.Accion_Recomendada}</p>
            </div>
          ))}
        </div>
      </Card>

      <div className="grid g2">
        <Card title="Clientes vs. ingreso por segmento" sub="Pocos clientes concentran la mayoría del ingreso">
          <ResponsiveContainer width="100%" height={260}>
            <BarChart data={seg.segmentos.map((s) => ({ ...s, pctClientes: (s.Clientes / seg.clientes.length) * 100 }))} margin={{ left: 0, right: 8 }} barGap={2}>
              <CartesianGrid {...GRID} />
              <XAxis dataKey="Segmento" {...AXIS} interval={0} tick={{ fill: 'var(--ink-2)', fontSize: 10 }} />
              <YAxis {...AXIS} axisLine={false} tickFormatter={(v) => `${v}%`} />
              <Tooltip cursor={{ fill: 'var(--grid)', opacity: 0.5 }} content={<Tip fmt={(v) => pct(v)} />} />
              <Bar isAnimationActive={false} dataKey="pctClientes" name="% de clientes" fill="var(--s1)" radius={[4, 4, 0, 0]} />
              <Bar isAnimationActive={false} dataKey="Pct_Ingreso" name="% del ingreso" fill="var(--s2)" radius={[4, 4, 0, 0]} />
            </BarChart>
          </ResponsiveContainer>
          <div className="legend"><span><i style={{ background: 'var(--s1)' }} />% de clientes</span><span><i style={{ background: 'var(--s2)' }} />% del ingreso</span></div>
        </Card>
        <Card title="Selección de k" sub="Silhouette por número de clusters (más alto = clusters mejor separados)">
          <DataTable rows={seg.evaluacion_k} columns={[
            { key: 'k', label: 'k', num: true }, { key: 'silhouette', label: 'Silhouette', num: true, render: (v) => num(v, 3) },
            { key: 'inercia', label: 'Inercia (WSSSE)', num: true, render: (v) => num(v, 1) }]} />
          <p className="small muted">Se prefiere k = 4–5 (accionable para ventas) si su silhouette está a ≤ 0.05 del mejor k.</p>
        </Card>
      </div>

      <Card title="Clientes por segmento">
        <div className="filters">
          <label>Segmento
            <select value={filtro} onChange={(e) => setFiltro(e.target.value)}>
              {['Todos', ...seg.segmentos.map((s) => s.Segmento)].map((s) => <option key={s}>{s}</option>)}
            </select>
          </label>
        </div>
        <DataTable rows={filas} columns={[
          { key: 'Nombre_Cliente', label: 'Cliente' },
          { key: 'Segmento', label: 'Segmento', render: (v) => <span><i style={{ display: 'inline-block', width: 8, height: 8, borderRadius: 2, background: color[v], marginRight: 6 }} />{v}</span> },
          { key: 'Departamento', label: 'Depto.' }, { key: 'Recencia', label: 'Recencia (días)', num: true },
          { key: 'Frecuencia', label: 'Pedidos 12m', num: true }, { key: 'Monto', label: 'Monto 12m', num: true, render: (v) => hnl(v) },
          { key: 'Variedad', label: 'Productos', num: true }]} />
      </Card>
    </div>
  )
}
