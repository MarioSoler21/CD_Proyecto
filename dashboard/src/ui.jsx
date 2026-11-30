import React, { useState } from 'react'

export const SERIES = ['var(--s1)', 'var(--s2)', 'var(--s3)', 'var(--s4)', 'var(--s5)', 'var(--s6)', 'var(--s7)', 'var(--s8)']
export const AXIS = { stroke: 'var(--axis)', tick: { fill: 'var(--ink-2)', fontSize: 11 }, tickLine: false }
export const GRID = { stroke: 'var(--grid)', vertical: false }

export function Card({ title, sub, children, right, className = '' }) {
  return (
    <section className={`card ${className}`}>
      {(title || right) && (
        <div style={{ display: 'flex', justifyContent: 'space-between', gap: 8, alignItems: 'flex-start' }}>
          <div>
            {title && <h2>{title}</h2>}
            {sub && <p className="sub">{sub}</p>}
          </div>
          {right}
        </div>
      )}
      {children}
    </section>
  )
}

export function Kpi({ label, value, delta, up }) {
  return (
    <div className="card kpi">
      <div className="label">{label}</div>
      <div className="value">{value}</div>
      {delta && <div className={`delta ${up ? 'up' : ''}`}>{delta}</div>}
    </div>
  )
}

const ICON = { ALTO: '▲', MEDIO: '●', BAJO: '▼' }
export const RiskBadge = ({ nivel }) => <span className={`badge ${nivel}`}>{ICON[nivel]} {nivel}</span>

/** Tooltip común: valor primero, etiqueta después; textos en tinta, nunca en color de serie. */
export function Tip({ active, payload, label, fmt = (v) => v, labelFmt = (l) => l }) {
  if (!active || !payload?.length) return null
  const rows = payload.filter((p) => p.value != null && !Array.isArray(p.value))
  const band = payload.find((p) => Array.isArray(p.value))
  return (
    <div className="tt">
      <div className="muted">{labelFmt(label)}</div>
      {rows.map((p) => (
        <div className="row" key={p.dataKey + p.name}>
          <span><i style={{ display: 'inline-block', width: 8, height: 8, borderRadius: 2, background: p.color, marginRight: 6 }} />{p.name}</span>
          <b>{fmt(p.value)}</b>
        </div>
      ))}
      {band && band.value[0] != null && (
        <div className="row muted"><span>Intervalo 80%</span><span>{fmt(band.value[0])} – {fmt(band.value[1])}</span></div>
      )}
    </div>
  )
}

/** Tabla con ordenamiento por columna — es también la "vista tabla" accesible de cada gráfico. */
export function DataTable({ columns, rows, max = 420, initialSort }) {
  const [sort, setSort] = useState(initialSort || null)
  const sorted = React.useMemo(() => {
    if (!sort) return rows
    const { key, dir } = sort
    return [...rows].sort((a, b) => {
      const x = a[key], y = b[key]
      if (x == null) return 1
      if (y == null) return -1
      return (x > y ? 1 : x < y ? -1 : 0) * dir
    })
  }, [rows, sort])
  return (
    <div className="scroll" style={{ maxHeight: max }}>
      <table>
        <thead>
          <tr>
            {columns.map((c) => (
              <th key={c.id || c.key} className={c.num ? 'n' : ''} style={{ cursor: 'pointer' }}
                  onClick={() => setSort((s) => ({ key: c.key, dir: s?.key === c.key ? -s.dir : -1 }))}>
                {c.label}{sort?.key === c.key ? (sort.dir === 1 ? ' ↑' : ' ↓') : ''}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {sorted.map((r, i) => (
            <tr key={i}>
              {columns.map((c) => (
                <td key={c.id || c.key} className={c.num ? 'n' : ''}>{c.render ? c.render(r[c.key], r) : r[c.key]}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

export function Legend({ items }) {
  return (
    <div className="legend">
      {items.map((it) => (
        <span key={it.label}><i style={{ background: it.color, ...(it.style || {}) }} />{it.label}</span>
      ))}
    </div>
  )
}

/** Alterna gráfico ↔ tabla (accesibilidad). */
export function useTableToggle() {
  const [tabla, setTabla] = useState(false)
  const btn = <button className="toggle" onClick={() => setTabla((t) => !t)}>{tabla ? 'Ver gráfico' : 'Ver tabla'}</button>
  return [tabla, btn]
}
