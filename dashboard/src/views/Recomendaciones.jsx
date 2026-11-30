import React, { useMemo, useState } from 'react'
import { Card, DataTable, Kpi } from '../ui.jsx'
import { num, pct } from '../format.js'

export default function Recomendaciones({ data }) {
  const rec = data.recomendador
  const clientes = useMemo(() => [...new Set(rec.recomendaciones.map((r) => r.Nombre_Cliente))].sort(), [rec])
  // por defecto, el cliente con más recomendaciones de ambos tipos
  const porDefecto = useMemo(() => {
    const c = {}
    rec.recomendaciones.forEach((r) => { c[r.Nombre_Cliente] ??= new Set(); c[r.Nombre_Cliente].add(r.Tipo + r.ID_Producto) })
    const tipos = (n) => new Set(rec.recomendaciones.filter((r) => r.Nombre_Cliente === n).map((r) => r.Tipo)).size
    return clientes.slice().sort((a, b) => tipos(b) - tipos(a) || c[b].size - c[a].size)[0]
  }, [rec, clientes])
  const [cli, setCli] = useState(porDefecto)
  const mias = rec.recomendaciones.filter((r) => r.Nombre_Cliente === cli)
  const cross = mias.filter((r) => r.Tipo === 'CROSS-SELL')
  const olv = mias.filter((r) => r.Tipo === 'PRODUCTO OLVIDADO')
  const ev = rec.evaluacion
  const mejora = (ev.fp_growth.precision_at_k / ev.popularidad.precision_at_k - 1) * 100

  return (
    <div className="grid">
      <div className="grid g4">
        <Kpi label="Alertas «¿olvidaste…?» que se recompraron en ≤ 30 días" value={pct(ev.producto_olvidado.recompra_30d * 100)}
             delta={`${ev.producto_olvidado.alertas} alertas evaluadas desde ${ev.split}`} />
        <Kpi label={`Cross-sell: precisión@${rec.parametros.top_k} (FP-Growth)`} value={pct(ev.fp_growth.precision_at_k * 100)}
             delta={`${mejora > 0 ? '+' : ''}${pct(mejora, 0)} vs recomendar lo más vendido (${pct(ev.popularidad.precision_at_k * 100)})`} up={mejora > 0} />
        <Kpi label="Clientes con ≥ 1 acierto (hit-rate)" value={pct(ev.fp_growth.hit_rate * 100)} delta={`Popularidad: ${pct(ev.popularidad.hit_rate * 100)}`} />
        <Kpi label="Reglas de asociación" value={num(rec.reglas_totales)} delta={`de ${num(rec.canastas_entrenamiento)} pedidos (12 meses)`} />
      </div>

      <Card title="Recomendaciones por cliente" sub="Lo que se mostraría al cliente en /pedido/[token] o al vendedor antes de llamar">
        <div className="filters">
          <label>Cliente
            <select value={cli} onChange={(e) => setCli(e.target.value)}>{clientes.map((c) => <option key={c}>{c}</option>)}</select>
          </label>
        </div>
        <div className="grid g2">
          <div>
            <h2 style={{ fontSize: 14 }}>🧾 ¿Olvidaste algo? <span className="muted small">(lo pide siempre y no vino en su último pedido)</span></h2>
            {olv.length ? olv.map((r) => (
              <div className="reco" key={r.ID_Producto}><span>{r.Producto}</span><span className="muted small">en {pct(r.Confianza * 100, 0)} de sus pedidos</span></div>
            )) : <p className="muted small">Su último pedido trae todos sus productos habituales.</p>}
          </div>
          <div>
            <h2 style={{ fontSize: 14 }}>🛒 Clientes como tú también piden <span className="muted small">(FP-Growth)</span></h2>
            {cross.length ? cross.map((r) => (
              <div className="reco" key={r.ID_Producto}><span>{r.Producto}</span><span className="muted small">confianza {pct(r.Confianza * 100, 0)} · lift {num(r.Lift, 1)}</span></div>
            )) : <p className="muted small">Sin reglas que apliquen a su canasta de 90 días.</p>}
          </div>
        </div>
      </Card>

      <Card title="Reglas de asociación más fuertes" sub={`min_support ${rec.parametros.min_support} · min_confidence ${rec.parametros.min_confidence} · lift > 1.2`}>
        <DataTable rows={rec.reglas} columns={[
          { key: 'Si_Pide', label: 'Si el cliente pide…' }, { key: 'Recomendar', label: '…recomendar' },
          { key: 'Soporte', label: 'Soporte', num: true, render: (v) => pct(v * 100) },
          { key: 'Confianza', label: 'Confianza', num: true, render: (v) => pct(v * 100, 0) },
          { key: 'Lift', label: 'Lift', num: true, render: (v) => num(v, 2) }]} />
      </Card>
    </div>
  )
}
