import React, { useMemo, useState } from 'react'
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { AXIS, Card, DataTable, Kpi, RiskBadge, Tip } from '../ui.jsx'
import { hnl, int, num, pct } from '../format.js'

const NOMBRES = {
  recencia: 'Días desde el último pedido', frec_30: 'Pedidos últimos 30 días', frec_90: 'Pedidos últimos 90 días',
  frec_180: 'Pedidos últimos 180 días', monto_90: 'Monto últimos 90 días', intervalo_medio: 'Intervalo habitual entre pedidos',
  intervalo_std: 'Variabilidad del intervalo', ratio_recencia: 'Recencia ÷ intervalo habitual', tendencia: 'Tendencia (30d vs 90d)',
  pct_app: '% pedidos por App', variedad_90: 'Productos distintos (90d)', antiguedad: 'Antigüedad como cliente', pedidos_totales: 'Pedidos históricos',
}

export default function Riesgo({ data }) {
  const rk = data.riesgo_abandono
  const [nivel, setNivel] = useState('ALTO+MEDIO')
  const [vend, setVend] = useState('Todos')
  const vendedores = useMemo(() => ['Todos', ...new Set(rk.clientes.map((c) => c.Vendedor))], [rk])
  const filas = rk.clientes
    .filter((c) => (nivel === 'Todos' ? true : nivel === 'ALTO+MEDIO' ? c.Nivel_Riesgo !== 'BAJO' : c.Nivel_Riesgo === nivel))
    .filter((c) => vend === 'Todos' || c.Vendedor === vend)
  const r = Object.fromEntries(rk.resumen.map((x) => [x.Nivel_Riesgo, x]))
  const elegido = rk.metricas.find((m) => m.modelo === rk.modelo_elegido)
  const regla = rk.metricas[0]
  const imp = rk.importancia_variables.slice(0, 8).map((d) => ({ ...d, nombre: NOMBRES[d.variable] || d.variable, pct: d.importancia * 100 }))

  return (
    <div className="grid">
      <div className="grid g4">
        <Kpi label="▲ Riesgo ALTO" value={int(r.ALTO?.Clientes || 0)} delta={`≈ ${hnl(r.ALTO?.Valor_Mensual_En_Riesgo_HNL || 0)} / mes en juego`} />
        <Kpi label="● Riesgo MEDIO" value={int(r.MEDIO?.Clientes || 0)} delta={`≈ ${hnl(r.MEDIO?.Valor_Mensual_En_Riesgo_HNL || 0)} / mes en juego`} />
        <Kpi label="▼ Riesgo BAJO" value={int(r.BAJO?.Clientes || 0)} />
        {elegido && regla
          ? <Kpi label={`Precisión del modelo (${rk.modelo_elegido})`} value={`AUC ${num(elegido.auc_roc, 2)}`}
                 delta={`vs ${num(regla.auc_roc, 2)} de la regla simple de recencia`} up />
          : <Kpi label="Método usado" value="Regla de negocio"
                 delta="Aún no hay historia suficiente para entrenar el modelo" />}
      </div>

      <Card title="Lista de llamadas para vendedores" sub={rk.pregunta + ' Ordenado por valor en riesgo (monto mensual × probabilidad).'}>
        <div className="filters">
          <label>Nivel
            <select value={nivel} onChange={(e) => setNivel(e.target.value)}>
              {['ALTO+MEDIO', 'ALTO', 'MEDIO', 'BAJO', 'Todos'].map((n) => <option key={n}>{n}</option>)}
            </select>
          </label>
          <label>Vendedor
            <select value={vend} onChange={(e) => setVend(e.target.value)}>{vendedores.map((v) => <option key={v}>{v}</option>)}</select>
          </label>
          <span className="muted small">{filas.length} clientes</span>
        </div>
        <DataTable rows={filas} columns={[
          { key: 'Nombre_Cliente', label: 'Cliente' }, { key: 'Departamento', label: 'Depto.' }, { key: 'Vendedor', label: 'Vendedor' },
          { key: 'Nivel_Riesgo', label: 'Riesgo', render: (v) => <RiskBadge nivel={v} /> },
          { key: 'Prob_Inactividad', label: 'Probabilidad', num: true, render: (v) => pct(v * 100, 0) },
          { key: 'Dias_Sin_Pedir', label: 'Días sin pedir', num: true },
          { key: 'Intervalo_Habitual_Dias', label: 'Pide cada (días)', num: true, render: (v) => num(v, 1) },
          { key: 'Monto_90d_HNL', label: 'Compró 90d', num: true, render: (v) => hnl(v) },
          { key: 'Valor_En_Riesgo_HNL', label: 'Valor en riesgo', num: true, render: (v) => hnl(v) }]} />
      </Card>

      <div className="grid g2">
        <Card title="¿Qué variables pesan más?" sub={`Importancia en el modelo ${rk.modelo_elegido}`}>
          <ResponsiveContainer width="100%" height={260}>
            <BarChart data={imp} layout="vertical" margin={{ left: 8, right: 16 }} barCategoryGap={4}>
              <CartesianGrid stroke="var(--grid)" horizontal={false} />
              <XAxis type="number" {...AXIS} tickFormatter={(v) => `${v.toFixed(0)}%`} />
              <YAxis type="category" dataKey="nombre" {...AXIS} width={190} />
              <Tooltip cursor={{ fill: 'var(--grid)', opacity: 0.5 }} content={<Tip fmt={(v) => pct(v)} />} />
              <Bar isAnimationActive={false} dataKey="pct" name="Importancia" fill="var(--s1)" radius={[0, 4, 4, 0]} />
            </BarChart>
          </ResponsiveContainer>
        </Card>
        <Card title="Comparación de modelos" sub={`Prueba temporal: snapshots desde ${rk.prueba.snapshots_desde} (${int(rk.prueba.filas)} casos, ${pct(rk.prueba.tasa_positivos * 100)} se inactivaron).`}>
          <DataTable rows={rk.metricas} columns={[
            { key: 'modelo', label: 'Modelo' }, { key: 'auc_roc', label: 'AUC-ROC', num: true, render: (v) => num(v, 3) },
            { key: 'auc_pr', label: 'AUC-PR', num: true, render: (v) => num(v, 3) },
            { key: 'precision_top20', label: 'Precisión top 20%', num: true, render: (v) => pct(v * 100) },
            { key: 'f1', label: 'F1', num: true, render: (v) => num(v, 3) }]} />
          <p className="small muted">Precisión top 20% = de cada 10 clientes que el modelo marca como más riesgosos, cuántos realmente dejaron de pedir. Una lista aleatoria acertaría {pct(rk.prueba.tasa_positivos * 100, 0)}.</p>
        </Card>
      </div>
    </div>
  )
}
