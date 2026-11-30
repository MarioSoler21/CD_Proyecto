import React from 'react'
import { Bar, BarChart, CartesianGrid, Line, LineChart, ReferenceArea, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { AXIS, Card, DataTable, GRID, Kpi, Tip, useTableToggle } from '../ui.jsx'
import { hnl, int, pct, shortDate } from '../format.js'

export default function Resumen({ data }) {
  const { eda, calidad_datos: cal, segmentacion: seg, riesgo_abandono: rk } = data
  const k = eda.kpis
  const [tablaMes, btnMes] = useTableToggle()
  const vip = seg.segmentos.find((s) => s.Segmento.includes('VIP'))
  const alto = rk.resumen.find((r) => r.Nivel_Riesgo === 'ALTO')
  const inicioReal = Object.keys(cal.por_origen).length ? '2026-07' : null

  return (
    <div className="grid">
      <div className="grid g4">
        <Kpi label="Ventas estimadas (12 meses)" value={hnl(k.ventas_12m_hnl)}
             delta={`${k.crec_ventas_vs_12m_previos_pct > 0 ? '+' : ''}${pct(k.crec_ventas_vs_12m_previos_pct)} vs 12 meses previos`}
             up={k.crec_ventas_vs_12m_previos_pct > 0} />
        <Kpi label="Pedidos (12 meses)" value={int(k.pedidos_12m)} delta={`Ticket promedio ${hnl(k.ticket_promedio_hnl)}`} />
        <Kpi label="Clientes activos (90 días)" value={int(k.clientes_activos_90d)} delta={`${int(k.clientes_12m)} compraron en 12 meses`} />
        <Kpi label="Entregas en ≤ 24 h" value={pct(k.pct_entrega_24h)} delta={`Pedidos por App en nov-2026: ${pct(k.pct_pedidos_app_nov_2026)}`} />
      </div>

      <Card title="Ventas estimadas por mes" sub="Zona sombreada = datos reales exportados de la app; antes es historia simulada a partir de sus patrones." right={btnMes}>
        {tablaMes ? (
          <DataTable rows={eda.mensual} columns={[
            { key: 'mes', label: 'Mes' }, { key: 'ventas_hnl', label: 'Ventas (L)', num: true, render: (v) => hnl(v, false) },
            { key: 'pedidos', label: 'Pedidos', num: true, render: int }, { key: 'clientes', label: 'Clientes', num: true },
            { key: 'pedidos_app', label: 'Pedidos App', num: true }]} />
        ) : (
          <ResponsiveContainer width="100%" height={280}>
            <LineChart data={eda.mensual} margin={{ top: 8, right: 16, left: 8, bottom: 0 }}>
              <CartesianGrid {...GRID} />
              {inicioReal && <ReferenceArea x1="2026-07" x2={eda.mensual.at(-1).mes} fill="var(--band)" fillOpacity={0.35} />}
              <XAxis dataKey="mes" {...AXIS} tickFormatter={shortDate} minTickGap={24} />
              <YAxis {...AXIS} axisLine={false} tickFormatter={(v) => hnl(v)} width={70} />
              <Tooltip content={<Tip fmt={(v) => hnl(v)} labelFmt={shortDate} />} />
              <Line isAnimationActive={false} dataKey="ventas_hnl" name="Ventas" stroke="var(--s1)" strokeWidth={2} dot={false} activeDot={{ r: 5 }} />
            </LineChart>
          </ResponsiveContainer>
        )}
        <p className="small muted" style={{ margin: '6px 0 0' }}>
          Sep–oct 2026 cae porque hubo {cal.periodos_sin_registro.map((p) => `${p.dias} días (${p.desde} → ${p.hasta})`).join(', ')} sin ningún pedido registrado en el sistema.
        </p>
      </Card>

      <div className="grid g2">
        <Card title="Ventas por categoría" sub="Últimos 12 meses">
          <ResponsiveContainer width="100%" height={240}>
            <BarChart data={eda.por_categoria} layout="vertical" margin={{ left: 8, right: 16 }} barCategoryGap={6}>
              <CartesianGrid stroke="var(--grid)" horizontal={false} />
              <XAxis type="number" {...AXIS} tickFormatter={(v) => hnl(v)} />
              <YAxis type="category" dataKey="Categoria" {...AXIS} width={120} />
              <Tooltip cursor={{ fill: 'var(--grid)', opacity: 0.5 }} content={<Tip fmt={(v) => hnl(v)} />} />
              <Bar isAnimationActive={false} dataKey="ventas_hnl" name="Ventas" fill="var(--s1)" radius={[0, 4, 4, 0]} />
            </BarChart>
          </ResponsiveContainer>
        </Card>
        <Card title="Ventas por departamento" sub="Últimos 12 meses">
          <ResponsiveContainer width="100%" height={240}>
            <BarChart data={eda.por_departamento.slice(0, 10)} layout="vertical" margin={{ left: 8, right: 16 }} barCategoryGap={4}>
              <CartesianGrid stroke="var(--grid)" horizontal={false} />
              <XAxis type="number" {...AXIS} tickFormatter={(v) => hnl(v)} />
              <YAxis type="category" dataKey="Departamento" {...AXIS} width={130} />
              <Tooltip cursor={{ fill: 'var(--grid)', opacity: 0.5 }} content={<Tip fmt={(v) => hnl(v)} />} />
              <Bar isAnimationActive={false} dataKey="ventas_hnl" name="Ventas" fill="var(--s1)" radius={[0, 4, 4, 0]} />
            </BarChart>
          </ResponsiveContainer>
        </Card>
      </div>

      <div className="grid g2">
        <Card title="Hallazgos clave">
          <ul className="insight">
            <li><b>Concentración:</b> el {pct(eda.pareto_pct_clientes_80_ventas)} de los clientes genera el 80% de las ventas. {vip && <>Los {vip.Clientes} clientes VIP aportan el {pct(vip.Pct_Ingreso)} del ingreso.</>}</li>
            {alto && <li><b>Riesgo:</b> {alto.Clientes} clientes activos tienen riesgo ALTO de no volver a pedir en 45 días (≈ {hnl(alto.Valor_Mensual_En_Riesgo_HNL)} mensuales en juego).</li>}
            <li><b>Operación:</b> {pct(k.pct_entrega_24h)} de los pedidos se entrega en ≤ 24 h; lead time promedio {k.lead_time_promedio_dias} días.</li>
            <li><b>Digitalización:</b> solo {pct(k.pct_pedidos_app_nov_2026)} de los pedidos de noviembre entraron por la App; el resto se captura manualmente.</li>
            <li><b>Calidad de datos:</b> {int(cal.estado_nulos)} líneas sin estado, {int(cal.propietario_nulos)} sin propietario y {cal.departamento_variantes_originales} formas distintas de escribir el departamento (corregidas en el ETL).</li>
          </ul>
        </Card>
        <Card title="Top clientes" sub="Últimos 12 meses">
          <DataTable max={260} rows={eda.top_clientes} columns={[
            { key: 'Nombre_Cliente', label: 'Cliente' }, { key: 'Departamento', label: 'Depto.' },
            { key: 'pedidos', label: 'Pedidos', num: true }, { key: 'ventas_hnl', label: 'Ventas', num: true, render: (v) => hnl(v) }]} />
        </Card>
      </div>
    </div>
  )
}
