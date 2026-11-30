import React, { useEffect, useState } from 'react'
import { loadData } from './loadData.js'
import Resumen from './views/Resumen.jsx'
import Pronostico from './views/Pronostico.jsx'
import Riesgo from './views/Riesgo.jsx'
import Segmentos from './views/Segmentos.jsx'
import Recomendaciones from './views/Recomendaciones.jsx'
import Calidad from './views/Calidad.jsx'

const TABS = [
  ['resumen', 'Resumen', Resumen],
  ['pronostico', 'Pronóstico e inventario', Pronostico],
  ['riesgo', 'Clientes en riesgo', Riesgo],
  ['segmentos', 'Segmentos', Segmentos],
  ['recomendaciones', 'Recomendaciones', Recomendaciones],
  ['calidad', 'Calidad de datos', Calidad],
]

export default function App() {
  const [data, setData] = useState(null)
  const [error, setError] = useState(null)
  const [tab, setTab] = useState(() => (typeof location !== 'undefined' && location.hash.slice(1)) || 'resumen')

  useEffect(() => { loadData().then(setData).catch((e) => setError(e.message)) }, [])
  useEffect(() => { try { history.replaceState(null, '', `#${tab}`) } catch { /* sandbox */ } }, [tab])

  if (error) return <div className="app"><p>⚠️ {error}</p></div>
  if (!data) return <div className="app"><p className="muted">Cargando datos…</p></div>
  const View = (TABS.find((t) => t[0] === tab) || TABS[0])[2]

  return (
    <div className="app">
      <header className="top">
        <div>
          <h1>Diprocar Insights</h1>
          <p>Inteligencia comercial para la plataforma de pedidos B2B · Ciencia de Datos II</p>
        </div>
        <p className="small">Corte: {data.eda.kpis.fecha_corte} · generado {data.generado_en.replace('T', ' ')}</p>
      </header>
      <div className="notice">
        <b>Sobre los datos:</b> jul–nov 2026 son pedidos reales de la app; dic 2023 – jul 2026 es historia <b>simulada</b> a partir de esos patrones
        para tener 3 años. Los montos usan <b>precios estimados</b> (el export no trae precios).
      </div>
      <nav className="tabs" role="tablist">
        {TABS.map(([id, label]) => (
          <button key={id} role="tab" aria-selected={tab === id} onClick={() => setTab(id)}>{label}</button>
        ))}
      </nav>
      <View data={data} />
    </div>
  )
}
