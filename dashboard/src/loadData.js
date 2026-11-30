// En la app real de Diprocar esto se reemplaza por un fetch a /api/analytics
// (ver CLAUDE_CODE_PROMPT.md). Aquí lee el JSON que genera el pipeline PySpark.
// En `npm run build:single` el alias "@inline-data" apunta al JSON y queda embebido.
import inline from '@inline-data'

export async function loadData() {
  if (inline) return inline
  const res = await fetch(`${import.meta.env.BASE_URL}data/dashboard.json`)
  if (!res.ok) throw new Error(`No se pudo cargar dashboard.json (${res.status})`)
  return res.json()
}
