const nf = new Intl.NumberFormat('es-HN')
export const num = (v, d = 0) => (v == null ? '—' : new Intl.NumberFormat('es-HN', { maximumFractionDigits: d, minimumFractionDigits: d }).format(v))
export const int = (v) => (v == null ? '—' : nf.format(Math.round(v)))
export const pct = (v, d = 1) => (v == null ? '—' : `${num(v, d)}%`)
export function hnl(v, compact = true) {
  if (v == null) return '—'
  if (!compact) return `L ${num(v, 0)}`
  const a = Math.abs(v)
  if (a >= 1e6) return `L ${num(v / 1e6, 1)} M`
  if (a >= 1e3) return `L ${num(v / 1e3, 0)} mil`
  return `L ${num(v, 0)}`
}
export const shortDate = (s) => {
  const [y, m, d] = s.split('-')
  const meses = ['ene', 'feb', 'mar', 'abr', 'may', 'jun', 'jul', 'ago', 'sep', 'oct', 'nov', 'dic']
  return d ? `${+d} ${meses[+m - 1]} ${y.slice(2)}` : `${meses[+m - 1]} ${y.slice(2)}`
}
