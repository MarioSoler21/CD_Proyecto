import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import { viteSingleFile } from 'vite-plugin-singlefile'
import { fileURLToPath } from 'node:url'

const p = (rel) => fileURLToPath(new URL(rel, import.meta.url))

// `npm run build`        → build normal (lee public/data/dashboard.json con fetch)
// `npm run build:single` → un solo index.html con los datos embebidos (para demo / compartir)
export default defineConfig(({ mode }) => ({
  plugins: [react(), ...(mode === 'single' ? [viteSingleFile()] : [])],
  resolve: {
    alias: { '@inline-data': mode === 'single' ? p('./public/data/dashboard.json') : p('./src/noData.js') },
  },
  build: { outDir: mode === 'single' ? 'dist-single' : 'dist', copyPublicDir: mode !== 'single' },
}))
