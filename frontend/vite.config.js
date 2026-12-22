import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'
import { fileURLToPath } from 'node:url'
import { dirname, resolve } from 'node:path'

const root = dirname(fileURLToPath(import.meta.url))

export default defineConfig(({ command }) => ({
  plugins: [react()],
  base: command === 'build' ? '/static/' : '/',
  server: {
    proxy: { '/api': 'http://127.0.0.1:8501' },
  },
  build: {
    outDir: resolve(root, '../src/agentic_bi/web_static'),
    emptyOutDir: true,
  },
}))
