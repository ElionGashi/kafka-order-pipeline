import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

// In dev, Vite serves the UI on :5173 and forwards /api (including the SSE
// stream) to FastAPI on :8000. In "prod", FastAPI serves the built dist/ itself.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: { '/api': 'http://127.0.0.1:8000' },
  },
})
