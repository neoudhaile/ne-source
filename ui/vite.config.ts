/// <reference types="vitest" />
import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  server: {
    // Bind dual-stack so both http://localhost:5173 and http://127.0.0.1:5173
    // work regardless of how the browser resolves `localhost`. Vite's default
    // (`localhost`) sometimes resolves IPv6-only on macOS, leaving v4 refused.
    host: '0.0.0.0',
    proxy: {
      '/api': 'http://127.0.0.1:8000',
      '/ws': { target: 'ws://127.0.0.1:8000', ws: true },
    },
  },
  test: {
    environment: 'happy-dom',
    setupFiles: './src/test/setup.ts',
    // globals: true lets @testing-library/react register its auto-cleanup
    // hook so renders don't leak across tests. Test files still import
    // describe/it/expect/vi explicitly for clarity.
    globals: true,
    css: false,
  },
})
