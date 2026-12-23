import { defineConfig } from 'vite'
import tailwind from '@tailwindcss/vite'
export default defineConfig({
  build: {
    rollupOptions: {
      output: {
        manualChunks(id) {
          if (id.includes('/node_modules/zrender/')) return 'renderer'
          if (id.includes('/node_modules/echarts/')) return 'charts'
        },
      },
    },
  },
  plugins: [tailwind()],
  server: { proxy: { '/api': 'http://127.0.0.1:8080' } },
})
