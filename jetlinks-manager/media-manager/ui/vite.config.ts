import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

export default defineConfig({
  base: '/media-ui/',
  plugins: [vue()],
  // Publish the existing authenticated MSE player as a same-origin browser module.
  // The video gateway remains usable without loading any analytics code.
  build: {
    rollupOptions: {
      input: { index: 'index.html', playback: 'src/player.ts' },
      preserveEntrySignatures: 'strict',
      output: {
        entryFileNames: chunk => chunk.name === 'playback' ? 'playback.js' : 'assets/[name]-[hash].js',
      },
    },
  },
})
