import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react()],
  // recharts alone is ~600 kB; the page is served from the cluster, so one chunk is fine.
  build: { outDir: "../internal/web/dist", emptyOutDir: true, chunkSizeWarningLimit: 1000 },
  server: { proxy: { "/api": "http://localhost:8080" } },
});
