import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// In dev, proxy API and WebSocket calls to the FastAPI service.
export default defineConfig({
  plugins: [react()],
  build: { outDir: "dist" },
  server: {
    proxy: {
      "/api": "http://localhost:8000",
      "/ws": { target: "ws://localhost:8000", ws: true },
    },
  },
});
