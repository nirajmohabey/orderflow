import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
export default defineConfig({
  plugins: [react()],
  server: {
    host: "127.0.0.1",
    port: 5174,
    proxy: {
      "/v1": "http://127.0.0.1:8010",
      "/health": "http://127.0.0.1:8010",
    },
  },
  build: {
    outDir: "dist",
    sourcemap: false,
    rolldownOptions: { input: ["index.html", "lakehouse/index.html"] },
  },
});
