import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";
import path from "path";

export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: {
    alias: {
      "@": path.resolve(__dirname, "./src"),
    },
  },
  build: {
    outDir: "../internal/ui/dist",
    emptyOutDir: true,
  },
  server: {
    proxy: {
      // clavesa ui listens on 127.0.0.1 only; dial it there, not at
      // localhost, which may resolve to ::1 first.
      "/api": "http://127.0.0.1:8080",
    },
  },
});
