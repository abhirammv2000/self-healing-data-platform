/// <reference types="vitest/config" />
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// The control plane has no CORS setup, so the console calls /api on its own origin and Vite
// forwards it. Set API_TARGET to point at a control plane that is not on localhost:8000.
const target = process.env.API_TARGET ?? "http://localhost:8000";
const proxy = {
  "/api": { target, changeOrigin: true, rewrite: (path: string) => path.replace(/^\/api/, "") },
};

export default defineConfig({
  plugins: [react()],
  server: { port: 5173, proxy },
  preview: { port: 4173, proxy },
  test: {
    environment: "jsdom",
    setupFiles: ["./src/test-setup.ts"],
  },
});
