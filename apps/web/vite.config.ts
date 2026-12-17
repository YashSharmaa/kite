import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

const api = process.env.KITE_API_URL ?? "http://127.0.0.1:8090";
const proxied = ["/v1", "/sign-in", "/.well-known", "/healthz"];

export default defineConfig({
  plugins: [react()],
  server: { host: "127.0.0.1", port: 5173, strictPort: true, proxy: Object.fromEntries(proxied.map((p) => [p, api])) },
  preview: { host: "127.0.0.1", port: 4173, proxy: Object.fromEntries(proxied.map((p) => [p, api])) },
  build: { target: "es2024", sourcemap: true },
  test: { environment: "happy-dom", include: ["src/**/*.test.{ts,tsx}"] },
});
