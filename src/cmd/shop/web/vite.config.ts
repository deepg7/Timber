import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// In dev, the dashboard talks to the shop backend through this proxy, so
// the API is same-origin as it will be in the built app.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: { "/api": "http://localhost:8080" },
  },
});
