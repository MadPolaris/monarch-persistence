import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

const readSideTarget = process.env["VITE_MONARCH_READSIDE_BASE_URL"] ?? "http://127.0.0.1:8082";
const controlPlaneTarget = process.env["VITE_MONARCH_CONTROL_PLANE_BASE_URL"] ?? "http://127.0.0.1:8081";

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      "/monitor": {
        target: readSideTarget,
        changeOrigin: true,
      },
      "/control": {
        target: controlPlaneTarget,
        changeOrigin: true,
      },
    },
  },
});
