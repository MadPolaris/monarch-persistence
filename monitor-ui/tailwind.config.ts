import type { Config } from "tailwindcss";

const config: Config = {
  darkMode: "class",
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      colors: {
        // Semantic dark observability tokens (exact palette from monarch-monitor-4k-12areas-2026-12-23.html)
        canvas: "#0c0e11",
        "surface-1": "#111317",
        "surface-2": "#1a1c1f",
        "surface-3": "#282a2d",
        "line-1": "#262b31",
        "line-2": "#3d494c",
        "text-primary": "#e2e2e6",
        "text-secondary": "#bcc9cd",
        "text-muted": "#869397",
        ok: "#4edea3",
        "ok-bg": "#062b1d",
        "ok-bd": "#1bbd85",
        err: "#ffb4ab",
        "err-bg": "#3b0a0d",
        "err-bd": "#93000a",
        warn: "#f59e0b",
        "warn-bg": "#331b04",
        "warn-bd": "#b45309",
        info: "#4cd7f6",
        "info-bg": "#042630",
        "info-bd": "#06b6d4",
        bp: "#c0c1ff",
        "bp-bg": "#1a1a52",
        "bp-bd": "#4f46e5",
        "control-amber": "#f59e0b",
        "control-amber-bg": "#451a03",
      },
      borderRadius: {
        DEFAULT: "0.125rem",
        lg: "0.25rem",
        xl: "0.5rem",
        full: "0.75rem",
      },
      fontFamily: {
        sans: ["Inter", "system-ui", "-apple-system", "sans-serif"],
        mono: ["JetBrains Mono", "ui-monospace", "SFMono-Regular", "monospace"],
      },
    },
  },
  plugins: [],
};

export default config;
