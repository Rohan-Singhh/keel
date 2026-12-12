// Dev server for the control room. The page only ever calls its own origin;
// this proxy forwards to the real servers, so there is no CORS to set up.
//
//   /v1/*    -> keeld          (KEEL_URL, default http://127.0.0.1:7070)
//   /shop/*  -> order-flow app (SHOP_URL, default http://127.0.0.1:3000), "/shop" removed
//
// The top bar's Shop link goes to SHOP_URL's port on the page's own host.
//
// In stage 5 keellab serves the built page and does the same forwarding.

import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const keel = process.env.KEEL_URL ?? "http://127.0.0.1:7070";
const shop = process.env.SHOP_URL ?? "http://127.0.0.1:3000";

export default defineConfig({
  plugins: [react()],
  // The top bar links to the shop page itself (not through the proxy: its
  // own assets live at its root), so the page needs the shop's port.
  define: { "import.meta.env.VITE_SHOP_PORT": JSON.stringify(new URL(shop).port || "80") },
  server: {
    host: "127.0.0.1",
    port: Number(process.env.DASHBOARD_PORT ?? 5173),
    strictPort: true, // a second dashboard should fail loudly, not move to another port
    proxy: {
      "/v1": { target: keel, changeOrigin: true },
      "/shop": { target: shop, changeOrigin: true, rewrite: (path) => path.replace(/^\/shop/, "") },
    },
  },
});
