// The order app: serves the shop page, the orders API and the load API.
//
//   KEEL_URL=http://127.0.0.1:7070 PORT=3000 DATA_DIR=data/order-flow node dist/app.js
//
// Prints "order-flow app listening on http://HOST:PORT" once the port is
// open (PORT=0 picks a free one).

import { fileURLToPath } from "node:url";
import { KeelClient } from "@keel/sdk";
import { config, envInt } from "./config.js";
import { LoadGenerator } from "./load.js";
import { OrdersLog } from "./orders.js";
import { createApp } from "./server.js";
import { placeOrder } from "./shop.js";

const cfg = config();
const client = new KeelClient({ urls: [cfg.keelUrl] });
const orders = new OrdersLog(cfg.ordersPath);
const load = new LoadGenerator(() => placeOrder(client, orders));
const server = createApp({
  client,
  orders,
  load,
  effectsPath: cfg.effectsPath,
  publicDir: fileURLToPath(new URL("../public", import.meta.url)),
});

server.listen(envInt(process.env, "PORT", 3000), process.env.HOST ?? "127.0.0.1", () => {
  const addr = server.address();
  if (addr !== null && typeof addr === "object") {
    console.log(`order-flow app listening on http://${addr.address}:${addr.port}`);
  }
});

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => {
    void load.stop().then(() => server.close(() => process.exit(0)));
  });
}
