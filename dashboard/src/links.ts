// Links between the two pages. The shop runs on the same machine as the
// control room, on port 3000 unless SHOP_URL told the dev server otherwise
// (vite.config.ts passes its port in), so its address is this page's host
// on that port. On the public demo only keellab's port is reachable, and
// the shop is keellab's /shop/ proxy instead.

const builtIn = import.meta.env.VITE_SHOP_PORT as string | undefined;

export const SHOP_PORT = builtIn && /^\d+$/.test(builtIn) ? builtIn : "3000";

export function shopPageUrl(loc: Pick<Location, "protocol" | "hostname">, port: string = SHOP_PORT, publicDemo = false): string {
  if (publicDemo) return "/shop/";
  return `${loc.protocol}//${loc.hostname}:${port}/`;
}
