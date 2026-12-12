// Links between the two pages. The shop runs on the same machine as the
// control room, on port 3000 unless SHOP_URL told the dev server otherwise
// (vite.config.ts passes its port in), so its address is this page's host
// on that port.

const builtIn = import.meta.env.VITE_SHOP_PORT as string | undefined;

export const SHOP_PORT = builtIn && /^\d+$/.test(builtIn) ? builtIn : "3000";

export function shopPageUrl(loc: Pick<Location, "protocol" | "hostname">, port: string = SHOP_PORT): string {
  return `${loc.protocol}//${loc.hostname}:${port}/`;
}
