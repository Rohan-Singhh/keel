#!/usr/bin/env node
// The one-node demo: builds keeld and the order app, then starts
//
//   keeld            http://127.0.0.1:7070   data in data/demo-one/node1
//   order-flow app   http://127.0.0.1:3000   (shop page + load API)
//   order workers    (no port)
//   dashboard        http://127.0.0.1:5173   (Vite dev server)
//
// and stops all four on Ctrl-C, or as soon as one of them exits.
//
//   npm run demo:one
//
// Plain Node, no shell: every program is spawned directly (the Go binary,
// or `node <script>`), so killing a child kills that program on Windows
// too, with no grandchildren left behind. Ports can be changed with
// KEEL_PORT, SHOP_PORT and DASHBOARD_PORT.
//
// Parent watch: the script stops if the process that started it goes away
// (on Windows a killed parent sends no signal, so it checks once a second).
// Under `npm run demo:one` that parent is the shell npm started (cmd.exe on
// Windows, sh elsewhere), not npm itself: killing npm outright may leave
// that shell, and so this script, running. Ctrl-C reaches all of them.
// Run `node scripts/demo-one.mjs` directly to have the watch follow your
// terminal.

import { execFileSync, spawn } from "node:child_process";
import { existsSync, mkdirSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const keelPort = process.env.KEEL_PORT ?? "7070";
const shopPort = process.env.SHOP_PORT ?? "3000";
const dashboardPort = process.env.DASHBOARD_PORT ?? "5173";
const keelUrl = `http://127.0.0.1:${keelPort}`;
const shopUrl = `http://127.0.0.1:${shopPort}`;
const dataDir = join(root, "data", "demo-one");

function goBinary() {
  if (process.env.GO) return process.env.GO;
  const windowsDefault = "C:/Program Files/Go/bin/go.exe";
  if (process.platform === "win32" && existsSync(windowsDefault)) return windowsDefault;
  return "go";
}

// 1. Build. keeld with go build; the SDK and the app with tsc.
const keeld = join(root, "bin", process.platform === "win32" ? "keeld.exe" : "keeld");
const tsc = join(root, "node_modules", "typescript", "bin", "tsc");
console.log("building keeld, the SDK and the order app…");
mkdirSync(dirname(keeld), { recursive: true });
execFileSync(goBinary(), ["build", "-o", keeld, "./cmd/keeld"], { cwd: join(root, "engine"), stdio: "inherit" });
execFileSync(process.execPath, [tsc, "-p", "sdk-ts/tsconfig.build.json"], { cwd: root, stdio: "inherit" });
execFileSync(process.execPath, [tsc, "-p", "examples/order-flow/tsconfig.build.json"], { cwd: root, stdio: "inherit" });

// 2. Start, in dependency order, each once the one before says it is ready.
const children = [];
let stopping = false;

/** Starts a program, prefixes its output with its name, resolves once `ready` shows up. */
function start(name, cmd, args, { cwd = root, env = {}, ready }) {
  return new Promise((resolve, reject) => {
    // Review fix (stage 4): Ctrl-C while the previous child printed its
    // ready line must not start one more child after stopAll looked.
    if (stopping) return reject(new Error("stopping"));
    const child = spawn(cmd, args, { cwd, env: { ...process.env, ...env }, stdio: ["ignore", "pipe", "pipe"] });
    children.push({ name, child });
    let seen = "";
    let isReady = false;
    const relay = (chunk) => {
      const text = chunk.toString();
      for (const line of text.split(/\r?\n/)) if (line.trim() !== "") console.log(`[${name}] ${line}`);
      if (!isReady) {
        seen += text;
        if (ready.test(seen.replace(/\x1b\[[0-9;]*m/g, ""))) {
          isReady = true;
          resolve();
        }
      }
    };
    child.stdout.on("data", relay);
    child.stderr.on("data", relay);
    child.on("error", reject);
    child.on("exit", (code) => {
      if (!isReady) reject(new Error(`${name} exited (${code}) before it was ready`));
      else if (!stopping) {
        console.log(`[${name}] exited (${code}); stopping the rest.`);
        void stopAll(1);
      }
    });
  });
}

const running = (child) => child.exitCode === null && child.signalCode === null;

/**
 * Kills every child (newest first) and waits until each has exited. Loops
 * until none is left running, so a child spawned while it was stopping the
 * others is stopped too.
 */
async function stopAll(code) {
  if (stopping) return;
  stopping = true;
  for (let left = children.filter((c) => running(c.child)); left.length > 0; left = children.filter((c) => running(c.child))) {
    for (const { child } of left.toReversed()) {
      if (!running(child)) continue;
      const exited = new Promise((r) => child.once("exit", r));
      child.kill(); // SIGTERM; TerminateProcess on Windows
      await exited;
    }
  }
  process.exit(code);
}

for (const signal of ["SIGINT", "SIGTERM"]) process.once(signal, () => void stopAll(0));

// If whatever started this script is killed outright (on Windows a killed
// parent sends no signal), stop too, rather than leave four programs
// holding the ports. process.kill(pid, 0) only checks the pid exists.
// EPERM means the process exists but we may not signal it: alive. Only
// ESRCH (no such process) means it is gone (review fix, stage 4).
const parent = process.ppid;
setInterval(() => {
  try {
    process.kill(parent, 0);
  } catch (err) {
    if (err.code === "ESRCH") void stopAll(0);
  }
}, 1000).unref();

const appEnv = { KEEL_URL: keelUrl, PORT: shopPort, DATA_DIR: join(dataDir, "order-flow"), PARENT_PID: String(process.pid) };
try {
  await start("keeld", keeld, ["-addr", `127.0.0.1:${keelPort}`, "-data", join(dataDir, "node1")], { ready: /keeld listening on/ });
  await start("app", process.execPath, [join(root, "examples/order-flow/dist/app.js")], { env: appEnv, ready: /listening on/ });
  await start("workers", process.execPath, [join(root, "examples/order-flow/dist/workers.js")], { env: appEnv, ready: /workers running/ });
  await start("dashboard", process.execPath, [join(root, "node_modules/vite/bin/vite.js")], {
    cwd: join(root, "dashboard"),
    env: { KEEL_URL: keelUrl, SHOP_URL: shopUrl, DASHBOARD_PORT: dashboardPort },
    ready: /ready in/,
  });
  console.log(`
Control room: http://127.0.0.1:${dashboardPort}
Shop:         ${shopUrl}
Press Ctrl-C to stop keeld, the app, the workers and the dashboard.
`);
} catch (err) {
  if (!stopping) console.error(`demo:one: ${err.message}`);
  await stopAll(1);
}
