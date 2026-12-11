#!/usr/bin/env node
// The three-node demo: builds keellab, then runs `keellab demo`, which
// builds keeld, the SDK, the order app and the control room, and starts
//
//   n1, n2, n3       http://127.0.0.1:7070-7072   data in data/lab/n1..n3
//   order-flow app   http://127.0.0.1:3000        (shop page + load API)
//   order workers    (no port), pointed at all three nodes
//   control room     http://127.0.0.1:5173        (served by keellab)
//
//   npm run demo                 (add -- -fresh to start from empty data)
//
// keellab supervises everything and stops it all on Ctrl-C. This script
// only builds it and stays in front: it forwards Ctrl-C, exits with
// keellab, and stops keellab if whatever started this script goes away
// (on Windows a killed parent sends no signal). keellab in turn watches
// this script's process, and every child keellab starts watches keellab.
// Under `npm run demo` the parent here is the shell npm started; see
// scripts/demo-one.mjs for what that means when npm itself is killed.

import { execFileSync, spawn } from "node:child_process";
import { existsSync, mkdirSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");

function goBinary() {
  if (process.env.GO) return process.env.GO;
  const windowsDefault = "C:/Program Files/Go/bin/go.exe";
  if (process.platform === "win32" && existsSync(windowsDefault)) return windowsDefault;
  return "go";
}

const keellab = join(root, "bin", process.platform === "win32" ? "keellab.exe" : "keellab");
console.log("building keellab…");
mkdirSync(dirname(keellab), { recursive: true });
execFileSync(goBinary(), ["build", "-o", keellab, "./cmd/keellab"], { cwd: join(root, "engine"), stdio: "inherit" });

const child = spawn(keellab, ["demo", "-root", root, ...process.argv.slice(2)], { stdio: "inherit" });
child.on("exit", (code, signal) => process.exit(code ?? (signal ? 1 : 0)));

// Ctrl-C reaches keellab directly (same console); SIGTERM is forwarded.
// keellab then stops every child before it exits, and so do we.
const forward = () => {
  if (child.exitCode === null) child.kill("SIGTERM");
};
process.on("SIGINT", () => {}); // keellab got it too; wait for it to finish
process.on("SIGTERM", forward);

// Parent watch: EPERM means alive; only ESRCH means gone (stage 4 review).
const parent = process.ppid;
setInterval(() => {
  try {
    process.kill(parent, 0);
  } catch (err) {
    if (err.code === "ESRCH") forward();
  }
}, 1000).unref();
