#!/usr/bin/env node
// One command to bring the public demo back: wake this repository's
// codespace, start the demo in it (scripts/codespace-demo.sh), make the
// control room's port public, and wait until the link answers.
//
//   npm run wake
//
// A codespace shuts down after its idle timeout (30 min by default), and
// visitors loading the forwarded port do not count as activity, so the
// link goes dead until someone wakes it. Needs the GitHub CLI, logged in
// with the codespace scope (gh auth refresh -h github.com -s codespace).

import { execFileSync } from "node:child_process";

const PORT = 5173;
const READY_TIMEOUT_MS = 5 * 60 * 1000;

function gh(args) {
  return execFileSync("gh", args, { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();
}

function ghJson(args) {
  return JSON.parse(gh(args));
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const repo = gh(["repo", "view", "--json", "nameWithOwner", "-q", ".nameWithOwner"]);
const spaces = ghJson(["codespace", "list", "--repo", repo, "--json", "name,state"]);
if (spaces.length === 0) {
  console.error(`No codespace for ${repo}. Create one first:`);
  console.error(`  gh codespace create -R ${repo} -b main -m basicLinux32gb`);
  process.exit(1);
}
const { name, state } = spaces[0];
console.log(`codespace ${name} (${state})`);

// gh codespace ssh starts a stopped codespace and waits for it.
console.log("waking it and starting the demo…");
try {
  // Pull main first (the demo rebuilds everything when it starts), so the
  // codespace runs what is on GitHub and has the start script itself.
  const dir = `/workspaces/${repo.split("/")[1]}`;
  const cmd = `cd ${dir} && (git pull --ff-only -q || true) && bash scripts/codespace-demo.sh`;
  const out = gh(["codespace", "ssh", "-c", name, "--", cmd]);
  if (out) console.log(out);
} catch (err) {
  // The SSH session can close with status 255 after the demo has started
  // in the background; whether the link answers below is what counts.
  const out = `${err.stdout ?? ""}`.trim();
  if (out) console.log(out);
}

// The port is forwarded once something listens on it; until then making it
// public can fail, so retry while waiting for the link to answer.
const deadline = Date.now() + READY_TIMEOUT_MS;
let url = "";
let shown = false;
while (Date.now() < deadline) {
  try {
    gh(["codespace", "ports", "visibility", `${PORT}:public`, "-c", name]);
    const port = ghJson(["codespace", "ports", "-c", name, "--json", "sourcePort,browseUrl"]).find((p) => p.sourcePort === PORT);
    url = port?.browseUrl ?? url;
  } catch {
    // not forwarded yet
  }
  if (url) {
    if (!shown) {
      console.log(`waiting for ${url} (the first start builds everything, about a minute)…`);
      shown = true;
    }
    try {
      const res = await fetch(`${url}/v1/cluster`, { signal: AbortSignal.timeout(10_000) });
      if (res.ok) {
        const c = await res.json();
        console.log(`\nKeel is up: ${url}`);
        console.log(`leader ${c.leader ?? "none yet"}, term ${c.term}`);
        process.exit(0);
      }
    } catch {
      // not answering yet
    }
  }
  await sleep(5000);
}
console.error(`The demo did not answer within ${READY_TIMEOUT_MS / 60000} minutes.`);
console.error(`Look at its log: gh codespace ssh -c ${name} -- tail -50 /tmp/demo.log`);
process.exit(1);
