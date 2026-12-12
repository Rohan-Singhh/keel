#!/usr/bin/env bash
# Runs inside the codespace (scripts/wake.mjs calls it over gh codespace ssh):
# start the public demo unless it is already up. The demo is started in its
# own session with setsid + nohup so it keeps running after the SSH session
# that started it closes. Output goes to /tmp/demo.log.
set -euo pipefail
cd "$(dirname "$0")/.."

if curl -fsS -o /dev/null --max-time 2 http://127.0.0.1:5173/lab/cluster; then
  echo "demo already running"
  exit 0
fi

setsid nohup bash -c 'npm run demo -- -public; true' >/tmp/demo.log 2>&1 </dev/null &
echo "demo starting (log: /tmp/demo.log)"
