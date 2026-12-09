#!/usr/bin/env bash
set -euo pipefail

echo "=================================================="
echo "  ShashaLink - Phone Screen Mirroring Launcher"
echo "=================================================="
echo

if ! command -v node >/dev/null 2>&1; then
  echo "[ERROR] Node.js is not installed. Download it from https://nodejs.org"
  exit 1
fi

if [ ! -d "node_modules" ]; then
  echo "[1/3] Installing packages..."
  npm install
fi

if [ ! -f "dist/index.html" ]; then
  echo "[2/3] Building app..."
  npm run build
fi

echo "[3/3] Starting ShashaLink server on port 3000..."
NODE_ENV=production PORT=3000 npx tsx server.ts &
SERVER_PID=$!
trap 'kill "$SERVER_PID" 2>/dev/null || true' EXIT

sleep 2
echo
echo "Open the https://xxxx.trycloudflare.com link printed below on your computer:"
echo

if command -v cloudflared >/dev/null 2>&1; then
  cloudflared tunnel --url http://127.0.0.1:3000
else
  npx --yes cloudflared tunnel --url http://127.0.0.1:3000
fi
