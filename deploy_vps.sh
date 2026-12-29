#!/usr/bin/env bash
# Quick setup & run script for OMS Scheduler on an Iranian Linux VPS (Ubuntu/Debian)
set -euo pipefail

APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$APP_DIR"

echo "=== [1/4] Checking Python 3 & venv ==="
if ! command -v python3 >/dev/null 2>&1; then
  sudo apt-get update && sudo apt-get install -y python3 python3-venv python3-pip
fi

if [ ! -d ".venv" ]; then
  python3 -m venv .venv
fi

echo "=== [2/4] Installing dependencies ==="
.venv/bin/pip install --upgrade pip >/dev/null
.venv/bin/pip install -r requirements.txt

echo "=== [3/4] Measuring latency to EasyTrader API ==="
if command -v curl >/dev/null 2>&1; then
  for i in 1 2 3; do
    curl -o /dev/null -s -w "Probe #$i -> DNS: %{time_namelookup}s | TCP: %{time_connect}s | TLS: %{time_appconnect}s | Total: %{time_total}s\n" \
      https://api-mts.orbis.easytrader.ir/
  done
fi

echo "=== [4/4] Starting Web UI on 127.0.0.1:8765 ==="
echo ""
echo "Open securely from your PC by running this SSH tunnel on Windows PowerShell:"
echo "  ssh -L 8765:127.0.0.1:8765 root@<VPS_IP>"
echo "Then open http://127.0.0.1:8765 in Chrome!"
echo "NOTE: On a low-jitter Tehran VPS (<5ms RTT), you can lower min_gap_ms to 320 and max_gap_ms to 350."
echo ""

exec .venv/bin/python web_ui.py --no-browser --port 8765
