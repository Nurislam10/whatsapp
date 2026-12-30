#!/bin/sh
# Last step of every deploy: shows whether everything answers.
# Usage: sh deploy/check.sh
cd "$(dirname "$0")/.." || exit 1
echo "== services"
for s in wa-bridge wa-gateway wa-sessions wa-mcp wa-monitor caddy; do
  printf '%-12s %s\n' "$s" "$(systemctl is-active "$s" 2>/dev/null)"
done
echo "== gateway (local)";  curl -s -o /dev/null -w "%{http_code}\n" --max-time 10 http://127.0.0.1:8090/healthz
echo "== gateway (public)"; curl -s -o /dev/null -w "%{http_code}\n" --max-time 20 https://wa.314online.kz/healthz
echo "== branch: $(git branch --show-current) $(git log --oneline -1)"
echo "== monitor check"
python3 -I whatsapp-monitor/monitor.py --config whatsapp-monitor/monitor.json --once
