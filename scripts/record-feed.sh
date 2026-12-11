#!/usr/bin/env bash
# Records the raw Twelve Data WebSocket price stream with arrival times.
#
#   scripts/record-feed.sh [SYMBOLS] [SECONDS] [OUT]
#
# The key is read from $TD_KEY_FILE (default ~/.td_key) and sent as a header.
# A key allows one connection on the Basic plan: do not record while
# production is connected with the same key. The URL goes before -H: websocat
# takes several values after -H and would swallow it.
set -euo pipefail
cd "$(dirname "$0")/.."

symbols=${1:-BTC/USD,ETH/USD,EUR/USD,AAPL}
seconds=${2:-1500}
out=${3:-.recordings/td-$(date -u +%Y%m%dT%H%M%SZ).jsonl}
url=${TD_WS_URL:-wss://ws.twelvedata.com/v1/quotes/price}
key=$(<"${TD_KEY_FILE:-$HOME/.td_key}")

mkdir -p "$(dirname "$out")"
echo "recording $symbols for ${seconds}s into $out" >&2
{
  printf '{"action":"subscribe","params":{"symbols":"%s"}}\n' "$symbols"
  while sleep 10; do printf '{"action":"heartbeat"}\n'; done
} | websocat --text "$url" -H "X-TD-APIKEY: $key" \
  | python3 -I -u scripts/stamp.py "$seconds" >"$out" || true
echo "done: $(wc -l <"$out" | tr -d ' ') frames in $out" >&2
