#!/usr/bin/env bash
# Records a raw WebSocket feed with arrival times, by default the Twelve Data
# price stream, then prints the scripts/feedstats.py summary to stderr.
#
#   scripts/record-feed.sh [SYMBOLS] [SECONDS] [OUT]
#
# OUT is relative to the repository root. Environment, for another feed:
#   TD_WS_URL    feed URL; unset or empty: wss://ws.twelvedata.com/v1/quotes/price
#   SUBSCRIBE    raw first message, one line per message; unset: the Twelve
#                Data subscribe for SYMBOLS; empty: send nothing
#   HEARTBEAT    raw message sent every 10 s; unset: {"action":"heartbeat"};
#                empty: send nothing
#   KEY_HEADER   header that carries the key; unset: X-TD-APIKEY; empty: no key
#   TD_KEY_FILE  file with the key; empty or "none": no key, for a feed without
#                auth or with the key in TD_WS_URL. Unset: ~/.td_key, but only
#                for a twelvedata.com host - the personal key goes to another
#                host only when TD_KEY_FILE names it.
# For example:
#   TD_WS_URL=wss://feed.example/ws TD_KEY_FILE=none HEARTBEAT= \
#     SUBSCRIBE='{"op":"subscribe","symbols":["BTC/USD"]}' scripts/record-feed.sh - 300
#
# The key is never printed; websocat gets it as an argument (visible in ps).
# A key allows one connection on the Basic plan: do not record while
# production is connected with the same key. The URL goes before -H: websocat
# takes several values after -H and would swallow it.
set -euo pipefail
cd "$(dirname "$0")/.."

symbols=${1:-BTC/USD,ETH/USD,EUR/USD,AAPL}
seconds=${2:-1500}
out=${3:-.recordings/td-$(date -u +%Y%m%dT%H%M%SZ).jsonl}
url=${TD_WS_URL:-wss://ws.twelvedata.com/v1/quotes/price}
subscribe=$(printf '{"action":"subscribe","params":{"symbols":"%s"}}' "$symbols")
if [ -n "${SUBSCRIBE+set}" ]; then subscribe=$SUBSCRIBE; fi
heartbeat='{"action":"heartbeat"}'
if [ -n "${HEARTBEAT+set}" ]; then heartbeat=$HEARTBEAT; fi
host=${url#*://}          # scheme://[user@]host[:port][/?#...]
host=${host%%[/?#\\]*}   # a WebSocket client reads "\" as "/"
host=${host##*@}
host=$(printf '%s' "${host%:*}" | tr '[:upper:]' '[:lower:]')
if [ -n "${TD_KEY_FILE+set}" ]; then
  key_file=$TD_KEY_FILE
else
  case $host in
    twelvedata.com | *.twelvedata.com) key_file=$HOME/.td_key ;;
    *) key_file= ;;
  esac
fi
key_header=${KEY_HEADER-X-TD-APIKEY}
auth=()
key_note="no key"
if [ -n "$key_file" ] && [ "$key_file" != none ] && [ -n "$key_header" ]; then
  key=$(<"$key_file")
  auth=(-H "$key_header: $key")
  key_note="key from $key_file in $key_header"
elif [ -z "${TD_KEY_FILE+set}" ] && [ -z "$key_file" ]; then
  key_note="no key: $host is not twelvedata.com, set TD_KEY_FILE to send one"
fi

# Runs a command and stops it a second after the recording time: a silent feed
# must not keep websocat, and so the script, running. A stop exits 0, so bash
# prints no job notice; SIGINT keeps its default action (no traceback on Ctrl-C).
with_deadline() {
  python3 -I -c 'import signal, subprocess, sys
signal.signal(signal.SIGINT, signal.SIG_DFL)
seconds = float(sys.argv[1])
child = subprocess.Popen(sys.argv[2:])
try:
    child.wait(seconds + 1 if seconds > 0 else None)
except subprocess.TimeoutExpired:
    child.terminate()
    child.wait()' "$seconds" "$@"
}

mkdir -p "$(dirname "$out")"
echo "recording $symbols for ${seconds}s into $out ($key_note)" >&2
# -n: without a heartbeat the input ends after the subscribe, and that EOF must
# not close the socket.
{
  if [ -n "$subscribe" ]; then printf '%s\n' "$subscribe"; fi
  if [ -n "$heartbeat" ]; then
    while sleep 10; do printf '%s\n' "$heartbeat" || break; done
  fi
} | with_deadline websocat --text -n "$url" ${auth[@]+"${auth[@]}"} \
  | python3 -I -u scripts/stamp.py "$seconds" >"$out" || true
echo "done: $(wc -l <"$out" | tr -d ' ') frames in $out" >&2
if [ -f scripts/feedstats.py ]; then
  python3 -I scripts/feedstats.py "$out" >&2 || echo "feedstats failed" >&2
fi
