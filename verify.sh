#!/usr/bin/env bash
# Re-run every claim in the README on your own machine. Needs: python3 with pytest (and optionally redis), and for the
# comparison redis-server + redis-benchmark on PATH. Prints results; changes nothing outside a temp port.
set -u
cd "$(dirname "$0")"
echo "== machine =="; (lscpu 2>/dev/null | grep -E 'Model name|^CPU\(s\)' || sysctl -n machdep.cpu.brand_string) ; (free -h 2>/dev/null | sed -n 2p)
echo "== tests =="; python3 -m pytest tests -q 2>&1 | tail -3
if command -v redis-benchmark >/dev/null && command -v redis-server >/dev/null; then
  redis-server --port 6401 --save "" --appendonly no --loglevel warning >/dev/null & RP=$!
  python3 -m miniredis --port 6402 >/dev/null 2>&1 & MP=$!
  sleep 2
  for P in 1 50; do
    echo "== redis-benchmark, 50 clients, 200000 requests, pipeline $P =="
    for pair in "Redis:6401" "MiniRedis:6402"; do
      printf "%-10s " "${pair%%:*}"; redis-benchmark -p "${pair##*:}" -t set,get,incr -n 200000 -c 50 -P $P -q 2>&1 | tr '\r' '\n' | grep "requests per second" | awk '{printf "%s %s | ", $1, $2}'; echo
    done
  done
  kill $RP $MP 2>/dev/null
else
  echo "(skipping the comparison: redis-server and redis-benchmark are not on PATH)"
fi
