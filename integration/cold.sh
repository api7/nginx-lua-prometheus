#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
source ./image.sh
function cleanup {
  docker logs --tail 30 "$container" || true
  docker rm -f "$container" >/dev/null
}
for workers in 4 16; do
  container=$(docker run -d -p 127.0.0.1:18003:18003 -v "$(pwd -P)/../:/nginx-lua-prometheus:ro" \
    "$image" openresty -g "worker_processes $workers;" -c /nginx-lua-prometheus/integration/cold.conf)
  trap cleanup EXIT
  result=waiting
  deadline=$((SECONDS + 180))
  while (( SECONDS < deadline )); do
    curl -fs -o /dev/null --max-time 10 http://127.0.0.1:18003/observe || true
    result=$(curl -fs --max-time 60 http://127.0.0.1:18003/verify || true)
    if [[ "$result" == passed ]]; then break; fi
    sleep 0.05
  done
  [[ "$result" == passed ]]
  echo "$workers workers, 5000 routes, two scrapes passed"
  cleanup
  trap - EXIT
done
