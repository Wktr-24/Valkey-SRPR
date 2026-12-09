#!/usr/bin/env bash
# Live demonstration: one global limit across three instances, then a primary failure.
#
# Run from anywhere with Docker and uv installed; the local environment is (re)started with the
# limit of the specification (100 requests per 60 s). Every step waits for Enter.
set -euo pipefail
cd "$(dirname "$0")/.."

compose=(docker compose -f infra/local/compose.yaml)
client="demo-$(date +%s)"  # a fresh client, so that earlier runs do not count
faults=(uv run --quiet python -m srpr.faults)

step() {
  printf '\n\033[1m== %s\033[0m\n' "$1"
  read -rp '(Enter) ' _
}

# One request of the client to instance N; prints time, instance, status and fail-open marker.
request() {
  local n=$1
  curl -s -o /dev/null -D - -m 2 -H "X-Client-Id: $client" "localhost:808$n/limited/sliding" |
    awk -v n="$n" -v t="$(date +%T.%3N)" '
      /^HTTP/ { code = $2 }
      tolower($0) ~ /^x-ratelimit-degraded/ { degraded = "  (fail-open: Valkey unavailable)" }
      END { printf "%s app-%s %s%s\n", t, n, (code ? code : "no answer"), degraded }'
}

step "1. Environment: Valkey Cluster (3 primaries + 3 replicas) and 3 application instances"
mkdir -p results
RL_LIMIT=100 RL_WINDOW_MS=60000 RUN_ID=demo "${compose[@]}" up -d --wait
"${faults[@]}" topology

step "2. Client $client sends 120 requests in turn to app-1, app-2, app-3 (limit 100 per 60 s)"
for i in $(seq 0 119); do request $((i % 3 + 1)); done | awk '{ print $2, $3 }' | sort | uniq -c

step "3. Where the client's counter lives (hash slot of rl:{$client}:sw)"
node=$("${faults[@]}" node-for "$client")
echo "primary: $node"

step "4. Failure: the client keeps sending (4 per second); $node is killed after 5 s"
(for i in $(seq 0 99); do request $((i % 3 + 1)); sleep 0.25; done) &
monitor=$!
sleep 5
echo ">>> docker kill of $node"
"${faults[@]}" kill "$node"
wait "$monitor"

step "5. Topology after the failover: a replica has taken over the slots"
"${faults[@]}" topology

step "6. The old primary comes back and joins as a replica"
"${faults[@]}" start "$node"
"${faults[@]}" stable --timeout 60
