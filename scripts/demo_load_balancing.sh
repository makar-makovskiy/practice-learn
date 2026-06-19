#!/usr/bin/env bash
# Load Balancing: 2 подписчика в одной группе, 10 сообщений (~5 каждому).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

scripts/stop.sh || true
rm -rf data/broker data/manager
scripts/start.sh

TOPIC="load"
./bin/publisher -topic "$TOPIC" -count 10 -prefix load

./bin/subscriber -topic "$TOPIC" -group g1 -consumer worker-a -limit 1 -max 10 > logs/worker-a.out 2>&1 &
PID_A=$!
./bin/subscriber -topic "$TOPIC" -group g1 -consumer worker-b -limit 1 -max 10 > logs/worker-b.out 2>&1 &
PID_B=$!

sleep 5
kill $PID_A $PID_B 2>/dev/null || true
wait $PID_A $PID_B 2>/dev/null || true

A=$(grep -c "offset=" logs/worker-a.out || true)
B=$(grep -c "offset=" logs/worker-b.out || true)
echo "worker-a processed: $A"
echo "worker-b processed: $B"
echo "total: $((A + B)) (expected 10)"
echo "--- worker-a ---"
cat logs/worker-a.out
echo "--- worker-b ---"
cat logs/worker-b.out
