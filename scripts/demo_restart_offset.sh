#!/usr/bin/env bash
# Restart from Offset: остановка подписчика, новые сообщения, продолжение с offset.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

scripts/stop.sh || true
rm -rf data/broker data/manager
scripts/start.sh

TOPIC="offset"
./bin/publisher -topic "$TOPIC" -count 5 -prefix before

./bin/subscriber -topic "$TOPIC" -group g1 -consumer c1 -once -limit 10
echo "Subscriber stopped after first batch."

./bin/publisher -topic "$TOPIC" -count 5 -prefix after
echo "Published 5 more messages while subscriber was down."

./bin/subscriber -topic "$TOPIC" -group g1 -consumer c1 -once -limit 10
echo "Second run should read only new messages (offsets 5-9), not replay 0-4."
