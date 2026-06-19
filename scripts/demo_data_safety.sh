#!/usr/bin/env bash
# Data Safety: 1000 сообщений, kill -9 брокера, перезапуск, чтение всех 1000.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

scripts/stop.sh || true
rm -rf data/broker data/manager
scripts/start.sh

TOPIC="safety"
echo "Publishing 1000 messages..."
./bin/publisher -topic "$TOPIC" -count 1000 -prefix safety

echo "Killing broker (kill -9)..."
kill -9 "$(cat logs/broker.pid)"
sleep 1

echo "Restarting broker..."
./bin/broker -addr :8080 -data ./data/broker > logs/broker.log 2>&1 &
echo $! > logs/broker.pid
sleep 2

echo "Consuming all messages after broker restart..."
./bin/subscriber -topic "$TOPIC" -group safety-group -consumer c1 -max 1000 -limit 50

echo "Lines in topic file (should be 1000):"
wc -l "data/broker/${TOPIC}.log"
