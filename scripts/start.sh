#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

mkdir -p data/broker data/manager logs

echo "Building..."
go build -o bin/broker ./cmd/broker
go build -o bin/manager ./cmd/manager
go build -o bin/publisher ./cmd/demo/publisher
go build -o bin/subscriber ./cmd/demo/subscriber

echo "Starting broker on :8080..."
./bin/broker -addr :8080 -data ./data/broker > logs/broker.log 2>&1 &
BROKER_PID=$!
echo $BROKER_PID > logs/broker.pid

sleep 1

echo "Starting manager on :8081..."
./bin/manager -addr :8081 -registry ./data/manager/registry.json > logs/manager.log 2>&1 &
MANAGER_PID=$!
echo $MANAGER_PID > logs/manager.pid

sleep 1

echo "Registering broker in manager..."
curl -s -X POST http://localhost:8081/api/broker/register \
  -H "Content-Type: application/json" \
  -d '{"url":"http://localhost:8080"}' > /dev/null

echo
echo "Services started:"
echo "  Broker:  http://localhost:8080"
echo "  Manager: http://localhost:8081/status"
echo
echo "Stop with: scripts/stop.sh"
