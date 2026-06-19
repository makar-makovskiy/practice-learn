#!/usr/bin/env bash
# Multiple Groups: одно сообщение доставляется в группу A и группу B независимо.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

scripts/stop.sh || true
rm -rf data/broker data/manager
scripts/start.sh

TOPIC="multi"
./bin/publisher -topic "$TOPIC" -count 3 -prefix shared

./bin/subscriber -topic "$TOPIC" -group group-a -consumer a1 -once -limit 10 > logs/group-a.out 2>&1
./bin/subscriber -topic "$TOPIC" -group group-b -consumer b1 -once -limit 10 > logs/group-b.out 2>&1

echo "--- group-a ---"
cat logs/group-a.out
echo "--- group-b ---"
cat logs/group-b.out

echo "Both groups should receive offsets 0,1,2 independently."
