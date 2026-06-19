#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if [[ -f logs/broker.pid ]]; then
  kill "$(cat logs/broker.pid)" 2>/dev/null || true
  rm -f logs/broker.pid
fi

if [[ -f logs/manager.pid ]]; then
  kill "$(cat logs/manager.pid)" 2>/dev/null || true
  rm -f logs/manager.pid
fi

echo "Stopped."
