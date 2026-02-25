#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_ID="seed-$(date -u +%Y%m%dT%H%M%SZ)"

cd "$ROOT"
PYTHONPATH=src python3 -m etl.pipeline run-all --run-id "$RUN_ID" --count 300 --seed 17 --watermark-minutes 5

echo "Seed run complete: $RUN_ID"
