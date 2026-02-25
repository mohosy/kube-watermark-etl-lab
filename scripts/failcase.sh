#!/usr/bin/env bash
set -euo pipefail

RUN_ID="lateburst-$(date -u +%Y%m%dT%H%M%SZ)"
CONF='{"inject_late_burst": true, "watermark_minutes": 3}'

kubectl -n airflow exec deploy/airflow-scheduler -- \
  airflow dags trigger watermark_reconcile_etl --run-id "$RUN_ID" --conf "$CONF"

echo "Triggered failcase: $RUN_ID"
