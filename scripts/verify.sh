#!/usr/bin/env bash
set -euo pipefail

echo "=== Namespaces ==="
kubectl get ns airflow minio spark postgres

echo "=== Airflow runs ==="
kubectl -n airflow exec deploy/airflow-scheduler -- airflow dags list-runs -d watermark_reconcile_etl | tail -n 10

echo "=== Postgres sample ==="
kubectl -n postgres exec deploy/etl-postgres -- \
  psql -U etl_user -d etl -c "SELECT batch_id, window_minute, quality_status, loaded_at_utc FROM window_quality_summary ORDER BY loaded_at_utc DESC LIMIT 10;"
