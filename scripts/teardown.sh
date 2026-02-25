#!/usr/bin/env bash
set -euo pipefail

helm uninstall airflow -n airflow >/dev/null 2>&1 || true
helm uninstall minio -n minio >/dev/null 2>&1 || true
helm uninstall spark-operator -n spark >/dev/null 2>&1 || true
kubectl delete -f "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/k8s/postgres/postgres.yaml" --ignore-not-found=true >/dev/null 2>&1 || true

for ns in airflow minio spark postgres; do
  kubectl delete ns "$ns" --ignore-not-found=true >/dev/null 2>&1 || true
done

echo "Teardown complete"
