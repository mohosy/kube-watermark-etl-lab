#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
[[ -f "$ROOT/.env" ]] && source "$ROOT/.env"

MINIO_ACCESS_KEY="${MINIO_ACCESS_KEY:-minioadmin}"
MINIO_SECRET_KEY="${MINIO_SECRET_KEY:-minioadmin}"
POSTGRES_DSN="${POSTGRES_DSN:-postgresql://etl_user:etl_password@etl-postgres.postgres.svc.cluster.local:5432/etl}"

"$ROOT/scripts/bootstrap.sh"

helm repo add apache-airflow https://airflow.apache.org >/dev/null
helm repo add minio https://charts.min.io/ >/dev/null
helm repo add spark-operator https://kubeflow.github.io/spark-operator >/dev/null
helm repo update >/dev/null

helm upgrade --install minio minio/minio -n minio -f "$ROOT/k8s/minio/values.yaml"
helm upgrade --install spark-operator spark-operator/spark-operator -n spark --set sparkJobNamespace=spark --set webhook.enable=true
kubectl apply -f "$ROOT/k8s/postgres/postgres.yaml"

kubectl -n airflow create secret generic pipeline-secrets \
  --from-literal=minio-access-key="$MINIO_ACCESS_KEY" \
  --from-literal=minio-secret-key="$MINIO_SECRET_KEY" \
  --from-literal=postgres-dsn="$POSTGRES_DSN" \
  --dry-run=client -o yaml | kubectl apply -f -

helm upgrade --install airflow apache-airflow/airflow -n airflow -f "$ROOT/k8s/airflow/values.yaml"

echo "Deploy complete"
