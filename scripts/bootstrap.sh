#!/usr/bin/env bash
set -euo pipefail

need() {
  local cmd="$1"
  local hint="$2"
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "Missing command: $cmd"
    echo "$hint"
    exit 1
  fi
}

need docker "Install Docker Desktop"

if ! command -v kubectl >/dev/null 2>&1; then
  if command -v brew >/dev/null 2>&1; then
    brew install kubectl
  else
    echo "Install kubectl manually"
    exit 1
  fi
fi

if ! command -v helm >/dev/null 2>&1; then
  if command -v brew >/dev/null 2>&1; then
    brew install helm
  else
    echo "Install helm manually"
    exit 1
  fi
fi

need kubectl "Install kubectl"
need helm "Install helm"

if ! kubectl cluster-info >/dev/null 2>&1; then
  echo "Kubernetes cluster unreachable. Enable Docker Desktop Kubernetes."
  exit 1
fi

for ns in airflow minio spark postgres; do
  kubectl get ns "$ns" >/dev/null 2>&1 || kubectl create ns "$ns"
done

echo "Bootstrap complete"
