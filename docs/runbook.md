# Runbook: kube-watermark-etl-lab

## Normal path
1. `cp .env.example .env`
2. `make bootstrap`
3. `make deploy`
4. `make trigger`
5. `make verify`

## Failcase path
1. `make failcase`
2. Verify latest run fails at `t05_gate_reconciliation`.
3. Inspect gate checks in audit artifacts.

## Local dry run without Kubernetes
1. Keep `config/settings.yaml` with `storage_backend: local`.
2. `python3 -m pip install -r requirements-dev.txt`
3. `PYTHONPATH=src python3 -m etl.pipeline run-all --run-id local-001 --inject-late-burst --watermark-minutes 3`

## Teardown
- `make teardown`
