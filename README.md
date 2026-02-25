# kube-watermark-etl-lab

A Kubernetes ETL portfolio project focused on **watermarking**, **late-event reconciliation**, and **controlled publication**.

## Creative angle
Most ETL demos show straight DAG execution. This one demonstrates a real production pain point:
- Build an initial snapshot using watermark rules.
- Reconcile late-arriving telemetry.
- Compute correction pressure.
- Gate publication if correction impact is too high.

This models backfill/late-arrival handling seen in real telemetry systems.

## Stack
- Kubernetes (local target: Docker Desktop)
- Airflow DAG orchestration
- MinIO bronze/silver/gold/audit zones
- Postgres curated serving table
- Optional Spark-on-Kubernetes manifests

## DAG flow (`watermark_reconcile_etl`)
1. `t01_generate_packets`
2. `t02_ingest_bronze`
3. `t03_build_snapshot`
4. `t04_reconcile_late`
5. `t05_gate_reconciliation`
6. `t06_publish_gold`
7. `t07_emit_audit_bundle`

## Gate metrics
- `correction_ratio`: absolute count adjustments / reconciled count
- `stale_window_ratio`: windows touched by late events / total windows

## Quick demo
1. `cp .env.example .env`
2. `make bootstrap`
3. `make deploy`
4. `make trigger`
5. `make verify`
6. `make failcase` (inject late burst to trigger gate block)

## Operator commands
- `make bootstrap`
- `make deploy`
- `make seed`
- `make trigger`
- `make verify`
- `make failcase`
- `make teardown`

## Validation pack
- `docs/validation/DQ.md`
- `docs/validation/IQ.md`
- `docs/validation/OQ.md`
- `docs/validation/PQ.md`
- `docs/validation/traceability-matrix.md`
