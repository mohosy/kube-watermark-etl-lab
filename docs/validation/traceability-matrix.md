# Traceability Matrix

| Requirement | Implementation | Evidence |
|---|---|---|
| Watermark snapshot | `src/etl/reconcile.py::build_snapshot` | `tests/unit/test_reconcile.py` |
| Late-event reconciliation | `src/etl/reconcile.py::reconcile_with_late` | `tests/unit/test_reconcile.py` |
| Publication gate | `src/quality/gate.py`, `src/etl/pipeline.py::stage_gate` | `tests/unit/test_gate.py` |
| Replay-safe serving writes | `src/etl/publish.py` | `tests/integration/test_postgres_upsert.py` |
