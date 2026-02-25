# DQ (Design Qualification)

## Objective
Qualify the ETL design for late-arrival correctness and controlled publication.

## Controls
- Contract-safe ingest with timestamp ordering checks.
- Snapshot by watermark threshold.
- Reconciliation against late data.
- Gate checks before publish.
