import pandas as pd

from etl.reconcile import build_snapshot, reconcile_with_late


def _raw_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "event_ts_utc": "2026-01-01T00:00:00Z",
                "ingest_ts_utc": "2026-01-01T00:00:20Z",
                "session_id": "s1",
                "signal_mv": 200.0,
                "vibration_mm": 0.5,
                "status_code": "OK",
            },
            {
                "event_ts_utc": "2026-01-01T00:00:00Z",
                "ingest_ts_utc": "2026-01-01T00:12:00Z",
                "session_id": "s2",
                "signal_mv": 240.0,
                "vibration_mm": 0.7,
                "status_code": "ALERT",
            },
        ]
    )


def test_snapshot_excludes_late_rows() -> None:
    snapshot, normalized = build_snapshot(_raw_df(), batch_id="b1", watermark_minutes=5)
    assert int(snapshot["session_count"].sum()) == 1
    assert int(normalized["is_late"].sum()) == 1


def test_reconcile_adds_late_rows_and_metrics() -> None:
    snapshot, normalized = build_snapshot(_raw_df(), batch_id="b1", watermark_minutes=5)
    reconciled, delta, metrics = reconcile_with_late(normalized, snapshot, batch_id="b1")
    assert int(reconciled["session_count"].sum()) == 2
    assert float(metrics["correction_ratio"]) > 0.0
    assert int(delta["delta_count"].abs().sum()) > 0
