import os

import pandas as pd
import psycopg
import pytest

from etl.publish import TABLE_NAME, upsert_summary


@pytest.mark.integration
def test_postgres_upsert_idempotent() -> None:
    dsn = os.getenv("INTEG_POSTGRES_DSN")
    if not dsn:
        pytest.skip("INTEG_POSTGRES_DSN not set")

    frame = pd.DataFrame(
        [
            {
                "batch_id": "batch-1",
                "window_minute": "2026-01-01 00:00:00+00:00",
                "session_count": 1,
                "avg_signal_mv": 220.0,
                "max_vibration_mm": 0.8,
                "anomaly_events": 0,
                "late_events": 0,
                "loaded_at_utc": "2026-01-01T00:00:00Z",
            }
        ]
    )

    upsert_summary(frame, dsn, quality_status="PASS")
    upsert_summary(frame, dsn, quality_status="PASS")

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT COUNT(*) FROM {TABLE_NAME} WHERE batch_id=%s AND window_minute=%s",
                ("batch-1", "2026-01-01 00:00:00+00:00"),
            )
            count = cur.fetchone()[0]

    assert count == 1
