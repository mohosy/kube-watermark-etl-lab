from __future__ import annotations

from collections.abc import Iterable

import pandas as pd
import psycopg

TABLE_NAME = "window_quality_summary"


def ensure_table(conn: psycopg.Connection[tuple]) -> None:
    with conn.cursor() as cursor:
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
                batch_id TEXT NOT NULL,
                window_minute TEXT NOT NULL,
                session_count INTEGER NOT NULL,
                avg_signal_mv DOUBLE PRECISION NOT NULL,
                max_vibration_mm DOUBLE PRECISION NOT NULL,
                anomaly_events INTEGER NOT NULL,
                late_events INTEGER NOT NULL,
                quality_status TEXT NOT NULL,
                loaded_at_utc TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (batch_id, window_minute)
            )
            """
        )


def upsert_summary(frame: pd.DataFrame, dsn: str, quality_status: str) -> int:
    if frame.empty or not dsn:
        return 0

    staged = frame.copy()
    staged["quality_status"] = quality_status

    rows: Iterable[tuple] = staged[
        [
            "batch_id",
            "window_minute",
            "session_count",
            "avg_signal_mv",
            "max_vibration_mm",
            "anomaly_events",
            "late_events",
            "quality_status",
            "loaded_at_utc",
        ]
    ].itertuples(index=False, name=None)

    with psycopg.connect(dsn) as conn:
        ensure_table(conn)
        with conn.cursor() as cursor:
            cursor.executemany(
                f"""
                INSERT INTO {TABLE_NAME} (
                    batch_id,
                    window_minute,
                    session_count,
                    avg_signal_mv,
                    max_vibration_mm,
                    anomaly_events,
                    late_events,
                    quality_status,
                    loaded_at_utc
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (batch_id, window_minute)
                DO UPDATE SET
                    session_count = EXCLUDED.session_count,
                    avg_signal_mv = EXCLUDED.avg_signal_mv,
                    max_vibration_mm = EXCLUDED.max_vibration_mm,
                    anomaly_events = EXCLUDED.anomaly_events,
                    late_events = EXCLUDED.late_events,
                    quality_status = EXCLUDED.quality_status,
                    loaded_at_utc = EXCLUDED.loaded_at_utc
                """,
                list(rows),
            )
        conn.commit()

    return len(staged)
