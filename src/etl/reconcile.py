from __future__ import annotations

import pandas as pd


def _normalize_frame(raw: pd.DataFrame) -> pd.DataFrame:
    frame = raw.copy()
    frame["event_ts"] = pd.to_datetime(frame["event_ts_utc"], utc=True)
    frame["ingest_ts"] = pd.to_datetime(frame["ingest_ts_utc"], utc=True)
    frame["lag_minutes"] = (frame["ingest_ts"] - frame["event_ts"]).dt.total_seconds() / 60.0
    frame["window_minute"] = frame["event_ts"].dt.floor("min")
    frame["is_anomaly"] = frame["status_code"].eq("ALERT")
    return frame


def _summarize(frame: pd.DataFrame, batch_id: str) -> pd.DataFrame:
    if frame.empty:
        return pd.DataFrame(
            columns=[
                "batch_id",
                "window_minute",
                "session_count",
                "avg_signal_mv",
                "max_vibration_mm",
                "anomaly_events",
                "late_events",
                "loaded_at_utc",
            ]
        )

    grouped = (
        frame.groupby("window_minute", as_index=False)
        .agg(
            session_count=("session_id", "nunique"),
            avg_signal_mv=("signal_mv", "mean"),
            max_vibration_mm=("vibration_mm", "max"),
            anomaly_events=("is_anomaly", "sum"),
            late_events=("is_late", "sum"),
        )
        .sort_values("window_minute")
    )
    grouped["batch_id"] = batch_id
    grouped["avg_signal_mv"] = grouped["avg_signal_mv"].round(6)
    grouped["max_vibration_mm"] = grouped["max_vibration_mm"].round(6)
    grouped["loaded_at_utc"] = pd.Timestamp.utcnow().isoformat()

    grouped["window_minute"] = grouped["window_minute"].astype("string")

    return grouped[
        [
            "batch_id",
            "window_minute",
            "session_count",
            "avg_signal_mv",
            "max_vibration_mm",
            "anomaly_events",
            "late_events",
            "loaded_at_utc",
        ]
    ]


def build_snapshot(
    raw: pd.DataFrame, batch_id: str, watermark_minutes: int
) -> tuple[pd.DataFrame, pd.DataFrame]:
    frame = _normalize_frame(raw)
    frame["is_late"] = frame["lag_minutes"] > float(watermark_minutes)

    on_time = frame.loc[~frame["is_late"]].copy()
    snapshot = _summarize(on_time, batch_id=batch_id)
    return snapshot, frame


def reconcile_with_late(
    normalized_frame: pd.DataFrame,
    snapshot: pd.DataFrame,
    batch_id: str,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, float]]:
    reconciled = _summarize(normalized_frame, batch_id=batch_id)

    base = snapshot[["window_minute", "session_count"]].rename(
        columns={"session_count": "base_count"}
    )
    final = reconciled[["window_minute", "session_count", "late_events"]].rename(
        columns={"session_count": "reconciled_count"}
    )

    delta = base.merge(final, on="window_minute", how="outer").fillna(0)
    delta["delta_count"] = delta["reconciled_count"] - delta["base_count"]

    reconciled_total = float(delta["reconciled_count"].sum())
    abs_delta = float(delta["delta_count"].abs().sum())
    stale_windows = int((delta["late_events"] > 0).sum())
    total_windows = int(len(delta))

    metrics = {
        "correction_ratio": 0.0 if reconciled_total == 0 else abs_delta / reconciled_total,
        "stale_window_ratio": 0.0 if total_windows == 0 else stale_windows / total_windows,
        "stale_windows": float(stale_windows),
        "total_windows": float(total_windows),
    }

    delta = delta.sort_values("window_minute")
    return reconciled, delta, metrics
