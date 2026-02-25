from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from etl.contracts import TelemetryPacket
from etl.publish import upsert_summary
from etl.reconcile import build_snapshot, reconcile_with_late
from etl.settings import Settings, load_settings
from etl.storage import build_store
from generator.stream import generate_packets
from quality.gate import GateFailure, evaluate_gate


def today_utc() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _rules_path() -> Path:
    return Path(__file__).resolve().parents[1] / "quality" / "gate_rules.yaml"


def _staging_key(run_id: str, ds: str) -> str:
    return f"staging/date={ds}/run_id={run_id}/packets.jsonl"


def _bronze_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/packets.jsonl"


def _snapshot_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/snapshot.parquet"


def _reconciled_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/reconciled.parquet"


def _gate_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/gate_checks.json"


def _delta_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/delta_report.parquet"


def _gold_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/window_quality_summary.parquet"


def _audit_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/audit_bundle.json"


def stage_generate(
    run_id: str,
    count: int,
    seed: int,
    inject_late_burst: bool,
    settings: Settings,
    ds: str,
) -> dict[str, object]:
    store = build_store(settings)
    packets = generate_packets(
        run_id=run_id,
        count=count,
        seed=seed,
        inject_late_burst=inject_late_burst,
    )
    payload = [packet.as_dict() for packet in packets]
    store.put_jsonl(settings.bronze_bucket, _staging_key(run_id, ds), payload)
    return {
        "run_id": run_id,
        "date": ds,
        "rows": len(payload),
        "staging_key": _staging_key(run_id, ds),
    }


def stage_ingest(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    staged = store.get_jsonl(settings.bronze_bucket, _staging_key(run_id, ds))
    canonical = [TelemetryPacket.from_dict(row).as_dict() for row in staged]
    store.put_jsonl(settings.bronze_bucket, _bronze_key(run_id, ds), canonical)
    return {
        "run_id": run_id,
        "date": ds,
        "rows": len(canonical),
        "bronze_key": _bronze_key(run_id, ds),
    }


def _bronze_df(run_id: str, settings: Settings, ds: str) -> pd.DataFrame:
    store = build_store(settings)
    rows = store.get_jsonl(settings.bronze_bucket, _bronze_key(run_id, ds))
    frame = pd.DataFrame(rows)
    if frame.empty:
        raise RuntimeError("No bronze records available")
    return frame


def stage_snapshot(
    run_id: str,
    settings: Settings,
    ds: str,
    watermark_minutes: int,
) -> dict[str, object]:
    store = build_store(settings)
    snapshot, normalized = build_snapshot(
        raw=_bronze_df(run_id, settings, ds),
        batch_id=run_id,
        watermark_minutes=watermark_minutes,
    )
    store.put_parquet_df(settings.silver_bucket, _snapshot_key(run_id, ds), snapshot)
    # Persist normalized rows for deterministic reconciliation replay.
    store.put_parquet_df(
        settings.audit_bucket, f"date={ds}/run_id={run_id}/normalized.parquet", normalized
    )
    return {
        "run_id": run_id,
        "date": ds,
        "snapshot_rows": len(snapshot),
        "watermark_minutes": watermark_minutes,
        "snapshot_key": _snapshot_key(run_id, ds),
    }


def stage_reconcile(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    snapshot = store.get_parquet_df(settings.silver_bucket, _snapshot_key(run_id, ds))
    normalized = store.get_parquet_df(
        settings.audit_bucket, f"date={ds}/run_id={run_id}/normalized.parquet"
    )

    reconciled, delta, metrics = reconcile_with_late(
        normalized_frame=normalized,
        snapshot=snapshot,
        batch_id=run_id,
    )
    store.put_parquet_df(settings.silver_bucket, _reconciled_key(run_id, ds), reconciled)
    store.put_parquet_df(settings.audit_bucket, _delta_key(run_id, ds), delta)
    store.put_json(settings.audit_bucket, f"date={ds}/run_id={run_id}/metrics.json", metrics)

    return {
        "run_id": run_id,
        "date": ds,
        "reconciled_rows": len(reconciled),
        "correction_ratio": metrics["correction_ratio"],
        "stale_window_ratio": metrics["stale_window_ratio"],
    }


def stage_gate(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    metrics = store.get_json(settings.audit_bucket, f"date={ds}/run_id={run_id}/metrics.json")
    typed_metrics = {key: float(value) for key, value in metrics.items()}

    checks, passed = evaluate_gate(run_id=run_id, metrics=typed_metrics, rules_path=_rules_path())
    payload = [asdict(check) for check in checks]
    store.put_json(
        settings.audit_bucket, _gate_key(run_id, ds), {"checks": payload, "passed": passed}
    )

    if not passed:
        raise GateFailure(f"Reconciliation gate blocked run_id={run_id}")

    return {"run_id": run_id, "date": ds, "checks": len(payload), "passed": passed}


def stage_publish(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    gate = store.get_json(settings.audit_bucket, _gate_key(run_id, ds))
    quality_status = "PASS" if bool(gate.get("passed")) else "FAIL"

    reconciled = store.get_parquet_df(settings.silver_bucket, _reconciled_key(run_id, ds))
    store.put_parquet_df(settings.gold_bucket, _gold_key(run_id, ds), reconciled)

    upserted = upsert_summary(reconciled, settings.postgres_dsn, quality_status=quality_status)
    return {
        "run_id": run_id,
        "date": ds,
        "gold_key": _gold_key(run_id, ds),
        "quality_status": quality_status,
        "upserted_rows": upserted,
    }


def stage_audit(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    bundle: dict[str, object] = {
        "run_id": run_id,
        "date": ds,
        "generated_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "artifacts": {
            "bronze": _bronze_key(run_id, ds),
            "snapshot": _snapshot_key(run_id, ds),
            "reconciled": _reconciled_key(run_id, ds),
            "delta_report": _delta_key(run_id, ds),
            "gate_checks": _gate_key(run_id, ds),
            "gold": _gold_key(run_id, ds),
        },
    }
    store.put_json(settings.audit_bucket, _audit_key(run_id, ds), bundle)
    return bundle


def run_all(
    run_id: str,
    settings: Settings,
    ds: str,
    count: int,
    seed: int,
    inject_late_burst: bool,
    watermark_minutes: int,
) -> None:
    stage_generate(
        run_id=run_id,
        count=count,
        seed=seed,
        inject_late_burst=inject_late_burst,
        settings=settings,
        ds=ds,
    )
    stage_ingest(run_id=run_id, settings=settings, ds=ds)
    stage_snapshot(run_id=run_id, settings=settings, ds=ds, watermark_minutes=watermark_minutes)
    stage_reconcile(run_id=run_id, settings=settings, ds=ds)
    stage_gate(run_id=run_id, settings=settings, ds=ds)
    stage_publish(run_id=run_id, settings=settings, ds=ds)
    stage_audit(run_id=run_id, settings=settings, ds=ds)


def main() -> int:
    parser = argparse.ArgumentParser(description="Watermark reconciliation ETL pipeline runner")
    parser.add_argument(
        "command",
        choices=[
            "run-all",
            "generate",
            "ingest",
            "snapshot",
            "reconcile",
            "gate",
            "publish",
            "audit",
        ],
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--date", default=today_utc())
    parser.add_argument("--count", type=int, default=400)
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument("--watermark-minutes", type=int, default=5)
    parser.add_argument("--inject-late-burst", action="store_true")
    args = parser.parse_args()

    settings = load_settings()

    try:
        if args.command == "run-all":
            run_all(
                run_id=args.run_id,
                settings=settings,
                ds=args.date,
                count=args.count,
                seed=args.seed,
                inject_late_burst=args.inject_late_burst,
                watermark_minutes=args.watermark_minutes,
            )
            print(json.dumps({"status": "ok", "run_id": args.run_id, "command": "run-all"}))
        elif args.command == "generate":
            print(
                json.dumps(
                    stage_generate(
                        run_id=args.run_id,
                        count=args.count,
                        seed=args.seed,
                        inject_late_burst=args.inject_late_burst,
                        settings=settings,
                        ds=args.date,
                    )
                )
            )
        elif args.command == "ingest":
            print(json.dumps(stage_ingest(args.run_id, settings, args.date)))
        elif args.command == "snapshot":
            print(
                json.dumps(
                    stage_snapshot(
                        run_id=args.run_id,
                        settings=settings,
                        ds=args.date,
                        watermark_minutes=args.watermark_minutes,
                    )
                )
            )
        elif args.command == "reconcile":
            print(json.dumps(stage_reconcile(args.run_id, settings, args.date)))
        elif args.command == "gate":
            print(json.dumps(stage_gate(args.run_id, settings, args.date)))
        elif args.command == "publish":
            print(json.dumps(stage_publish(args.run_id, settings, args.date)))
        elif args.command == "audit":
            print(json.dumps(stage_audit(args.run_id, settings, args.date)))
    except GateFailure as exc:
        print(json.dumps({"status": "blocked", "run_id": args.run_id, "reason": str(exc)}))
        return 2

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
