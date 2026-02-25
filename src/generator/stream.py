from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from etl.contracts import STATUS_CODES, TelemetryPacket


def generate_packets(
    run_id: str,
    count: int,
    seed: int,
    inject_late_burst: bool = False,
) -> list[TelemetryPacket]:
    rng = random.Random(seed)
    status_codes = sorted(STATUS_CODES)
    start = datetime.now(timezone.utc)

    packets: list[TelemetryPacket] = []
    late_burst_start = count // 4
    late_burst_size = max(10, count // 5)
    late_burst_end = late_burst_start + late_burst_size
    for idx in range(count):
        event_ts = start + timedelta(seconds=idx * 10)
        # Typical delay is sub-minute. Late burst mode injects extreme lag for a slice.
        delay_seconds = rng.randint(5, 65)
        if inject_late_burst and count > 20 and late_burst_start <= idx < late_burst_end:
            delay_seconds = rng.randint(720, 1800)

        ingest_ts = event_ts + timedelta(seconds=delay_seconds)
        packets.append(
            TelemetryPacket(
                event_id=str(uuid4()),
                session_id=f"session-{run_id}-{idx // 30:03d}",
                event_ts_utc=event_ts.isoformat().replace("+00:00", "Z"),
                ingest_ts_utc=ingest_ts.isoformat().replace("+00:00", "Z"),
                robot_id=f"dv5-{rng.randint(1, 12):03d}",
                signal_mv=round(rng.uniform(180.0, 480.0), 4),
                vibration_mm=round(rng.uniform(0.02, 2.2), 4),
                packet_loss_pct=round(rng.uniform(0.0, 4.8), 4),
                status_code=status_codes[rng.randint(0, len(status_codes) - 1)],
                firmware_version=f"5.{rng.randint(0, 9)}.{rng.randint(0, 15)}",
            )
        )

    return packets
