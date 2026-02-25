from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

STATUS_CODES = {"OK", "WARN", "ALERT"}


@dataclass(frozen=True)
class TelemetryPacket:
    event_id: str
    session_id: str
    event_ts_utc: str
    ingest_ts_utc: str
    robot_id: str
    signal_mv: float
    vibration_mm: float
    packet_loss_pct: float
    status_code: str
    firmware_version: str

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> TelemetryPacket:
        required = {
            "event_id",
            "session_id",
            "event_ts_utc",
            "ingest_ts_utc",
            "robot_id",
            "signal_mv",
            "vibration_mm",
            "packet_loss_pct",
            "status_code",
            "firmware_version",
        }
        missing = required - payload.keys()
        if missing:
            raise ValueError(f"Missing required fields: {sorted(missing)}")

        UUID(str(payload["event_id"]))
        event_dt = datetime.fromisoformat(str(payload["event_ts_utc"]).replace("Z", "+00:00"))
        ingest_dt = datetime.fromisoformat(str(payload["ingest_ts_utc"]).replace("Z", "+00:00"))
        if ingest_dt < event_dt:
            raise ValueError("ingest_ts_utc cannot be earlier than event_ts_utc")

        status_code = str(payload["status_code"])
        if status_code not in STATUS_CODES:
            raise ValueError(f"Unsupported status_code: {status_code}")

        packet_loss_pct = float(payload["packet_loss_pct"])
        if packet_loss_pct < 0:
            raise ValueError("packet_loss_pct cannot be negative")

        return cls(
            event_id=str(payload["event_id"]),
            session_id=str(payload["session_id"]),
            event_ts_utc=str(payload["event_ts_utc"]),
            ingest_ts_utc=str(payload["ingest_ts_utc"]),
            robot_id=str(payload["robot_id"]),
            signal_mv=float(payload["signal_mv"]),
            vibration_mm=float(payload["vibration_mm"]),
            packet_loss_pct=packet_loss_pct,
            status_code=status_code,
            firmware_version=str(payload["firmware_version"]),
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "session_id": self.session_id,
            "event_ts_utc": self.event_ts_utc,
            "ingest_ts_utc": self.ingest_ts_utc,
            "robot_id": self.robot_id,
            "signal_mv": self.signal_mv,
            "vibration_mm": self.vibration_mm,
            "packet_loss_pct": self.packet_loss_pct,
            "status_code": self.status_code,
            "firmware_version": self.firmware_version,
        }


@dataclass(frozen=True)
class GateCheckResult:
    run_id: str
    check_id: str
    status: str
    observed_value: float
    threshold: float
    checked_at_utc: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "check_id": self.check_id,
            "status": self.status,
            "observed_value": self.observed_value,
            "threshold": self.threshold,
            "checked_at_utc": self.checked_at_utc,
        }
