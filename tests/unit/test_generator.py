from generator.stream import generate_packets


def test_generator_determinism_for_seed() -> None:
    left = generate_packets("r1", count=60, seed=33)
    right = generate_packets("r1", count=60, seed=33)

    for left_row, right_row in zip(left, right):
        assert left_row.session_id == right_row.session_id
        assert left_row.robot_id == right_row.robot_id
        assert left_row.signal_mv == right_row.signal_mv
        assert left_row.vibration_mm == right_row.vibration_mm
        assert left_row.packet_loss_pct == right_row.packet_loss_pct
        assert left_row.status_code == right_row.status_code


def test_generator_injects_late_burst() -> None:
    rows = generate_packets("r2", count=80, seed=5, inject_late_burst=True)
    late = []
    for row in rows:
        event = row.event_ts_utc.replace("Z", "+00:00")
        ingest = row.ingest_ts_utc.replace("Z", "+00:00")
        delta_minutes = (
            __import__("datetime").datetime.fromisoformat(ingest)
            - __import__("datetime").datetime.fromisoformat(event)
        ).total_seconds() / 60.0
        late.append(delta_minutes)
    assert any(x > 10 for x in late)
