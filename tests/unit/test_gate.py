from pathlib import Path

from quality.gate import evaluate_gate

RULES = Path(__file__).resolve().parents[2] / "src" / "quality" / "gate_rules.yaml"


def test_gate_passes_low_metrics() -> None:
    checks, passed = evaluate_gate(
        run_id="r1",
        metrics={"correction_ratio": 0.05, "stale_window_ratio": 0.10},
        rules_path=RULES,
    )
    assert passed is True
    assert all(check.status == "PASS" for check in checks)


def test_gate_blocks_high_metrics() -> None:
    checks, passed = evaluate_gate(
        run_id="r2",
        metrics={"correction_ratio": 0.40, "stale_window_ratio": 0.80},
        rules_path=RULES,
    )
    assert passed is False
    assert any(check.status == "FAIL" for check in checks)
