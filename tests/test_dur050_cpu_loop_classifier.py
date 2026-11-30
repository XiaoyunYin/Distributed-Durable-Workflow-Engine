from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

SCRIPT_PATH = Path(__file__).resolve().parents[1] / "scripts" / "test-dur050-loadgen-cpu-loop.py"
SPEC = importlib.util.spec_from_file_location("dur050_cpu_loop", SCRIPT_PATH)
assert SPEC is not None and SPEC.loader is not None
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)

CPU_OVERAGE = "generator CPU exceeded 80% for more than 1% of the measurement window"
CPU_COVERAGE = "CPU samples cover less than 99% of the measurement window"


@pytest.fixture
def cpu_invalid_summary() -> dict:
    return {
        "status": "FAIL",
        "invalid_reason": CPU_OVERAGE,
        "accepted": 1,
        "rejected": 0,
        "ambiguous": 0,
        "generator_capacity_missed": 0,
        "generator_cpu": {
            "status": "FAIL",
            "invalid_reason": CPU_OVERAGE,
            "sampling_interval_ms": 1000,
            "window_seconds": 0.005,
            "samples": [
                {
                    "start_elapsed_seconds": 0,
                    "end_elapsed_seconds": 0.005,
                    "cpu_percent_normalized_per_core": 95,
                }
            ],
        },
    }


@pytest.mark.parametrize("has_summary_file", [True, False], ids=["summary-file", "stdout"])
def test_sub_interval_cpu_invalid_is_tolerated(
    cpu_invalid_summary: dict, has_summary_file: bool
) -> None:
    encoded = json.dumps(cpu_invalid_summary)
    summary_file = encoded.encode() if has_summary_file else None
    assert MODULE.classify_run(1, summary_file, encoded) == "sub_interval_cpu_invalid"


@pytest.mark.parametrize(
    ("returncode", "summary_changes", "cpu_changes"),
    [
        pytest.param(1, {"invalid_reason": f"{CPU_OVERAGE}; {CPU_COVERAGE}"}, {}, id="coverage"),
        pytest.param(
            1, {}, {"invalid_reason": f"{CPU_OVERAGE}; {CPU_COVERAGE}"}, id="nested-coverage"
        ),
        pytest.param(1, {}, {"window_seconds": 1.1}, id="long-window"),
        pytest.param(1, {}, {"window_seconds": 1}, id="exactly-one-interval"),
        pytest.param(1, {}, {"samples": [{}, {}]}, id="two-samples"),
        pytest.param(1, {"accepted": 0, "rejected": 1}, {}, id="rejected"),
        pytest.param(1, {"ambiguous": 1}, {}, id="ambiguous"),
        pytest.param(1, {"generator_capacity_missed": 1}, {}, id="capacity-missed"),
        pytest.param(2, {}, {}, id="different-exit-code"),
    ],
)
def test_other_failures_are_not_tolerated(
    cpu_invalid_summary: dict, returncode: int, summary_changes: dict, cpu_changes: dict
) -> None:
    cpu_invalid_summary.update(summary_changes)
    cpu_invalid_summary["generator_cpu"].update(cpu_changes)
    assert MODULE.classify_run(returncode, json.dumps(cpu_invalid_summary).encode(), "") == "fail"


def test_unparseable_output_fails() -> None:
    assert MODULE.classify_run(1, None, "loadgen terminated before writing JSON") == "fail"


def test_unparseable_summary_file_takes_precedence_over_stdout(cpu_invalid_summary: dict) -> None:
    assert MODULE.classify_run(1, b"{", json.dumps(cpu_invalid_summary)) == "fail"


def test_success_requires_exit_zero_and_a_passing_summary_file() -> None:
    encoded = json.dumps({"status": "PASS", "generator_cpu": {"status": "PASS"}})
    assert MODULE.classify_run(0, encoded.encode(), "") == "pass"
    assert MODULE.classify_run(1, encoded.encode(), "") == "fail"
    assert MODULE.classify_run(0, None, encoded) == "fail"
