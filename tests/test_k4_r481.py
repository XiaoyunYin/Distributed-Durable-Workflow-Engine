"""R481: read-only K4 observer snapshots survive a short runner stall; nothing else is retried."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import dur053_k3 as k3  # noqa: E402
import dur053_k4_driver as driver  # noqa: E402

SNAPSHOT = json.dumps(dict(clock=10.0, connections=[dict(count=2)], workflows=[], attempts=[]))


def make_driver(tmp_path, monkeypatch, outcomes):
    """Real K4Driver; only subprocess.run is faked. Each outcome is 'timeout', 'exit1' or 'ok'."""
    calls = []

    def run(args, **kwargs):
        calls.append(dict(args=args, timeout=kwargs["timeout"], input=kwargs["input"]))
        outcome = outcomes[len(calls) - 1]
        if outcome == "timeout":
            raise subprocess.TimeoutExpired(args, kwargs["timeout"], output="", stderr="")
        stdout = SNAPSHOT if outcome == "ok" else "boom"
        return subprocess.CompletedProcess(args, 0 if outcome == "ok" else 1, stdout, "")

    monkeypatch.setattr(k3.subprocess, "run", run)
    d = driver.K4Driver(tmp_path, tmp_path)
    d.episode_output = tmp_path
    return d, calls


def journal(tmp_path):
    return [json.loads(line) for line in (tmp_path / "commands.jsonl").read_text().splitlines()]


@pytest.mark.parametrize("stalls", [1, 2])
def test_observer_snapshot_retries_transient_timeouts(tmp_path, monkeypatch, stalls):
    d, calls = make_driver(tmp_path, monkeypatch, ["timeout"] * stalls + ["ok"])
    doc = d.snapshot("db", light=True)
    assert doc["clock"] == 10.0 and len(calls) == stalls + 1
    assert all(c["input"].startswith("/* K4 observer */") for c in calls)
    assert all(c["timeout"] <= driver.OBSERVER_READ_TIMEOUT for c in calls)
    rows = journal(tmp_path)
    # Every attempt, including the failed ones, has its own journal id and numbered output.
    assert [r["event"] for r in rows] == ["start", "error"] * stalls + ["start", "finish"]
    assert len({r["id"] for r in rows}) == stalls + 1
    errors = [r["error"] for r in rows if r["event"] == "error"]
    assert errors == [f"command-{n:03d}-docker-timeout" for n in range(1, stalls + 1)]
    for n in range(1, stalls + 1):
        assert (tmp_path / f"command-{n:03d}.txt").is_file()


def test_persistent_observer_timeout_keeps_the_error_the_collection_failure_records(
    tmp_path, monkeypatch
):
    d, calls = make_driver(tmp_path, monkeypatch, ["timeout"] * 6)
    with pytest.raises(TimeoutError) as caught:
        d.snapshot("db", light=True)
    # The last attempt's error propagates unchanged; the run() handler stores str(error).
    assert str(caught.value) == "command-003-docker-timeout"
    assert len(calls) == driver.OBSERVER_READ_ATTEMPTS == 3
    rows = journal(tmp_path)
    assert [r["event"] for r in rows] == ["start", "error"] * 3
    assert [r["error"] for r in rows[1::2]] == [
        f"command-{n:03d}-docker-timeout" for n in (1, 2, 3)
    ]
    # The reconciliation loop reads through the same path and sees the same error shape.
    with pytest.raises(TimeoutError, match="command-006-docker-timeout"):
        driver.reconciliation_round(lambda: d.snapshot("db", light=True), lambda: {}, None, 0)


def test_observer_retry_respects_total_deadline(tmp_path, monkeypatch):
    monkeypatch.setattr(driver, "OBSERVER_READ_DEADLINE", 0.5)
    d, calls = make_driver(tmp_path, monkeypatch, ["timeout", "ok"])
    with pytest.raises(TimeoutError, match="command-001-docker-timeout"):
        d.snapshot("db", light=True)
    assert len(calls) == 1 and calls[0]["timeout"] <= 0.5


def test_observer_does_not_retry_a_failed_exit(tmp_path, monkeypatch):
    d, calls = make_driver(tmp_path, monkeypatch, ["exit1", "ok"])
    with pytest.raises(ValueError, match="exit-1"):
        d.snapshot("db", light=True)
    assert len(calls) == 1


def test_non_observer_psql_and_other_commands_are_never_retried(tmp_path, monkeypatch):
    d, calls = make_driver(tmp_path, monkeypatch, ["timeout", "timeout"])
    with pytest.raises(TimeoutError, match="command-001-docker-timeout"):
        d.base.sql("UPDATE engine.workflow_executions SET state='x'", "db")
    with pytest.raises(TimeoutError, match="command-002-kubectl-timeout"):
        d.base.k("get", "pods")
    assert len(calls) == 2
    assert calls[0]["timeout"] == 180
