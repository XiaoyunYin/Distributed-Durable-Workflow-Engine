from __future__ import annotations

import hashlib
import json
import sys
import time
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import j9a_hosted  # noqa: E402
import j9a_packet  # noqa: E402
import j9a_report  # noqa: E402
import j9a_workflow  # noqa: E402
from test_j9a_harness import FakeDriver, step_series  # noqa: E402

CAMPAIGN = "j9a-test-campaign"
ROWS = 20
SECOND = 10**9
ACTIVATION = "2026-12-01T07:00:00.000000Z"
ACTIVATION_NS = int(datetime(2026, 12, 1, 7, tzinfo=UTC).timestamp()) * SECOND
ORDERS = {1: ("off", "on"), 2: ("on", "off"), 3: ("off", "on")}


@pytest.fixture(autouse=True)
def small_fixture(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(j9a_report, "FIXTURE_ROWS", ROWS)


def stamp(ns: int) -> str:
    seconds, fraction = divmod(ns, SECOND)
    base = datetime.fromtimestamp(seconds, UTC).strftime("%Y-%m-%dT%H:%M:%S")
    return f"{base}.{fraction:09d}Z"


def manifest() -> list[dict[str, Any]]:
    return [
        {
            "event_id": f"id-{i:03d}",
            "event_type": "graph.advanced",
            "topic": "events",
            "payload_sha256": f"{i:064x}",
            "created_at": "2026-11-28T00:00:00Z",
            "aggregate_revision": 1,
        }
        for i in range(ROWS)
    ]


def seeded(mode: str, spacing_ms: int, *, late: int = 0) -> dict[str, Any]:
    """Row i publishes (i + 1) * spacing after activation. `late` rows miss the cutoff."""
    rows = manifest()
    final = []
    for i, row in enumerate(rows):
        at = ACTIVATION_NS + (i + 1) * spacing_ms * 10**6
        if i >= ROWS - late:
            at = ACTIVATION_NS + 601 * SECOND + i
        final.append(
            {
                "event_id": row["event_id"],
                "state": "PUBLISHED",
                "published_at": stamp(at),
                "relay_attempts": 1,
                "acked_attempts": 1,
            }
        )
    return {
        "evidence": {
            "mode": mode,
            "clock": {"activation": ACTIVATION},
            "initial_claimable": rows,
            "final_outbox": final,
            "broker": [
                {
                    "event_id": row["event_id"],
                    "event_type": row["event_type"],
                    "topic": row["topic"],
                    "payload_sha256": row["payload_sha256"],
                    "partition": 0,
                    "offset": i,
                }
                for i, row in enumerate(rows)
            ],
            "publication_starts": [],
            "wakeups": {"startup": 1, "poll": 0, "notify": 0},
        },
        "resource_samples": [{"active_claims": 0}],
    }


def rate(spacing_ms: int) -> dict[str, Any]:
    active = ROWS * spacing_ms * 10**6
    span = (ROWS - 1) * spacing_ms * 10**6
    return {
        "completed": True,
        "distinct_published": ROWS,
        "residual": 0,
        "active_duration_ns": active,
        "first_to_last_ns": span,
        "rows_per_active_second": ROWS / (active / SECOND),
        "rows_per_first_to_last_second": ROWS / (span / SECOND),
        "broker_copies": ROWS,
        "duplicate_broker_copies": 0,
    }


def workflow(mode: str, *, drain: str = "pass", valid: bool = True) -> dict[str, Any]:
    expired = drain == "drain_failure"
    return {
        "mode": mode,
        "seed": 7,
        "run_id": f"run-{mode}",
        "normalized_slots_sha256": "f" * 64,
        "admitted": 21002,
        "checked_population": 21002,
        "succeeded": 21002,
        "unpublished": 5 if expired else 0,
        "active_claims": 0,
        "sender_valid": valid,
        "checked": True,
        "coverage_ok": True,
        "replay_verified": True,
        "drain": drain,
        "drain_ns": 600 * SECOND if expired else 500 * SECOND,
        "quiet_ns": 0 if expired else 31 * SECOND,
        "step_verdict": "failed_gate",
    }


def meta(kind: str, job: int, modes: tuple[str, ...]) -> dict[str, Any]:
    return {
        "campaign": CAMPAIGN,
        "kind": kind,
        "job": job,
        "head": "a" * 40,
        "attempt": 1,
        "cleanup_verified": True,
        "arms": [{"mode": mode} for mode in modes],
    }


def write_zip(path: Path, members: dict[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, value in members.items():
            data = value if isinstance(value, bytes) else json.dumps(value).encode()
            archive.writestr(name, data)
    return path


def pair_packet(
    directory: Path,
    job: int,
    *,
    on_ms: int,
    off_ms: int,
    drains: tuple[str, str] = ("pass", "drain_failure"),
    sender_valid: bool = True,
) -> Path:
    modes = ORDERS[job]
    spacing = {"on": on_ms, "off": off_ms}
    rows = [
        workflow(mode, drain=drain, valid=sender_valid)
        for mode, drain in zip(modes, drains, strict=True)
    ]
    on_rate, off_rate = rate(on_ms), rate(off_ms)
    gain = on_ms * 3 <= off_ms
    members: dict[str, Any] = {
        "verdict.json": {
            "meta": meta("pair", job, modes),
            "rates": [rate(spacing[mode]) for mode in modes],
            "on_to_off_rate_ratio": on_rate["rows_per_active_second"]
            / off_rate["rows_per_active_second"],
            "registered_pair_gain": gain,
            "workflow_drain": rows,
        },
        "evidence/status.json": {"status": "PASS", "cleanup_verified": True, "unperformed": []},
        "evidence/manifest.json": manifest(),
        "evidence/job.json": {"job": job},
    }
    for number, (mode, row) in enumerate(zip(modes, rows, strict=True), start=1):
        members[f"evidence/seeded-{number}.json"] = seeded(mode, spacing[mode])
        members[f"evidence/activation-{number}.json"] = {"activation": ACTIVATION}
        members[f"evidence/workflow-{number}.json"] = row
    return write_zip(directory / f"j9a-pair-{job}" / "j9a.zip", members)


def invalid_packet(directory: Path, job: int) -> Path:
    return write_zip(
        directory / f"j9a-pair-{job}" / "j9a.zip",
        {
            "evidence/status.json": {
                "status": "STOPPED",
                "stage": "workflow-off",
                "unperformed": ["off", "on"],
            },
            "evidence/stop.json": {"detail": "command-119-docker-timeout", "stage": "workflow-off"},
            "evidence/seed-identity-1.json": {"runner": f"1/hosted/{job}", "mode": "off"},
            "evidence/seeded-1.json": seeded("off", 100),
        },
    )


def bridge_packet(directory: Path) -> Path:
    return write_zip(
        directory / "j9a-bridge-0" / "j9a.zip",
        {
            "verdict.json": {
                "meta": meta("bridge", 0, ("off",)),
                "registered_pair_gain": False,
                "workflow_drain": [workflow("off", drain="drain_failure")],
            },
            "evidence/status.json": {"status": "PASS", "cleanup_verified": True},
            "evidence/workflow-1.json": workflow("off", drain="drain_failure"),
        },
    )


def sealed_sender(
    path: Path, spec: dict[str, Any], *, missed: tuple[int, int] | None = None
) -> list[dict[str, Any]]:
    """Write a closed sender journal; `missed=(sequence, lateness_ns)` refuses that offer early."""
    from j2_checked_cut_fixture import ORIGIN, make_plan
    from j2_schedule import schedule_slots, sender_report

    assert spec["origin_ns"] == ORIGIN
    slots = list(schedule_slots(spec))
    plan = make_plan(spec, slots)
    encode = j9a_workflow.json_bytes
    schema = spec["dispatch_journal"]
    schedule_sha = j9a_workflow.sha(path / "schedule.json")
    prefix = [
        encode(
            {
                "event": "plan",
                "plan": plan,
                "schema": schema,
                "schedule_sha256": schedule_sha,
                "origin_ns": ORIGIN,
            }
        )
    ]
    outcomes: list[bytes] = []

    def flush(batch: int, at: int) -> bytes:
        return encode(
            {
                "event": "flush",
                "batch": batch,
                "sync_entry_ns": at,
                "sync_return_ns": at,
                "directory_sync_return_ns": at,
                "lock_acquired_ns": None,
            }
        )

    for number, (row, (at, cutoff)) in enumerate(zip(plan["rows"], slots, strict=True)):
        key = row["key"]
        row["outcome"] = "NOT_SENT"
        request = encode(row["request"]).rstrip(b"\n")
        prefix.append(
            encode(
                {
                    "event": "intent",
                    "sequence": number,
                    "key": key,
                    "workflow_id": key,
                    "at_ns": at - ORIGIN,
                    "cutoff_ns": cutoff - ORIGIN,
                    "request_sha256": hashlib.sha256(request).hexdigest(),
                    "prepared_ns": -5 * SECOND,
                }
            )
        )
        batch = number // 64 + 1
        if missed is not None and number == missed[0]:
            late = at - ORIGIN + missed[1]
            outcomes.append(
                encode(
                    {
                        "event": "outcome",
                        "batch": batch,
                        "sequence": number,
                        "key": key,
                        "acknowledged_workflow_id": None,
                        "dispatch_intent_ns": late,
                        "transport_entry_ns": None,
                        "request_written_ns": None,
                        "completed_ns": None,
                        "refusal_ns": late,
                        "in_flight_at_release": 0,
                        "write_callbacks": 0,
                        "status": 0,
                        "outcome": "unsent",
                        "error": "missed-deadline",
                    }
                )
            )
            continue
        outcomes.append(
            encode(
                {
                    "event": "outcome",
                    "batch": batch,
                    "sequence": number,
                    "key": key,
                    "acknowledged_workflow_id": key,
                    "dispatch_intent_ns": at - ORIGIN,
                    "transport_entry_ns": at - ORIGIN,
                    "request_written_ns": at - ORIGIN,
                    "completed_ns": at - ORIGIN + 1,
                    "refusal_ns": None,
                    "in_flight_at_release": 1,
                    "write_callbacks": 1,
                    "status": 201,
                    "outcome": "accepted",
                    "error": "",
                }
            )
        )
        if number % 64 == 63 or number == len(slots) - 1:
            outcomes.append(flush(batch, at - ORIGIN + 1))
    # The header must bind the final immutable NOT_SENT plan.
    prefix[0] = encode(
        {
            "event": "plan",
            "plan": plan,
            "schema": schema,
            "schedule_sha256": schedule_sha,
            "origin_ns": ORIGIN,
        }
    )
    precommitted = b"".join(prefix)
    seals = encode(
        {
            "event": "precommit",
            "count": len(slots),
            "sha256": hashlib.sha256(precommitted).hexdigest(),
        }
    )
    suffix = b"".join([flush(0, -4 * SECOND), *outcomes])
    closed = encode(
        {"event": "closed", "count": len(slots), "sha256": hashlib.sha256(suffix).hexdigest()}
    )
    raw = precommitted + seals + suffix + closed
    (path / "sender-journal.jsonl").write_bytes(raw)
    skipped = None if missed is None else missed[0]
    committed = [row["key"] for i, row in enumerate(plan["rows"]) if i != skipped]
    report = sender_report(raw, spec, committed, schedule_sha256=schedule_sha)
    j9a_workflow.write(path / "sender-report.json", report)
    assert report["closed"] and not report["outside_slot"] and not report["torn_suffix"]
    assert report["offered"] == 21_002
    if missed is None:
        assert not report["timing_exceptions"] and report["all_accepted_verdict"] == "PASS"
    return plan["rows"]


def test_single_missed_deadline_fails_the_j2_sender_gate_for_q7_and_q8(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The q7 stop: 21,001 of 21,002 offers sent and admitted, one refused 42.735331 ms late.

    J9a imports J2's sender-validity rule unchanged, so q8 must fail on the same fixture.
    """
    import inspect

    from j2_checked_cut_fixture import ORIGIN
    from j2_qualification_evidence import file_record

    spec = j9a_workflow.schedule("j9a-q8-aaaaaaaa", 1, "on", "j2-harness", ORIGIN)
    arm = tmp_path / "arm"
    j9a_workflow.write(arm / "schedule.json", spec)
    sealed_sender(arm, spec, missed=(17_542, 42_735_331))
    sender = j9a_workflow.read(arm / "sender-report.json")
    (exception,) = sender["timing_exceptions"]
    assert exception["reason"] == exception["error"] == "missed-deadline"
    assert exception["outcome"] == "unsent" and exception["sequence"] == 17_542
    assert exception["recorded_intent_lateness_ns"] == 42_735_331
    assert sender["explicitly_unsent"] == [exception["key"]]
    assert len(sender["sent_keys"]) == len(sender["durable_admissions"]) == 21_001
    assert sender["all_accepted_verdict"] == "FAIL" and sender["offered"] == 21_002
    # Pin the J2 rule that J9a imports: any timing exception invalidates the sender.
    assert "timing_exceptions" in inspect.getsource(
        j9a_workflow.tool("j2_integrated_evidence").summarize_episode
    )
    j9a_workflow.write(arm / "drain-result.json", {"admitted": 21_001})
    j9a_workflow.write(arm / "snapshot.json", {})
    j9a_workflow.write(arm / "recomputed-checker.json", {"verdict": "PASS"})
    j9a_workflow.write(
        arm / "independent-checker.json",
        {"verdict": "PASS", "identities": 21_001, "snapshot": file_record(arm / "snapshot.json")},
    )
    for cut in ("before", "after"):
        (arm / f"relay-{cut}.prom").write_text("# TYPE durable_j9a_relay_stage_seconds histogram\n")
    monkeypatch.setattr(
        j9a_workflow.tool("j2_integrated_evidence"),
        "summarize_episode",
        # J2's verdict for this sender: any timing exception leaves the sender invalid.
        lambda _: {"sender_valid": not sender["timing_exceptions"], "cohorts": {}},
    )
    with pytest.raises(ValueError, match="invalid J2 sender"):
        j9a_workflow.replay_episode(arm, "on", tmp_path)


def test_q6_shaped_step_stop_flows_through_hosted_packet_and_report(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from j2_checked_cut_fixture import ORIGIN
    from j2_control_evidence import gates_samples
    from j2_measure_telemetry import cell_samples
    from j2_offline import bins_gate, utc_ns
    from j2_qualification_evidence import file_record

    head = "a" * 40
    source = tmp_path / "stopped"
    out = source / "evidence"
    gap = 5_934_521_000
    spec = j9a_workflow.schedule(CAMPAIGN, 2, "off", "j2-harness", ORIGIN)

    def perform(job: j9a_hosted.Job) -> None:
        job.driver = FakeDriver(out / "profile")
        job.stage, job.pending = "workflow-off", ["off"]
        arm = out / "profile/workflow-arm-2"
        job.driver.output = arm
        j9a_workflow.write(out / "workflow-1.json", workflow("on"))
        j9a_workflow.write(arm / "schedule.json", spec)
        plan = sealed_sender(arm, spec)
        raw = step_series(spec, gap)
        j9a_workflow.write(arm / "prometheus-samples.json", raw)
        j9a_workflow.write(arm / "cell-scrape-evidence.json", cell_samples(raw, spec))
        residual = {
            "classification": "drain_failure",
            "check_status": "PASS",
            "drain_seconds": 600,
            "admitted": 21_002,
            "succeeded": 21_002,
            "unpublished": 7460,
            "claimed": 0,
        }
        j9a_workflow.write(arm / "drain-result.json", residual)
        j9a_workflow.write(arm / "snapshot.json", {})
        j9a_workflow.write(
            arm / "independent-checker.json",
            {
                "verdict": "PASS",
                "identities": 21_002,
                "snapshot": file_record(arm / "snapshot.json"),
            },
        )
        j9a_workflow.write(arm / "recomputed-checker.json", {"verdict": "PASS"})
        for cut in ("before", "after"):
            (arm / f"relay-{cut}.prom").write_text(
                "# TYPE durable_j9a_relay_stage_seconds histogram\n"
            )
        first, last = spec["hold_end_ns"], spec["stop_ns"]
        rows = []
        for item in plan[13_702:]:
            at = utc_ns(item["scheduled_at"])
            rows.append(
                {
                    "workflow_id": item["key"],
                    "scheduled_ns": at,
                    "status": "observed",
                    "terminal_state": "SUCCEEDED",
                    "raw_end_to_end_ns": 1,
                    "terminal_ns": at + 1 if len(rows) < 2749 else last + 1,
                }
            )
        gate = bins_gate(rows, gates_samples(raw), first, last, True, checked_expiry=True)
        assert len(rows) == 7300 and all(row["samples"] for row in gate["bins"])
        assert gate["status"] == "invalid_gate_inputs" and gate["maximum_sample_gap_ns"] == gap
        cohort = {
            "offered": len(rows),
            "admitted": len(rows),
            "checked_success": len(rows),
            "in_window_success": [row["workflow_id"] for row in rows if row["terminal_ns"] < last],
            "gate": gate,
        }
        # Reuse J2's sender and complete-sample gate with a synthetic checked cohort.
        monkeypatch.setattr(
            j9a_workflow.tool("j2_integrated_evidence"),
            "summarize_episode",
            lambda _: {"sender_valid": True, "cohorts": {"step": cohort}},
        )
        j9a_workflow.replay_episode(
            arm,
            "off",
            out,
            identity={
                "campaign": CAMPAIGN,
                "head": head,
                "kind": "pair",
                "job": 2,
                "arm_index": 2,
            },
        )

    monkeypatch.setenv("J9A_STARTED", str(int(time.time())))
    monkeypatch.setattr(j9a_hosted, "admission", lambda _: head)
    monkeypatch.setattr(j9a_hosted.Job, "perform", perform)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "j9a_hosted.py",
            "--kind",
            "pair",
            "--job",
            "2",
            "--campaign",
            CAMPAIGN,
            "--reviewed-head",
            head,
            "--j2-source",
            str(tmp_path),
            "--output",
            str(out),
            "--scratch",
            str(tmp_path / "scratch"),
        ],
    )
    assert j9a_hosted.main() == 1
    status = j9a_workflow.read(out / "status.json")
    assert status["status"] == "INVALID" and status["reason"] == "J9A_STEP_GATE_INVALID", (
        "J9A_MUT_STEP_STATUS"
    )
    assert status["mode"] == "off" and status["arm_verdict"] == "incomplete"
    assert status["unstarted_cells"] == [] and status["cleanup_verified"] is True
    stop = j9a_workflow.read(out / "stop.json")
    assert stop["stage"] == "workflow-off" and stop["cleanup_verified"] is True
    assert any(row["source"].startswith("closeout:diagnostics") for row in stop["errors"])
    step = stop["step_stop"]
    assert step["schema"] == "j9a.step-stop.v1" and step["j2_status"] == "invalid_gate_inputs"
    assert step["run_id"] == spec["run_id"] and step["cohort"] == "step"
    assert [step["start_ns"], step["end_ns"]] == [spec["hold_end_ns"], spec["stop_ns"]]
    assert step["health_count_window_ns"] == [spec["origin_ns"], spec["stop_ns"]]
    assert step["gate_maximum_gap_ns"] == gap and step["allowed_maximum_gap_ns"] == 5 * SECOND
    assert [
        step[k] for k in ("offered", "admitted", "checked_success", "in_window_success_count")
    ] == [7300, 7300, 7300, 2749]
    assert step["failed_queries"] == 4 and step["failed_scrapes"] == 0
    assert step["unavailable_inputs"] == []
    assert set(step["affected_series"]) == step["series"].keys()
    assert all(row == {"maximum_gap_ns": gap, "empty_bins": []} for row in step["series"].values())
    packet = tmp_path / "j9a-pair-123-2.zip"
    j9a_packet.pack(source, packet)
    with zipfile.ZipFile(packet) as archive:
        assert not {"verdict.json", "evidence/workflow-2.json", "evidence/index.json"}.intersection(
            archive.namelist()
        )
    sibling1, sibling3 = [pair_packet(tmp_path, job, on_ms=100, off_ms=800) for job in (1, 3)]
    report_path = tmp_path / "report.json"
    packets = [sibling1, packet, sibling3, bridge_packet(tmp_path)]
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "j9a_report.py",
            "--campaign",
            CAMPAIGN,
            "--out",
            str(report_path),
            *[arg for path in packets for arg in ("--packet", str(path))],
        ],
    )
    assert j9a_report.main() == 0
    report = j9a_workflow.read(report_path)
    invalid = report["packets"][1]
    assert invalid["step_stop"] == step, "J9A_MUT_REPORT_STOP"
    assert invalid["completed_workflow_arms"][0]["mode"] == "on"
    assert invalid["checked_residual"]["unpublished"] == 7460
    assert report["campaign_disposition"]["gain_claim"] == "WITHHELD"
    assert report["campaign_disposition"]["bridge"] == "valid"
    assert [row["state"] for row in report["campaign_disposition"]["pairs"]] == [
        "valid_passing",
        "invalid",
        "valid_passing",
    ]
    printed = capsys.readouterr().out
    for text in (
        "pair job 2 off arm 2 step status invalid_gate_inputs",
        "5934521000 ns",
        "allowed 5000000000 ns",
        "j2_unpublished",
        "empty bins []",
        "failed queries 4, failed scrapes 0",
        "!/evidence/profile/workflow-arm-2/",
    ):
        assert text in printed

    monkeypatch.setattr(j9a_packet, "CAP", 16 << 10)
    bounded = tmp_path / "bounded.zip"
    with pytest.raises(ValueError, match="compressed evidence cap"):
        j9a_packet.pack(source, bounded)
    partial = j9a_report.report_packet(bounded, CAMPAIGN)
    assert partial["step_stop"] == step and partial["detail"]["status"]["bounded"] is True
    assert partial["checked_residual"]["unpublished"] == 7460
    assert partial["completed_workflow_arms"][0]["mode"] == "on"


def test_pre_measurement_stop_is_reported_outside_measured_packets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    packet = write_zip(
        tmp_path / "j9a-observer-qualification-123-0.zip",
        {
            "evidence/status.json": {
                "status": "STOPPED",
                "kind": "observer-qualification",
                "job": 0,
            },
            "evidence/stop.json": {"detail": "budget forecast refused the second observer arm"},
        },
    )
    destination = tmp_path / "report.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "j9a_report.py",
            "--campaign",
            CAMPAIGN,
            "--packet",
            str(packet),
            "--out",
            str(destination),
        ],
    )
    assert j9a_report.main() == 0
    report = j9a_workflow.read(destination)
    assert report["packets"] == [] and report["qualification_stops"][0]["job"] == 0
    claim = report["campaign_disposition"]
    assert claim["gain_claim"] == "WITHHELD" and claim["bridge"] == "unperformed"
    assert [row["state"] for row in claim["pairs"]] == ["unperformed"] * 3
    assert "budget forecast refused" in claim["withheld_reasons"][0]


def test_pair_above_the_floor_is_valid_and_passing(tmp_path: Path) -> None:
    path = pair_packet(tmp_path, 2, on_ms=100, off_ms=1000)
    report = j9a_report.report_packet(path, CAMPAIGN)
    assert report["classification"] == "pair" and report["job"] == 2
    assert report["valid"] and report["passing"] and report["ratio_meets_floor"]
    assert report["on_to_off_rate_ratio"] == pytest.approx(10.0, rel=1e-12)
    assert report["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert report["order"] == ["on", "off"]
    assert [row["drain"] for row in report["workflow_drain"]] == ["pass", "drain_failure"]
    assert all(arm["activation_marker_cross_checked"] for arm in report["arms"])


def test_pair_exactly_at_the_floor_passes_using_unrounded_values(tmp_path: Path) -> None:
    report = j9a_report.report_packet(pair_packet(tmp_path, 1, on_ms=100, off_ms=300), CAMPAIGN)
    assert report["passing"] and report["on_to_off_rate_ratio"] == pytest.approx(3.0)


def test_pair_just_below_the_floor_is_valid_but_not_passing(tmp_path: Path) -> None:
    report = j9a_report.report_packet(pair_packet(tmp_path, 3, on_ms=100, off_ms=299), CAMPAIGN)
    assert report["valid"] and not report["passing"] and not report["ratio_meets_floor"]
    assert report["on_to_off_rate_ratio"] < 3.0


def test_pair_below_the_floor_stays_in_the_record(tmp_path: Path) -> None:
    report = j9a_report.report_packet(pair_packet(tmp_path, 3, on_ms=100, off_ms=250), CAMPAIGN)
    assert report["valid"] and not report["passing"]
    assert report["on_to_off_rate_ratio"] == pytest.approx(2.5)
    assert report["recomputed_matches_verdict"]


def test_packet_without_a_verdict_is_invalid_with_its_stop_reason(tmp_path: Path) -> None:
    report = j9a_report.report_packet(invalid_packet(tmp_path, 1), CAMPAIGN)
    assert report["classification"] == "invalid" and report["job"] == 1
    assert not report["valid"] and not report["passing"]
    assert report["detail"]["stop"]["detail"] == "command-119-docker-timeout"
    assert report["detail"]["status"]["status"] == "STOPPED"
    assert "arms" not in report  # nothing is recomputed for an unsealed packet


def bootstrap_stop(path: Path, modes: list[str]) -> Path:
    return write_zip(
        path,
        {
            "evidence/status.json": {
                "status": "STOPPED",
                "stage": "bootstrap",
                "unperformed": modes,
            },
            "evidence/stop.json": {"detail": "bash exited 1", "stage": "bootstrap"},
        },
    )


def test_bootstrap_stops_use_artifact_folder_or_filename(tmp_path: Path) -> None:
    pair = bootstrap_stop(tmp_path / "j9a-pair-123-1" / "j9a.zip", ["off", "on"])
    bridge = bootstrap_stop(tmp_path / "j9a-bridge-123-0.zip", ["off"])
    packets = [j9a_report.report_packet(path, CAMPAIGN) for path in (pair, bridge)]
    assert [(item["kind"], item["job"]) for item in packets] == [("pair", 1), ("bridge", 0)]
    for item in packets:
        assert item["classification"] == "unperformed"
        assert item["detail"]["stop"]["detail"] == "bash exited 1"
        assert not item["valid"] and not item["campaign_verified"]
    decision = j9a_report.disposition(packets)
    assert decision["gain_claim"] == "WITHHELD" and decision["bridge"] == "unperformed"
    assert decision["pairs"][0] == {"job": 1, "state": "unperformed", "detail": "bash exited 1"}
    assert "bridge is unperformed: bash exited 1" in decision["withheld_reasons"]


def test_bootstrap_stop_duplicates_a_sealed_job(tmp_path: Path) -> None:
    early = bootstrap_stop(tmp_path / "j9a-pair-123-1.zip", ["off", "on"])
    sealed = pair_packet(tmp_path, 1, on_ms=100, off_ms=1000)
    packets = [j9a_report.report_packet(path, CAMPAIGN) for path in (early, sealed)]
    with pytest.raises(j9a_report.ReportError, match="two packets for pair job 1"):
        j9a_report.disposition(packets)


def test_unsealed_evidence_must_agree_with_artifact_name(tmp_path: Path) -> None:
    path = write_zip(
        tmp_path / "j9a-pair-123-1" / "j9a.zip",
        {"evidence/seed-identity-1.json": {"runner": "1/hosted/2"}},
    )
    with pytest.raises(
        j9a_report.ReportError, match="packet identity differs from its artifact name"
    ):
        j9a_report.report_packet(path, CAMPAIGN)


def test_invalid_pair_with_a_verdict_but_invalid_sender(tmp_path: Path) -> None:
    path = pair_packet(tmp_path, 2, on_ms=100, off_ms=1000, sender_valid=False)
    report = j9a_report.report_packet(path, CAMPAIGN)
    assert not report["valid"] and not report["passing"]
    assert any("sender_valid" in problem for problem in report["problems"])


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("distinct_published", ROWS - 1),
        ("active_duration_ns", ROWS * 100 * 10**6 + 1),
        ("rows_per_active_second", 123.0),
        ("duplicate_broker_copies", 1),
    ],
)
def test_recomputed_rate_mismatch_is_a_hard_error(tmp_path: Path, key: str, value: Any) -> None:
    path = pair_packet(tmp_path, 2, on_ms=100, off_ms=1000)
    with zipfile.ZipFile(path) as archive:
        members = {name: archive.read(name) for name in archive.namelist()}
    verdict = json.loads(members["verdict.json"])
    verdict["rates"][0][key] = value  # job 2 is on -> off, so arm 1 is `on`
    members["verdict.json"] = json.dumps(verdict).encode()
    write_zip(path, members)
    with pytest.raises(j9a_report.ReportError, match=r"j9a-pair-2/j9a\.zip arm 1 \(on\)"):
        j9a_report.report_packet(path, CAMPAIGN)


def test_verdict_ratio_and_gain_must_match_the_recomputation(tmp_path: Path) -> None:
    path = pair_packet(tmp_path, 2, on_ms=100, off_ms=250)
    with zipfile.ZipFile(path) as archive:
        members = {name: archive.read(name) for name in archive.namelist()}
    verdict = json.loads(members["verdict.json"])
    verdict["registered_pair_gain"] = True
    members["verdict.json"] = json.dumps(verdict).encode()
    write_zip(path, members)
    with pytest.raises(j9a_report.ReportError, match="recomputed gain False"):
        j9a_report.report_packet(path, CAMPAIGN)


def test_oversized_needed_member_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = pair_packet(tmp_path, 2, on_ms=100, off_ms=1000)
    size = zipfile.ZipFile(path).getinfo("evidence/seeded-1.json").file_size
    monkeypatch.setattr(j9a_report, "MAX_MEMBER", size - 1)
    with pytest.raises(j9a_report.ReportError, match=r"refusing to read evidence/seeded-1\.json"):
        j9a_report.report_packet(path, CAMPAIGN)


def test_oversized_member_the_tool_does_not_need_is_never_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = pair_packet(tmp_path, 2, on_ms=100, off_ms=1000)
    with zipfile.ZipFile(path, "a") as archive:
        archive.writestr("evidence/profile/workflow-arm-1/live-checker.json", b"x" * 100_000)
    biggest_needed = max(
        info.file_size
        for info in zipfile.ZipFile(path).infolist()
        if "profile" not in info.filename
    )
    monkeypatch.setattr(j9a_report, "MAX_MEMBER", biggest_needed)
    assert j9a_report.report_packet(path, CAMPAIGN)["valid"]


def test_real_member_limit_is_64_mib() -> None:
    assert j9a_report.MAX_MEMBER == 64 << 20


def test_campaign_with_two_valid_pairs_and_one_invalid_pair_is_withheld(tmp_path: Path) -> None:
    packets = [
        j9a_report.report_packet(invalid_packet(tmp_path, 1), CAMPAIGN),
        j9a_report.report_packet(pair_packet(tmp_path, 2, on_ms=100, off_ms=1000), CAMPAIGN),
        j9a_report.report_packet(pair_packet(tmp_path, 3, on_ms=100, off_ms=900), CAMPAIGN),
        j9a_report.report_packet(bridge_packet(tmp_path), CAMPAIGN),
    ]
    decision = j9a_report.disposition(packets)
    assert decision["gain_claim"] == "WITHHELD"
    assert [pair["state"] for pair in decision["pairs"]] == [
        "invalid",
        "valid_passing",
        "valid_passing",
    ]
    assert decision["bridge"] == "valid"
    assert decision["withheld_reasons"] == [
        "pair 1 is invalid: command-119-docker-timeout",
    ]


def test_missing_pair_is_unperformed_and_withholds_the_claim(tmp_path: Path) -> None:
    packets = [
        j9a_report.report_packet(pair_packet(tmp_path, 2, on_ms=100, off_ms=1000), CAMPAIGN),
        j9a_report.report_packet(pair_packet(tmp_path, 3, on_ms=100, off_ms=900), CAMPAIGN),
    ]
    decision = j9a_report.disposition(packets)
    assert decision["gain_claim"] == "WITHHELD"
    assert "pair 1 is unperformed: no packet supplied" in decision["withheld_reasons"]
    assert "bridge is unperformed" in decision["withheld_reasons"]


def test_valid_failing_pair_withholds_the_claim_but_keeps_the_pair(tmp_path: Path) -> None:
    packets = [
        j9a_report.report_packet(pair_packet(tmp_path, 1, on_ms=100, off_ms=250), CAMPAIGN),
        j9a_report.report_packet(pair_packet(tmp_path, 2, on_ms=100, off_ms=1000), CAMPAIGN),
        j9a_report.report_packet(pair_packet(tmp_path, 3, on_ms=100, off_ms=900), CAMPAIGN),
        j9a_report.report_packet(bridge_packet(tmp_path), CAMPAIGN),
    ]
    decision = j9a_report.disposition(packets)
    assert decision["gain_claim"] == "WITHHELD"
    assert decision["pairs"][0]["state"] == "valid_failing"


def test_three_passing_pairs_and_a_valid_bridge_are_eligible(tmp_path: Path) -> None:
    packets = [
        j9a_report.report_packet(pair_packet(tmp_path, job, on_ms=100, off_ms=1000), CAMPAIGN)
        for job in (1, 2, 3)
    ] + [j9a_report.report_packet(bridge_packet(tmp_path), CAMPAIGN)]
    decision = j9a_report.disposition(packets)
    assert decision["gain_claim"] == "ELIGIBLE" and decision["withheld_reasons"] == []
    assert decision["not_checked_by_this_tool"]


def test_bridge_is_classified_and_reports_its_checked_expiry(tmp_path: Path) -> None:
    report = j9a_report.report_packet(bridge_packet(tmp_path), CAMPAIGN)
    assert report["classification"] == "bridge" and report["job"] == 0
    assert report["valid"] and not report["passing"]
    assert report["workflow_drain"][0]["drain"] == "drain_failure"
    assert "arms" not in report


def test_wrong_campaign_and_wrong_arm_order_are_refused(tmp_path: Path) -> None:
    path = pair_packet(tmp_path, 2, on_ms=100, off_ms=1000)
    with pytest.raises(j9a_report.ReportError, match="verdict campaign"):
        j9a_report.report_packet(path, "another-campaign")
    with zipfile.ZipFile(path) as archive:
        members = {name: archive.read(name) for name in archive.namelist()}
    verdict = json.loads(members["verdict.json"])
    verdict["meta"]["job"] = 1  # job 1 registers off -> on
    members["verdict.json"] = json.dumps(verdict).encode()
    write_zip(path, members)
    with pytest.raises(j9a_report.ReportError, match="arm order"):
        j9a_report.report_packet(path, CAMPAIGN)


def test_equality_aliases_are_resolved_and_hash_checked(tmp_path: Path) -> None:
    path = pair_packet(tmp_path, 2, on_ms=100, off_ms=1000)
    with zipfile.ZipFile(path) as archive:
        members = {name: archive.read(name) for name in archive.namelist()}
    registered = members.pop("evidence/manifest.json")
    members["evidence/manifest-copy.json"] = registered
    digest = hashlib.sha256(registered).hexdigest()
    members["evidence/equalities.json"] = json.dumps(
        {"manifest.json": {"source": "manifest-copy.json", "sha256": digest}}
    ).encode()
    write_zip(path, members)
    assert j9a_report.report_packet(path, CAMPAIGN)["valid"]
    members["evidence/equalities.json"] = json.dumps(
        {"manifest.json": {"source": "manifest-copy.json", "sha256": "0" * 64}}
    ).encode()
    write_zip(path, members)
    with pytest.raises(j9a_report.ReportError, match="equality source hash differs"):
        j9a_report.report_packet(path, CAMPAIGN)


def test_cutoff_residual_is_reported_as_incomplete_and_mismatch_is_caught(tmp_path: Path) -> None:
    path = pair_packet(tmp_path, 2, on_ms=100, off_ms=1000)
    with zipfile.ZipFile(path) as archive:
        members = {name: archive.read(name) for name in archive.namelist()}
    members["evidence/seeded-2.json"] = json.dumps(seeded("off", 1000, late=2)).encode()
    write_zip(path, members)
    # The verdict still claims a completed off arm, so the recomputation must disagree.
    with pytest.raises(j9a_report.ReportError, match=r"arm 2 \(off\): recomputed completed False"):
        j9a_report.report_packet(path, CAMPAIGN)


def test_cli_writes_the_report_and_prints_a_table(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    out = tmp_path / "report.json"
    packet = pair_packet(tmp_path, 2, on_ms=100, off_ms=1000)
    monkeypatch.setattr(
        sys,
        "argv",
        ["j9a_report", "--campaign", CAMPAIGN, "--packet", str(packet), "--out", str(out)],
    )
    assert j9a_report.main() == 0
    written = json.loads(out.read_text(encoding="utf-8"))
    assert written["schema"] == "j9a.report.v1"
    assert written["campaign_disposition"]["gain_claim"] == "WITHHELD"
    shown = capsys.readouterr().out
    assert "| j9a-pair-2/j9a.zip | pair | 2 | True |" in shown
    assert "Registered gain: WITHHELD" in shown


def test_cli_exits_nonzero_and_names_the_packet_on_a_hard_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    out = tmp_path / "report.json"
    packet = pair_packet(tmp_path, 2, on_ms=100, off_ms=1000)
    monkeypatch.setattr(
        sys,
        "argv",
        ["j9a_report", "--campaign", "wrong", "--packet", str(packet), "--out", str(out)],
    )
    assert j9a_report.main() == 1
    assert "j9a-pair-2/j9a.zip" in capsys.readouterr().err
    assert not out.exists()
