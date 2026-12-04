from __future__ import annotations

import json
import random
import shutil
import subprocess
import sys
import time
import zipfile
from argparse import Namespace
from base64 import b64encode
from collections import Counter
from contextlib import nullcontext
from pathlib import Path
from threading import Event, Thread
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, Mock, call

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import j2_integrated_diagnostics as diagnostics  # noqa: E402
import j2_measure_telemetry as telemetry  # noqa: E402
import j2_schedule_rehearsal as rehearsal  # noqa: E402
import j9a_hosted  # noqa: E402
import j9a_packet  # noqa: E402
import j9a_workflow  # noqa: E402

CANDIDATE = "localhost:5001/dur053-runtime@sha256:" + "a" * 64
BASELINE = "localhost:5001/dur053-runtime@sha256:" + "b" * 64
WORKER = "localhost:5001/dur053-worker@sha256:" + "c" * 64
CANDIDATE_EXPORTER = "localhost:5001/j9a-observer@sha256:" + "d" * 64
BRIDGE_EXPORTER = "localhost:5001/j2-exporter@sha256:" + "e" * 64
NODES = ("j9a-measure-control-plane", "j9a-measure-worker")
ADDRESSES = {"192.0.2.1": "192.0.2.10"}
RUNNER_IO = Path(__file__).with_name("fixtures") / "j9a-runner-io.json"


def step_series(spec: dict[str, Any], gap: int) -> dict[str, Any]:
    second = 10**9
    anchor = spec["hold_end_ns"] + 84 * second
    gap_end = anchor + gap
    points: dict[str, list[list[Any]]] = {name: [] for name in telemetry.METRICS}
    for at in range(spec["origin_ns"], spec["stop_ns"], second):
        unhealthy = anchor < at <= anchor + 4 * second
        if anchor + 4 * second < at < gap_end:
            continue
        stamp_ns = gap_end if at - second < gap_end <= at else at
        sec, ns = divmod(stamp_ns, second)
        for name, rows in points.items():
            if unhealthy and name not in {"up", "j2_query_ok"}:
                continue
            value = {
                "up": "1",
                "j2_query_ok": str(int(not unhealthy)),
                "j2_sample_timestamp_seconds": f"{sec}.{ns:09d}",
            }.get(name, "0")
            rows.append([at // second, value])
    return {name: [{"values": rows}] for name, rows in points.items()}


@pytest.mark.parametrize(("gap", "accepted"), [(5_000_000_000, True), (5_000_000_001, False)])
def test_observer_coverage_nanosecond_boundary(tmp_path: Path, gap: int, accepted: bool) -> None:
    spec = {
        "origin_ns": 1_800_000_000_000_000_000,
        "hold_end_ns": 1_800_001_920_000_000_000,
        "stop_ns": 1_800_002_220_000_000_000,
    }
    raw = step_series(spec, gap)
    j9a_workflow.write(tmp_path / "prometheus-samples.json", raw)
    proof = j9a_workflow.step_diagnostics(tmp_path, spec)
    assert (not proof["affected_series"]) == accepted, "J9A_MUT_OBSERVER_GAP_BOUND"
    assert {row["maximum_gap_ns"] for row in proof["series"].values()} == {gap}
    assert all(row["empty_bins"] == [] for row in proof["series"].values())
    assert proof["failed_queries"] == 4 and proof["failed_scrapes"] == 0
    assert (
        not telemetry.coverage_gaps(
            telemetry.cell_samples(
                raw,
                spec
                | {
                    "warmup_end_ns": spec["origin_ns"] + 120 * 10**9,
                },
            )
        )
    ) == accepted


def test_step_stop_preserves_nulls_and_partial_observations(tmp_path: Path) -> None:
    spec = {
        "origin_ns": 1_800_000_000_000_000_000,
        "hold_end_ns": 1_800_001_920_000_000_000,
        "stop_ns": 1_800_002_220_000_000_000,
    }
    raw = step_series(spec, 5_000_000_000)
    raw["j2_unpublished"] = None
    del raw["j2_query_ok"]
    j9a_workflow.write(tmp_path / "prometheus-samples.json", raw)
    proof = j9a_workflow.step_diagnostics(tmp_path, spec)
    stop = j9a_workflow.step_stop(
        Path("profile/workflow-arm-1"),
        spec,
        {
            "offered": 7300,
            "admitted": 7300,
            "checked_success": "malformed",
            "gate": {"maximum_sample_gap_ns": 0},
        },
        proof,
        "J9A_STEP_GATE_INVALID",
        {"arm_index": 1},
    ).record
    assert stop["j2_status"] is None and stop["run_id"] is None
    assert stop["checked_success"] is None and stop["in_window_success_count"] is None
    assert stop["failed_queries"] is None, "J9A_MUT_STOP_NULL_HEALTH"
    assert stop["failed_scrapes"] == 0 and stop["gate_maximum_gap_ns"] == 0
    assert stop["series"]["j2_unpublished"] == {"maximum_gap_ns": None, "empty_bins": None}
    assert {
        "prometheus-samples.json:j2_unpublished",
        "prometheus-samples.json:j2_query_ok",
        "cohorts.json:step:gate:status",
        "schedule.json:run_id",
    } <= set(stop["unavailable_inputs"])


def test_step_replay_counts_distinct_healthy_source_timestamps_and_window_edges(
    tmp_path: Path,
) -> None:
    second = 10**9
    spec = {"origin_ns": 0, "hold_end_ns": 10 * second, "stop_ns": 40 * second}
    raw = {
        name: [
            {
                "values": [
                    [t, str(t) if name == "j2_sample_timestamp_seconds" else "1"]
                    for t in range(10, 41)
                ]
            }
        ]
        for name in telemetry.METRICS
    }
    for t in range(11, 16):
        raw["j2_sample_timestamp_seconds"][0]["values"][t - 10][1] = "9"
    raw["j2_query_ok"][0]["values"][0][1] = "0"
    raw["up"][0]["values"][-1][1] = "0"  # outside the health window
    raw["j2_unpublished"][0]["values"] = [
        row for row in raw["j2_unpublished"][0]["values"] if row[0] < 30 or row[0] >= 35
    ]
    j9a_workflow.write(tmp_path / "prometheus-samples.json", raw)
    proof = j9a_workflow.step_diagnostics(tmp_path, spec)
    assert proof["series"]["j2_unpublished"] == {"maximum_gap_ns": 6 * second, "empty_bins": [1, 5]}
    assert proof["series"]["j2_outstanding"] == {"maximum_gap_ns": 6 * second, "empty_bins": [1]}
    assert proof["failed_queries"] == 1 and proof["failed_scrapes"] == 0


def test_accepted_gate_stops_on_independent_series_coverage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "profile/workflow-arm-1"
    spec = j9a_workflow.schedule(
        "j9a-q7-aaaaaaaa",
        1,
        "off",
        "j2-harness",
        1_800_000_000_000_000_000,
        "observer-qualification",
    )
    raw = step_series(spec, 5_000_000_000)
    del raw["j2_db_wait_other"]
    j9a_workflow.write(path / "schedule.json", spec)
    j9a_workflow.write(path / "prometheus-samples.json", raw)
    j9a_workflow.write(path / "drain-result.json", {"admitted": 21_002})
    j9a_workflow.write(path / "snapshot.json", {})
    snapshot = j9a_workflow.tool("j2_qualification_evidence").file_record(path / "snapshot.json")
    j9a_workflow.write(
        path / "independent-checker.json",
        {"identities": 21_002, "verdict": "PASS", "snapshot": snapshot},
    )
    j9a_workflow.write(path / "recomputed-checker.json", {})
    for cut in ("before", "after"):
        (path / f"relay-{cut}.prom").write_text(
            "# TYPE durable_j9a_relay_stage_seconds histogram\n"
        )
    # Isolate the acceptance boundary from the already-tested sender/checker replay.
    (path / "sender-journal.jsonl").write_bytes(
        j9a_workflow.json_bytes(
            {
                "plan": {
                    "rows": [
                        {
                            "key": "key",
                            "activity": "pure.echo",
                            "request": {"initial_input": "payload"},
                        }
                    ]
                    * 21_002
                }
            }
        )
    )
    monkeypatch.setattr(
        j9a_workflow.tool("j2_drain"),
        "expected_arrivals",
        lambda *a, **kw: ({"key": {"result": "payload", "scheduled_ns": spec["origin_ns"]}}, None),
    )
    monkeypatch.setattr(
        j9a_workflow.tool("j2_integrated_evidence"),
        "summarize_episode",
        lambda _: {
            "sender_valid": True,
            "cohorts": {
                "step": {
                    "gate": {
                        "status": "failed_gate",
                        "maximum_sample_gap_ns": 5_000_000_000,
                    }
                }
            },
        },
    )
    with pytest.raises(j9a_workflow.StepStop, match="J9A_STEP_COVERAGE_INVALID") as stopped:
        j9a_workflow.replay_episode(path, "off", tmp_path)
    assert stopped.value.record["j2_status"] == "failed_gate"
    assert "prometheus-samples.json:j2_db_wait_other" in stopped.value.record["unavailable_inputs"]


@pytest.mark.parametrize(
    "problem",
    [None, "sequence", "truncated", "collector", "coverage", "missing_stamp", "substituted_stamp"],
)
def test_candidate_attempt_replay_requires_contiguous_evidence(
    tmp_path: Path, problem: str | None
) -> None:
    second = 10**9
    origin, stop = 1_800_000_000 * second, 1_800_000_003 * second
    stamp = j9a_workflow.tool("j2_schedule").timestamp(origin + second)
    rows = [
        {
            "sequence": 1,
            "start_unix_ns": origin - second,
            "end_unix_ns": origin + second,
            "duration_ns": 2 * second,
            "outcome": "success",
            "failure_class": "none",
            "sampled_at": stamp,
        },
        {
            "sequence": 2,
            "start_unix_ns": origin + 2 * second,
            "end_unix_ns": stop,
            "duration_ns": second,
            "outcome": "failure",
            "failure_class": "statement_timeout",
            "sampled_at": None,
        },
    ]
    if problem == "sequence":
        rows[1]["sequence"] = 3
    if problem == "coverage":
        rows[1]["end_unix_ns"] = stop - 1
    if problem == "missing_stamp":
        rows[0]["sampled_at"] = None
    if problem == "substituted_stamp":
        rows[0]["sampled_at"] = j9a_workflow.tool("j2_schedule").timestamp(origin)
    log = tmp_path / "exporter-attempts.jsonl"
    log.write_bytes(b"".join(map(j9a_workflow.json_bytes, rows)))
    j9a_workflow.write(
        tmp_path / "exporter-attempt-capture.json",
        {
            "collector_loss": problem == "collector",
            "truncated": problem == "truncated",
            "sha256": j9a_workflow.sha(log),
            "pod_uid": "p",
            "start_unix_ns": stop,
            "end_unix_ns": stop + 1,
        },
    )
    j9a_workflow.write(
        tmp_path / "prometheus-samples.json",
        {
            name: [{"values": [[1_800_000_002, value], [1_800_000_003, value]]}]
            for name, value in {
                "up": "1",
                "j2_query_ok": "1",
                "j2_sample_timestamp_seconds": "1800000001",
            }.items()
        },
    )
    spec = {"origin_ns": origin, "stop_ns": stop}
    if problem is None:
        witness = j9a_workflow.replay_attempts(tmp_path, spec)
        assert witness["records"] == 2 and witness["failure_classes"]["statement_timeout"] == 1
    else:
        with pytest.raises(ValueError, match="exporter attempt|DB timestamp|successful DB attempt"):
            j9a_workflow.replay_attempts(tmp_path, spec)


@pytest.mark.parametrize(
    ("kind", "number", "attempt", "ref", "campaign", "accepted"),
    [
        ("observer-qualification", 0, "1", "main", "j9a-q8-aaaaaaaa", True),
        ("qualification", 0, "1", "main", "j9a-q8-aaaaaaaa", True),
        ("pair", 3, "1", "main", "j9a-q8-aaaaaaaa", True),
        ("observer-qualification", 1, "1", "main", "j9a-q8-aaaaaaaa", False),
        ("observer-qualification", 0, "2", "main", "j9a-q8-aaaaaaaa", False),
        ("observer-qualification", 0, "1", "codex/j9a-q8", "j9a-q8-aaaaaaaa", False),
        ("observer-qualification", 0, "1", "main", "j9a-q8-bbbbbbbb", False),
        # q7 closed WITHHELD, so it is replayable but cannot be dispatched again.
        ("observer-qualification", 0, "1", "main", "j9a-q7-aaaaaaaa", False),
        ("qualification", 0, "1", "main", "j9a-q7-aaaaaaaa", False),
        # Exactly the registered versions: no other qN and no unversioned ID is admitted.
        ("observer-qualification", 0, "1", "main", "j9a-q9-aaaaaaaa", False),
        ("observer-qualification", 0, "1", "main", "j9a-q6-aaaaaaaa", False),
        ("observer-qualification", 0, "1", "main", "j9a-q8-aaaaaaa", False),
        ("observer-qualification", 0, "1", "main", "j9a-q8-aaaaaaaaa", False),
    ],
)
def test_q8_hosted_admission_uses_reviewed_merge_and_attempt_one(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    number: int,
    attempt: str,
    ref: str,
    campaign: str,
    accepted: bool,
) -> None:
    head = "a" * 40
    for name, value in {
        "GITHUB_EVENT_NAME": "workflow_dispatch",
        "GITHUB_RUN_ATTEMPT": attempt,
        "RUNNER_ENVIRONMENT": "github-hosted",
        "GITHUB_SHA": head,
        "GITHUB_REF": f"refs/heads/{ref}",
        "GITHUB_REPOSITORY": "example/example",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(
        j9a_hosted,
        "run",
        lambda args, **kw: "false" if args[0] == "gh" else j9a_hosted.J2_HEAD if kw else head,
    )
    args = Namespace(
        kind=kind, job=number, campaign=campaign, reviewed_head=head, j2_source=tmp_path
    )
    if accepted:
        assert j9a_hosted.admission(args) == head
    else:
        with pytest.raises(
            ValueError, match="job number|attempt-1 reviewed head|open registered campaign"
        ):
            j9a_hosted.admission(args)


def test_observer_job_runs_off_on_workflow_only_with_pair_one_seed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    job = object.__new__(j9a_hosted.Job)
    job.kind = j9a_hosted.OBSERVER
    job.driver, job.finish = SimpleNamespace(), time.monotonic() + 9000
    job.pending = ["off", "on"]
    job.observed = {"reset-and-verification": 10}
    calls: list[tuple[Any, ...]] = []
    for name in ("bootstrap", "budget", "workflow", "reset", "seeded"):
        monkeypatch.setattr(job, name, lambda *args, name=name: calls.append((name, *args)))
    job.perform()
    assert calls == [
        ("bootstrap",),
        ("budget", 1),
        ("workflow", "off", 1, 1),
        ("reset", "reset-observer"),
        ("budget", 5),
        ("workflow", "on", 2, 1),
    ]
    assert job.pending == [] and job.observed["reset-and-verification"] >= 11


RECEIPT_PROBLEMS = [
    None,
    "missing",
    "unreviewed_hash",
    "swapped_run",
    "attempt",
    "partial",
    "regular",
    "packet",
    "profile",
    "coverage",
    "campaign_version",
]


# The q7 test keeps its original node IDs because mutation cases select them.
@pytest.mark.parametrize("problem", RECEIPT_PROBLEMS)
def test_observer_receipt_replay_rejects_substitution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, problem: str | None
) -> None:
    check_observer_receipt_replay(tmp_path, monkeypatch, problem, "j9a-q7-aaaaaaaa")


@pytest.mark.parametrize("problem", RECEIPT_PROBLEMS)
def test_q8_observer_receipt_replay_rejects_substitution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, problem: str | None
) -> None:
    check_observer_receipt_replay(tmp_path, monkeypatch, problem, "j9a-q8-aaaaaaaa")


def check_observer_receipt_replay(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    problem: str | None,
    campaign: str,
) -> None:
    head = "a" * 40
    job = object.__new__(j9a_hosted.Job)
    job.head = head
    job.binary = Path("synthetic")
    job.args = Namespace(
        campaign=campaign, j2_source=j9a_hosted.ROOT, qualification_run="121", observer_run="122"
    )
    profile = {
        "runtime_reference": CANDIDATE,
        "worker_reference": WORKER,
        "exporter_reference": CANDIDATE_EXPORTER,
        "observer": job.observer_inputs(),
    }
    selected = {"profile": "j9a-candidate", "reference": CANDIDATE_EXPORTER, **profile["observer"]}
    cover = {"gate_maximum_gap_ns": 5_000_000_000, "failed_queries": 4}

    def make(kind: str, run_id: str) -> Path:
        observer = kind == j9a_hosted.OBSERVER
        source = tmp_path / f"source-{run_id}"
        evidence = source / "evidence"
        meta = {
            "kind": kind,
            "job": 0,
            "attempt": 1,
            "head": head,
            "campaign": campaign,
            "run_id": run_id,
            "workflow": ".github/workflows/j9a.yml",
            "arms": [{"runtime": CANDIDATE.split("@")[1], "worker": WORKER.split("@")[1]}] * 2,
        }
        episodes = []
        for index, mode in enumerate(("off", "on") if observer else ("on",), 1):
            relative = f"profile/workflow-arm-{index}"
            origin = 1_800_000_000_000_000_000 + index * 3_000_000_000_000
            spec = j9a_workflow.schedule(campaign, 1, mode, "j2-harness", origin, kind)
            episodes.append(
                {
                    **{key: spec[key] for key in ("seed", "run_id", "origin_ns", "stop_ns")},
                    "mode": mode,
                    "normalized_slots_sha256": "b" * 64,
                    "checked_episode_path": relative,
                }
            )
            preflight = {
                "exporter": CANDIDATE_EXPORTER,
                "pod_uid": mode,
                "sql_sha256": selected["sql_sha256"],
                "exporter_source_sha256": selected["source_sha256"],
            }
            j9a_workflow.write(evidence / relative / "step-coverage.json", cover)
            j9a_workflow.write(evidence / relative / "pre-traffic-telemetry.json", preflight)
            j9a_workflow.write(
                evidence / relative / "exporter-attempt-capture.json", {"pod_uid": mode}
            )
        verdict = {"meta": meta, "workflow_drain": episodes}
        j9a_workflow.write(source / "verdict.json", verdict)
        for name, value in {
            "status": {"status": "PASS"},
            "qualification-profile": profile,
            "observer-profile": selected,
            "comparable-stage-seconds": {"load": 2220},
        }.items():
            j9a_workflow.write(evidence / f"{name}.json", value)
        if observer:
            j9a_workflow.write(evidence / "regular-qualification.json", job.regular_binding())
        index = {
            name: j9a_workflow.sha(path) for name, path in j9a_packet.files_under(evidence).items()
        }
        j9a_workflow.write(evidence / "index.json", {"schema": "j9a.bundle.v1", "inputs": index})
        receipt_name = j9a_packet.OBSERVER_RECEIPT if observer else j9a_packet.RECEIPT
        draft = {
            "status": "PASS",
            "index_sha256": j9a_workflow.sha(evidence / "index.json"),
            **j9a_hosted.qualification_evidence(evidence, verdict),
        }
        j9a_workflow.write(source / receipt_name, draft)
        packet = tmp_path / f"{run_id}.zip"
        j9a_packet.pack(source, packet)
        folder = tmp_path / f"unpack-{run_id}"
        receipt_path = packet.with_suffix(f".{receipt_name}")
        j9a_packet.unpack(packet, folder, receipt_path, observer=observer)
        return folder

    def run(args: list[str], **kwargs: Any) -> str:
        return json.dumps(j9a_workflow.read(Path(args[2]).parent / "verdict.json"))

    def replay(
        path: Path, mode: str, bundle: Path, *, coverage_out: dict[str, Any], **kwargs: Any
    ) -> dict[str, Any]:
        coverage_out.update(cover)
        if problem == "coverage" and bundle.parent.name == "unpack-122" and mode == "off":
            coverage_out["gate_maximum_gap_ns"] = 4_000_000_000
        return next(
            row
            for row in j9a_workflow.read(bundle.parent / "verdict.json")["workflow_drain"]
            if row["mode"] == mode
        )

    monkeypatch.setattr(job, "run", run)
    monkeypatch.setattr(j9a_hosted, "replay_episode", replay)
    job.args.qualification = make("qualification", "121")
    job.args.qualification_sha = j9a_workflow.sha(job.args.qualification / j9a_packet.RECEIPT)
    job.load_qualification()
    job.args.observer_qualification = make(j9a_hosted.OBSERVER, "122")
    path = job.args.observer_qualification / j9a_packet.OBSERVER_RECEIPT
    receipt = j9a_workflow.read(path)
    if problem is None:
        job.args.observer_sha = j9a_workflow.sha(path)
        job.load_observer_qualification()
        assert [row["mode"] for row in job.observer_qualification["episodes"]] == ["off", "on"]
        assert job.observer_qualification["regular"] == job.regular_binding()
        assert job.observer_qualification["packet"]["workflow_2_compressed_bytes"] > 0
        return
    if problem == "missing":
        job.args.observer_qualification = None
    elif problem == "swapped_run":
        job.args.observer_run = "121"
    elif problem == "attempt":
        receipt["attempt"] = 2
    elif problem == "partial":
        receipt["episodes"].pop()
    elif problem in {"regular", "packet"}:
        receipt["regular"]["receipt_sha256" if problem == "regular" else "packet_sha256"] = "0" * 64
    elif problem == "profile":
        receipt["profile"]["observer"]["source_sha256"] = "0" * 64
    elif problem == "campaign_version":
        # A receipt from the other registered version on the same head, hash-bound as presented.
        other = "j9a-q8-aaaaaaaa" if campaign.startswith("j9a-q7-") else "j9a-q7-aaaaaaaa"
        receipt["campaign"] = other
    j9a_workflow.write(path, receipt)
    job.args.observer_sha = "0" * 64 if problem == "unreviewed_hash" else j9a_workflow.sha(path)
    try:
        job.load_observer_qualification()
    except ValueError:
        return
    pytest.fail(f"J9A_MUT_OBSERVER_RECEIPT: admitted {problem} observer receipt")


def test_campaign_versions_are_exactly_q7_and_q8() -> None:
    assert j9a_hosted.CANDIDATE_CAMPAIGN_VERSIONS == ("q7", "q8")
    assert j9a_hosted.LIVE_CAMPAIGN_VERSIONS == ("q8",)
    for campaign, candidate in {
        "j9a-q7-aaaaaaaa": True,
        "j9a-q8-aaaaaaaa": True,
        "j9a-q6-aaaaaaaa": False,
        "j9a-q9-aaaaaaaa": False,
        "j9a-q10-aaaaaaaa": False,
        "j9a-test-campaign": False,
        "q8-aaaaaaaa": False,
    }.items():
        assert j9a_hosted.is_candidate_campaign(campaign) is candidate, campaign
    assert j9a_hosted.uses_candidate_observer("pair", "j9a-q8-aaaaaaaa")
    assert not j9a_hosted.uses_candidate_observer("bridge", "j9a-q8-aaaaaaaa")


def verify_candidate_fixture(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    campaign: str,
    *,
    seed_campaign: str | None = None,
    profile_source: str = "s" * 64,
) -> tuple[dict[str, Any], list[dict[str, Any] | None]]:
    bundle = tmp_path / "bundle"
    episode = bundle / "episode"
    purpose = j9a_hosted.OBSERVER if kind == j9a_hosted.OBSERVER else "pair"
    spec = j9a_workflow.schedule(
        seed_campaign or campaign, 1, "off", "j2-harness", 1_800_000_000_000_000_000, purpose
    )
    row = {
        "mode": "off",
        "checked_episode_path": "episode",
        **{key: spec[key] for key in ("seed", "run_id", "origin_ns")},
    }
    meta = {"kind": kind, "campaign": campaign, "head": "a" * 40, "job": 0}
    cover = {"gate_maximum_gap_ns": 5_000_000_000}
    j9a_workflow.write(
        bundle / "observer-profile.json",
        {"reference": CANDIDATE_EXPORTER, "source_sha256": profile_source, "sql_sha256": "q" * 64},
    )
    j9a_workflow.write(
        episode / "pre-traffic-telemetry.json",
        {
            "exporter": CANDIDATE_EXPORTER,
            "exporter_source_sha256": "s" * 64,
            "sql_sha256": "q" * 64,
            "pod_uid": "p",
        },
    )
    j9a_workflow.write(episode / "step-coverage.json", cover)
    j9a_workflow.write(episode / "exporter-attempt-capture.json", {"pod_uid": "p"})
    seen: list[dict[str, Any] | None] = []

    def replay(
        path: Path, mode: str, root: Path, *, coverage_out: dict[str, Any] | None, **kwargs: Any
    ) -> dict[str, Any]:
        seen.append(coverage_out)
        if coverage_out is not None:
            coverage_out.update(cover)
        return row

    monkeypatch.setattr(
        j9a_hosted, "run", lambda *a, **kw: json.dumps({"meta": meta, "workflow_drain": [row]})
    )
    monkeypatch.setattr(j9a_hosted, "replay_episode", replay)
    return j9a_hosted.verify(Path("synthetic"), bundle, "0" * 64), seen


@pytest.mark.parametrize(
    ("kind", "campaign", "candidate"),
    [
        ("qualification", "j9a-q7-aaaaaaaa", True),
        ("qualification", "j9a-q8-aaaaaaaa", True),
        ("observer-qualification", "j9a-q7-aaaaaaaa", True),
        ("observer-qualification", "j9a-q8-aaaaaaaa", True),
        ("pair", "j9a-q7-aaaaaaaa", True),
        ("pair", "j9a-q8-aaaaaaaa", True),
        ("bridge", "j9a-q7-aaaaaaaa", False),
        ("bridge", "j9a-q8-aaaaaaaa", False),
        ("pair", "j9a-q6-aaaaaaaa", False),
        ("pair", "j9a-q9-aaaaaaaa", False),
    ],
)
def test_verify_selects_the_candidate_observer_for_q7_and_q8_not_the_bridge(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    campaign: str,
    candidate: bool,
) -> None:
    _, seen = verify_candidate_fixture(tmp_path, monkeypatch, kind, campaign)
    assert [item is not None for item in seen] == [candidate], "J9A_MUT_CAMPAIGN_VERSION"


@pytest.mark.parametrize("campaign", ["j9a-q7-aaaaaaaa", "j9a-q8-aaaaaaaa"])
def test_verify_holds_q7_and_q8_to_the_same_observer_rules(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, campaign: str
) -> None:
    other = "j9a-q8-aaaaaaaa" if campaign == "j9a-q7-aaaaaaaa" else "j9a-q7-aaaaaaaa"
    with pytest.raises(ValueError, match="candidate observer profile or replayed coverage differs"):
        verify_candidate_fixture(
            tmp_path / "profile", monkeypatch, "pair", campaign, profile_source="0" * 64
        )
    # The observer episodes must carry this campaign's pair-1 seed and run identity.
    with pytest.raises(ValueError, match="pair-1 seed and identity"):
        verify_candidate_fixture(
            tmp_path / "seed",
            monkeypatch,
            j9a_hosted.OBSERVER,
            campaign,
            seed_campaign=other,
        )
    verify_candidate_fixture(tmp_path / "ok", monkeypatch, j9a_hosted.OBSERVER, campaign)


def test_observer_storage_forecast_counts_the_larger_arm() -> None:
    limit = j9a_packet.MEASUREMENT_LIMIT
    regular = {
        "packet": {
            "compressed_bytes": limit - 100,
            "projected_pair_compressed_bytes": limit - 5,
            "workflow_1_compressed_bytes": 90,
        }
    }
    observer = {
        "packet": {
            "compressed_bytes": 200,
            "projected_pair_compressed_bytes": 205,
            "workflow_1_compressed_bytes": 95,
            "workflow_2_compressed_bytes": 40,
        }
    }
    j9a_packet.require_campaign_storage(regular, observer)
    observer["packet"]["workflow_1_compressed_bytes"] += 1
    try:
        j9a_packet.require_campaign_storage(regular, observer)
    except ValueError as error:
        assert "larger observer arm" in str(error)
    else:
        pytest.fail("J9A_MUT_OBSERVER_STORAGE: admitted one byte over the projected pair limit")


def test_explain_capture_uses_the_deployed_function_and_pinned_inner_select(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    destination = tmp_path / "explain.txt"
    pinned = j9a_hosted.ROOT / j9a_hosted.J2_EXPORTER_SOURCE / "monitor.sql"
    body = j9a_hosted.monitor_body(pinned)

    def psql(command: list[str], **kwargs: Any) -> SimpleNamespace:
        assert command == ["psql", "-X", "--no-password", "-v", "ON_ERROR_STOP=1", "-d", "fixture"]
        sql = kwargs["input"].decode()
        assert "BEGIN READ ONLY;" in sql and "SET LOCAL ROLE j2_exporter;" in sql
        explain = "EXPLAIN (ANALYZE, BUFFERS, SETTINGS, FORMAT JSON) "
        assert explain + "SELECT * FROM j2_monitor.sample();" in sql
        assert explain + body in sql
        assert "pg_settings" in sql and "pg_stat_user_tables" in sql and "version()" in sql
        kwargs["stdout"].write(b"fixture plans\n")
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(j9a_hosted.subprocess, "run", psql)
    assert (
        j9a_hosted.explain_monitor(
            [
                "--disposable-database",
                "fixture",
                "--arm",
                "off",
                "--shape",
                "legacy-residual",
                "--cache-conditions",
                "warm shared buffers",
                "--output",
                str(destination),
            ]
        )
        == 0
    )
    header, plans = destination.read_text().splitlines()
    assert json.loads(header) == {
        "arm": "off",
        "shape": "legacy-residual",
        "cache_conditions": "warm shared buffers",
        "sql_sha256": j9a_workflow.sha(pinned),
    }
    assert plans == "fixture plans"


@pytest.mark.parametrize("problem", [None, "sql", "image", "sessions", "freshness"])
def test_candidate_preflight_checks_the_live_pinned_profile(
    tmp_path: Path,
    problem: str | None,
) -> None:
    from j2_overlay import render

    job = object.__new__(j9a_hosted.Job)
    job.args = Namespace(j2_source=j9a_hosted.ROOT)
    job.exporter = CANDIDATE_EXPORTER
    job.observer_profile = job.observer_inputs()
    sql = j9a_hosted.ROOT / j9a_hosted.J2_EXPORTER_SOURCE / "monitor.sql"
    layout = render(telemetry.NS, "192.0.2.10", CANDIDATE_EXPORTER)
    job.driver = SimpleNamespace(output=tmp_path)
    job.driver.kube = lambda *args: next(
        item for item in layout["items"] if item["kind"] == "ConfigMap"
    )
    job.driver.pod = lambda *args: {
        "metadata": {"uid": "exporter-pod"},
        "status": {
            "containerStatuses": [
                {
                    "imageID": BRIDGE_EXPORTER if problem == "image" else CANDIDATE_EXPORTER,
                    "restartCount": 0,
                }
            ],
        },
    }
    live = {
        "role_limit": 2 if problem == "sessions" else 1,
        "max_connections": 100,
        "client_backends": 3,
        "exporter_sessions": ["j2-db-exporter"],
        "settings": ["statement_timeout=2s", "default_transaction_read_only=on"],
    }
    job.driver.sql = lambda query, _: (
        json.dumps(live)
        if query == telemetry.PROFILE_SQL
        else "SELECT 1"
        if problem == "sql"
        else j9a_hosted.monitor_body(sql)
    )
    j9a_workflow.write(tmp_path / "overlay-rendered.json", layout)
    j9a_workflow.write(
        tmp_path / "freshness.json",
        {"distinct_samples": 4 if problem == "freshness" else 5, "max_gap_seconds": 5},
    )
    j9a_workflow.write(tmp_path / "prometheus-samples.json", {})
    if problem is not None:
        with pytest.raises(
            ValueError, match="installed monitor|running candidate|observed exporter|freshness"
        ):
            job.candidate_preflight("fixture")
        assert not (tmp_path / "pre-traffic-telemetry.json").exists()
        return
    job.candidate_preflight("fixture")
    proof = j9a_workflow.read(tmp_path / "pre-traffic-telemetry.json")
    assert proof["pod_uid"] == "exporter-pod" and proof["exporter"] == CANDIDATE_EXPORTER
    assert proof["sql_sha256"] == j9a_workflow.sha(sql)


@pytest.mark.parametrize("lost", [False, True])
def test_capture_retains_observer_logs_and_marks_sequence_loss(tmp_path: Path, lost: bool) -> None:
    job = object.__new__(j9a_hosted.Job)
    rows = b'{"sequence":1}\n' + (b'{"sequence":3}\n' if lost else b'{"sequence":2}\n')
    pod = {
        "metadata": {"name": "exporter", "uid": "exporter-pod"},
        "status": {"containerStatuses": [{"restartCount": 0}]},
    }
    fetch = Mock(return_value=SimpleNamespace(stdout=rows.decode()))
    job.driver = SimpleNamespace(k=fetch, pod=Mock(return_value=pod))
    j9a_workflow.write(tmp_path / "pre-traffic-telemetry.json", {"pod_uid": "exporter-pod"})
    job.capture_attempts(tmp_path)
    fetch.assert_called_once_with(
        "-n", telemetry.NS, "logs", "exporter", "--limit-bytes=8388608", timeout=30, record=False
    )
    assert (tmp_path / "exporter-attempts.jsonl").read_bytes() == rows
    capture = j9a_workflow.read(tmp_path / "exporter-attempt-capture.json")
    assert capture["collector_loss"] is lost and capture["truncated"] is False
    assert capture["first_sequence"] == 1 and capture["last_sequence"] == (3 if lost else 2)
    assert capture["start_unix_ns"] <= capture["end_unix_ns"]


def fixture_samples(name: str) -> list[dict[str, Any]]:
    return json.loads(RUNNER_IO.read_bytes())[name]


def pair_1_confirming() -> list[dict[str, Any]]:
    """Q3 pair 1's first crossing plus a synthetic repeat of the same interval.

    The retained fixture holds only the two readings around the first of 78 joint
    crossings. The third reading repeats that interval's tick deltas and pressure
    15.5 s later, which is what the registered persistence rule needs to confirm.
    """
    first, second = fixture_samples("pair_1")
    before = list(map(int, first["value"]["stat"].split()[1:9]))
    after = list(map(int, second["value"]["stat"].split()[1:9]))
    ticks = [b + 2 * (a - b) for a, b in zip(after, before, strict=True)]
    third = {
        "upper_mono_ns": second["upper_mono_ns"] + 15_500_000_000,
        "value": {
            "pressure/io": second["value"]["pressure/io"],
            "stat": "cpu  " + " ".join(map(str, ticks)) + " 0 0",
        },
    }
    return [first, second, third]


def test_runner_io_requires_two_consecutive_crossings_on_pair_1_and_leaves_q3_running() -> None:
    for name in ("pair_1", "q3"):
        cancelled = Event()
        watcher = diagnostics.RunnerIOWatch(cancelled)
        first, second = fixture_samples(name)
        assert watcher.observe(first) is None
        assert not cancelled.is_set()
        # One joint crossing is recorded but is not a fault.
        assert watcher.observe(second) is None, "J9A_MUT_SINGLE_CROSSING"
        assert not cancelled.is_set()
        watcher.check()
        assert len(watcher.crossings) == (1 if name == "pair_1" else 0)
    cancelled = Event()
    watcher = diagnostics.RunnerIOWatch(cancelled)
    first, second, third = pair_1_confirming()
    assert watcher.observe(first) is None and watcher.observe(second) is None
    fault = watcher.observe(third)
    assert fault is not None
    assert fault["some_avg10_percent"] == 16.10
    assert fault["iowait_percent"] == pytest.approx(11.69997)
    assert fault["required_consecutive_crossings"] == 2
    first_interval, second_interval = fault["confirming_intervals"]
    assert first_interval["upper_mono_ns"] == second_interval["previous_upper_mono_ns"]
    assert first_interval["previous_upper_mono_ns"] == first["upper_mono_ns"]
    assert second_interval["upper_mono_ns"] == fault["upper_mono_ns"] == third["upper_mono_ns"]
    assert watcher.crossings == [first_interval, second_interval]
    assert cancelled.is_set()
    with pytest.raises(diagnostics.RunnerIOFault, match="runner-io-fault"):
        watcher.check()


def test_runner_io_does_not_join_samples_across_a_read_gap() -> None:
    first, second, third = pair_1_confirming()
    for gap in ("missing", "malformed"):
        cancelled = Event()
        watcher = diagnostics.RunnerIOWatch(cancelled)
        watcher.observe(first)
        assert watcher.observe(second) is None
        if gap == "missing":
            watcher.observe(None)
        else:
            with pytest.raises(ValueError, match="invalid runner CPU counters"):
                watcher.observe(
                    {
                        "upper_mono_ns": third["upper_mono_ns"],
                        "value": {
                            "pressure/io": third["value"]["pressure/io"],
                            "stat": "cpu  " + " ".join(["-1"] * 8),
                        },
                    }
                )
        # The pending crossing no longer has an adjacent partner.
        assert watcher.observe(third) is None
        assert not cancelled.is_set()
    # A gap before the first crossing also leaves the next pair without a streak.
    watcher = diagnostics.RunnerIOWatch(Event())
    watcher.observe(first)
    watcher.observe(None)
    watcher.observe(second)
    assert watcher.observe(third) is None


def test_single_crossings_like_q4_and_q5_do_not_stop() -> None:
    """q4 pair 2 and q5 stopped at their first crossing; the registered rule would not.

    q5 holds three readings verbatim from its packet. The q4 pair 2 fixture is
    derived: it is built to reproduce only that stop's published crossing
    values (21.08% and 16.35%), and its counters are synthetic. See the
    fixture's _provenance entry.
    """
    for name in ("q4_pair_2_derived", "q5"):
        cancelled = Event()
        watcher = diagnostics.RunnerIOWatch(cancelled)
        rows = fixture_samples(name)
        assert [watcher.observe(row) for row in rows] == [None] * len(rows), name
        watcher.check()
        assert not cancelled.is_set()
        assert len(watcher.crossings) == 1 and watcher.crossings[0]["eligible"] is True
    assert watcher.crossings[0]["some_avg10_percent"] == 10.62
    assert watcher.crossings[0]["iowait_percent"] == pytest.approx(11.41576, abs=1e-5)


class Counters:
    """Synthetic cumulative /proc/stat and PSI readings on a controllable clock."""

    def __init__(self, origin_ns: int = 10**12) -> None:
        self.now = origin_ns
        self.ticks = [100_000, 0, 30_000, 400_000, 10_000, 0, 5_000, 0]

    def read(
        self, after_s: float, *, pressure: float, iowait: float, total: int = 10_000
    ) -> dict[str, Any]:
        """Advance after_s seconds; iowait and pressure are percentages."""
        io = round(iowait * total / 100)
        self.now += round(after_s * 10**9)
        self.ticks[4] += io
        self.ticks[3] += total - io
        return {
            "upper_mono_ns": self.now,
            "value": {
                "pressure/io": f"some avg10={pressure:.2f} avg60=0.00 avg300=0.00 total=1",
                "stat": "cpu  " + " ".join(map(str, self.ticks)) + " 0 0",
            },
        }


def feed(
    watcher: diagnostics.RunnerIOWatch, steps: list[tuple[float, float, float]]
) -> tuple[list[dict[str, Any] | None], Counters]:
    counters = Counters()
    results = [watcher.observe(counters.read(0, pressure=0, iowait=0))]
    for after_s, pressure, iowait in steps:
        results.append(watcher.observe(counters.read(after_s, pressure=pressure, iowait=iowait)))
    return results, counters


@pytest.mark.parametrize(
    ("pressure", "iowait", "crosses"),
    [
        (10.00, 10.00, True),
        (9.99, 10.00, False),
        (10.00, 9.99, False),
        (9.99, 9.99, False),
        (100.0, 100.0, True),
    ],
)
def test_runner_io_exact_thresholds(pressure: float, iowait: float, crosses: bool) -> None:
    watcher = diagnostics.RunnerIOWatch(Event())
    results, _ = feed(watcher, [(15, pressure, iowait), (15, pressure, iowait)])
    assert (results[2] is not None) is crosses
    assert len(watcher.crossings) == (2 if crosses else 0)


def test_runner_io_single_and_separated_crossings_do_not_stop_but_consecutive_ones_do() -> None:
    cross, quiet = (15, 12.0, 11.0), (15, 1.0, 1.0)
    for steps in (
        [cross],
        [cross, quiet],
        [quiet, cross, quiet],
        [cross, quiet, cross],
        [cross, quiet, cross, quiet, cross],
        [(15, 12.0, 9.99), (15, 12.0, 9.99), (15, 9.99, 12.0), (15, 12.0, 9.99)],
    ):
        watcher = diagnostics.RunnerIOWatch(Event())
        results, _ = feed(watcher, steps)
        assert results == [None] * len(results), steps
        watcher.check()
    cancelled = Event()
    watcher = diagnostics.RunnerIOWatch(cancelled)
    results, _ = feed(watcher, [quiet, cross, quiet, cross, cross, cross])
    assert [r is not None for r in results] == [False] * 5 + [True, False]
    assert cancelled.is_set()
    # The two adjacent crossings confirm. The earlier isolated crossing stays in the
    # retained record and the read after the stop adds nothing.
    assert len(watcher.crossings) == 3
    assert watcher.fault is not None
    assert watcher.fault["confirming_intervals"] == watcher.crossings[1:3]
    assert watcher.fault["required_consecutive_crossings"] == 2


@pytest.mark.parametrize(
    ("first_s", "second_s", "stops"),
    [
        (15, 14.0, True),
        (15, 13.9, False),
        (15, 29.9, True),
        (15, 30.0, False),
        (14.0, 15, True),
        (13.9, 15, False),
        (29.9, 15, True),
        (30.0, 15, False),
        (14.0, 14.0, True),
        (29.9, 29.9, True),
        (30.0, 30.0, False),
        (45, 15, False),
    ],
)
def test_runner_io_confirming_intervals_respect_the_cadence_window(
    first_s: float, second_s: float, stops: bool
) -> None:
    watcher = diagnostics.RunnerIOWatch(Event())
    results, _ = feed(watcher, [(first_s, 12.0, 11.0), (second_s, 12.0, 11.0)])
    assert (results[2] is not None) is stops
    assert [row["eligible"] for row in watcher.crossings] == [
        14.0 <= first_s < 30.0,
        14.0 <= second_s < 30.0,
    ]


def test_runner_io_short_final_read_is_retained_but_cannot_confirm() -> None:
    watcher = diagnostics.RunnerIOWatch(Event())
    results, _ = feed(watcher, [(15, 12.0, 11.0), (3.2, 12.0, 11.0)])
    assert results == [None, None, None]
    assert [row["eligible"] for row in watcher.crossings] == [True, False]
    assert watcher.crossing is watcher.crossings[-1]
    # An ineligible interval also breaks the streak for the next full interval.
    watcher = diagnostics.RunnerIOWatch(Event())
    results, _ = feed(watcher, [(15, 12.0, 11.0), (3.2, 12.0, 11.0), (15, 12.0, 11.0)])
    assert results == [None, None, None, None]
    assert [row["eligible"] for row in watcher.crossings] == [True, False, True]


def test_runner_io_malformed_regressing_or_stalled_counters_break_the_streak() -> None:
    cross = (15, 12.0, 11.0)
    # Malformed reads raise to the sampler, which then reports the gap with observe(None).
    eight = " ".join(["1"] * 8)
    for bad in (
        {"stat": "cpu  1 2 3", "pressure/io": "some avg10=1.0"},
        {"stat": f"cpu  {eight}", "pressure/io": "some avg10=oops"},
        {"stat": "cpu  " + " ".join(["-1"] * 8), "pressure/io": "some avg10=1.0"},
        {"stat": f"cpu  {eight}", "pressure/io": "some avg10=100.5"},
        {"stat": "intr 1", "pressure/io": "some avg10=1.0"},
        {"stat": f"cpu  {eight}", "pressure/io": "full avg10=1.0"},
    ):
        watcher = diagnostics.RunnerIOWatch(Event())
        _, counters = feed(watcher, [cross])
        with pytest.raises(ValueError):
            watcher.observe({"upper_mono_ns": counters.now + 15 * 10**9, "value": bad})
        assert watcher.previous is None and watcher.streak is None
        assert watcher.observe(counters.read(30, pressure=12.0, iowait=11.0)) is None
        assert watcher.observe(counters.read(15, pressure=12.0, iowait=11.0)) is None
        assert len(watcher.crossings) == 2
        # A fresh adjacent pair after the gap can still confirm.
        assert watcher.observe(counters.read(15, pressure=12.0, iowait=11.0)) is not None
    # Regressing counters, a zero tick interval and a non-advancing stamp cannot cross.
    watcher = diagnostics.RunnerIOWatch(Event())
    _, counters = feed(watcher, [cross])
    assert len(watcher.crossings) == 1
    regressed = {
        "upper_mono_ns": counters.now + 15 * 10**9,
        "value": {
            "stat": f"cpu  {eight}",
            "pressure/io": "some avg10=50.00 avg60=0 avg300=0 total=1",
        },
    }
    assert watcher.observe(regressed) is None
    assert watcher.crossing is None and len(watcher.crossings) == 1
    stalled = {**regressed, "upper_mono_ns": regressed["upper_mono_ns"] + 15 * 10**9}
    assert watcher.observe(stalled) is None
    assert watcher.crossing is None  # zero tick change
    assert watcher.observe({**regressed, "upper_mono_ns": regressed["upper_mono_ns"]}) is None
    assert watcher.crossing is None  # the stamp did not advance
    assert len(watcher.crossings) == 1


def test_runner_io_each_watcher_starts_a_fresh_streak() -> None:
    """A seeded window or workflow episode never inherits another one's crossing."""
    for _ in range(3):
        watcher = diagnostics.RunnerIOWatch(Event())
        results, _ = feed(watcher, [(15, 12.0, 11.0)])
        assert results == [None, None]
        assert len(watcher.crossings) == 1
    assert diagnostics.RunnerIOWatch(Event()).crossings == []


def test_runner_io_sampler_error_and_cancellation_path_are_preserved() -> None:
    cancelled = Event()
    watcher = diagnostics.RunnerIOWatch(cancelled)
    watcher.sampler_error = OSError("probe")
    with pytest.raises(RuntimeError, match="J9A_ATTRIBUTION_SAMPLER_FAILED"):
        watcher.check()
    watcher = diagnostics.RunnerIOWatch(cancelled)
    results, counters = feed(watcher, [(15, 12.0, 11.0), (15, 12.0, 11.0)])
    assert results[2] is not None and cancelled.is_set()
    # After confirmation the watcher keeps its first fault and ignores later reads.
    fault = watcher.fault
    assert watcher.observe(counters.read(15, pressure=50, iowait=50)) is None
    assert watcher.fault is fault and watcher.error is not None
    with pytest.raises(diagnostics.RunnerIOFault) as raised:
        watcher.check()
    assert raised.value.evidence is fault


@pytest.mark.parametrize("mode", ["off", "on"])
def test_workflow_runner_fault_signals_sender_and_keeps_concurrent_main_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    watchers = []

    def samples(driver: Any, *, campaign: bool, runner_io: Any) -> Any:
        assert campaign
        watchers.append(runner_io)
        return nullcontext()

    def drain(driver: Any, schedule: Any, **kwargs: Any) -> None:
        cancelled = kwargs["cancelled"]
        assert kwargs["execute"].keywords["cancelled"] is cancelled
        for row in pair_1_confirming():
            watchers[0].observe(row)
        assert cancelled.is_set()
        with pytest.raises(diagnostics.RunnerIOFault):
            kwargs["check_abort"]()
        raise TimeoutError("command-119-docker-timeout")

    tools = {
        "j2_step_rehearsal": SimpleNamespace(exercise_drain=drain),
        "j2_schedule_rehearsal": SimpleNamespace(STEP_JOURNAL="journal", run_precommitted=Mock()),
        "j2_harness": SimpleNamespace(APP="app"),
        "j2_integrated_diagnostics": SimpleNamespace(
            RunnerIOWatch=diagnostics.RunnerIOWatch, attribution_samples=samples
        ),
        "j2_drain": SimpleNamespace(DrainExpired=type("DrainExpired", (Exception,), {})),
    }
    monkeypatch.setattr(j9a_workflow, "tool", tools.__getitem__)
    monkeypatch.setattr(j9a_workflow, "install", Mock())
    driver = SimpleNamespace(
        pod=lambda *_: {"metadata": {"name": "observer"}},
        kube=lambda *_: {"items": []},
        install_checker=Mock(),
        record_observation_error=Mock(),
    )
    with pytest.raises(diagnostics.RunnerIOFault, match="runner-io-fault") as raised:
        j9a_workflow.run_episode(
            driver, tmp_path / "sender", tmp_path / "pin", "campaign", 1, mode, "pair"
        )
    assert str(raised.value.__cause__) == "command-119-docker-timeout"
    driver.record_observation_error.assert_called_once_with(raised.value.__cause__, "main")


@pytest.mark.parametrize("stream_stalls", [False, True])
def test_cancellable_sender_bounds_stop_when_kubectl_stalls(
    monkeypatch: pytest.MonkeyPatch, stream_stalls: bool
) -> None:
    cancelled = Event()
    process = Mock()

    def running() -> None:
        cancelled.set()

    process.poll.side_effect = running
    process.returncode = 1
    if stream_stalls:
        process.wait.side_effect = [rehearsal.subprocess.TimeoutExpired("kubectl", 8), 1]
    popen = MagicMock()
    popen.return_value.__enter__.return_value = process
    monkeypatch.setattr(rehearsal.subprocess, "Popen", popen)
    driver = SimpleNamespace(
        time_left=lambda seconds: seconds,
        env={},
        command_output=Mock(
            return_value=42,
        ),
    )
    args = ["-n", "app", "exec", "observer", "--"]
    if stream_stalls:
        with pytest.raises(TimeoutError, match="command-042-kubectl-timeout"):
            rehearsal.cancellable_sender(driver, args, ["sender"], 2220, cancelled)
        process.kill.assert_called_once()
    else:
        result = rehearsal.cancellable_sender(driver, args, ["sender"], 2220, cancelled)
        assert result.returncode == 1
        process.kill.assert_not_called()
    assert "-i" in popen.call_args.args[0]
    process.stdin.close.assert_called_once()
    assert process.wait.call_args_list[0].kwargs == {"timeout": 8}
    driver.command_output.assert_called_once()


def test_stop_json_retains_all_errors_and_marks_runner_fault_invalid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = tmp_path / "evidence"
    monkeypatch.setattr(j9a_hosted, "admission", lambda _: "a" * 40)
    monkeypatch.setenv("J9A_STARTED", str(int(time.time())))
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "j9a_hosted",
            "--kind",
            "pair",
            "--job",
            "1",
            "--campaign",
            "j9a-test",
            "--reviewed-head",
            "a" * 40,
            "--j2-source",
            str(tmp_path),
            "--output",
            str(output),
            "--scratch",
            str(tmp_path / "scratch"),
        ],
    )

    def perform(job: j9a_hosted.Job) -> None:
        job.stage = "workflow-off"
        monitor = Thread(
            name="health-test",
            target=job.record_observation_error,
            args=(
                TimeoutError("command-120-kubectl-timeout"),
                "health-monitor",
            ),
        )

        def sample() -> None:
            for sequence in (118, 121):
                job.record_observation_error(
                    TimeoutError(f"command-{sequence}-docker-timeout"),
                    "attribution-sampler:kafka_groups",
                )

        sampler = Thread(name="sampler-test", target=sample)
        for worker in (monitor, sampler):
            worker.start()
            worker.join()
        watcher = diagnostics.RunnerIOWatch(Event())
        for row in pair_1_confirming():
            watcher.observe(row)
        try:
            raise TimeoutError("command-119-docker-timeout")
        except TimeoutError as error:
            raise watcher.error from error

    def closeout(job: j9a_hosted.Job) -> bool:
        job.record_observation_error(OSError("command-122-docker-timeout"), "closeout:diagnostics")
        return True

    monkeypatch.setattr(j9a_hosted.Job, "perform", perform)
    monkeypatch.setattr(j9a_hosted.Job, "closeout", closeout)
    assert j9a_hosted.main() == 1
    stop = j9a_hosted.read(output / "stop.json")
    assert stop["stage"] == "workflow-off" and stop["unperformed"] == ["off", "on"]
    assert stop["type"] == "RunnerIOFault" and stop["detail"].startswith("runner-io-fault:")
    assert stop["runner_io_fault"]["some_avg10_percent"] == 16.10
    assert j9a_hosted.read(output / "status.json")["status"] == "INVALID"
    assert j9a_hosted.read(output / "status.json")["classification"] == "runner-io-fault"
    assert {(row["command_sequence"], row["source"], row["thread"]) for row in stop["errors"]} == {
        (118, "attribution-sampler:kafka_groups", "sampler-test"),
        (119, "main", "MainThread"),
        (120, "health-monitor", "health-test"),
        (121, "attribution-sampler:kafka_groups", "sampler-test"),
        (122, "closeout:diagnostics", "MainThread"),
        (None, "main", "MainThread"),
    }


@pytest.mark.parametrize("redirect", [False, True])
@pytest.mark.parametrize("timed_out", [False, True])
def test_failed_run_keeps_bounded_redacted_tails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, redirect: bool, timed_out: bool
) -> None:
    token = b"test-github-token-123456789"
    password = b"test-database-password-123456789"
    monkeypatch.setenv("GH_TOKEN", token.decode())
    monkeypatch.setenv("GITHUB_WORKSPACE", str(tmp_path))
    driver = SimpleNamespace(password=password.decode())
    # The token starts before the 4 KiB boundary and ends inside it.
    stdout = b"beginning" + token + b"x" * 4080 + b" out!"
    stderr = (
        b"start"
        + "✦".encode() * 2000
        + b"\xff "
        + b64encode(token)
        + b" "
        + password
        + b" "
        + str(tmp_path).encode()
        + b"/restore.sh err!"
    )

    def invoke(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        if redirect:
            kwargs["stdout"].write(stdout)
        if timed_out:
            raise subprocess.TimeoutExpired(
                args, 180, output=None if redirect else stdout, stderr=stderr
            )
        return subprocess.CompletedProcess(args, 1, None if redirect else stdout, stderr)

    monkeypatch.setattr(j9a_hosted.subprocess, "run", invoke)
    with pytest.raises(j9a_hosted.CommandError) as raised:
        j9a_hosted.run(["bash"], out=tmp_path / "out" if redirect else None, driver=driver)
    record = raised.value.command
    assert record["returncode"] == (None if timed_out else 1)
    for stream, ending in (("stdout_tail", "out!"), ("stderr_tail", "err!")):
        tail = record[stream]
        assert isinstance(tail, str) and tail.endswith(ending)
        assert len(tail.encode("utf-8")) <= 4096
        assert token[-10:].decode() not in tail
        assert b64encode(token).decode() not in tail
        assert password.decode() not in tail and str(tmp_path) not in tail
    assert "[REDACTED]/restore.sh err!" in str(record["stderr_tail"])


@pytest.mark.parametrize("residual", [None, "owned_containers", "owned_nodes", "probe_error"])
def test_bootstrap_stop_retains_command_and_proves_ownership_absent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, residual: str | None
) -> None:
    output = tmp_path / "evidence"
    monkeypatch.setattr(j9a_hosted, "admission", lambda _: "a" * 40)
    monkeypatch.setenv("J9A_STARTED", str(int(time.time())))
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "j9a_hosted",
            "--kind",
            "bridge",
            "--campaign",
            "j9a-test",
            "--reviewed-head",
            "a" * 40,
            "--j2-source",
            str(tmp_path),
            "--output",
            str(output),
            "--scratch",
            str(tmp_path / "scratch"),
        ],
    )

    def perform(job: j9a_hosted.Job) -> None:
        job.stage = "bootstrap"
        job.run(["bash"])

    def invoke(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        if args == ["bash"]:
            return subprocess.CompletedProcess(args, 1, b"restore stdout", b"restore stderr")
        assert args[:4] == ["docker", "ps", "-aq", "--filter"]
        if args[4] == "label=j9a.measure=owned":
            if residual == "probe_error":
                return subprocess.CompletedProcess(args, 1, b"", b"daemon unavailable")
            stdout = b"registry\n" if residual == "owned_containers" else b""
        else:
            assert args[4] == "label=io.x-k8s.kind.cluster=j9a-measure"
            stdout = b"node\n" if residual == "owned_nodes" else b""
        return subprocess.CompletedProcess(args, 0, stdout, b"")

    monkeypatch.setattr(j9a_hosted.Job, "perform", perform)
    command = Mock(side_effect=invoke)
    monkeypatch.setattr(j9a_hosted.subprocess, "run", command)
    assert j9a_hosted.main() == 1
    assert command.call_count == 3
    stop = j9a_hosted.read(output / "stop.json")
    assert stop["command"]["stdout_tail"] == "restore stdout"
    assert stop["errors"][0]["command"]["stderr_tail"] == "restore stderr"
    commands = j9a_hosted.read(output / "command-failures.json")
    assert commands == [row for row in stop["errors"] if "command" in row]
    status = j9a_hosted.read(output / "status.json")
    assert status["cleanup_verified"] is (residual is None)
    cleanup = j9a_hosted.read(output / "profile" / "cleanup.json")
    assert cleanup["status"] == ("FAIL" if residual else "PASS")
    if residual == "probe_error":
        assert cleanup["owned_containers"] is None
        assert stop["errors"][1]["command"]["stderr_tail"] == "daemon unavailable"
    elif residual is not None:
        assert cleanup[residual]
    else:
        assert cleanup["owned_containers"] == cleanup["owned_nodes"] == []


def candidate_pull(node: str, reference: str = CANDIDATE) -> tuple[str, ...]:
    return (
        "docker",
        "exec",
        node,
        "ctr",
        "--namespace",
        "k8s.io",
        "images",
        "pull",
        "--hosts-dir",
        "/etc/containerd/certs.d",
        reference,
    )


class FirstApply(Exception):
    pass


class FakeDriver:
    def __init__(self, output: Path) -> None:
        self.output = self.evidence = output
        self.env: dict[str, str] = {}
        self.images = {"runtime": BASELINE, "worker": WORKER}
        self.events: list[tuple[str, ...]] = []
        self.pulled: set[tuple[str, str]] = set()
        self.registration_delays: dict[tuple[str, str], int] = {}
        self.mismatches: set[tuple[str, str]] = set()
        self.inspection_attempts: Counter[tuple[str, str]] = Counter()
        self.cluster_started = True
        self.residuals = False
        self.app_extra: list[dict[str, Any]] = []
        self.overlay: list[dict[str, Any]] = []

    def command(
        self, args: list[str], *, timeout: float = 180, allowed: bool = False
    ) -> SimpleNamespace:
        self.events.append(tuple(args))
        returncode = 0
        if args == ["kind", "get", "nodes", "--name", "j9a-measure"]:
            stdout = "\n".join(NODES)
        elif args[3] == "ctr":
            node = args[2]
            reference = args[-1]
            assert reference in {CANDIDATE, CANDIDATE_EXPORTER}
            assert node in NODES and tuple(args) == candidate_pull(node, reference)
            assert timeout == 180 and not allowed
            self.pulled.add((node, reference))
            stdout = f"pulled {reference}"
        else:
            docker, exec_, node, crictl, inspecti, image = args
            assert (docker, exec_, crictl, inspecti) == ("docker", "exec", "crictl", "inspecti")
            assert node in NODES
            assert image in {BASELINE, WORKER, BRIDGE_EXPORTER} or (node, image) in self.pulled
            assert allowed and 0 < timeout <= 30
            key = (node, image)
            self.inspection_attempts[key] += 1
            if self.inspection_attempts[key] <= self.registration_delays.get(key, 0):
                returncode, stdout = 1, "image not yet registered"
            else:
                digest = image[:-1] + "0" if key in self.mismatches else image
                stdout = json.dumps({"status": {"repoDigests": [digest]}})
        (self.output / f"command-{len(self.events):03d}.txt").write_text(stdout, encoding="utf-8")
        return SimpleNamespace(stdout=stdout, returncode=returncode)

    def render(self, arm: str, endpoints: dict[str, str]) -> tuple[None, list[dict[str, Any]]]:
        self.events.append(("render",))
        assert arm == "kind" and endpoints == ADDRESSES
        image = {"image": self.images["runtime"], "imagePullPolicy": "Never", "env": []}
        worker = {"image": WORKER, "imagePullPolicy": "Never"}
        return None, [
            {
                "kind": "Deployment",
                "metadata": {"name": "relay"},
                "spec": {"template": {"spec": {"containers": [image], "initContainers": [worker]}}},
            },
            *self.app_extra,
        ]

    def apply(self, manifest: Any) -> None:
        self.events.append(("apply",))
        raise FirstApply

    def apply_app(self, driver: FakeDriver, endpoints: dict[str, str], *args: str) -> None:
        assert driver is self
        _, rendered = driver.render("kind", endpoints)
        driver.apply({"kind": "List", "items": rendered})

    def fresh_episode(
        self, name: str, endpoints: dict[str, str], exporter: str, previous: Any
    ) -> None:
        self.apply_app(self, endpoints)

    def transport(self, name: str, *, empty: bool) -> None:
        assert empty

    def retain_stop(self, *, on_error: Any) -> None:
        self.events.append(("retain-stop",))
        on_error(ValueError('relation "engine.workflow_executions" does not exist'), "database")

    def remove_episode(self) -> dict[str, object]:
        self.events.append(("remove-episode",))
        return {"database_absent": "j2_harness"}

    def cleanup(self) -> dict[str, object]:
        self.events.append(("cleanup",))
        return {
            "status": "FAIL" if self.residuals else "PASS",
            "clusters": [],
            "owned_containers": ["j9a-measure-registry"] if self.residuals else [],
            "owned_nodes": [],
            "databases_remaining": [],
        }


@pytest.fixture
def hosted_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[j9a_hosted.Job, FakeDriver]:
    output = tmp_path / "evidence"
    output.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    driver = FakeDriver(output / "profile")

    def start_profile(*args: Any) -> tuple[dict[str, str], str]:
        driver.events.append(("start_profile",))
        return ADDRESSES, BRIDGE_EXPORTER

    def restore(layout: Path, reference: str) -> None:
        assert reference in {CANDIDATE, CANDIDATE_EXPORTER}
        driver.events.append(("restore",))

    def fake_run(args: list[str], *, out: Path | None = None, **kwargs: Any) -> str:
        if args[:2] == ["git", "rev-parse"]:
            return j9a_hosted.J2_HEAD
        if args[:2] == ["go", "build"]:
            Path(args[args.index("-o") + 1]).touch()
        if args[:2] == ["docker", "push"]:
            driver.events.append(("push",))
        if args[:2] == ["docker", "inspect"]:
            return json.dumps([CANDIDATE_EXPORTER if "j9a-observer" in args[-1] else CANDIDATE])
        if out is not None:
            out.write_text('{"ordered_manifest": []}', encoding="utf-8")
        return ""

    tools = {
        "j2_build_sender": SimpleNamespace(build=lambda *args, **kwargs: None),
        "j2_checker": SimpleNamespace(build=lambda *args: None),
        "j2_harness": SimpleNamespace(
            kind=SimpleNamespace(), APP="j2-harness", DB="db", OTHER="other"
        ),
        "j2_step_rehearsal": SimpleNamespace(DrainHarness=lambda *args: driver),
        "j2_verify_overlay": SimpleNamespace(
            start_profile=start_profile,
            apply_app=driver.apply_app,
            NS="j2-telemetry",
            render=lambda *args: {"kind": "List", "items": driver.overlay},
        ),
        "j2_oci": SimpleNamespace(restore=restore, retain=lambda *args: None),
    }
    monkeypatch.setenv("J9A_STARTED", str(int(time.time())))
    monkeypatch.setenv("GITHUB_TOKEN", "test-token")
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(j9a_hosted, "admission", lambda args: "a" * 40)
    monkeypatch.setattr(j9a_hosted, "run", fake_run)
    monkeypatch.setattr(j9a_hosted, "tool", tools.__getitem__)
    monkeypatch.setattr(j9a_hosted, "load_hosted_tools", lambda _: {})
    monkeypatch.setattr(j9a_hosted, "schedule", lambda *args: {"seed": 1})
    monkeypatch.setattr(j9a_hosted.Job, "accepted_baseline", lambda self: None)
    # The pre-arm runner screen reads /proc for a minute; its own tests exercise it.
    monkeypatch.setattr(j9a_hosted.Job, "screen_runner", lambda self: None)
    monkeypatch.setattr(j9a_hosted.Job, "budget", lambda self, completed: None)
    binding = {"packet": {"sha256": "1" * 64}, "index_sha256": "2" * 64, "run_id": "101"}
    pinned = tmp_path / "j2-source"
    for name in (
        "go.mod",
        "go.sum",
        j9a_hosted.J2_EXPORTER_SOURCE / "Dockerfile",
        j9a_hosted.J2_EXPORTER_SOURCE / "monitor.sql",
    ):
        target = pinned / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(j9a_hosted.ROOT / name, target)
    monkeypatch.setattr(
        j9a_hosted.Job,
        "load_qualification",
        lambda self: self.qualification.update(
            binding,
            profile={
                "runtime_reference": CANDIDATE,
                "worker_reference": WORKER,
                "exporter_reference": CANDIDATE_EXPORTER,
                "observer": self.observer_inputs(),
            },
        ),
    )
    monkeypatch.setattr(
        j9a_hosted.Job,
        "load_observer_qualification",
        lambda self: self.observer_qualification.update(binding, run_id="102"),
    )
    job = j9a_hosted.Job(
        Namespace(
            output=output,
            scratch=scratch,
            kind="qualification",
            job=0,
            j2_source=pinned,
            campaign="j9a-test",
            reviewed_head="a" * 40,
            qualification_sha="3" * 64,
            observer_sha="4" * 64,
        )
    )
    return job, driver


@pytest.mark.parametrize("failures", [1, 3])
def test_j2_restore_retries_clean_inputs_and_keeps_each_attempt(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver], monkeypatch: pytest.MonkeyPatch, failures: int
) -> None:
    job, _ = hosted_job
    job.stage = "bootstrap"
    archives = [job.scratch / f"j2-{kind}.zip" for kind in ("images", "exporter")]
    layouts = [job.scratch / f"j2-{kind}-layouts" for kind in ("images", "exporter")]
    sleeps: list[float] = []
    monkeypatch.setattr(j9a_hosted.time, "sleep", sleeps.append)
    count = 0

    def run(args: list[str], **kwargs: Any) -> str:
        nonlocal count
        if args[:2] == ["docker", "ps"]:
            return ""
        assert args[:4] == ["timeout", "--signal=KILL", "480", "bash"]
        assert args[4] == str(job.args.j2_source / "scripts/j2_restore_images.sh")
        assert kwargs["cwd"] == job.args.j2_source
        assert kwargs["env"]["RUNNER_TEMP"] == str(job.scratch)
        assert not any(path.exists() for path in [*archives, *layouts])
        for archive, layout in zip(archives, layouts, strict=True):
            archive.touch()
            layout.mkdir()
            (layout / "partial").touch()
        count += 1
        if count <= failures:
            raise j9a_hosted.CommandError("bash exited 1", stderr_tail=f"download failed {count}")
        return ""

    monkeypatch.setattr(job, "run", run)
    deadline = time.monotonic() + 1800
    if failures == 3:
        with pytest.raises(j9a_hosted.CommandError, match="bash exited 1"):
            job.restore_j2_images(deadline)
        assert count == 3 and sleeps == [5, 10]
        assert not any(path.exists() for path in [*archives, *layouts])
    else:
        job.restore_j2_images(deadline)
        assert count == 2 and sleeps == [5]
        assert all(path.exists() for path in [*archives, *layouts])
    attempts = j9a_hosted.read(job.out / "j2-restore-attempts.json")
    assert [row["attempt"] for row in attempts] == list(range(1, count + 1))
    assert [row["status"] for row in attempts] == ["FAIL"] * failures + ["PASS"] * (
        count - failures
    )
    assert [row["command"]["stderr_tail"] for row in attempts[:failures]] == [
        f"download failed {i}" for i in range(1, failures + 1)
    ]


@pytest.mark.parametrize("guard", ["driver", "arm", "cluster", "deadline"])
def test_j2_restore_refuses_setup_after_the_prearm_boundary(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver], monkeypatch: pytest.MonkeyPatch, guard: str
) -> None:
    job, driver = hosted_job
    job.stage = "bootstrap"
    if guard == "driver":
        job.driver = driver
    if guard == "arm":
        job.seed_rows.append({"mode": "off"})
    run = Mock(return_value="node\n" if guard == "cluster" else "")
    monkeypatch.setattr(job, "run", run)
    with pytest.raises(ValueError, match="pre-arm setup|empty ownership inventory|setup deadline"):
        job.restore_j2_images(time.monotonic() + (1 if guard == "deadline" else 1800))
    assert run.call_count == (2 if guard == "cluster" else 0)
    assert not (job.out / "j2-restore-attempts.json").exists()


@pytest.mark.parametrize("mode", ["off", "on"])
@pytest.mark.parametrize("crossing", [False, True])
def test_seeded_runner_io_stops_only_on_crossing(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver],
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    crossing: bool,
) -> None:
    job, fake = hosted_job
    namespace, pod = "j2-harness", "relay-name"
    marker_path = "/j9a-marker/activation.json"
    marker = {"activation": "2026-12-01T12:00:00Z"}
    result = {"evidence": {"clock": {**marker, "release_upper": "2026-12-01T12:00:00.001Z"}}}
    reads = pair_1_confirming() if crossing else fixture_samples("q3")
    if not crossing:
        final = {**reads[-1], "upper_mono_ns": reads[-1]["upper_mono_ns"] + 1}
        reads.append(final)
    stamps = iter(reads)

    def bracketed(probe: Any) -> tuple[dict[str, str], dict[str, int]]:
        row = next(stamps)
        assert probe is j9a_hosted.seeded_runner_io
        return row["value"], {"upper_mono_ns": row["upper_mono_ns"]}

    tools = {
        "j2_harness": SimpleNamespace(APP=namespace, DB="db", OTHER="other"),
        "j2_verify_overlay": SimpleNamespace(apply_app=Mock()),
        "j2_integrated_diagnostics": diagnostics,
        "j2_relay_diagnostics": SimpleNamespace(bracketed=bracketed),
    }
    monkeypatch.setattr(j9a_hosted, "tool", tools.__getitem__)

    process = Mock(returncode=0)
    process.poll.return_value = None if crossing else 0
    timeout = j9a_hosted.subprocess.TimeoutExpired("kubectl", 15)
    process.communicate.side_effect = (
        [timeout, timeout, (b"partial", b"")]
        if crossing
        else [timeout, (j9a_hosted.json_bytes(result), b"")]
    )
    popen = MagicMock()
    popen.return_value.__enter__.return_value = process
    monkeypatch.setattr(j9a_hosted.subprocess, "Popen", popen)

    driver = SimpleNamespace(
        env=fake.env,
        transport=Mock(return_value={}),
        pod=Mock(return_value={"metadata": {"name": pod}}),
        k=Mock(
            side_effect=[
                SimpleNamespace(returncode=0),
                SimpleNamespace(returncode=0, stdout=json.dumps(marker)),
                SimpleNamespace(returncode=0),
            ]
        ),
        exec_args=Mock(return_value=["kubectl", "exec", "...test..."]),
        time_left=Mock(return_value=700),
        command_output=Mock(return_value=1),
    )
    job.driver = driver
    job.kind = "pair"
    job.args.job = 1 if mode == "off" else 2
    job.pending = [mode, "on" if mode == "off" else "off"]
    job.fixture.write_bytes(b"{}")
    manifest = b"[]\n"
    (job.out / "manifest.json").write_bytes(manifest)
    monkeypatch.setattr(job, "configure", Mock())
    monkeypatch.setattr(job, "arm_identity", Mock(return_value={"mode": mode}))

    if crossing:
        stop = Mock(return_value=True)
        workflow = Mock()
        monkeypatch.setattr(job, "bootstrap", Mock())
        monkeypatch.setattr(job, "workflow", workflow)
        monkeypatch.setattr(job, "closeout", stop)
        monkeypatch.setattr(j9a_hosted, "Job", lambda _: job)
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "j9a_hosted",
                "--kind",
                "pair",
                "--campaign",
                "j9a-test",
                "--reviewed-head",
                "unused",
                "--j2-source",
                "unused",
                "--output",
                str(job.out.parent / "unused-output"),
                "--scratch",
                str(job.scratch.parent / "unused-scratch"),
            ],
        )
        assert j9a_hosted.main() == 1
        stop.assert_called_once_with()
        workflow.assert_not_called()
        process.kill.assert_called_once_with()
        driver.command_output.assert_called_once_with(b"partial", b"")
        driver.k.assert_called_with(
            "-n",
            namespace,
            "delete",
            "pod",
            pod,
            "--ignore-not-found",
            "--grace-period=1",
            "--wait=false",
            timeout=5,
        )
        assert driver.k.call_count == 3
        assert process.communicate.call_args_list[2] == call()
        receipt = j9a_hosted.read(job.out / "stop.json")
        status = j9a_hosted.read(job.out / "status.json")
        assert status["status"] == "INVALID"
        assert status["stage"] == receipt["stage"] == f"seeded-{mode}"
        assert status["classification"] == receipt["classification"] == "runner-io-fault"
        assert status["unperformed"] == receipt["unperformed"] == job.pending
        assert status["runner_io_fault"] == receipt["runner_io_fault"]
        assert [error["type"] for error in receipt["errors"]] == ["RunnerIOFault"]
        assert not (job.out / "seeded-1.json").exists()
    else:
        job.seeded(mode, 1)
        process.kill.assert_not_called()
        driver.command_output.assert_not_called()
        assert process.communicate.call_args_list[1].args == (None,)
        assert process.communicate.call_args_list[1].kwargs["timeout"] == pytest.approx(15, abs=1)
        assert driver.k.call_count == 2
        assert j9a_hosted.read(job.out / "seeded-1.json") == result
        assert not (job.out / "stop.json").exists()

    driver.exec_args.assert_called_once_with(
        "/j9a-harness",
        "seeded",
        mode,
        marker_path,
        pod=pod,
        stdin=True,
    )
    assert process.communicate.call_args_list[0].args == (manifest,)
    assert process.communicate.call_args_list[0].kwargs["timeout"] == pytest.approx(15, abs=1)
    assert j9a_hosted.read(job.out / "activation-1.json") == marker
    path = job.out / "seed-1" / "runner-io-samples.jsonl"
    retained = [json.loads(line) for line in path.read_bytes().splitlines()]
    expected = ["armed", "interval", "interval"] if crossing else ["armed", "interval", "returned"]
    assert [row["phase"] for row in retained] == expected
    if crossing:
        # The first crossing is retained and does not stop the window.
        assert "runner_io_crossing" in retained[1] and "runner_io_fault" not in retained[1]
        assert retained[-1]["runner_io_fault"] == status["runner_io_fault"]
        assert (
            retained[-1]["runner_io_crossing"]
            == status["runner_io_fault"]["confirming_intervals"][1]
        )
        assert (
            status["runner_io_fault"]["confirming_intervals"][0]
            == retained[1]["runner_io_crossing"]
        )
    else:
        assert all("runner_io_fault" not in row for row in retained)


class PollClock:
    def __init__(self) -> None:
        self.elapsed = 0.0

    def sleep(self, seconds: float) -> None:
        assert 0 < seconds <= 1
        self.elapsed += seconds

    def monotonic(self) -> float:
        return self.elapsed


@pytest.fixture
def poll_clock(monkeypatch: pytest.MonkeyPatch) -> PollClock:
    clock = PollClock()
    monotonic_time = SimpleNamespace(time=time.time, monotonic=clock.monotonic, sleep=clock.sleep)
    monkeypatch.setattr(j9a_hosted, "time", monotonic_time)
    return clock


@pytest.mark.parametrize(
    ("kind", "registry_step"), [("qualification", "push"), ("pair", "restore")]
)
def test_candidate_is_pulled_and_inspected_on_every_node_before_apply(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver],
    kind: str,
    registry_step: str,
    poll_clock: PollClock,
) -> None:
    job, driver = hosted_job
    job.args.kind = job.kind = kind
    job.args.job = 1 if kind == "pair" else 0
    driver.registration_delays = {(NODES[0], CANDIDATE): 2, (NODES[1], WORKER): 1}
    with pytest.raises(FirstApply):
        job.perform()
    assert driver.images["runtime"] == CANDIDATE
    events = driver.events
    start, published = events.index(("start_profile",)), events.index((registry_step,))
    render, apply = events.index(("render",)), events.index(("apply",))
    for node in NODES:
        cri = ("docker", "exec", node, "crictl")
        pull = events.index(candidate_pull(node))
        inspect = (*cri, "inspecti", CANDIDATE)
        inspections = [i for i, event in enumerate(events) if event == inspect]
        assert start < published < pull < inspections[0] <= inspections[-1] < render < apply
        assert (*cri, "inspecti", WORKER) in events[published:render]
        assert candidate_pull(node, CANDIDATE_EXPORTER) in events[published:render]
        assert (*cri, "inspecti", CANDIDATE_EXPORTER) in events[published:render]
        for index in (pull, inspections[-1]):
            log = job.out / "profile" / f"command-{index + 1:03d}.txt"
            assert CANDIDATE in log.read_text(encoding="utf-8")
    assert driver.inspection_attempts[(NODES[0], CANDIDATE)] == 3
    assert driver.inspection_attempts[(NODES[1], WORKER)] == 2
    assert poll_clock.elapsed == 3


def test_bridge_inspects_the_locked_runtime_before_apply(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver],
) -> None:
    job, driver = hosted_job
    job.args.kind = job.kind = "bridge"
    with pytest.raises(FirstApply):
        job.perform()
    assert not driver.pulled
    assert driver.images["runtime"] == BASELINE
    assert job.inspected_images == {BASELINE, WORKER}
    assert job.exporter == BRIDGE_EXPORTER and job.observer_profile["profile"] == "pinned-j2"


@pytest.mark.parametrize("target", ["application", "overlay", "apply"])
def test_uninspected_never_image_stops_before_apply(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver], target: str
) -> None:
    job, driver = hosted_job
    doc = {
        "kind": "Job",
        "metadata": {"name": "unverified"},
        "spec": {
            "template": {
                "spec": {
                    "initContainers": [
                        {"image": BASELINE, "imagePullPolicy": "Never"},
                    ]
                }
            }
        },
    }
    job.bootstrap()
    with pytest.raises(ValueError, match="J9A_IMAGE_NOT_ON_NODE.*unverified Never-policy image"):
        if target == "application":
            driver.app_extra.append(doc)
            job.seeded("off", 1)
        elif target == "overlay":
            driver.overlay.append(doc)
            job.workflow("off", 1, 1)
        else:
            driver.apply({"kind": "List", "items": [doc]})
    assert ("apply",) not in driver.events


@pytest.mark.parametrize(
    ("image", "reason"),
    [(CANDIDATE, "J9A_CANDIDATE_NOT_ON_NODE"), (WORKER, "J9A_IMAGE_NOT_ON_NODE")],
)
def test_repo_digest_mismatch_times_out_before_render(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver],
    image: str,
    reason: str,
    poll_clock: PollClock,
) -> None:
    job, driver = hosted_job
    driver.mismatches.add((NODES[1], image))
    with pytest.raises(ValueError, match=f"^{reason}: {NODES[1]}: .*repoDigests after 30 s$"):
        job.perform()
    assert driver.inspection_attempts[(NODES[1], image)] == 30
    assert poll_clock.elapsed == 30
    assert ("render",) not in driver.events
    assert ("apply",) not in driver.events


@pytest.mark.parametrize("residuals", [False, True])
def test_stop_diagnostics_gap_does_not_decide_cleanup_status(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver], monkeypatch: pytest.MonkeyPatch, residuals: bool
) -> None:
    job, driver = hosted_job
    driver.residuals = residuals
    job.bootstrap()
    driver.output = job.out / "seed-1"
    driver.output.mkdir()

    def failed_migration() -> None:
        raise ValueError("migration failed")

    monkeypatch.setattr(job, "perform", failed_migration)
    monkeypatch.setattr(j9a_hosted, "Job", lambda args: job)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "j9a_hosted.py",
            "--kind",
            "qualification",
            "--campaign",
            "j9a-test",
            "--reviewed-head",
            "unused",
            "--j2-source",
            "unused",
            "--output",
            str(job.out.parent / "unused-output"),
            "--scratch",
            str(job.out.parent / "unused-scratch"),
        ],
    )
    assert j9a_hosted.main() == 1
    assert driver.events[-3:] == [("retain-stop",), ("remove-episode",), ("cleanup",)]
    cleanup = j9a_hosted.read(driver.evidence / "cleanup.json")
    assert cleanup["diagnostics_gap"] == 'relation "engine.workflow_executions" does not exist'
    assert cleanup["errors"] == {}
    assert cleanup["status"] == ("FAIL" if residuals else "PASS")
    status = j9a_hosted.read(job.out / "status.json")
    assert status["status"] == "STOPPED"
    assert status["cleanup_verified"] is (not residuals)


def test_j9a_packet_round_trip_and_no_duplicate_extract(tmp_path: Path) -> None:
    source = tmp_path / "input"
    files = source / "evidence"
    files.mkdir(parents=True)
    (files / "status.json").write_text('{"status":"PASS"}', encoding="utf-8")
    (files / "job.json").write_text("witness", encoding="utf-8")
    packet = tmp_path / "result.zip"
    j9a_packet.pack(source, packet)
    target = tmp_path / "output"
    j9a_packet.unpack(packet, target)
    assert (target / "evidence" / "job.json").read_text(encoding="utf-8") == "witness"
    with pytest.raises(FileExistsError):
        j9a_packet.unpack(packet, target)


def test_j9a_over_budget_retains_prior_witness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(j9a_packet, "CAP", 32 << 10)
    source = tmp_path / "input"
    files = source / "evidence"
    files.mkdir(parents=True)
    (files / "status.json").write_text('{"status":"PASS"}', encoding="utf-8")
    (files / "a.json").write_text("witness", encoding="utf-8")
    (files / "z.bin").write_bytes(random.Random(41).randbytes(64 << 10))
    packet = tmp_path / "result.zip"
    with pytest.raises(ValueError, match="compressed evidence cap"):
        j9a_packet.pack(source, packet)
    assert packet.stat().st_size <= j9a_packet.CAP
    with zipfile.ZipFile(packet) as artifact:
        assert json.loads(artifact.read("evidence/status.json"))["status"] == "INVALID"
        assert artifact.read("evidence/a.json") == b"witness"
        assert "evidence/z.bin" not in artifact.namelist()


@pytest.mark.parametrize("name", ("../outside", "C:outside", r"evidence\..\outside"))
def test_j9a_packet_refuses_path_escape(tmp_path: Path, name: str) -> None:
    artifact = tmp_path / "invalid.zip"
    with zipfile.ZipFile(artifact, "w") as packet:
        packet.writestr(name, "data")
    with pytest.raises(ValueError, match="unsafe"):
        j9a_packet.unpack(artifact, tmp_path / "out")
    assert not (tmp_path / "outside").exists()


@pytest.fixture
def sealed_packet_source(tmp_path: Path) -> tuple[Path, Path]:
    source = tmp_path / "source"
    evidence = source / "evidence"
    arm = evidence / "profile/workflow-arm-1"
    j9a_hosted.write(evidence / "status.json", {"status": "PASS"})
    for name, data in {
        "snapshot.json": {"ids": ["wf-1", "wf-2"]},
        "recomputed-snapshot.json": {"ids": ["wf-1", "wf-2"]},
        "live-checker.json": {"status": "PASS", "ids": ["wf-1", "wf-2"]},
        "recomputed-checker.json": {"status": "PASS"},
    }.items():
        j9a_hosted.write(arm / name, data)
    j9a_packet.record_equalities(evidence)
    inputs = {
        path.relative_to(evidence).as_posix(): j9a_hosted.sha(path)
        for path in evidence.rglob("*")
        if path.is_file()
    }
    j9a_hosted.write(evidence / "index.json", {"schema": "j9a.bundle.v1", "inputs": inputs})
    return source, arm


def test_j9a_deduplicates_and_replays_verdict(
    sealed_packet_source: tuple[Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source, arm = sealed_packet_source
    member = arm.relative_to(source).as_posix()
    verdict = {
        "meta": {"kind": "qualification", "job": 0, "head": "a" * 40, "campaign": "j9a-test"},
        "workflow_drain": [{"mode": "on", "checked_episode_path": "profile/workflow-arm-1"}],
    }
    j9a_hosted.write(source / "verdict.json", verdict)
    monkeypatch.setattr(j9a_packet, "LARGE_JSON", 8)
    packet = tmp_path / "j9a.zip"
    j9a_packet.pack(source, packet)
    with zipfile.ZipFile(packet) as archive:
        assert f"{member}/recomputed-snapshot.json" not in archive.namelist()
        assert archive.getinfo(f"{member}/snapshot.json").compress_type == zipfile.ZIP_LZMA
        assert {f"{member}/{kind}-checker.json" for kind in ("live", "recomputed")} <= set(
            archive.namelist()
        )
        equality = json.loads(archive.read("evidence/equalities.json"))
        assert equality["profile/workflow-arm-1/recomputed-snapshot.json"] == {
            "sha256": j9a_hosted.sha(arm / "snapshot.json"),
            "source": "profile/workflow-arm-1/snapshot.json",
        }
    unpacked = tmp_path / "unpacked"
    j9a_packet.unpack(packet, unpacked)
    for path in arm.iterdir():
        assert path.read_bytes() == (unpacked / member / path.name).read_bytes()

    def replay(path: Path, mode: str, bundle: Path, **kwargs: Any) -> dict[str, str]:
        assert (path / "snapshot.json").read_bytes() == (
            path / "recomputed-snapshot.json"
        ).read_bytes()
        return {"mode": mode, "checked_episode_path": path.relative_to(bundle).as_posix()}

    monkeypatch.setattr(j9a_hosted, "run", lambda *args, **kwargs: json.dumps(verdict))
    monkeypatch.setattr(j9a_hosted, "replay_episode", replay)
    bundle = unpacked / "evidence"
    digest = j9a_hosted.sha(bundle / "index.json")
    outcome = j9a_hosted.verify(Path("synthetic"), bundle, digest, retained=True)
    assert j9a_hosted.json_bytes(outcome) == (source / "verdict.json").read_bytes()
    j9a_hosted.write(unpacked / "verdict.json", {"workflow_drain": []})
    with pytest.raises(ValueError, match="differs from retained verdict"):
        j9a_hosted.verify(Path("synthetic"), bundle, digest, retained=True)


@pytest.mark.parametrize(
    ("corruption", "diagnostic"),
    [
        ("equality", "unbound J9a equality record"),
        ("anchor", "J9a equality source hash differs"),
        ("missing", "missing or has extra indexed evidence"),
    ],
)
def test_j9a_unpack_rejects_corrupt_evidence(
    sealed_packet_source: tuple[Path, Path],
    tmp_path: Path,
    corruption: str,
    diagnostic: str,
) -> None:
    source, arm = sealed_packet_source
    packet, corrupt = tmp_path / "j9a.zip", tmp_path / "corrupt.zip"
    j9a_packet.pack(source, packet)
    member = arm.relative_to(source).as_posix()
    with zipfile.ZipFile(packet) as good, zipfile.ZipFile(corrupt, "w") as bad:
        for name in good.namelist():
            data = good.read(name)
            if corruption == "missing" and name == f"{member}/recomputed-checker.json":
                continue
            if corruption == "equality" and name == "evidence/equalities.json":
                data = b"{}"
            if corruption == "anchor" and name == f"{member}/snapshot.json":
                data = b'{"ids":[]}'
            bad.writestr(name, data)
    with pytest.raises(ValueError, match=diagnostic):
        j9a_packet.unpack(corrupt, tmp_path / "unpacked")


def test_j9a_qualification_forecast_and_admission(
    sealed_packet_source: tuple[Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source, _ = sealed_packet_source
    draft = {
        "head": "a" * 40,
        "campaign": "j9a-synthetic",
        "status": "PASS",
        "attempt": 1,
        "kind": "qualification",
        "job": 0,
        "run_id": "123",
        "workflow": ".github/workflows/j9a.yml",
        "index_sha256": j9a_hosted.sha(source / "evidence/index.json"),
    }
    j9a_hosted.write(source / "qualification.json", draft)
    j9a_hosted.write(source / "verdict.json", {})
    packet = tmp_path / "j9a.zip"
    j9a_packet.pack(source, packet)
    receipt = tmp_path / "j9a.qualification.json"
    folder = tmp_path / "qualification"
    j9a_packet.unpack(packet, folder, receipt)
    report = j9a_hosted.read(folder / "qualification.json")["packet"]
    compressed = packet.stat().st_size
    with zipfile.ZipFile(packet) as archive:
        infos = archive.infolist()
        overhead = compressed - sum(info.compress_size for info in infos)
        workflow = sum(
            info.compress_size
            for info in infos
            if info.filename.startswith(j9a_packet.WORKFLOW_ARM)
        )
        assert report["raw_bytes"] == sum(info.file_size for info in infos)
        assert (
            report["logical_raw_bytes"]
            == report["raw_bytes"]
            + archive.getinfo(j9a_packet.WORKFLOW_ARM + "snapshot.json").file_size
        )
    assert report["compressed_bytes"] == compressed
    assert report["projected_pair_compressed_bytes"] == compressed + workflow + overhead
    assert "evidence/profile/workflow-arm-1: raw=" in capsys.readouterr().out
    report["sha256"] = "0" * 64
    j9a_hosted.write(receipt, {**draft, "packet": report})
    with pytest.raises(ValueError, match="does not bind this J9a packet"):
        j9a_packet.unpack(packet, tmp_path / "wrong-packet", receipt)

    monkeypatch.setattr(
        j9a_hosted, "verify", lambda *args, **kwargs: {"meta": {"kind": "qualification"}}
    )
    job = object.__new__(j9a_hosted.Job)
    monkeypatch.setattr(
        j9a_hosted, "qualification_evidence", lambda *args: {"profile": {"observer": {}}}
    )
    monkeypatch.setattr(j9a_hosted.Job, "observer_inputs", lambda self: {})
    job.args = Namespace(qualification=folder, qualification_run=draft["run_id"])
    job.binary = Path("synthetic")
    job.head = draft["head"]
    job.args.campaign = draft["campaign"]
    for size in (j9a_packet.MEASUREMENT_LIMIT, j9a_packet.MEASUREMENT_LIMIT + 1):
        report["projected_pair_compressed_bytes"] = size
        reviewed = folder / "qualification.json"
        j9a_hosted.write(
            reviewed,
            {**draft, "profile": {"observer": {}}, "packet": report, "packaging_seconds": 1},
        )
        job.args.qualification_sha = j9a_hosted.sha(reviewed)
        if size == j9a_packet.MEASUREMENT_LIMIT:
            job.load_qualification()
        else:
            with pytest.raises(ValueError, match=r"80%"):
                job.load_qualification()


class ScreenClock:
    """A fake clock whose sleep advances time, standing in for ``j9a_hosted.time``."""

    def __init__(self) -> None:
        self.now_ns = 5 * 10**12
        self.sleeps: list[float] = []

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now_ns += round(seconds * 10**9)

    def monotonic(self) -> float:
        return self.now_ns / 1e9

    def monotonic_ns(self) -> int:
        return self.now_ns

    def time(self) -> float:
        return 1.8e9 + self.now_ns / 1e9

    def time_ns(self) -> int:
        return round(1.8e18) + self.now_ns


def screened_runner(
    monkeypatch: pytest.MonkeyPatch,
    reads: list[tuple[float, float] | Exception | float],
) -> tuple[ScreenClock, list[int]]:
    """Patch the clock and runner source. A float entry is extra seconds the read takes."""
    clock = ScreenClock()
    counters = Counters()
    calls: list[int] = []
    monkeypatch.setattr(j9a_hosted, "time", clock)

    def probe() -> dict[str, str]:
        calls.append(clock.now_ns)
        step = reads[len(calls) - 1]
        if isinstance(step, Exception):
            raise step
        if isinstance(step, float):
            clock.now_ns += round(step * 10**9)
            step = (1.0, 1.0)
        pressure, iowait = step
        return dict(counters.read(0, pressure=pressure, iowait=iowait)["value"])

    monkeypatch.setattr(j9a_hosted, "seeded_runner_io", probe)
    return clock, calls


SCREEN = j9a_hosted.Job.screen_runner
QUIET, NOISY = (1.0, 1.0), (12.0, 11.0)


def test_screen_reads_five_adjacent_samples_over_one_minute_and_passes(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver], monkeypatch: pytest.MonkeyPatch
) -> None:
    job, _ = hosted_job
    job.stage = "bootstrap"
    clock, calls = screened_runner(monkeypatch, [QUIET] * 5)
    SCREEN(job)
    assert len(calls) == 5
    assert [round((b - a) / 1e9) for a, b in zip(calls, calls[1:], strict=False)] == [15] * 4
    assert sum(clock.sleeps) == pytest.approx(60, abs=1e-6)
    record = j9a_hosted.read(job.out / "runner-screen.json")
    assert record["outcome"] == "pass" and record["complete_coverage"] is True
    assert record["offsets_seconds"] == [0, 15, 30, 45, 60]
    assert [row["offset_seconds"] for row in record["readings"]] == [0, 15, 30, 45, 60]
    assert record["crossings"] == [] and record["runner_io_fault"] is None
    assert len(record["interval_spans_ns"]) == 4
    assert all(14e9 <= span < 30e9 for span in record["interval_spans_ns"])
    assert not job.errors


@pytest.mark.parametrize(
    "reads",
    [
        [QUIET, NOISY, QUIET, QUIET, QUIET],
        [NOISY, QUIET, NOISY, QUIET, NOISY],
        [QUIET, QUIET, QUIET, QUIET, NOISY],
        [(12.0, 9.99), (12.0, 9.99), (9.99, 12.0), (12.0, 9.99), (9.99, 12.0)],
    ],
)
def test_screen_single_or_separated_crossings_pass_and_are_retained(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver],
    monkeypatch: pytest.MonkeyPatch,
    reads: list[tuple[float, float]],
) -> None:
    job, _ = hosted_job
    job.stage = "bootstrap"
    _, calls = screened_runner(monkeypatch, list(reads))
    SCREEN(job)
    record = j9a_hosted.read(job.out / "runner-screen.json")
    assert len(calls) == 5 and record["outcome"] == "pass"
    assert len(record["crossings"]) == sum(read == NOISY for read in reads[1:])
    assert all("runner_io_fault" not in row for row in record["readings"])


def test_screen_noisy_runner_stops_on_two_consecutive_crossings_without_rescreening(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver], monkeypatch: pytest.MonkeyPatch
) -> None:
    job, _ = hosted_job
    job.stage = "bootstrap"
    _, calls = screened_runner(monkeypatch, [QUIET, NOISY, NOISY, QUIET, QUIET])
    with pytest.raises(j9a_hosted.RunnerScreenStop, match="J9A_RUNNER_SCREEN_PRESSURE") as raised:
        SCREEN(job)
    # Stops at the confirming reading (30 s) and never reads again: zero retries.
    assert len(calls) == 3
    record = j9a_hosted.read(job.out / "runner-screen.json")
    assert record["outcome"] == "pressure" and raised.value.reason == "J9A_RUNNER_SCREEN_PRESSURE"
    assert [row["offset_seconds"] for row in record["readings"]] == [0, 15, 30]
    assert len(record["crossings"]) == 2
    assert record["runner_io_fault"]["confirming_intervals"] == record["crossings"]
    assert "runner_io_crossing" in record["readings"][1]
    assert "runner_io_fault" in record["readings"][2]


@pytest.mark.parametrize(
    "reads",
    [
        [QUIET, QUIET, OSError("proc unavailable"), QUIET, QUIET],
        [QUIET, QUIET, ValueError("malformed"), QUIET, QUIET],
        [QUIET, QUIET, 20.0, QUIET, QUIET],  # a 35 s read span skips a poll
        [QUIET, NOISY, OSError("proc unavailable"), NOISY, QUIET],  # crossings not adjacent
    ],
)
def test_screen_incomplete_coverage_stops_after_the_whole_minute(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver],
    monkeypatch: pytest.MonkeyPatch,
    reads: list[Any],
) -> None:
    job, _ = hosted_job
    job.stage = "bootstrap"
    _, calls = screened_runner(monkeypatch, reads)
    with pytest.raises(j9a_hosted.RunnerScreenStop, match="J9A_RUNNER_SCREEN_INCOMPLETE"):
        SCREEN(job)
    assert len(calls) == 5  # every slot is attempted once; none is repeated
    record = j9a_hosted.read(job.out / "runner-screen.json")
    assert record["outcome"] == "incomplete" and record["complete_coverage"] is False
    assert record["runner_io_fault"] is None
    if isinstance(reads[2], Exception):
        assert record["readings"][2]["error"] == str(reads[2])
        assert [row["source"] for row in job.errors] == ["runner-screen"]


def test_screen_confirmed_pressure_takes_precedence_over_incomplete_coverage(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver], monkeypatch: pytest.MonkeyPatch
) -> None:
    job, _ = hosted_job
    job.stage = "bootstrap"
    screened_runner(monkeypatch, [OSError("early"), NOISY, NOISY, NOISY, NOISY])
    with pytest.raises(j9a_hosted.RunnerScreenStop, match="J9A_RUNNER_SCREEN_PRESSURE"):
        SCREEN(job)


@pytest.mark.parametrize("guard", ["stage", "driver", "arm"])
def test_screen_is_pre_arm_setup_only(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver],
    monkeypatch: pytest.MonkeyPatch,
    guard: str,
) -> None:
    job, driver = hosted_job
    job.stage = "preflight" if guard == "stage" else "bootstrap"
    if guard == "driver":
        job.driver = driver
    if guard == "arm":
        job.seed_rows.append({"mode": "off"})
    _, calls = screened_runner(monkeypatch, [QUIET] * 5)
    with pytest.raises(ValueError, match="pre-arm setup only"):
        SCREEN(job)
    assert calls == []


def test_bootstrap_screens_the_runner_before_any_build_or_restore(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver], monkeypatch: pytest.MonkeyPatch
) -> None:
    job, _ = hosted_job
    order: list[str] = []

    def stopped(self: j9a_hosted.Job) -> None:
        order.append("screen")
        raise j9a_hosted.RunnerScreenStop("J9A_RUNNER_SCREEN_PRESSURE", "test", {})

    run = Mock(side_effect=lambda args, **kwargs: order.append(args[0]) or "")
    monkeypatch.setattr(j9a_hosted.Job, "screen_runner", stopped)
    monkeypatch.setattr(j9a_hosted, "run", run)
    with pytest.raises(j9a_hosted.RunnerScreenStop):
        job.bootstrap()
    assert order == ["screen"]
    assert job.stage == "bootstrap" and job.driver is None


@pytest.mark.parametrize("outcome", ["pressure", "incomplete"])
def test_screen_stop_marks_every_arm_unperformed_and_proves_ownership_absent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    output = tmp_path / "evidence"
    monkeypatch.setattr(j9a_hosted, "admission", lambda _: "a" * 40)
    monkeypatch.setenv("J9A_STARTED", "1800000000")  # matches ScreenClock.time()
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "j9a_hosted",
            "--kind",
            "pair",
            "--job",
            "2",
            "--campaign",
            "j9a-test",
            "--reviewed-head",
            "a" * 40,
            "--j2-source",
            str(tmp_path),
            "--output",
            str(output),
            "--scratch",
            str(tmp_path / "scratch"),
        ],
    )
    reads: list[Any] = (
        [QUIET, NOISY, NOISY, QUIET, QUIET]
        if outcome == "pressure"
        else [QUIET, OSError("proc unavailable"), QUIET, QUIET, QUIET]
    )
    clock, calls = screened_runner(monkeypatch, reads)
    commands: list[list[str]] = []

    def invoke(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        commands.append(args)
        return subprocess.CompletedProcess(args, 0, b"", b"")

    monkeypatch.setattr(j9a_hosted.subprocess, "run", Mock(side_effect=invoke))
    assert j9a_hosted.main() == 1
    # No build, restore or cluster command ran; closeout only proved ownership absent.
    assert [args[:3] for args in commands] == [["docker", "ps", "-aq"]] * 2
    assert len(calls) == (3 if outcome == "pressure" else 5)
    stop = j9a_hosted.read(output / "stop.json")
    status = j9a_hosted.read(output / "status.json")
    reason = "J9A_RUNNER_SCREEN_" + outcome.upper()
    assert stop["reason"] == reason and stop["detail"].startswith(reason)
    assert stop["type"] == "RunnerScreenStop" and stop["stage"] == "bootstrap"
    assert stop["unperformed"] == ["on", "off"] == status["unperformed"]
    assert stop["runner_screen"]["outcome"] == outcome
    assert stop["runner_screen"] == j9a_hosted.read(output / "runner-screen.json")
    assert status["status"] == "STOPPED" and status["cleanup_verified"] is True
    assert "classification" not in status
    assert j9a_hosted.read(output / "profile" / "cleanup.json")["status"] == "PASS"
    assert clock.sleeps  # the fake clock, not wall time, paced the screen


def test_each_seeded_window_and_workflow_episode_gets_a_fresh_watcher(
    hosted_job: tuple[j9a_hosted.Job, FakeDriver],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    job, fake = hosted_job
    counters = Counters()
    reads = [
        counters.read(0, pressure=1.0, iowait=1.0),
        counters.read(15, pressure=12.0, iowait=11.0),  # window 1 ends on one crossing
        counters.read(15, pressure=12.0, iowait=11.0),  # window 2 starts adjacent to it
        counters.read(15, pressure=12.0, iowait=11.0),
    ]
    stamps = iter(reads)

    def bracketed(probe: Any) -> tuple[dict[str, str], dict[str, int]]:
        row = next(stamps)
        return row["value"], {"upper_mono_ns": row["upper_mono_ns"]}

    watchers: list[Any] = []

    class Recording(diagnostics.RunnerIOWatch):
        def __init__(self, cancelled: Event) -> None:
            super().__init__(cancelled)
            watchers.append(self)

    tools = {
        "j2_integrated_diagnostics": SimpleNamespace(
            RunnerIOWatch=Recording, INTERVAL_SECONDS=diagnostics.INTERVAL_SECONDS
        ),
        "j2_relay_diagnostics": SimpleNamespace(bracketed=bracketed),
    }
    monkeypatch.setattr(j9a_hosted, "tool", tools.__getitem__)
    process = Mock(returncode=0)
    process.communicate.return_value = (b"{}", b"")
    popen = MagicMock()
    popen.return_value.__enter__.return_value = process
    monkeypatch.setattr(j9a_hosted.subprocess, "Popen", popen)
    driver = SimpleNamespace(
        env=fake.env,
        output=tmp_path,
        exec_args=Mock(return_value=["kubectl", "exec"]),
        time_left=Mock(return_value=700),
        command_output=Mock(return_value=1),
    )
    job.driver = driver
    for _ in range(2):
        job.run_seeded_window("pod", "seeded", "off", "/marker", b"[]")
    assert len(watchers) == 2 and watchers[0] is not watchers[1]
    assert [len(w.crossings) for w in watchers] == [1, 1]
    assert all(w.error is None and w.fault is None for w in watchers)

    # The same holds for workflow episodes: run_episode builds its own watcher.
    episodes: list[Any] = []

    def samples(driver: Any, *, campaign: bool, runner_io: Any) -> Any:
        episodes.append(runner_io)
        return nullcontext()

    def drain(driver: Any, schedule: Any, **kwargs: Any) -> None:
        kwargs["check_abort"]()

    episode_tools = {
        "j2_step_rehearsal": SimpleNamespace(exercise_drain=drain),
        "j2_schedule_rehearsal": SimpleNamespace(STEP_JOURNAL="journal", run_precommitted=Mock()),
        "j2_harness": SimpleNamespace(APP="app"),
        "j2_integrated_diagnostics": SimpleNamespace(
            RunnerIOWatch=diagnostics.RunnerIOWatch, attribution_samples=samples
        ),
        "j2_drain": SimpleNamespace(DrainExpired=type("DrainExpired", (Exception,), {})),
    }
    monkeypatch.setattr(j9a_workflow, "tool", episode_tools.__getitem__)
    monkeypatch.setattr(j9a_workflow, "install", Mock())
    episode_driver = SimpleNamespace(
        pod=lambda *_: {"metadata": {"name": "observer"}},
        kube=lambda *_: {"items": []},
        install_checker=Mock(),
        record_observation_error=Mock(),
    )
    for _ in range(2):
        j9a_workflow.run_episode(
            episode_driver, tmp_path / "sender", tmp_path / "pin", "campaign", 1, "off", "pair"
        )
    assert len(episodes) == 2 and episodes[0] is not episodes[1]
