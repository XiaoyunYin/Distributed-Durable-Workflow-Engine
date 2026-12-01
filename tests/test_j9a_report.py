from __future__ import annotations

import hashlib
import json
import sys
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import j9a_report  # noqa: E402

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
