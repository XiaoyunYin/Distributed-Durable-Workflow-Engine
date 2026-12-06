"""Offline checks of the committed J6 `j6-v1` evidence record.

The five full packets are not committed (they go in a pre-release the owner
has not approved yet). What is committed are copies of small packet members
plus each packet's own `index.json`. These tests prove that every committed
copy is byte for byte what the packet index says, that nothing the selection
rule requires is missing, and that the published numbers and sentences follow
from the committed records.
"""

import hashlib
import json
import sys
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path, PurePosixPath

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from j6_overlay import encode  # noqa: E402

EVIDENCE = ROOT / "experiments/portfolio/backlog-recovery/j6-v1"
LABELS = ["qualification", "outage-1", "outage-2", "outage-3", "controls"]
BUDGET_BYTES = 5 * 1024 * 1024


def sha(data):
    return hashlib.sha256(data).hexdigest()


def load(path):
    return json.loads((EVIDENCE / path).read_text(encoding="utf-8"))


MANIFEST = load("manifest.json")
RULE = MANIFEST["selection_rule"]


def indexed(label):
    return load(f"{label}/index.json")["files"]


def selected(rel, size):
    leaf = PurePosixPath(rel).name
    return leaf not in RULE["exclude"] and (
        size <= RULE["max_bytes"] or leaf in RULE["include_always"]
    )


def committed(label):
    base = EVIDENCE / label
    return {
        p.relative_to(base).as_posix()
        for p in base.rglob("*")
        if p.is_file() and p.name not in ("index.json", "derived-summary.json")
    }


def seconds(ns):
    return str((Decimal(ns) / Decimal(10**9)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def span(bounds):
    return f"{seconds(bounds[0])}–{seconds(bounds[1])}"


def signed(ns):
    return ("-" if ns < 0 else "+" if ns > 0 else "") + seconds(abs(ns))


def moment(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC)


def nanoseconds(delta):
    return round(delta.total_seconds() * 1e9)


@pytest.mark.parametrize("label", LABELS)
def test_extracted_files_match_the_packet_index(label):
    index = indexed(label)
    present = committed(label)
    assert present, "no extracted members"
    for rel in sorted(present):
        assert rel in index, f"{label}/{rel} is not in the packet index"
        raw = (EVIDENCE / label / rel).read_bytes()
        assert len(raw) == index[rel]["bytes"], f"{label}/{rel} size differs from the packet index"
        assert sha(raw) == index[rel]["sha256"], (
            f"{label}/{rel} digest differs from the packet index"
        )


@pytest.mark.parametrize("label", LABELS)
def test_selection_rule_is_complete_and_exact(label):
    index = indexed(label)
    expected = {rel for rel, entry in index.items() if selected(rel, entry["bytes"])}
    assert committed(label) == expected
    assert "campaign.json" in expected and "index.json" not in index


@pytest.mark.parametrize("label", LABELS)
def test_packet_index_is_bound_to_the_manifest(label):
    packet = MANIFEST["packets"][label]
    assert sha((EVIDENCE / label / "index.json").read_bytes()) == packet["index_sha256"]
    assert packet["indexed_members"] == len(indexed(label))
    assert packet["extracted_members"] == len(committed(label))
    campaign = load(f"{label}/campaign.json")
    assert campaign["campaign_id"] == packet["campaign_id"]
    assert campaign["head"] == campaign["tooling_commit"] == MANIFEST["tooling_head"]
    assert str(campaign["run_id"]) == str(packet["run_id"])
    assert campaign["status"] == "PASS"
    campaign_entry = indexed(label)["campaign.json"]
    assert campaign_entry["sha256"] == sha((EVIDENCE / label / "campaign.json").read_bytes())


def derived_files(label):
    return sorted((EVIDENCE / label).rglob("derived-summary.json"))


@pytest.mark.parametrize("label", LABELS)
def test_derived_summaries_name_their_indexed_sources_and_recompute(label):
    index = indexed(label)
    summaries = derived_files(label)
    assert [p.parent.relative_to(EVIDENCE / label).as_posix() for p in summaries] == sorted(
        MANIFEST["packets"][label]["derived_arm_summaries"]
    )
    for path in summaries:
        where = path.parent.relative_to(EVIDENCE / label).as_posix()
        derived = json.loads(path.read_text(encoding="utf-8"))
        assert derived["derived"] is True and derived["status"] == "PASS"
        for name, entry in derived["sources"].items():
            assert index[f"{where}/{name}"] == entry, f"{label}/{where}/{name} source digest drift"
        killed = path.parent / "kill.json"
        if killed.exists():
            kill = json.loads(killed.read_text(encoding="utf-8"))
            restart = json.loads((path.parent / "restart-command.json").read_text(encoding="utf-8"))
            command, confirmed = kill["command"], kill["death"]["confirmation"]
            expected = {
                "kill_command_to_restart_command": [
                    nanoseconds(moment(restart["db_lower"]) - moment(command["db_upper"])),
                    nanoseconds(moment(restart["db_upper"]) - moment(command["db_lower"])),
                ],
                "confirmed_death_to_restart_command": [
                    nanoseconds(moment(restart["db_lower"]) - moment(confirmed["db_upper"])),
                    nanoseconds(moment(restart["db_upper"]) - moment(confirmed["db_lower"])),
                ],
                "kill_command_to_confirmed_death": [
                    nanoseconds(moment(confirmed["db_lower"]) - moment(command["db_upper"])),
                    nanoseconds(moment(confirmed["db_upper"]) - moment(command["db_lower"])),
                ],
            }
            assert derived["outage_intervals_ns"] == expected
        else:
            assert "outage_intervals_ns" not in derived
        assert derived["residual"] == {
            "active_attempts": [],
            "outbox": [],
            "unconsumed": [],
            "unread": [],
            "workflows": [],
        }


def test_manifest_digests_match_committed_files():
    for name, digest in MANIFEST["files"].items():
        assert sha((EVIDENCE / name).read_bytes()) == digest, name
    registration = (EVIDENCE / "registration.json").read_bytes()
    assert sha(registration) == MANIFEST["registration"]["file_sha256"]
    assert sha(encode(json.loads(registration))) == MANIFEST["registration"]["canonical_sha256"]
    precommit = load("outage-1/identity-precommit.json")
    assert precommit["registration_sha256"] == MANIFEST["registration"]["canonical_sha256"]
    assert load("outage-1/campaign.json")["registration"] == json.loads(registration)
    assert load("qualification.json")["registration"] == json.loads(registration)
    assert MANIFEST["tooling_head"] == json.loads(registration)["head"]
    assert (
        sha((EVIDENCE / "qualification.json").read_bytes())
        == MANIFEST["runs"]["measurement"]["qualification_sha"]
        == MANIFEST["runs"]["qualification"]["qualification_json_sha256"]
    )
    assert (
        MANIFEST["packets"]["qualification"]["j6_zip_sha256"]
        == load("qualification.json")["packet_sha256"]
    )
    lock = (ROOT / "deploy/j6/checker.lock.json").read_bytes()
    assert sha(lock) == MANIFEST["checker_lock"]["file_sha256"]
    assert json.loads(lock)["sha256"] == MANIFEST["checker_lock"]["lock_sha256"]


def test_results_embed_the_verifier_output_and_the_permitted_sentences():
    text = (EVIDENCE / "results.md").read_bytes()
    verifier = MANIFEST["verifier"]
    prefix = text[: verifier["output_bytes"]]
    assert sha(prefix) == verifier["output_sha256"]
    assert b"Campaign disposition **VALID**." in prefix
    timing = load("timing.json")
    assert timing["status"] == MANIFEST["disposition"] == "VALID" and timing["censored"] == []
    m1, m2 = timing["timing"]["m1_ns"], timing["timing"]["m2_ns"]
    assert (m1["class"], m2["class"]) == ("TIE_OR_NULL", "KAFKA_FASTER")
    assert MANIFEST["classes"] == {"m1": "TIE_OR_NULL", "m2": "KAFKA_FASTER"}
    assert m2["kafka"][1] < m2["pg"][0]
    assert not (m1["kafka"][1] < m1["pg"][0] or m1["pg"][1] < m1["kafka"][0])
    body = text.decode("utf-8")
    kafka, pg = "Kafka task path", "PostgreSQL-only task transport"
    assert (
        f"The {kafka} reached reconciled drain in {span(m2['kafka'])} s versus {span(m2['pg'])} s "
        f"for the {pg}, across three paired repeats."
    ) in body
    assert (
        "There was no resolved difference in first durable progress in these three pairs. "
        f"The ranges were {span(m1['kafka'])} s for the {kafka} "
        f"and {span(m1['pg'])} s for the {pg}."
    ) in body
    assert "23.93–30.65 s versus 55.92–72.00 s" in body
    assert "1.89–2.75 s for the Kafka" in body and "2.66–2.95 s for the PostgreSQL" in body
    for bound in (m1["paired_k_minus_p"], m2["paired_k_minus_p"]):
        for low, high in bound:
            assert f"[{signed(low)}, {signed(high)}]" in body


def test_timing_matches_the_committed_arm_records():
    timing = load("timing.json")["timing"]
    for key in ("m1_ns", "m2_ns"):
        for arm in ("kafka", "pg"):
            bounds = [
                load(f"outage-{i}/outage-{i}/{arm}/derived-summary.json")["timings"][key]
                for i in (1, 2, 3)
            ]
            assert timing[key][arm] == [min(b[0] for b in bounds), max(b[1] for b in bounds)]
        pairs = [
            [
                load(f"outage-{i}/outage-{i}/kafka/derived-summary.json")["timings"][key],
                load(f"outage-{i}/outage-{i}/pg/derived-summary.json")["timings"][key],
            ]
            for i in (1, 2, 3)
        ]
        assert timing[key]["paired_k_minus_p"] == [[k[0] - p[1], k[1] - p[0]] for k, p in pairs]


def test_structural_restart_sentences_follow_the_cuts():
    body = (EVIDENCE / "results.md").read_text(encoding="utf-8")
    for i in (1, 2, 3):
        kafka = load(f"outage-{i}/outage-{i}/kafka/derived-summary.json")["restart"]
        pg = load(f"outage-{i}/outage-{i}/pg/derived-summary.json")["restart"]
        unread = kafka["published_unread"]
        notices = (
            str(unread["definite"])
            if unread["definite"] == unread["possible"]
            else f"{unread['definite']}-{unread['possible']} (definite to possible)"
        )
        k_rows, p_rows = kafka["unpublished"]["task"], pg["unpublished"]["task"]
        k_cover, p_cover = kafka["backlog_union_definite"], pg["backlog_union_definite"]
        p_unread = pg["published_unread"]["definite"]
        assert (
            f"At restart the Kafka task path showed {k_rows} unpublished task outbox rows "
            f"and {notices} unread Kafka task notices, covering {k_cover} distinct "
            f"unclaimed attempts. The PostgreSQL-only task transport showed {p_rows} "
            f"unpublished task outbox rows and {p_unread} unread notices, covering "
            f"{p_cover} distinct unclaimed attempts."
        ) in body
        assert kafka["unpublished"]["task"] == 0 and pg["published_unread"]["possible"] == 0


def test_release_index_is_published_and_lists_the_five_packets():
    text = (EVIDENCE / "release-index.md").read_text(encoding="utf-8")
    url = "https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/tag/j6-v1-evidence"
    assert "**Status: published.**" in text and f"[`j6-v1-evidence`]({url})" in text
    assert "2026-12-06" in text and "with the owner's approval" in text
    assert "The owner approved publication of this pre-release." in text
    for stale in ("pending", "tag not created", "Planned", "Owner decision needed"):
        assert stale not in text, stale
    assert "GitHub's asset digests" in text
    assert MANIFEST["planned_prerelease_tag"] == "j6-v1-evidence"
    assert MANIFEST["approval_state"].startswith("published 2026-12-06 with owner approval")
    assert "pending" not in MANIFEST["approval_state"]
    assert "no release exists" not in (EVIDENCE / "results.md").read_text(encoding="utf-8")
    assert len(MANIFEST["packets"]) == 5
    for label in LABELS:
        packet = MANIFEST["packets"][label]
        assert packet["planned_asset"] in text and packet["j6_zip_sha256"] in text
        assert f"{packet['j6_zip_bytes']:,}" in text
        assert packet["artifact_digest"].removeprefix("sha256:") in text
        prefix = f"j6-v1--r{packet['run_id']}--a1--{label}--artifact-"
        assert packet["planned_asset"].startswith(prefix)


def test_claim_map_links_the_published_evidence():
    row = next(
        line
        for line in (ROOT / "experiments/portfolio/recruiter/claim-evidence.md")
        .read_text(encoding="utf-8")
        .splitlines()
        if "backlog-recovery/j6-v1/results.md" in line
    )
    url = "https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/tag/j6-v1-evidence"
    manifest_link = "[Manifest](../backlog-recovery/j6-v1/manifest.json)"
    assert f"{manifest_link} · [Evidence packets]({url}) · [Actions run 47643904280" in row


def test_committed_directory_stays_within_the_budget():
    total = sum(p.stat().st_size for p in EVIDENCE.rglob("*") if p.is_file())
    assert total < BUDGET_BYTES
    assert not [p for p in EVIDENCE.rglob("*.zip")], "packets must not be committed"
