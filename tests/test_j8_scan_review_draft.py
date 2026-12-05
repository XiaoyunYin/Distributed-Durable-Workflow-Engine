import hashlib
import json
from datetime import UTC, datetime, timedelta, timezone

import pytest

from scripts import j8_scan_review_draft as drafting

START = datetime(2026, 12, 5, 21, tzinfo=UTC)
EXPIRY = "2026-12-19T21:00:00Z"
ROW = {
    "Role": "worker",
    "Hash": "a" * 64,
    "Advisory": "CVE-2026-1",
    "Namespace": "debian:distro:debian:13",
    "Type": "deb",
    "Name": "binary",
    "Source": "source",
    "Version": "1",
    "SourceVersion": "1",
    "Severity": "Medium",
    "FixState": "wont-fix",
    "FixedVersions": None,
    "Disputed": False,
}


def match(index, **fields):
    return {**ROW, "Index": index, **fields}


def test_membership_sorts_roles_and_numeric_indices_with_role_scoped_multiplicity():
    rows = [match(10), match(2), match(8, Role="runtime")]
    result = drafting.membership(rows)
    assert [drafting.member_key(m) for m in result["Members"]] == [
        ("runtime", 8),
        ("worker", 2),
        ("worker", 10),
    ]
    assert result["Count"] == 3
    digest = "a" * 64
    assert result["Multiplicity"] == {f"runtime:{digest}": 1, f"worker:{digest}": 2}
    expected = (
        f'[{{"Role":"runtime","Index":8,"Hash":"{digest}"}},'
        f'{{"Role":"worker","Index":2,"Hash":"{digest}"}},'
        f'{{"Role":"worker","Index":10,"Hash":"{digest}"}}]'
    )
    assert result["MembershipSHA256"] == hashlib.sha256(expected.encode()).hexdigest()


def test_groups_by_exact_family_and_keeps_high_exception_separate():
    rows = [
        match(5, Severity="High", FixState="not-fixed", Name="another"),
        match(4, Severity="High"),
        match(3, Severity="Negligible", Type="python"),
        match(2, Severity="Low", Name="another"),
        match(1),
    ]
    decisions, classifications, _ = drafting.draft_decisions(rows, EXPIRY)
    assert classifications == []
    assert [(d["Kind"], d["Scope"], d["Key"], d["Count"]) for d in decisions] == [
        ("triage", "family", "deb:source", 2),
        ("triage", "family", "python:source", 1),
        ("exception", "source", "deb:source", 2),
    ]
    assert decisions[0]["ReviewBy"] == decisions[-1]["ExpiresAt"] == EXPIRY
    assert decisions[0]["ExpiresAt"] is None
    assert decisions[-1]["ReviewBy"] is None


def test_approval_window_at_most_fourteen_days():
    since, until = drafting.window(START, 14)
    assert since == START
    assert until - since == timedelta(days=14)
    assert drafting.utc_text(until) == EXPIRY
    for days in (0, 15):
        with pytest.raises(ValueError, match="approval window"):
            drafting.window(START, days)
    with pytest.raises(ValueError, match="UTC"):
        drafting.window(START.astimezone(timezone(timedelta(hours=1))), 14)


def test_blockers_and_judgement_worklist():
    rows = [
        match(1, Severity="High", FixState="fixed", FixedVersions=["2"]),
        match(2, Severity="High", FixState="wont-fix", FixedVersions=["2"]),
        match(3, Severity="Unknown"),
        match(4, Disputed=True),
        match(5, Severity="Critical"),
        match(6, Severity="High", FixState="unknown"),
        match(7, Severity="High", FixState="fixed"),
    ]
    decisions, classifications, groups = drafting.draft_decisions(rows, EXPIRY)
    assert [d["Kind"] for d in decisions] == ["block"] * 7
    assert [d["Members"][0]["Index"] for d in decisions] == list(range(1, 8))
    assert [c["Match"]["Index"] for c in classifications] == [3, 4]
    assert all("PLACEHOLDER" in c["Rationale"] and not c["Severity"] for c in classifications)
    review = {"Seal": {"CandidateSHA": "fixture"}, "Decisions": decisions}
    result = drafting.worklist(review, rows, groups, "validation result")
    assert "BLOCKING fixable Highs (3)" in result
    assert "Unknown and disputed classifications (2)" in result
    assert "Critical findings (1)" in result
    assert "Other Highs with unresolved fix state (1)" in result
    assert all(f"`worker[{index}]`" in result for index in range(1, 8))


def test_draft_binds_seal_and_leaves_reviewer_fields_empty(tmp_path):
    binding = dict(
        Repository="owner/repo",
        CandidateSHA="candidate",
        WorkflowSHA="workflow",
        Tag="v0.2.0",
        Run="100",
        Attempt="1",
    )
    manifest = {
        **binding,
        "Images": {
            role: {"Digest": role + "-digest", "Archive": role + "-archive"}
            for role in drafting.ROLES
        },
        "DB": {"Built": "db-time", "Schema": "schema", "Checksum": "checksum", "Source": "url"},
        "Files": {
            "database.json": "metadata-hash",
            **{
                f"{role}.{kind}.json": f"{role}-{kind}-hash"
                for role in drafting.ROLES
                for kind in ("spdx", "syft", "grype")
            },
        },
    }
    encoded_manifest = json.dumps(manifest).encode()
    (tmp_path / "build.json").write_bytes(encoded_manifest)
    (tmp_path / "runtime.matches.json").write_text("[]", encoding="utf-8")
    (tmp_path / "worker.matches.json").write_text(json.dumps([match(0)]), encoding="utf-8")
    review, _, _ = drafting.build_draft(tmp_path, "567", START, 14)
    assert review["Seal"] == {
        **binding,
        "ArtifactID": "567",
        "ManifestSHA256": hashlib.sha256(encoded_manifest).hexdigest(),
    }
    assert review["Images"]["worker"] == {
        "Digest": "worker-digest",
        "ArchiveSHA256": "worker-archive",
        "SPDXSHA256": "worker-spdx-hash",
        "SyftSHA256": "worker-syft-hash",
        "ReportSHA256": "worker-grype-hash",
    }
    assert review["DB"] == manifest["DB"]
    assert review["DBMetadataSHA256"] == "metadata-hash"
    assert review["Reviewer"] == review["ReviewRecord"] == ""
    assert review["ReviewedAt"] == review["valid_from"] == "2026-12-05T21:00:00Z"
    assert review["expires_at"] == EXPIRY
