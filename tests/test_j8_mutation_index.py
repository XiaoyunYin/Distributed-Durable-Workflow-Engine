from __future__ import annotations

import hashlib
import io
import json
import sys
from pathlib import Path
from typing import Any
from zipfile import ZipFile

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import j8_mutation_index as index  # noqa: E402

REPO, SHA, TAG, RUN = "owner/project", "a" * 40, "v1.2.3", 42
SUCCESS = {"status": "completed", "conclusion": "success"}
SOURCE_BLOBS = {
    "mixed.txt": b"caf\xc3\xa9\r\nsecond line\rthird line\n",
    "lf.txt": b"other source\n",
}
SOURCE_HASHES = {
    "mixed.txt": hashlib.sha256("caf\u00e9\nsecond line\nthird line\n".encode()).hexdigest(),
    "lf.txt": hashlib.sha256(b"other source\n").hexdigest(),
}


class FixtureActions(index.Actions):
    def __init__(self, cases: list[dict[str, Any]], fault: str) -> None:
        repo = {"id": 8, "full_name": REPO}
        self.run = {
            **SUCCESS,
            "id": RUN,
            "run_attempt": 2 if fault == "rerun" else 1,
            "head_sha": SHA,
            "head_branch": "main",
            "path": ".github/workflows/ci.yml",
            "event": "push",
            "repository": repo,
            "head_repository": repo,
        }
        self.jobs = []
        self.artifacts = []
        self.zips: dict[int, bytes] = {}
        origin = {
            "id": RUN,
            "repository_id": 8,
            "head_repository_id": 8,
            "head_sha": SHA,
            "head_branch": "main",
        }
        basis = {"unknown-basis": "unknown", "head-basis": "HEAD"}.get(
            fault, "working-tree overlay"
        )
        for platform, filename in index.REPORT_NAMES.items():
            assignment = index.assign_shards(cases, platform)
            largest = max(index.SHARDS[platform], key=list(assignment.values()).count)
            if platform == "powershell" and fault == "misplaced-case":
                case_id = next(key for key, shard in assignment.items() if shard == "without-k6-a")
                assignment[case_id] = "without-k6-b"
            for shard in index.SHARDS[platform]:
                affected = platform == "powershell" and shard == largest
                label = {"linux": "Linux", "powershell": "PowerShell"}[platform]
                job = {
                    **SUCCESS,
                    "id": 200 + len(self.jobs),
                    "run_id": RUN,
                    "head_sha": SHA,
                    "name": f"{label} mutation gate ({shard})",
                    "steps": [
                        {**SUCCESS, "name": f"Run {label} mutation gate"},
                        {**SUCCESS, "name": "Upload mutation results"},
                    ],
                }
                if affected and fault == "failed-job":
                    job["conclusion"] = "failure"
                if affected and fault == "skipped-step":
                    job["steps"][0]["conclusion"] = "skipped"
                if affected and fault == "rerun-job":
                    job["run_attempt"] = 2
                self.jobs.append(job)
                if affected and fault == "missing-shard":
                    continue
                rows = [
                    {
                        "id": case["id"],
                        "kind": case["kind"],
                        "status": "PASS",
                        "baseline_status": "PASS",
                        "exit_code": 1,
                        "source_sha256": SOURCE_HASHES[case["file"]],
                        "expected_failure": case["expected"],
                    }
                    for case in cases
                    if assignment[case["id"]] == shard
                ]
                if affected:
                    if fault == "missing-case":
                        rows.pop()
                    if fault == "extra-case":
                        rows.append({**rows[0], "id": "undeclared-case"})
                    if fault == "wrong-kind":
                        rows[0]["kind"] = (
                            "behavioral"
                            if rows[0]["kind"] == "configuration_tripwire"
                            else "configuration_tripwire"
                        )
                    if fault == "wrong-source":
                        rows[0]["source_sha256"] = next(
                            digest
                            for digest in SOURCE_HASHES.values()
                            if digest != rows[0]["source_sha256"]
                        )
                    if fault == "missing-source":
                        del rows[0]["source_sha256"]
                report = {
                    "schema": "dur-046-mutation-results.v1",
                    "git_commit": "b" * 40 if affected and fault == "wrong-sha" else SHA,
                    "source_basis": basis if affected else "working-tree overlay",
                    "status": "PASS",
                    "cases": rows,
                }
                buffer = io.BytesIO()
                with ZipFile(buffer, "w") as zipped:
                    zipped.writestr(filename, json.dumps(report))
                artifact_id = 300 + len(self.artifacts)
                self.zips[artifact_id] = buffer.getvalue()
                self.artifacts.append(
                    {
                        "id": artifact_id,
                        "name": f"dur046-mutation-results-{platform}-{shard}-{RUN}-1",
                        "expired": affected and fault == "expired",
                        "expires_at": "2099-01-01T00:00:00Z",
                        "digest": "sha256:"
                        + (
                            "c" * 64
                            if affected and fault == "bad-checksum"
                            else hashlib.sha256(self.zips[artifact_id]).hexdigest()
                        ),
                        "workflow_run": {**origin, "id": RUN + 1}
                        if affected and fault == "wrong-artifact-run"
                        else origin,
                    }
                )

    def get(self, path: str, *, pages: bool = False) -> Any:
        if path == f"runs/{RUN}":
            assert not pages
            return self.run
        assert pages
        if path == f"runs/{RUN}/attempts/1/jobs?per_page=100":
            return [{"jobs": self.jobs[:4]}, {"jobs": self.jobs[4:]}]
        assert path == f"runs/{RUN}/artifacts?per_page=100"
        return [{"artifacts": self.artifacts[:6]}, {"artifacts": self.artifacts[6:]}]

    def download(self, artifact_id: int, dest: Path) -> None:
        dest.write_bytes(self.zips[artifact_id])


@pytest.fixture
def candidate_manifest(monkeypatch: pytest.MonkeyPatch) -> tuple[bytes, list[dict[str, Any]]]:
    ids = [f"k6-case-{n}" for n in range(8)] + [f"other-case-{n}" for n in range(14)]
    cases = [
        {
            "id": case_id,
            "kind": "behavioral" if n else "configuration_tripwire",
            "command": [f"test-{case_id}"],
            "file": "lf.txt" if n % 2 else "mixed.txt",
            "expected": "named failure",
        }
        for n, case_id in enumerate(ids)
    ]
    manifest = json.dumps({"cases": cases}).encode()
    blobs = {"mutations/manifest.json": manifest, **SOURCE_BLOBS}

    def git_blob(command: list[str], **_: Any) -> bytes:
        # These tests also run inside the mutation runner's gitless source export.
        assert command[:3] == ["git", "cat-file", "blob"]
        commit, path = command[3].split(":", 1)
        assert commit == SHA, "read blob outside the candidate commit"
        return blobs[path]

    monkeypatch.setattr(index.subprocess, "check_output", git_blob)
    return manifest, cases


def test_index_captures_both_shells(
    tmp_path: Path,
    candidate_manifest: tuple[bytes, list[dict[str, Any]]],
) -> None:
    manifest, cases = candidate_manifest
    seal = tmp_path / "seal"
    report = index.collect(FixtureActions(cases, ""), REPO, SHA, TAG, RUN, seal)
    assert report["candidate_sha"] == SHA
    assert report["tag"] == TAG
    assert report["producer"] == "build_scan"
    assert report["ci"]["run_id"] == RUN and report["ci"]["attempt"] == 1
    assert report["manifest"]["sha256"] == hashlib.sha256(manifest).hexdigest()
    assert set(report["shells"]) == {"linux", "powershell"}
    for shell in report["shells"].values():
        assert (shell["executed"], shell["behavioral_detections"], shell["tripwires"]) == (
            22,
            21,
            1,
        )
        assert len(shell["shards"]) == 5
        assert sum(shard["executed"] for shard in shell["shards"]) == 22
        ids = [case["id"] for shard in shell["shards"] for case in shard["cases"]]
        assert sorted(ids) == sorted(case["id"] for case in cases)
        for shard in shell["shards"]:
            archive = seal / shard["seal_archive"]
            assert shard["archive_sha256"] == hashlib.sha256(archive.read_bytes()).hexdigest()
            with ZipFile(archive) as zipped:
                raw = zipped.read(shard["report_file"])
                assert shard["report_sha256"] == hashlib.sha256(raw).hexdigest()


def test_shard_metadata_requires_every_report() -> None:
    pages = [{"artifacts": [{"name": "with-k6-a"}]}]
    with pytest.raises(ValueError, match="missing or duplicate mutation shard artifacts"):
        index.shard_rows(pages, "artifacts", {"with-k6-a", "with-k6-b"})


@pytest.mark.parametrize(
    ("fault", "error"),
    [
        ("missing-shard", "missing or duplicate mutation shard artifacts"),
        ("wrong-sha", "invalid report header"),
        ("missing-case", "missing 1 cases"),
        ("extra-case", "duplicate or unknown case undeclared-case"),
        ("misplaced-case", "report case membership differs"),
        ("rerun", "successful first-attempt CI run"),
        ("failed-job", "invalid or unsuccessful mutation job"),
        ("skipped-step", "invalid or unsuccessful mutation job"),
        ("rerun-job", "invalid or unsuccessful mutation job"),
        ("bad-checksum", "mutation artifact ZIP checksum mismatch"),
        ("expired", "invalid or expired mutation report artifact"),
        ("wrong-artifact-run", "invalid or expired mutation report artifact"),
        ("unknown-basis", "report source basis differs"),
        ("head-basis", "report source basis differs"),
        ("wrong-source", "source_sha256 differs from candidate blob"),
        ("missing-source", "source_sha256 differs from candidate blob"),
        ("wrong-kind", "mutation detection kind differs"),
    ],
)
def test_index_rejects_unqualified_evidence(
    tmp_path: Path,
    candidate_manifest: tuple[bytes, list[dict[str, Any]]],
    fault: str,
    error: str,
) -> None:
    _, cases = candidate_manifest
    with pytest.raises(ValueError, match=error):
        index.collect(FixtureActions(cases, fault), REPO, SHA, TAG, RUN, tmp_path / "seal")
