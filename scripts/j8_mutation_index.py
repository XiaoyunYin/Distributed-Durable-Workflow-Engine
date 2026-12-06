"""Capture the reviewed exact-candidate CI mutation evidence during the J8 seal."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import tempfile
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from zipfile import BadZipFile, ZipFile

from mutation_shards import REPORT_NAMES, ROOT, SHARDS, assign_shards, verify_reports

INDEX = "mutation-index.json"
PRODUCER = "build_scan"
WORKFLOW = ".github/workflows/ci.yml"
MANIFEST = "mutations/manifest.json"
JOB_LABELS = {"linux": "Linux", "powershell": "PowerShell"}
KINDS = {"behavioral": "behavioral_detections", "configuration_tripwire": "tripwires"}
MAX_REPORT_BYTES = 32 << 20


class Actions:
    def __init__(self, repository: str) -> None:
        self.root = f"repos/{repository}/actions"

    def get(self, path: str, *, pages: bool = False) -> Any:
        flags = ["--paginate", "--slurp"] if pages else []
        return json.loads(
            subprocess.check_output(["gh", "api", *flags, f"{self.root}/{path}"], timeout=30)
        )

    def download(self, artifact_id: int, dest: Path) -> None:
        # curl drops the Authorization header when GitHub redirects to artifact storage.
        subprocess.run(
            [
                "curl",
                "--proto",
                "=https",
                "--proto-redir",
                "=https",
                "-fsSL",
                "--max-time",
                "30",
                "--max-filesize",
                str(MAX_REPORT_BYTES),
                "-H",
                f"Authorization: Bearer {os.environ['GH_TOKEN']}",
                f"https://api.github.com/{self.root}/artifacts/{artifact_id}/zip",
                "-o",
                str(dest),
            ],
            check=True,
        )


def positive_id(value: Any) -> bool:
    return type(value) is int and value > 0


def completed(row: dict[str, Any]) -> bool:
    return row.get("status") == "completed" and row.get("conclusion") == "success"


def validate_run(run: dict[str, Any], repo: str, commit: str, run_id: int) -> int:
    repository_id = run["repository"]["id"]
    if (
        run.get("id") != run_id
        or run.get("run_attempt") != 1
        or run.get("head_sha") != commit
        or run.get("head_branch") != "main"
        or run.get("path") not in {WORKFLOW, f"{WORKFLOW}@refs/heads/main"}
        or run.get("event") not in {"push", "workflow_dispatch"}
        or not completed(run)
        or not positive_id(repository_id)
        or run["repository"]["full_name"] != repo
        or run["head_repository"]["id"] != repository_id
        or run["head_repository"]["full_name"] != repo
    ):
        raise ValueError("expected the reviewed, successful first-attempt CI run at candidate main")
    return repository_id


def shard_rows(
    pages: list[dict[str, Any]], field: str, names: set[str]
) -> dict[str, dict[str, Any]]:
    rows = [row for page in pages for row in page[field] if row["name"] in names]
    if len(rows) != len(names) or {row["name"] for row in rows} != names:
        raise ValueError(f"missing or duplicate mutation shard {field}")
    return {row["name"]: row for row in rows}


def check_job(job: dict[str, Any], platform: str, commit: str, run_id: int) -> None:
    steps = {f"Run {JOB_LABELS[platform]} mutation gate", "Upload mutation results"}
    if (
        not completed(job)
        or job.get("run_id") != run_id
        or job.get("run_attempt", 1) != 1  # the jobs endpoint is scoped to attempt 1
        or job.get("head_sha") != commit
        or not positive_id(job.get("id"))
        or any(
            [completed(step) for step in job["steps"] if step["name"] == name] != [True]
            for name in steps
        )
    ):
        raise ValueError(f"{job['name']}: invalid or unsuccessful mutation job")


def capture_report(
    api: Actions,
    artifact: dict[str, Any],
    archive: Path,
    filename: str,
    origin: dict[str, Any],
) -> bytes:
    location = artifact["workflow_run"]
    if (
        not positive_id(artifact.get("id"))
        or artifact.get("expired") is not False
        or datetime.fromisoformat(artifact["expires_at"]) <= datetime.now(UTC)
        or any(location.get(key) != value for key, value in origin.items())
        or not re.fullmatch(r"sha256:[a-f0-9]{64}", artifact["digest"])
    ):
        raise ValueError(f"{artifact['name']}: invalid or expired mutation report artifact")
    api.download(artifact["id"], archive)
    if artifact["digest"] != f"sha256:{hashlib.sha256(archive.read_bytes()).hexdigest()}":
        raise ValueError(f"{artifact['name']}: mutation artifact ZIP checksum mismatch")
    with ZipFile(archive) as zipped:
        if zipped.namelist() != [filename] or zipped.getinfo(filename).file_size > MAX_REPORT_BYTES:
            raise ValueError(f"{artifact['name']}: unexpected mutation report ZIP contents")
        return zipped.read(filename)


def candidate_blob(commit: str, path: str) -> bytes:
    try:
        return subprocess.check_output(
            ["git", "cat-file", "blob", f"{commit}:{path}"],
            cwd=ROOT,
            stderr=subprocess.PIPE,
            timeout=30,
        )
    except subprocess.SubprocessError as error:
        raise ValueError(f"cannot read candidate blob {commit}:{path}") from error


def case_rows(
    report: dict[str, Any],
    expected: dict[str, dict[str, Any]],
    assigned: set[str],
    source_hashes: dict[str, str],
) -> list[dict[str, str]]:
    if report.get("source_basis") != "working-tree overlay":
        raise ValueError("report source basis differs from the hosted CI mutation runner")
    if {row["id"] for row in report["cases"]} != assigned:
        raise ValueError("report case membership differs from the candidate shard")
    cases = []
    for result in report["cases"]:
        case_id = result["id"]
        case = expected[case_id]
        kind = case.get("kind", "behavioral")
        if kind not in KINDS or result.get("kind") != kind:
            raise ValueError(f"{case_id}: mutation detection kind differs from manifest")
        if result.get("source_sha256") != source_hashes[case["file"]]:
            raise ValueError(f"{case_id}: source_sha256 differs from candidate blob {case['file']}")
        cases.append({"id": case_id, "kind": kind})
    return cases


def counts(kinds: Counter[str]) -> dict[str, int]:
    return {"executed": kinds.total(), **{name: kinds[kind] for kind, name in KINDS.items()}}


def collect(
    api: Actions,
    repository: str,
    commit: str,
    tag: str,
    run_id: int,
    output: Path,
) -> dict[str, Any]:
    run_path = f"runs/{run_id}"
    repository_id = validate_run(api.get(run_path), repository, commit, run_id)
    manifest_bytes = candidate_blob(commit, MANIFEST)
    manifest = json.loads(manifest_bytes)
    expected = {case["id"]: case for case in manifest["cases"]}
    if not expected or len(expected) != len(manifest["cases"]):
        raise ValueError("candidate mutation manifest must have unique case IDs")
    suffix = f"{run_id}-1"
    origin = {
        "id": run_id,
        "repository_id": repository_id,
        "head_repository_id": repository_id,
        "head_sha": commit,
        "head_branch": "main",
    }
    job_names = {
        (platform, shard): f"{JOB_LABELS[platform]} mutation gate ({shard})"
        for platform, shards in SHARDS.items()
        for shard in shards
    }
    artifact_names = {
        (platform, shard): f"dur046-mutation-results-{platform}-{shard}-{suffix}"
        for platform, shard in job_names
    }
    jobs = shard_rows(
        api.get(f"{run_path}/attempts/1/jobs?per_page=100", pages=True),
        "jobs",
        set(job_names.values()),
    )
    artifacts = shard_rows(
        api.get(f"{run_path}/artifacts?per_page=100", pages=True),
        "artifacts",
        set(artifact_names.values()),
    )
    for field, rows in (("jobs", jobs), ("artifacts", artifacts)):
        if len({row["id"] for row in rows.values()}) != len(rows):
            raise ValueError(f"reused mutation shard {field} ID")

    base = f"https://github.com/{repository}/actions/runs/{run_id}"
    sources: dict[tuple[str, str], dict[str, Any]] = {}
    output.mkdir(parents=True, exist_ok=True)
    archives = output / "mutation-reports"
    archives.mkdir()
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        reports = Path(tmp)
        for key, job_name in job_names.items():
            platform, shard = key
            job = jobs[job_name]
            check_job(job, platform, commit, run_id)
            artifact = artifacts[artifact_names[key]]
            filename = REPORT_NAMES[platform]
            archive = archives / f"{platform}-{shard}.zip"
            report = capture_report(api, artifact, archive, filename, origin)
            path = reports / artifact["name"] / filename
            path.parent.mkdir()
            path.write_bytes(report)
            sources[key] = {
                "shard": shard,
                "job_id": job["id"],
                "job_name": job_name,
                "job_url": f"{base}/job/{job['id']}",
                "artifact_id": artifact["id"],
                "artifact_name": artifact["name"],
                "artifact_url": f"{base}/artifacts/{artifact['id']}",
                "seal_archive": archive.relative_to(output).as_posix(),
                "archive_sha256": artifact["digest"].removeprefix("sha256:"),
                "report_file": filename,
                "report_sha256": hashlib.sha256(report).hexdigest(),
            }
        verified = verify_reports(manifest, reports, suffix, commit)

    source_hashes = {}
    for path in sorted({case["file"] for case in expected.values()}):
        blob = candidate_blob(commit, path)
        # The runner hashes UTF-8 text read with universal newlines before applying the patch.
        normalized = blob.decode("utf-8").replace("\r\n", "\n").replace("\r", "\n")
        source_hashes[path] = hashlib.sha256(normalized.encode("utf-8")).hexdigest()

    shells = {}
    for platform, shards in SHARDS.items():
        assignment = assign_shards(manifest["cases"], platform)
        totals: Counter[str] = Counter()
        for shard in shards:
            key = (platform, shard)
            assigned = {case for case, owner in assignment.items() if owner == shard}
            cases = case_rows(verified[key], expected, assigned, source_hashes)
            kinds = Counter(row["kind"] for row in cases)
            sources[key].update(counts(kinds), cases=cases)
            totals.update(kinds)
        shells[platform] = {
            **counts(totals),
            "shards": [sources[platform, shard] for shard in shards],
        }
    validate_run(api.get(run_path), repository, commit, run_id)
    return {
        "schema": "j8.mutation-index.v1",
        "producer": PRODUCER,
        "repository": repository,
        "candidate_sha": commit,
        "tag": tag,
        "ci": {"workflow": WORKFLOW, "run_id": run_id, "attempt": 1, "url": base},
        "manifest": {
            "path": MANIFEST,
            "sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        },
        "shells": shells,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository")
    parser.add_argument("commit")
    parser.add_argument("tag")
    parser.add_argument("run_id", type=int)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if (
        not re.fullmatch(r"[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+", args.repository)
        or not re.fullmatch(r"[a-f0-9]{40}", args.commit)
        or not re.fullmatch(r"v(0|[1-9][0-9]*)(\.(0|[1-9][0-9]*)){2}", args.tag)
        or args.run_id <= 0
    ):
        parser.error(
            "expected the repository, exact candidate SHA, release tag and reviewed CI run"
        )
    try:
        index = collect(
            Actions(args.repository),
            args.repository,
            args.commit,
            args.tag,
            args.run_id,
            args.output,
        )
        (args.output / INDEX).write_text(json.dumps(index, indent=2) + "\n", encoding="utf-8")
    except subprocess.SubprocessError:
        # Do not print subprocess arguments, which can contain the read token.
        parser.exit(
            1, "Could not retrieve the reviewed CI mutation evidence from GitHub Actions.\n"
        )
    except (OSError, KeyError, TypeError, ValueError, BadZipFile) as error:
        parser.exit(1, f"Mutation index validation failed: {error}\n")


if __name__ == "__main__":
    main()
