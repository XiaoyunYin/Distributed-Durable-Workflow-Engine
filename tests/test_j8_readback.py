from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import Path
from zipfile import ZipFile

import pytest

ROOT = Path(__file__).resolve().parents[1]
REPO = "example/engine"
CANDIDATE = "a" * 40
DISPATCH_SHA = "b" * 40
TAG = "v0.2.0"
OBJECT = "c" * 40
RUN = "47715277842"
REPLAY = "j8-offline-replay-linux-amd64.tar.gz"
API = f"https://api.github.com/repos/{REPO}"
PUBLIC = f"https://github.com/{REPO}/releases/download/{TAG}"


def workflow_jobs() -> dict[str, str]:
    workflow = (ROOT / ".github/workflows/j8.yml").read_text(encoding="utf-8")
    _, jobs = workflow.split("\njobs:\n", 1)
    parts = re.split(r"^  (\w+):\n", jobs, flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2], strict=True))


def test_workflow_job_outputs_are_only_scalar_receipts() -> None:
    jobs = workflow_jobs()
    allowed_outputs = {
        "evaluate": (
            "check",
            ["authorized", "grant_hash", "evaluation_sha", "seal_run", "seal_artifact", "seal_sha"],
        ),
        "registry": ("push", ["build_receipt_sha"]),
    }
    for name, block in jobs.items():
        outputs = re.search(r"^    outputs:\n((?:^      .+\n)+)", block, re.MULTILINE)
        assert (outputs is not None) == (name in allowed_outputs)
        if outputs:
            step, keys = allowed_outputs[name]
            assert outputs[1].splitlines() == [
                f"      {key}: ${{{{ steps.{step}.outputs.{key} }}}}" for key in keys
            ]
    publish = jobs["release_publish"]
    assert "$GITHUB_OUTPUT" not in publish
    assert "map({Name,SHA256})" in publish
    assert "j8-readback-manifest-" in publish


def test_readback_dispatch_job_has_only_read_permissions_and_no_grant() -> None:
    jobs = workflow_jobs()
    readback = jobs["public_readback"]
    assert "inputs.mode == 'readback'" in readback
    assert "!cancelled()" in readback
    assert "inputs.mode == 'release' && needs.release_publish.result == 'success'" in readback
    assert "J8_RELEASE_RUN_ID: ${{ inputs.release_run_id }}" in readback
    for name, block in jobs.items():
        if name != "public_readback":
            assert "'readback'" not in block
    for name, mode in [("admission", "seal"), ("evaluate", "release")]:
        assert f"inputs.mode == '{mode}'" in jobs[name]
    permissions = r"^    permissions:\n      actions: read\n      contents: read\n    steps:"
    assert re.search(permissions, readback, re.M)
    assert "environment:" not in readback
    assert "secrets." not in readback
    assert "J8_RELEASE_GRANT" not in readback


def json_bytes(value: object) -> bytes:
    return json.dumps(value, sort_keys=True).encode()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


MOCK_SHELL = r"""
curl() {
  local output headers auth='' url endpoint code=200
  while (($#)); do
    case "$1" in
      --output) output=$2; shift 2 ;;
      --dump-header) headers=$2; shift 2 ;;
      -H) [[ "$2" != Authorization:* ]] || auth=$2; shift 2 ;;
      --proto|--proto-redir|--max-time|--write-out) shift 2 ;;
      --disable|--silent|--show-error|--location) shift ;;
      --) url=$2; break ;;
      *) echo "unexpected curl argument $1" >&2; return 99 ;;
    esac
  done
  printf '%s\n' "$url" >> "$FIXTURE/calls"
  case "$url" in
    https://api.github.com/repos/example/engine/*)
      [[ "$auth" == 'Authorization: Bearer fixture-token' ]] || return 98
      endpoint=${url##*/engine/}
      endpoint=${endpoint//\//_}
      endpoint=${endpoint//\?/_}
      ;;
    https://github.com/example/engine/releases/download/v0.2.0/*)
      [[ -z "$auth${GH_TOKEN:-}${GITHUB_TOKEN:-}" ]] || return 97
      endpoint=public_${url##*/}
      ;;
    *) return 96 ;;
  esac
  if [[ -f "$FIXTURE/$endpoint.status" ]]; then read -r code < "$FIXTURE/$endpoint.status"; fi
  printf 'HTTP/2 %s\r\nx-ratelimit-remaining: 0\r\nretry-after: 60\r\n' "$code" > "$headers"
  cp "$FIXTURE/$endpoint" "$output" || return 95
  printf '%s' "$code"
}

git() {
  case "$1" in
    rev-parse) printf '%s\n' "$GITHUB_SHA" ;;
    ls-remote)
      [[ "$*" == 'ls-remote origin refs/tags/v0.2.0 refs/tags/v0.2.0^{}' ]] || return 94
      cat "$FIXTURE/tag-refs"
      ;;
    *) return 93 ;;
  esac
}

helper() {
  [[ "$1" == sealed-predicate && "$2" == -in && "$4" == -evaluation-sha ]] || return 92
  jq --arg hash "$5" '{Release,EvaluationSHA256:$hash}' "$3"
}

bash() {
  case "$1" in
    deploy/j8/provenance.sh)
      [[ "$2" == readback ]] || return 90
      jq -e --arg run "$EXPECTED_PROVENANCE_RUN" --arg sha "$J8_CANDIDATE_SHA" \
        '.Run==$run and .CandidateSHA==$sha and .WorkflowSHA==$sha and .Attempt=="1"' "$8" \
        > "$FIXTURE/provenance-called"
      ;;
    deploy/j8/replay.sh)
      [[ "$2" == verify && "$4" == */public/j8-offline-replay-linux-amd64.tar.gz ]] || return 89
      cat "$4" > "$FIXTURE/replay-called"
      ;;
    *) return 88 ;;
  esac
}
"""


class ReleaseFixture:
    def __init__(self, tmp_path: Path, mode: str):
        shell = shutil.which("bash")
        if shell is None:
            pytest.skip("bash is unavailable")
        bash_path = Path(shell)
        git_bash = bash_path.parent.parent / "usr/bin/bash.exe"
        if bash_path.name.lower() == "bash.exe" and git_bash.is_file():
            bash_path = git_bash
        prerequisites = subprocess.run(
            [str(bash_path), "-c", "command -v jq unzip sha256sum"],
            capture_output=True,
            check=False,
        )
        if prerequisites.returncode:
            pytest.skip("readback tests require jq, unzip and sha256sum in Bash")

        self.shell = str(bash_path)
        self.root = tmp_path
        self.mode = mode
        self.run = RUN if mode == "readback" else "47715279999"
        self.binding = {
            "Repository": REPO,
            "CandidateSHA": CANDIDATE,
            "WorkflowSHA": CANDIDATE,
            "Tag": TAG,
            "Run": self.run,
            "Attempt": "1",
        }
        self.evaluation = {"Release": self.binding, "GrantSHA256": "d" * 64}
        self.stage_receipt = self.binding | {"Object": OBJECT, "Target": CANDIDATE, "Type": "tag"}
        self.draft = self.binding | {"ID": "471625884", "TagObject": OBJECT, "Unpublished": True}
        self.write_json(
            f"actions_runs_{RUN}",
            {
                "id": int(RUN),
                "path": ".github/workflows/j8.yml",
                "event": "workflow_dispatch",
                "head_branch": "main",
                "head_sha": CANDIDATE,
                "status": "completed",
                "run_attempt": 1,
            },
        )
        self.write_json(
            f"actions_runs_{RUN}_attempts_1_jobs_per_page=100",
            {
                "jobs": [{"name": "release_publish", "conclusion": "success"}],
            },
        )
        self.set_tag_target(CANDIDATE)
        (self.root / "stub.sh").write_text(MOCK_SHELL, encoding="utf-8")
        index = json_bytes(
            {
                "schema": "j8.mutation-index.v1",
                "producer": "build_scan",
                "repository": REPO,
                "candidate_sha": CANDIDATE,
                "tag": TAG,
            }
        )
        self.public = {
            "mutation-index.json": index,
            REPLAY: b"fixture replay archive\n",
            "release-evidence.json": json_bytes(
                {
                    "candidate": {"Files": {"mutation-index.json": sha(index)}},
                    "sealed_build": {
                        "Release": self.binding,
                        "EvaluationSHA256": sha(json_bytes(self.evaluation)),
                    },
                }
            ),
        }
        self.manifest = [{"Name": name, "SHA256": sha(data)} for name, data in self.public.items()]
        for name, data in self.public.items():
            (self.root / f"public_{name}").write_bytes(data)
        self.write_json(
            f"releases_tags_{TAG}",
            {
                "id": int(self.draft["ID"]),
                "draft": False,
                "tag_name": TAG,
                "assets": [{"name": name} for name in self.public],
            },
        )

    def write_json(self, filename: str, value: object) -> None:
        (self.root / filename).write_bytes(json_bytes(value))

    def set_tag_target(self, target: str) -> None:
        (self.root / "tag-refs").write_text(
            f"{OBJECT}\trefs/tags/{TAG}\n{target}\trefs/tags/{TAG}^{{}}\n", encoding="utf-8"
        )

    def write_artifact(self, name: str, artifact_id: int, files: dict[str, object]) -> None:
        archive = self.root / f"actions_artifacts_{artifact_id}_zip"
        with ZipFile(archive, "w") as zip_file:
            for filename, data in files.items():
                zip_file.writestr(filename, json_bytes(data))
        self.write_json(
            f"actions_runs_{self.run}_artifacts_name={name}",
            {
                "artifacts": [
                    {
                        "id": artifact_id,
                        "name": name,
                        "expired": False,
                        "digest": f"sha256:{sha(archive.read_bytes())}",
                        "workflow_run": {
                            "id": int(self.run),
                            "head_sha": CANDIDATE,
                            "head_branch": "main",
                        },
                    }
                ]
            },
        )

    def readback(self, *, omit_manifest: bool = False) -> subprocess.CompletedProcess[str]:
        self.write_artifact("j8-draft-1", 71, {"draft.json": self.draft})
        if self.mode == "readback":
            files = {"evaluation.json": self.evaluation, "tag.json": self.stage_receipt}
            if not omit_manifest:
                files["assets.json"] = [entry | {"Producer": "fixture"} for entry in self.manifest]
            self.write_artifact("j8-release-stage-1", 72, files)
        else:
            files = {} if omit_manifest else {"j8-readback-assets.json": self.manifest}
            self.write_artifact("j8-readback-manifest-1", 72, files)
        dispatch = DISPATCH_SHA if self.mode == "readback" else CANDIDATE
        env = os.environ | {
            "FIXTURE": self.root.as_posix(),
            "RUNNER_TEMP": self.root.as_posix(),
            "GH_TOKEN": "fixture-token",
            "GITHUB_TOKEN": "fixture-token",
            "GITHUB_REPOSITORY": REPO,
            "GITHUB_EVENT_NAME": "workflow_dispatch",
            "GITHUB_REF": "refs/heads/main",
            "GITHUB_REF_PROTECTED": "true",
            "GITHUB_SHA": dispatch,
            "GITHUB_WORKFLOW_SHA": dispatch,
            "GITHUB_RUN_ID": "47715279999",
            "GITHUB_RUN_ATTEMPT": "1",
            "J8_MODE": self.mode,
            "J8_CANDIDATE_SHA": CANDIDATE,
            "J8_TAG": TAG,
            "J8_RELEASE_RUN_ID": RUN,
            "EXPECTED_PROVENANCE_RUN": self.run,
        }
        return subprocess.run(
            [
                self.shell,
                "-c",
                'source "$FIXTURE/stub.sh"; '
                'set -- helper "$FIXTURE/readback"; source deploy/j8/readback.sh',
            ],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )

    def assert_no_public_downloads(self) -> None:
        assert PUBLIC not in (self.root / "calls").read_text(encoding="utf-8")


@pytest.mark.parametrize("mode", ["release", "readback"])
def test_public_assets_and_original_identity(tmp_path: Path, mode: str) -> None:
    fixture = ReleaseFixture(tmp_path, mode)
    result = fixture.readback()
    assert result.returncode == 0, result.stderr
    calls = (tmp_path / "calls").read_text(encoding="utf-8").splitlines()
    assert [url for url in calls if url.startswith(PUBLIC)] == [
        f"{PUBLIC}/{name}" for name in fixture.public
    ]
    assert f"{API}/releases/tags/{TAG}" in calls
    assert (tmp_path / "provenance-called").read_text(encoding="utf-8").strip() == "true"
    assert (tmp_path / "replay-called").read_bytes() == fixture.public[REPLAY]


@pytest.mark.parametrize("mode", ["release", "readback"])
@pytest.mark.parametrize("omit_manifest", [False, True], ids=["empty", "missing"])
def test_readback_rejects_empty_or_missing_manifest(
    tmp_path: Path, mode: str, omit_manifest: bool
) -> None:
    fixture = ReleaseFixture(tmp_path, mode)
    fixture.manifest.clear()
    result = fixture.readback(omit_manifest=omit_manifest)
    assert result.returncode != 0
    assert "asset manifest is missing, empty or invalid" in result.stderr
    fixture.assert_no_public_downloads()


def test_readback_rejects_mismatched_manifest_names(tmp_path: Path) -> None:
    fixture = ReleaseFixture(tmp_path, "readback")
    fixture.manifest.pop()
    result = fixture.readback()
    assert result.returncode != 0
    assert "public release asset names do not match the manifest" in result.stderr
    fixture.assert_no_public_downloads()


@pytest.mark.parametrize("name", ["release-evidence.json\n../other", REPLAY])
def test_readback_rejects_invalid_or_duplicate_manifest_names(tmp_path: Path, name: str) -> None:
    fixture = ReleaseFixture(tmp_path, "readback")
    fixture.manifest[0]["Name"] = name
    result = fixture.readback()
    assert result.returncode != 0
    assert "asset manifest is missing, empty or invalid" in result.stderr
    fixture.assert_no_public_downloads()


def test_readback_rejects_mismatched_asset_digest(tmp_path: Path) -> None:
    fixture = ReleaseFixture(tmp_path, "readback")
    fixture.manifest[0]["SHA256"] = "0" * 64
    result = fixture.readback()
    assert result.returncode != 0
    assert "public asset mutation-index.json SHA-256 mismatch" in result.stderr


@pytest.mark.parametrize("field", ["CandidateSHA", "Tag", "Run", "Attempt"])
def test_readback_rejects_mismatched_evaluation(tmp_path: Path, field: str) -> None:
    fixture = ReleaseFixture(tmp_path, "readback")
    fixture.evaluation["Release"] = fixture.binding | {field: "wrong"}
    result = fixture.readback()
    assert result.returncode != 0
    assert "evaluation receipt has a mismatched release binding" in result.stderr
    fixture.assert_no_public_downloads()


def test_readback_rejects_mismatched_grant_hash(tmp_path: Path) -> None:
    fixture = ReleaseFixture(tmp_path, "readback")
    fixture.evaluation["GrantSHA256"] = "e" * 64
    result = fixture.readback()
    assert result.returncode != 0
    assert "predicate does not match the release evaluation and grant hash" in result.stderr
    assert not (tmp_path / "provenance-called").exists()
    assert not (tmp_path / "replay-called").exists()


def test_readback_rejects_tag_at_dispatch_sha(tmp_path: Path) -> None:
    fixture = ReleaseFixture(tmp_path, "readback")
    fixture.set_tag_target(DISPATCH_SHA)
    result = fixture.readback()
    assert result.returncode != 0
    assert "public tag does not peel to candidate_sha" in result.stderr
    fixture.assert_no_public_downloads()


def test_provenance_uses_the_original_release_signer_and_invocation(tmp_path: Path) -> None:
    fixture = ReleaseFixture(tmp_path, "readback")
    fixture.write_json("binding.json", fixture.binding)
    fixture.write_json(
        "build.json",
        fixture.binding
        | {
            "Images": {
                role: {"Name": f"ghcr.io/{REPO}-{role}", "Digest": "sha256:" + digest * 64}
                for role, digest in [("runtime", "1"), ("worker", "2")]
            },
        },
    )
    fixture.write_json("predicate.json", {"Release": fixture.binding, "Build": fixture.binding})
    fixture.write_json(
        "verification.json",
        [
            {
                "verificationResult": {
                    "signature": {
                        "certificate": {
                            "runInvocationURI": f"https://github.com/{REPO}/actions/runs/{RUN}/attempts/1"
                        }
                    },
                    "statement": {},
                }
            }
        ],
    )
    result = subprocess.run(
        [
            fixture.shell,
            "-c",
            r"""
            gh() {
              if [[ "$1" == --version ]]; then return 0; fi
              [[ " $* " == *" --signer-digest $J8_CANDIDATE_SHA "* ]] || return 91
              [[ " $* " == *" --source-digest $J8_CANDIDATE_SHA "* ]] || return 90
              if [[ "$3" == *-worker@* && " $* " == *'/runtime.provenance.json '* ]]; then
                echo 'subject digest mismatch' >&2
                return 1
              fi
              cat "$FIXTURE/verification.json"
            }
            helper() {
              [[ "$1" == provenance ]] || return 89
              if [[ "$5" == *-runtime && "$7" == sha256:2* ]]; then
                echo 'provenance subject digest mismatch' >&2
                return 1
              fi
            }
            set -- readback helper "$FIXTURE/build.json" "$FIXTURE/public" "$FIXTURE/provenance" \
              "$FIXTURE/predicate.json" "$FIXTURE/binding.json"
            source deploy/j8/provenance.sh
        """,
        ],
        cwd=ROOT,
        env=os.environ
        | {
            "FIXTURE": tmp_path.as_posix(),
            "GITHUB_REPOSITORY": REPO,
            "J8_TAG": TAG,
            "J8_CANDIDATE_SHA": CANDIDATE,
            "GITHUB_SHA": DISPATCH_SHA,
            "GITHUB_WORKFLOW_SHA": DISPATCH_SHA,
            "GITHUB_RUN_ID": "47715279999",
            "GITHUB_RUN_ATTEMPT": "9",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    verdict = json.loads((tmp_path / "provenance/substituted.json").read_bytes())
    assert verdict["verdict"] == "rejected"


@pytest.mark.parametrize("public_asset", [False, True], ids=["metadata", "asset"])
def test_readback_logs_403_status_headers_and_body(tmp_path: Path, public_asset: bool) -> None:
    fixture = ReleaseFixture(tmp_path, "readback")
    endpoint = "public_mutation-index.json" if public_asset else f"releases_tags_{TAG}"
    (tmp_path / f"{endpoint}.status").write_text("403\n", encoding="utf-8")
    fixture.write_json(endpoint, {"message": "rate limit exceeded for fixture"})
    result = fixture.readback()
    assert result.returncode != 0
    assert "returned HTTP 403" in result.stderr
    assert "x-ratelimit-remaining: 0" in result.stderr
    assert "retry-after: 60" in result.stderr
    assert '{"message": "rate limit exceeded for fixture"}' in result.stderr
    assert "fixture-token" not in result.stderr
