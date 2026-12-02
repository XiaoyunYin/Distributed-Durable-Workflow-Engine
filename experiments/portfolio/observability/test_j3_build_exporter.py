"""J3 exporter build script: verify mode must build the locked commit's sources.

The script runs against a throwaway git repository with fake `docker`, `jq` and
`python3` programs on PATH, so no container runtime is needed.
"""

import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
EXPORTER = "experiments/portfolio/observability/exporter"
LOCK = "experiments/portfolio/observability/exporter.lock.json"
BINARY = b"locked-binary"


def find_bash():
    """Return a POSIX bash, skipping the Windows WSL launcher in System32."""
    if os.name == "nt":
        root = Path(os.environ.get("PROGRAMFILES", r"C:\Program Files"))
        for relative in ("Git/bin/bash.exe", "Git/usr/bin/bash.exe"):
            if (root / relative).exists():
                return str(root / relative)
    found = shutil.which("bash")
    return found if found and "system32" not in found.lower() else None


BASH = find_bash()
pytestmark = pytest.mark.skipif(BASH is None, reason="a POSIX bash is required")


DOCKER = r"""#!/usr/bin/env bash
echo "$*" >> "$FAKE_DIR/docker.log"
case $1 in
build)
    context=${@: -1}
    dockerfile=
    while (($#)); do
        [[ $1 == -f ]] && dockerfile=$2
        shift
    done
    [[ -f $dockerfile ]] || { echo "missing Dockerfile $dockerfile" >&2; exit 1; }
    echo "$context" > "$FAKE_DIR/context"
    echo "$dockerfile" > "$FAKE_DIR/dockerfile"
    cp "$context/go.mod" "$FAKE_DIR/context-go.mod"
    ;;
create) echo fake-container ;;
cp) printf '%s' "${FAKE_BINARY:-locked-binary}" > "$3" ;;
inspect) echo localhost:5001/j3-exporter@sha256:feed ;;
esac
"""

JQ = r"""#!/usr/bin/env bash
exec "PYTHON" -c '
import json, sys
value = json.load(open(sys.argv[2]))[sys.argv[1][1:]]
sys.stdout.buffer.write(f"{value}\n".encode())
' "$2" "$3"
"""


def git(repo, *args):
    return subprocess.run(
        [
            "git",
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.invalid",
            "-c",
            "commit.gpgsign=false",
            *args,
        ],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


@pytest.fixture
def tree(tmp_path):
    repo = tmp_path / "repo"
    (repo / EXPORTER).mkdir(parents=True)
    (repo / "scripts").mkdir()
    (repo / "deploy/k8s").mkdir(parents=True)
    for name in ("j3_build_exporter.sh", "j3_export_source.sh"):
        shutil.copy(ROOT / "scripts" / name, repo / "scripts" / name)
    (repo / "deploy/k8s/tools.lock.json").write_text('{"registry": "registry:2"}')
    for name in ("Dockerfile", "Dockerfile.dockerignore", "main.go", "main_test.go"):
        (repo / EXPORTER / name).write_text(f"{name} at build head\n")
    (repo / "go.mod").write_bytes(b"module at-build-head\n")
    (repo / "go.sum").write_bytes(b"sums at-build-head\n")
    git(repo, "init", "-q")
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "build head")
    build_head = git(repo, "rev-parse", "HEAD")
    (repo / "go.mod").write_bytes(b"module after-dependency-upgrade\n")
    (repo / "go.sum").write_bytes(b"sums after-dependency-upgrade\n")
    git(repo, "commit", "-qam", "dependency upgrade")
    lock = {"build_head": build_head, "binary_sha256": hashlib.sha256(BINARY).hexdigest()}
    (repo / LOCK).write_text(json.dumps(lock))
    fake = tmp_path / "fake"
    fake.mkdir()
    for name, body in (
        ("docker", DOCKER),
        ("jq", JQ.replace("PYTHON", Path(sys.executable).as_posix())),
        ("python3", "#!/usr/bin/env bash\nexit 0\n"),
    ):
        (fake / name).write_text(body, newline="\n")
        (fake / name).chmod(0o755)
    return repo, fake, build_head


def run(tree, mode, **env):
    repo, fake, _ = tree
    out = repo.parent / "out"
    shutil.rmtree(out, ignore_errors=True)
    env = {
        **os.environ,
        "PATH": f"{fake}{os.pathsep}{os.environ['PATH']}",
        "FAKE_DIR": str(fake),
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": "core.autocrlf",
        "GIT_CONFIG_VALUE_0": "false",
        **env,
    }
    for name in ("docker.log", "context", "dockerfile", "context-go.mod"):
        (fake / name).unlink(missing_ok=True)
    args = [BASH, "scripts/j3_build_exporter.sh", out.as_posix()] + ([mode] if mode else [])
    return subprocess.run(args, cwd=repo, env=env, capture_output=True, text=True), out


def shell_test(flag, *paths):
    """Evaluate a POSIX `[ ... ]` test, so msys-style temp paths resolve on Windows too."""
    script = f'[ "$1" {flag} "$2" ]' if len(paths) == 2 else f'[ {flag} "$1" ]'
    return subprocess.run([BASH, "-c", script, "_", *paths]).returncode == 0


def docker_calls(fake):
    log = fake / "docker.log"
    return log.read_text().splitlines() if log.exists() else []


def test_verify_builds_from_an_export_of_the_locked_commit(tree):
    repo, fake, build_head = tree
    result, out = run(tree, "verify")
    assert result.returncode == 0, result.stderr
    context = (fake / "context").read_text().strip()
    assert context != "."
    assert not shell_test("-ef", context, repo.as_posix())
    assert (fake / "context-go.mod").read_bytes() == b"module at-build-head\n"
    assert (fake / "dockerfile").read_text().strip() == f"{context}/{EXPORTER}/Dockerfile"
    assert not shell_test("-e", context), "temporary build context must be removed"
    assert (out / "source.txt").read_text().strip() == build_head
    hashes = (out / "source.sha256").read_text()
    assert hashlib.sha256(b"module at-build-head\n").hexdigest() in hashes
    assert hashlib.sha256(b"module after-dependency-upgrade\n").hexdigest() not in hashes
    assert hashes.count(EXPORTER) == 3 and "go.mod" in hashes and "go.sum" in hashes
    assert not any(call.startswith(("push", "run")) for call in docker_calls(fake))


def test_verify_still_fails_when_the_binary_differs_from_the_lock(tree):
    result, _ = run(tree, "verify", FAKE_BINARY="other-binary")
    assert result.returncode != 0


def test_verify_fails_closed_when_the_locked_commit_is_missing(tree):
    repo, fake, _ = tree
    lock = json.loads((repo / LOCK).read_text())
    lock["build_head"] = "f" * 40
    (repo / LOCK).write_text(json.dumps(lock))
    result, out = run(tree, "verify")
    assert result.returncode != 0
    assert "not available" in result.stderr
    assert not any(call.startswith("build") for call in docker_calls(fake))
    assert not (out / "binary.sha256").exists()


def test_verify_rejects_an_abbreviated_build_head(tree):
    repo, fake, build_head = tree
    lock = json.loads((repo / LOCK).read_text())
    lock["build_head"] = build_head[:12]
    (repo / LOCK).write_text(json.dumps(lock))
    result, _ = run(tree, "verify")
    assert result.returncode != 0
    assert not any(call.startswith("build") for call in docker_calls(fake))


def test_candidate_builds_the_current_tree(tree):
    repo, fake, _ = tree
    result, out = run(tree, "candidate")
    assert result.returncode == 0, result.stderr
    assert (fake / "context").read_text().strip() == "."
    assert (fake / "context-go.mod").read_bytes() == b"module after-dependency-upgrade\n"
    assert (out / "source.txt").read_text().strip() == git(repo, "rev-parse", "HEAD")
    assert (
        hashlib.sha256(b"module after-dependency-upgrade\n").hexdigest()
        in (out / "source.sha256").read_text()
    )
    assert any(call.startswith("push") for call in docker_calls(fake))
