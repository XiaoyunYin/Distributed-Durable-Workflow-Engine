"""Build and verify the J6-locked checker (J6 protocol Amendment 3).

J6 runs `cmd/dur049-checker` with the opt-in `-j6-superseded-claims` mode, which
the J2-locked binary does not have. The J6 lock pins the binary built from the
reviewed head with the J2 lock's reproducible recipe; the J2 lock and its binary
stay untouched.

Reproduce the pinned digest from a commit, or from an uncommitted worktree:

    python scripts/j6_checker.py <output> --revision <commit>
    python scripts/j6_checker.py <output> --worktree --print

`--print` reports the digest without requiring the lock to match.
"""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOCK_PATH = ROOT / "deploy/j6/checker.lock.json"
SCHEMA = "j6.checker-lock.v1"


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def read_lock(path=LOCK_PATH):
    lock = json.loads(path.read_bytes())
    if lock.get("schema") != SCHEMA or lock.get("source") != "reviewed-head":
        raise ValueError("J6 checker lock schema drift")
    return lock


def stage(source, revision, paths):
    """Write the checker sources of `revision` (or of the worktree when None) to `source`."""
    if revision is None:
        for name in paths:
            item = ROOT / name
            if item.is_dir():
                shutil.copytree(item, source / name, ignore=shutil.ignore_patterns("__pycache__"))
            else:
                shutil.copyfile(item, source / name)
        for path in source.rglob("*"):
            if path.is_file() and b"\r" in path.read_bytes():
                raise ValueError(f"J6 checker source has CR bytes: {path.relative_to(source)}")
        return
    archive = source / "source.tar"
    subprocess.run(
        [
            "git",
            "-c",
            "core.autocrlf=false",
            "-c",
            "core.eol=lf",
            "archive",
            f"--output={archive}",
            revision,
            *paths,
        ],
        cwd=ROOT,
        check=True,
    )
    with tarfile.open(archive) as data:
        data.extractall(source, filter="data")
    archive.unlink()


def build(target, revision, *, verify=True, lock_path=LOCK_PATH):
    """Build the checker of `revision` (None: the worktree) and return its SHA-256."""
    lock = read_lock(lock_path)
    env = {**os.environ, **lock["env"]}
    target = Path(target).resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent) as temp:
        source = Path(temp)
        stage(source, revision, lock["paths"])
        for name, field in (("go.mod", "go_mod_sha256"), ("go.sum", "go_sum_sha256")):
            if sha256(source / name) != lock[field]:
                raise ValueError(f"J6 checker {name} mismatch")
        version = subprocess.check_output(
            ["go", "env", "GOVERSION"], cwd=source, env=env, text=True
        ).strip()
        if version != lock["go_version"]:
            raise ValueError(f"unexpected J6 checker toolchain: {version}")
        binary = source / "checker"
        subprocess.run(
            ["go", "build", *lock["flags"], "-o", binary, lock["package"]],
            cwd=source,
            env=env,
            check=True,
        )
        digest = sha256(binary)
        if verify and digest != lock["sha256"]:
            raise ValueError("J6 checker digest drift")
        binary.replace(target)
    print(f"{target} SHA-256 {digest}")
    return digest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--revision")
    where.add_argument("--worktree", action="store_true")
    parser.add_argument("--print", action="store_true", dest="report_only")
    args = parser.parse_args()
    build(args.output, None if args.worktree else args.revision, verify=not args.report_only)
