#!/usr/bin/env python3
"""Require requirements-worker.txt to equal a fresh export of the `worker` group.

The worker image installs requirements-worker.txt with --require-hashes. This
check regenerates the file with the project's pinned uv from pyproject.toml and
uv.lock, in a scratch directory so the committed header command is reproduced
verbatim, and fails unless the result is byte-identical.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TARGET = "requirements-worker.txt"
EXPORT = [
    "uv",
    "export",
    "--frozen",
    "--only-group",
    "worker",
    "--no-emit-project",
    "--format",
    "requirements-txt",
    "--output-file",
    TARGET,
]


def main() -> int:
    command = " ".join(EXPORT)
    with tempfile.TemporaryDirectory(prefix="worker-requirements-") as scratch:
        scratch_path = Path(scratch)
        for name in ("pyproject.toml", "uv.lock"):
            shutil.copyfile(ROOT / name, scratch_path / name)
        try:
            result = subprocess.run(
                EXPORT, cwd=scratch_path, capture_output=True, text=True, check=False
            )
        except OSError as error:
            print(f"cannot run uv: {error}", file=sys.stderr)
            return 2
        if result.returncode != 0:
            print(f"`{command}` failed:\n{result.stderr}", file=sys.stderr)
            return 2
        expected = (scratch_path / TARGET).read_bytes()
    actual = (ROOT / TARGET).read_bytes()
    # A Windows checkout with autocrlf may hold CRLF; the index and CI checkouts are LF.
    if actual.replace(b"\r\n", b"\n") != expected:
        print(
            f"{TARGET} is stale: it differs from the fresh export of the `worker` dependency "
            f"group.\nRegenerate it from the repository root with:\n    {command}\n"
            "and commit the result together with pyproject.toml and uv.lock.",
            file=sys.stderr,
        )
        return 1
    print(f"{TARGET} matches `{command}`.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
