from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "deploy" / "j8" / "provenance.sh"


def test_gh_rejection_patterns_match_expected_logs() -> None:
    script = SCRIPT.read_text(encoding="utf-8")
    match = re.search(r"^gh_rejection_patterns='([^']*)'$", script, re.MULTILINE)
    assert match is not None
    patterns = match.group(1)

    grep = shutil.which("grep")
    if grep is None:
        pytest.skip("grep is unavailable")

    matching_logs = [
        'Error: verifying with issuer "sigstore.dev"',
        "Error: no attestations found",
        "provided artifact digest does not match any subject",
        "subject digest mismatch",
    ]
    nonmatching_logs = [
        "Error: failed to fetch attestations: HTTP 500",
        'Error: verifying with issuer "token.actions.githubusercontent.com"',
        "",
    ]

    for log in matching_logs:
        result = subprocess.run(
            [grep, "-Ei", patterns], input=log, text=True, capture_output=True, check=False
        )
        assert result.returncode == 0, log

    for log in nonmatching_logs:
        result = subprocess.run(
            [grep, "-Ei", patterns], input=log, text=True, capture_output=True, check=False
        )
        assert result.returncode == 1, log

    assert "J8 provenance negative control: unexpected helper message:" in script
    assert "J8 provenance negative control: unexpected GitHub verifier message:" in script
