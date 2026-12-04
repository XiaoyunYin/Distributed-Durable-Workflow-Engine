from __future__ import annotations

import json
import re
from pathlib import Path

WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/j10.yml"


def test_j10_dispatch_modes_and_preflight_rosters() -> None:
    workflow = WORKFLOW.read_text(encoding="utf-8")
    assert "options: [qualification, measurement, lost-takeover]" in workflow
    assert "J10_MODE: ${{ inputs.mode }}" in workflow
    assert "qualification|measurement|lost-takeover) ;;" in workflow
    assert "*) printf '%s\\n' 'Unknown J10 dispatch mode' >&2; exit 1 ;;" in workflow
    rosters = re.findall(r"^ *([a-z-]+)\) cells='(\[.*\])' ;;$", workflow, re.MULTILINE)
    assert {mode: json.loads(cells) for mode, cells in rosters} == {
        "qualification": ["q-sync", "q-async"],
        "measurement": [
            "s1",
            "a1",
            "s2",
            "a2",
            "s3",
            "a3",
            "stall-s",
            "stall-a",
            "lost-different",
            "lost-same",
        ],
        "lost-takeover": ["lost-different", "lost-same"],
    }
    assert 'if [[ ! -f "$dir/campaign.json" ]]; then' in workflow
    assert 'cells:($cells|map({id:.,status:"UNPERFORMED"}))' in workflow


def test_j10_measurement_modes_share_the_pinned_qualification_gate() -> None:
    workflow = WORKFLOW.read_text(encoding="utf-8")
    seal = workflow.split("- name: Retrieve the reviewed exact-head qualification seal\n", 1)[1]
    seal = seal.split("- name: Run the owned campaign\n", 1)[0]
    assert seal.startswith(
        "        if: inputs.mode == 'measurement' || inputs.mode == 'lost-takeover'\n"
    )
    for check in (
        '.run_attempt == 1 and .event == "workflow_dispatch" and .head_sha == $head',
        '.conclusion == "success" and .path == ".github/workflows/j10.yml"',
        ".digest == $sha and .expired == false and .workflow_run.id == $run",
        '.name == ("j10-qualification-seal-" + ($run|tostring) + "-1")',
        '"$J10_QUALIFICATION_DIGEST" =~ ^sha256:[a-f0-9]{64}$',
        "sha256sum --check --status",
        '[[ "$(unzip -Z1 "$dir/qualification.zip")" == qualification.json ]]',
    ):
        assert check in seal
    assert workflow.count("uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683") == 2
    assert (
        workflow.count("uses: actions/upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02")
        == 2
    )
    assert "if: success() && inputs.mode == 'qualification'" in workflow
    assert "github.run_attempt == '1'" in workflow
    assert "timeout-minutes: 350" in workflow
