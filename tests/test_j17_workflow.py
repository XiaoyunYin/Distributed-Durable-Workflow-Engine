"""Keep J17's expected counterexamples distinct from checker or infrastructure failures."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MODEL = ROOT / "models" / "lease-fencing"
WORKFLOW = (ROOT / ".github" / "workflows" / "j17.yml").read_text(encoding="utf-8")


def test_j17_host_and_tool_pins():
    assert "\non:\n  pull_request:\n  workflow_dispatch:\n" in WORKFLOW
    assert "\npermissions:\n  contents: read\n\n" in WORKFLOW
    assert "github.event.repository.private == false" in WORKFLOW
    assert "runs-on: ubuntu-24.04" in WORKFLOW
    assert "persist-credentials: false" in WORKFLOW
    actions = re.findall(r"uses: (\S+)", WORKFLOW)
    assert actions == [
        "actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683",
        "actions/setup-java@c5195efecf7bdfc987ee8bae7a71cb8b11521c00",
        "actions/upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02",
    ]
    assert "java-version: '21'" in WORKFLOW
    assert "TLA_VERSION: v1.7.4" in WORKFLOW
    digest = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
    assert f"TLA_SHA256: {digest}" in WORKFLOW
    assert "tlaplus/tlaplus/releases/download/$TLA_VERSION/tla2tools.jar" in WORKFLOW
    verify = WORKFLOW.index('echo "$TLA_SHA256  $jar" | sha256sum --check')
    sany = WORKFLOW.index('tla2sany.SANY LeaseFencing.tla > sany.log 2>&1')
    assert "-error-codes" not in WORKFLOW
    assert "grep -Eq '(^\\*\\*\\* Errors:|Fatal errors)' sany.log" in WORKFLOW
    assert "grep -F 'Semantic processing of module LeaseFencing' sany.log" in WORKFLOW
    assert verify < sany < WORKFLOW.index("tlc2.TLC -workers 1")


def test_j17_runs_every_config_and_checks_specific_verdicts():
    configs = {p.stem for p in MODEL.glob("*.cfg")}
    matrix = re.search(r"config: \[([^\]]+)\]", WORKFLOW)
    assert matrix and set(matrix[1].split(", ")) == configs
    assert configs == {"Current", "CurrentControls", "CurrentReplay", "Fixed", "Weakened"}
    assert "fail-fast: false" in WORKFLOW
    assert '-config "$CONFIG.cfg" LeaseFencing.tla > tlc.log 2>&1 || status=$?' in WORKFLOW
    negative = WORKFLOW.split("Current|Weakened)\n", 1)[1].split(";;", 1)[0]
    assert 'test "$status" -eq 12' in negative
    assert "grep -Fx 'Error: Invariant NoStaleLeaseEffect is violated.'" in negative
    assert "grep -F '<StaleOwner '" in negative
    positive = WORKFLOW.split("Fixed|CurrentControls|CurrentReplay)\n", 1)[1].split(";;", 1)[0]
    assert 'test "$status" -eq 0' in positive
    assert "Model checking completed. No error has been found." in positive
    assert "Finished checking temporal properties" in positive
    assert "if: always()\n        uses: actions/upload-artifact@" in WORKFLOW


def test_j17_configs_preserve_the_registered_checks():
    scenarios = {
        "Current": '{"same"}',
        "CurrentControls": '{"different", "later"}',
        "CurrentReplay": '{"same"}',
        "Fixed": '{"same", "different", "later"}',
        "Weakened": '{"later"}',
    }
    for name, paths in scenarios.items():
        cfg = (MODEL / f"{name}.cfg").read_text(encoding="utf-8")
        scheme = "Current" if name.startswith("Current") else name
        assert f'Scheme = "{scheme}"' in cfg and f"Scenarios = {paths}" in cfg
        assert "SPECIFICATION Spec" in cfg and "PostOffers = 2" in cfg
        invariants, properties = cfg.split("INVARIANTS\n", 1)[1].split("PROPERTIES\n")
        required = {"NoStaleWorkerEffect", "NoDuplicateAdmission"}
        if name != "CurrentReplay":
            required.add("NoStaleLeaseEffect")
        assert set(invariants.split()) == required
        expected = {"FreshProgress"}
        if name == "CurrentReplay":
            expected.add("MeasuredContinuation")
        assert set(properties.split()) == expected
