from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
from workers import recorded_probe
from workers.recorded_wire import CALLER_LOCALE, caller_environment

ROOT = Path(__file__).resolve().parents[1]
REPORT = "import json, os; print(json.dumps(dict(os.environ), sort_keys=True))"
linux_only = pytest.mark.skipif(sys.platform != "linux", reason="J4 caller runs on Linux")


def child_environment(env: dict[str, str]) -> dict[str, str]:
    # The same interpreter flags as the J4 caller, with no inherited environment.
    out = subprocess.run(
        [sys.executable, "-B", "-s", "-c", REPORT],
        env=env,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    seen = json.loads(out)
    assert isinstance(seen, dict)
    return seen


def test_caller_environment_is_the_pinned_pair() -> None:
    assert caller_environment(ROOT / "python") == {
        "PYTHONPATH": str(ROOT / "python"),
        "LC_CTYPE": "C.UTF-8",
    }


@linux_only
def test_real_caller_interpreter_environment_passes_the_inventory_check() -> None:
    sent = caller_environment(ROOT / "python")
    seen = child_environment(sent)
    assert seen == sent
    assert recorded_probe.check_environment("caller", seen) == set(sent)


@linux_only
def test_unpinned_locale_reproduces_the_python_coercion_variable() -> None:
    # The pre-R478 environment: PEP 538 coercion adds a variable the caller never received.
    sent = {"PYTHONPATH": str(ROOT / "python")}
    seen = child_environment(sent)
    assert set(seen) - set(sent) == {"LC_CTYPE"}


@pytest.mark.parametrize("value", ["en_US.UTF-8", "C", "", "C.UTF-8 ", "c.utf-8", "C.utf8"])
def test_other_locale_values_stay_rejected(value: str) -> None:
    with pytest.raises(RuntimeError, match=r"environment names: \['LC_CTYPE'\]") as failure:
        recorded_probe.check_environment("caller", {"PYTHONPATH": "/app/python", "LC_CTYPE": value})
    assert f"'{value}'" not in str(failure.value)


@pytest.mark.parametrize("name", ["LANG", "LC_ALL", "LC_COLLATE", "PYTHONCOERCECLOCALE", "PATH"])
def test_extra_names_stay_rejected_beside_the_pinned_locale(name: str) -> None:
    environ = {**caller_environment(Path("/app/python")), name: "x"}
    with pytest.raises(RuntimeError, match=name):
        recorded_probe.check_environment("caller", environ)


@pytest.mark.parametrize("role", ["worker", "stub"])
def test_pinned_locale_is_approved_for_the_caller_only(role: str) -> None:
    with pytest.raises(RuntimeError, match="LC_CTYPE"):
        recorded_probe.check_environment(role, {"LC_CTYPE": CALLER_LOCALE})
