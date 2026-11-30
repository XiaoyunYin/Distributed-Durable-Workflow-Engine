from __future__ import annotations

import pytest

from deploy.j4.overlay import ROOT
from deploy.j4.relay_preflight import (
    RELAY_READER,
    RELAY_SWITCH,
    relay_selection,
    require_runtime_reader,
)


@pytest.fixture
def registry():
    return {
        "schema_version": 1,
        "switches": {
            RELAY_SWITCH: {
                "task": "J9a",
                "unset_default": "0",
                "values": {"0": "legacy", "1": "repaired"},
                "permitted_enabled_profiles": ["j4-core", "j4-b2"],
            }
        },
    }


def test_no_j9a_registry_entry_cannot_arm():
    for data in (None, {"schema_version": 1, "switches": {}}):
        with pytest.raises(ValueError):
            relay_selection(data, RELAY_SWITCH, "1")


def test_legacy_and_wrong_registered_profile_cannot_arm(registry):
    for name, value in (
        (RELAY_SWITCH, "0"),
        (RELAY_SWITCH, ""),
        ("RUNTIME_J9A_STAGE_TIMINGS", "1"),
    ):
        with pytest.raises(ValueError, match=f"requires {RELAY_SWITCH}=1"):
            relay_selection(registry, name, value)
    registry["switches"][RELAY_SWITCH]["permitted_enabled_profiles"] = ["j4-core"]
    with pytest.raises(ValueError):
        relay_selection(registry, RELAY_SWITCH, "1")


def test_runtime_reader_required(tmp_path):
    reader = ROOT / RELAY_READER
    require_runtime_reader(reader)
    with pytest.raises(FileNotFoundError):
        require_runtime_reader(tmp_path / reader.name)
    drifted = tmp_path / reader.name
    drifted.write_text(
        reader.read_text().replace("os.LookupEnv(relayFullBatchLoopEnv)", '"0", false')
    )
    with pytest.raises(ValueError, match="requires the registered J9a runtime reader"):
        require_runtime_reader(drifted)


def test_launch_selection_and_running_runtime_proof(registry):
    selection = relay_selection(registry, RELAY_SWITCH, "1")
    assert selection.environment() == {RELAY_SWITCH: "1"}
    revision, image = "1" * 40, "sha256:" + "2" * 64
    report = {
        "source_revision": revision,
        "runtime_image_id": image,
        "switch": RELAY_SWITCH,
        "value": "1",
        "effective_relay_mode": "repaired",
    }
    selection.confirm(report, revision, image)
    for field, value in (
        ("effective_relay_mode", "legacy"),
        ("source_revision", "0" * 40),
        ("runtime_image_id", "sha256:" + "3" * 64),
        ("value", "0"),
    ):
        with pytest.raises(ValueError, match="selected repaired relay mode"):
            selection.confirm({**report, field: value}, revision, image)


def test_runtime_health_requires_explicit_repaired_mode(registry):
    selection = relay_selection(registry, RELAY_SWITCH, "1")
    revision, image = "1" * 40, "sha256:" + "2" * 64
    health = {
        "status": "ok",
        "relay_switch": RELAY_SWITCH,
        "relay_value": "1",
        "effective_relay_mode": "repaired",
    }
    proof = selection.confirm_health(health, revision, image, image)
    assert proof["value"] == "1" and proof["effective_relay_mode"] == "repaired"
    legacy = {**health, "relay_value": "0", "effective_relay_mode": "legacy"}
    with pytest.raises(ValueError, match="selected repaired relay mode"):
        selection.confirm_health(legacy, revision, image, image)
    for field in ("relay_switch", "relay_value", "effective_relay_mode"):
        incomplete = {key: value for key, value in health.items() if key != field}
        with pytest.raises(ValueError, match="requires an explicit relay switch, value and mode"):
            selection.confirm_health(incomplete, revision, image, image)
