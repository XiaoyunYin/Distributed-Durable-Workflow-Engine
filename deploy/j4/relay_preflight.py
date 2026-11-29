"""Fail-closed relay selection for J4 admission."""

from __future__ import annotations

import argparse
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

PROFILES = {"j4-core", "j4-b2"}
RELAY_SWITCH = "RUNTIME_RELAY_FULL_BATCH_LOOP"
RELAY_VALUE = "1"
RELAY_READER = Path("cmd/runtime/relay_mode.go")


@dataclass(frozen=True)
class RelaySelection:
    name: str = RELAY_SWITCH
    value: str = RELAY_VALUE

    def __post_init__(self) -> None:
        if (self.name, self.value) != (RELAY_SWITCH, RELAY_VALUE):
            raise ValueError(f"J4 requires {RELAY_SWITCH}={RELAY_VALUE}")

    def environment(self) -> dict[str, str]:
        return {self.name: self.value}

    def confirm(self, report: object, source_revision: str, runtime_image_id: str) -> None:
        if not re.fullmatch(r"[0-9a-f]{40}", source_revision) or not re.fullmatch(
            r"sha256:[0-9a-f]{64}", runtime_image_id
        ):
            raise ValueError("J4 relay admission requires pinned runtime provenance")
        if report != {
            "source_revision": source_revision,
            "runtime_image_id": runtime_image_id,
            "switch": self.name,
            "value": self.value,
            "effective_relay_mode": "repaired",
        }:
            raise ValueError("J4 requires proof that this runtime selected repaired relay mode")

    def confirm_health(
        self, report: object, source_revision: str, runtime_image_id: str, expected_image_id: str
    ) -> dict[str, object]:
        if (
            not isinstance(report, dict)
            or report.get("status") != "ok"
            or not {"relay_switch", "relay_value", "effective_relay_mode"} <= report.keys()
        ):
            raise ValueError("J4 runtime health requires an explicit relay switch, value and mode")
        proof = {
            "source_revision": source_revision,
            "runtime_image_id": runtime_image_id,
            "switch": report["relay_switch"],
            "value": report["relay_value"],
            "effective_relay_mode": report["effective_relay_mode"],
        }
        self.confirm(proof, source_revision, expected_image_id)
        return proof


def relay_selection(registry: object, name: str, value: str) -> RelaySelection:
    if not isinstance(registry, dict) or registry.get("schema_version") != 1:
        raise ValueError("J4 qualification requires the D037 switch registry")
    switches: Any = registry.get("switches")
    if not isinstance(switches, dict):
        raise ValueError("J4 qualification requires registered runtime switches")
    selection = RelaySelection(name, value)
    entry = switches.get(name)
    if not isinstance(entry, dict) or entry.get("task") != "J9a":
        raise ValueError("J4 qualification requires a J9a switch entry")
    values = entry.get("values")
    profiles = entry.get("permitted_enabled_profiles")
    unset = entry.get("unset_default")
    if (
        not isinstance(values, dict)
        or not isinstance(profiles, list)
        or any(not isinstance(profile, str) for profile in profiles)
        or not PROFILES.issubset(profiles)
        or unset != "0"
        or value not in values
    ):
        raise ValueError("J4 requires a declared J9a opt-in value for both J4 profiles")
    return selection


def require_runtime_reader(source: Path) -> None:
    # Reject a missing source binding before building images. Cell admission
    # still requires the constructed relay to report its actual mode.
    reader = source.read_text(encoding="utf-8")
    if not all(
        re.search(pattern, reader, re.MULTILINE)
        for pattern in (
            rf'^\s*relayFullBatchLoopEnv\s*=\s*"{RELAY_SWITCH}"\s*$',
            r"^\s*relayValue, relayPresent := os\.LookupEnv\(relayFullBatchLoopEnv\)\s*$",
        )
    ):
        raise ValueError("J4 requires the registered J9a runtime reader")


def read_json(path: Path) -> object:
    def unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"duplicate relay admission field {key}")
            result[key] = value
        return result

    return json.loads(path.read_bytes(), object_pairs_hook=unique)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--registry", type=Path, default=Path("deploy/runtime-switches.json"))
    parser.add_argument("--switch", required=True)
    parser.add_argument("--value", required=True)
    parser.add_argument("--runtime-report", type=Path, required=True)
    parser.add_argument("--source-revision", required=True)
    parser.add_argument("--runtime-image-id", required=True)
    args = parser.parse_args()
    try:
        selection = relay_selection(read_json(args.registry), args.switch, args.value)
        require_runtime_reader(Path(__file__).resolve().parents[2] / RELAY_READER)
        selection.confirm(
            read_json(args.runtime_report), args.source_revision, args.runtime_image_id
        )
    except (OSError, ValueError) as exc:
        parser.exit(1, f"J4 refused to arm: {exc}\n")
    print(json.dumps(selection.environment(), sort_keys=True))


if __name__ == "__main__":
    main()
