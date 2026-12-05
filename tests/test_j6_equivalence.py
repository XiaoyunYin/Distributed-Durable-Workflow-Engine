import copy
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import j6_equivalence as gate  # noqa: E402
from j6_verify import EvidenceError  # noqa: E402

IMAGE = "sha256:" + "a" * 64


def configurations():
    observations = {
        "overlay_sha256": "b" * 64,
        "migration_inventory": [1, 2, 59],
        "schema": "engine",
        "checker_sha256": "c" * 64,
        "broker": gate.BROKER,
        "postgres": gate.DB,
        "node_class": "kind",
        "runner_class": "ubuntu-24.04",
        "instrumentation": {"sample_ms": 1000},
    }
    pins = copy.deepcopy(observations)
    pins["images"] = dict.fromkeys(gate.ROLES, IMAGE)
    pins["replicas"] = dict.fromkeys(gate.ROLES, 1) | {"consumer": 2}

    def packet(arm):
        roles = {}
        for role in sorted(gate.ROLES):
            env = dict.fromkeys(gate.SWITCHES)
            if role in {"task", "event"}:
                env["RUNTIME_J6_RELAY_SCOPE"] = role
                env["RUNTIME_RELAY_FULL_BATCH_LOOP"] = "1"
            if role in {"task", "event", "consumer"}:
                env["RUNTIME_J6_TASK_TRANSPORT"] = arm
            if role in {"task", "event", "consumer", "scheduler", "worker-control"}:
                env["RUNTIME_J6_CLAIM_BEFORE_ACK"] = "1"
            roles[role] = []
            for i in range(pins["replicas"][role]):
                effective, component, annotation = None, role, None
                if role in {"task", "event"}:
                    component = "relay"
                    writer = gate.PG_WRITER if arm == "pg" and role == "task" else gate.KAFKA_WRITER
                    topic = "tasks" if role == "task" else "events"
                    effective = {
                        **gate.RELAY,
                        **writer,
                        "topic": f"durable-agent.{topic}.v1",
                        "task_sort": role == "task",
                    }
                if role == "scheduler":
                    effective = gate.SCHEDULER
                if role == "worker-control":
                    effective = {"claim_lease_ms": 60000}
                if role == "consumer":
                    slots = [2 * i, 2 * i + 1]
                    annotation = ",".join(map(str, slots))
                    adapter = gate.KAFKA_CONSUMER if arm == "kafka" else gate.PG_CONSUMER
                    effective = {**gate.CONSUMER, **adapter, "slots": slots}
                logs = (
                    []
                    if effective is None
                    else [
                        {"msg": gate.SETTINGS_LOG, "component": component, "settings": effective},
                    ]
                )
                roles[role].append(
                    {
                        "image": f"fixture@{IMAGE}",
                        "image_id": f"fixture@{IMAGE}",
                        "ready": True,
                        "restart_count": 0,
                        "pod_uid": f"{arm}-{role}-{i}",
                        "resources": {"requests": {"cpu": "100m"}, "limits": {"cpu": "1"}},
                        "switches": env,
                        "logs": logs,
                        "slot_annotation": annotation,
                    }
                )
        return copy.deepcopy(
            {"arm": arm, "execution_id": f"j6-{arm}", "roles": roles, "observations": observations}
        )

    return packet("kafka"), packet("pg"), pins


def test_pinned_arms_pass_and_keep_running_records():
    kafka, pg, pins = configurations()
    result = gate.compare(kafka, pg, pins)
    assert result["status"] == "PASS"
    assert result["arms"] == {"kafka": kafka, "pg": pg}
    assert "EQ6" in result["run_evidence_required"]


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("batch", "EFFECTIVE_RELAY"),
        ("wake", "EFFECTIVE_RELAY"),
        ("redispatch", "EFFECTIVE_SCHEDULER"),
        ("unseen", "RUNNING_SETTINGS_COVERAGE"),
        ("image", "IMAGE_ID_DRIFT"),
        ("resources", "ARM_CONFIGURATION_MISMATCH"),
        ("adapter", "EFFECTIVE_CONSUMER"),
        ("slots", "SLOT_COVERAGE"),
        ("role", "RELAY_SCOPE"),
        ("broker", "BROKER_PINS"),
        ("hold", "PINNED_SWITCH"),
    ],
)
def test_running_drift_stops_equivalence(change, reason):
    kafka, pg, pins = configurations()
    task = pg["roles"]["task"][0]
    if change == "batch":
        task["logs"][0]["settings"]["batch_size"] = 32
    elif change == "wake":
        task["logs"][0]["settings"]["wake_sources"] = ["ticker"]
    elif change == "redispatch":
        pg["roles"]["scheduler"][0]["logs"][0]["settings"]["dispatch_lease_ms"] = 60000
    elif change == "unseen":
        task["logs"].clear()
    elif change == "image":
        task["image_id"] = "fixture@sha256:" + "d" * 64
    elif change == "resources":
        task["resources"]["limits"]["cpu"] = "2"
    elif change == "adapter":
        pg["roles"]["consumer"][0]["logs"][0]["settings"]["adapter"] = "kafka-static"
    elif change == "slots":
        pod = pg["roles"]["consumer"][1]
        pod["slot_annotation"] = "0,1"
        pod["logs"][0]["settings"]["slots"] = [0, 1]
    elif change == "role":
        task["switches"]["RUNTIME_J6_RELAY_SCOPE"] = "event"
    elif change == "broker":
        pg["observations"]["broker"]["retention_ms"] += 1
    elif change == "hold":
        pg["roles"]["scheduler"][0]["switches"]["RUNTIME_SCHEDULER_HOLD_AFTER_ACQUIRE_MS"] = "1"
    with pytest.raises(EvidenceError, match=reason):
        gate.compare(kafka, pg, pins)


def test_collector_does_not_mix_pod_generations(monkeypatch):
    import json

    def pod(uid):
        return {
            "metadata": {
                "uid": uid,
                "name": "relay",
                "labels": {gate.ROLE_LABEL: "task"},
                "annotations": {"j6.durable-agent/container": "runtime"},
            },
            "spec": {
                "containers": [{"name": "runtime", "image": f"engine@{IMAGE}", "resources": {}}]
            },
            "status": {
                "containerStatuses": [
                    {
                        "name": "runtime",
                        "containerID": uid,
                        "imageID": IMAGE,
                        "restartCount": 0,
                        "ready": True,
                    }
                ]
            },
        }

    responses = iter(
        [
            json.dumps({"metadata": {}, "items": [pod("old")]}),
            "{}",
            json.dumps({"metadata": {}, "items": [pod("new")]}),
        ]
    )
    monkeypatch.setattr(
        gate.subprocess, "run", lambda *a, **kw: SimpleNamespace(stdout=next(responses))
    )
    with pytest.raises(EvidenceError, match="POD_GENERATION_CHANGED"):
        gate.collect("ctx", "ns", "fixture", "kafka", "exec", {})


def test_collector_rejects_a_container_without_an_id_with_a_typed_reason(monkeypatch):
    import json

    pod = {
        "metadata": {
            "uid": "u1",
            "name": "relay",
            "labels": {gate.ROLE_LABEL: "task"},
            "annotations": {"j6.durable-agent/container": "runtime"},
        },
        "spec": {"containers": [{"name": "runtime", "image": f"engine@{IMAGE}", "resources": {}}]},
        "status": {
            "containerStatuses": [
                {"name": "runtime", "imageID": IMAGE, "restartCount": 0, "ready": True}
            ]
        },
    }
    monkeypatch.setattr(
        gate.subprocess,
        "run",
        lambda *a, **kw: SimpleNamespace(stdout=json.dumps({"metadata": {}, "items": [pod]})),
    )
    with pytest.raises(EvidenceError, match="CONTAINER_ID_MISSING") as caught:
        gate.collect("ctx", "ns", "fixture", "kafka", "exec", {})
    assert caught.value.identity == ("u1", "runtime")
