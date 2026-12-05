"""Collect and compare the running configuration of the registered J6 pair."""

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

from j6_verify import EvidenceError, index, require

ROLE_LABEL = "j6.durable-agent/role"
SETTINGS_LOG = "j6 effective settings"
ROLES = {
    "api",
    "worker-control",
    "scheduler",
    "task",
    "event",
    "consumer",
    "witness",
    "checker",
    "sender",
    "postgres",
    "kafka",
}
DIGEST = re.compile(r"(?:^|@|/)(sha256:[0-9a-f]{64})$")
RELAY = {
    "partition_id": None,
    "batch_size": 10,
    "poll_ms": 1000,
    "retry_ms": 1000,
    "claim_lease_ms": 60000,
    "full_batch_loop": True,
    "selection": "created_at,event_id",
    "wake_sources": ["postgres_notify:durable_agent_outbox", "ticker"],
    "continue": "err_nil_and_full_batch_and_zero_failures",
    "serial": True,
    "trace": True,
}
KAFKA_WRITER = {
    "broker": "kafka",
    "acks": -1,
    "write_attempts": 1,
    "batch_timeout_ms": 10,
    "async": False,
}
PG_WRITER = {"broker": "pg", "delivery_timeout_ms": 1000, "slots": 4}
SCHEDULER = {
    "scan_ms": 500,
    "page_size": 100,
    "iteration_ms": 5000,
    "ownership_lease_ms": 15000,
    "dispatch_lease_ms": 30000,
    "wake_sources": ["ticker", "kafka_event_ingestor"],
    "waiting_approval": False,
    "timeout_retry": False,
    "ownership_partitions": 16,
    "scan_rule": "namespace:keyset/workflow_id:active_or_pending_wakeup_or_cancel",
}
CONSUMER = {
    "heartbeat_ms": 5000,
    "activity": "pure.echo/v1",
    "queue": 0,
    "in_flight_per_slot": 1,
    "claim_before_ack": True,
}
KAFKA_CONSUMER = {
    "adapter": "kafka-static",
    "fetch_max_wait_ms": 100,
    "fetch_min_bytes": 1,
    "fetch_max_bytes": 1 << 20,
    "auto_commit": False,
}
PG_CONSUMER = {"adapter": "pg-direct"}
SWITCHES = {
    "RUNTIME_RELAY_FULL_BATCH_LOOP",
    "RUNTIME_J6_TASK_TRANSPORT",
    "RUNTIME_J6_RELAY_SCOPE",
    "RUNTIME_J6_CLAIM_BEFORE_ACK",
    "RUNTIME_J9A_STAGE_TIMINGS",
    "RUNTIME_TIMEOUT_RETRY_POLICY",
    "DUR053_K4_CAMPAIGN",
    "DUR053_K6_CAPTURE",
    "RUNTIME_SCHEDULER_HOLD_AFTER_ACQUIRE_MS",
}
BROKER = {
    "partitions": 8,
    "replication_factor": 1,
    "retention_ms": 86400000,
    "retention_bytes": -1,
    "cleanup_policy": "delete",
    "healthy": True,
}
DB = {"fsync": "on", "synchronous_commit": "on", "full_page_writes": "on"}
OBSERVATION_KEYS = {
    "overlay_sha256",
    "migration_inventory",
    "schema",
    "checker_sha256",
    "broker",
    "postgres",
    "node_class",
    "runner_class",
    "instrumentation",
}


def match(value, expected, check, identity):
    # bool and int compare equal in Python, but are distinct evidence values.
    require(
        json.dumps(value, sort_keys=True) == json.dumps(expected, sort_keys=True), check, identity
    )


def digest_of(image, identity):
    value = DIGEST.search(image)
    require(value is not None, "UNPINNED_IMAGE", identity)
    return value.group(1)


def settings(rows, component, identity):
    result = [
        r["settings"]
        for r in rows
        if r.get("msg") == SETTINGS_LOG and r.get("component") == component
    ]
    require(len(result) == 1, "RUNNING_SETTINGS_COVERAGE", identity)
    return result[0]


def check_switches(values, arm, role):
    require(set(values) == SWITCHES, "SWITCH_COVERAGE", role)
    for name in (
        "RUNTIME_J9A_STAGE_TIMINGS",
        "RUNTIME_TIMEOUT_RETRY_POLICY",
        "DUR053_K4_CAMPAIGN",
        "DUR053_K6_CAPTURE",
        "RUNTIME_SCHEDULER_HOLD_AFTER_ACQUIRE_MS",
    ):
        match(values[name], None, "PINNED_SWITCH", (role, name))
    if role in {"task", "event"}:
        match(values["RUNTIME_J6_RELAY_SCOPE"], role, "RELAY_SCOPE", role)
        match(values["RUNTIME_RELAY_FULL_BATCH_LOOP"], "1", "REPAIRED_MODE", role)
    else:
        match(values["RUNTIME_J6_RELAY_SCOPE"], None, "RELAY_SCOPE", role)
    if role in {"task", "event", "consumer"}:
        match(values["RUNTIME_J6_TASK_TRANSPORT"], arm, "TRANSPORT_SWITCH", role)
    else:
        match(values["RUNTIME_J6_TASK_TRANSPORT"], None, "TRANSPORT_SWITCH", role)
    if role in {"task", "event", "consumer", "scheduler", "worker-control"}:
        match(values["RUNTIME_J6_CLAIM_BEFORE_ACK"], "1", "CLAIM_MODE", role)
    return {k: v for k, v in values.items() if k != "RUNTIME_J6_TASK_TRANSPORT"}


def check_arm(arm, evidence, pins):
    require(evidence["arm"] == arm and evidence["execution_id"], "ARM_IDENTITY", arm)
    live = evidence["observations"]
    require(set(live) == OBSERVATION_KEYS, "OBSERVATION_COVERAGE", arm)
    for name in (
        "overlay_sha256",
        "migration_inventory",
        "schema",
        "checker_sha256",
        "node_class",
        "runner_class",
        "instrumentation",
    ):
        require(bool(live[name]), "EMPTY_OBSERVATION", (arm, name))
        match(live[name], pins[name], "CANDIDATE_PIN", (arm, name))
    match(live["broker"], BROKER, "BROKER_PINS", arm)
    match(live["postgres"], DB, "POSTGRES_DURABILITY", arm)
    roles = evidence["roles"]
    require(
        set(roles) == ROLES == set(pins["images"]) == set(pins["replicas"]),
        "POD_ROLE_COVERAGE",
        arm,
    )
    reports = {}
    slots = []
    pod_ids = set()
    for role, rows in roles.items():
        match(len(rows), pins["replicas"][role], "RUNNING_REPLICA_COUNT", (arm, role))
        require(rows, "MISSING_RUNNING_ROLE", (arm, role))
        report = []
        for row in rows:
            pod = row["pod_uid"]
            require(
                pod and pod not in pod_ids and row["ready"] and row["restart_count"] == 0,
                "RUNNING_POD_IDENTITY",
                (arm, role, pod),
            )
            pod_ids.add(pod)
            image = digest_of(row["image_id"], pod)
            match(image, digest_of(row["image"], pod), "IMAGE_ID_DRIFT", (arm, role, pod))
            match(image, pins["images"][role], "IMAGE_PIN", (arm, role, pod))
            switches = check_switches(row["switches"], arm, role)
            require(
                row["resources"].get("requests") and row["resources"].get("limits"),
                "RESOURCE_COVERAGE",
                (arm, role, pod),
            )
            effective = None
            if role in {"task", "event"}:
                effective = settings(row["logs"], "relay", pod)
                broker = PG_WRITER if role == "task" and arm == "pg" else KAFKA_WRITER
                topic = "tasks" if role == "task" else "events"
                expected = {
                    **RELAY,
                    **broker,
                    "topic": f"durable-agent.{topic}.v1",
                    "task_sort": role == "task",
                }
                match(effective, expected, "EFFECTIVE_RELAY", (arm, role, pod))
                effective = {k: v for k, v in effective.items() if k not in broker}
            elif role == "scheduler":
                effective = settings(row["logs"], "scheduler", pod)
                match(effective, SCHEDULER, "EFFECTIVE_SCHEDULER", (arm, pod))
            elif role == "worker-control":
                effective = settings(row["logs"], "worker-control", pod)
                match(effective, {"claim_lease_ms": 60000}, "EFFECTIVE_WORKER_CONTROL", (arm, pod))
            elif role == "consumer":
                effective = settings(row["logs"], "consumer", pod)
                pair = effective["slots"]
                require(
                    pair in ([0, 1], [2, 3]) and row["slot_annotation"] == ",".join(map(str, pair)),
                    "SLOT_ASSIGNMENT",
                    (arm, pod),
                )
                slots.extend(pair)
                adapter = KAFKA_CONSUMER if arm == "kafka" else PG_CONSUMER
                match(
                    effective,
                    {**CONSUMER, **adapter, "slots": pair},
                    "EFFECTIVE_CONSUMER",
                    (arm, pod),
                )
                effective = {k: v for k, v in effective.items() if k not in adapter}
            report.append(
                {
                    "image": image,
                    "resources": row["resources"],
                    "switches": switches,
                    "effective": effective,
                }
            )
        reports[role] = sorted(report, key=lambda r: json.dumps(r, sort_keys=True))
    match(sorted(slots), [0, 1, 2, 3], "SLOT_COVERAGE", arm)
    return {"observations": live, "roles": reports}


def compare(kafka, pg, pins):
    left, right = check_arm("kafka", kafka, pins), check_arm("pg", pg, pins)
    require(kafka["execution_id"] != pg["execution_id"], "REUSED_EXECUTION_ID", "pair")
    match(left, right, "ARM_CONFIGURATION_MISMATCH", "pair")
    return {
        "schema": "j6.equivalence.v1",
        "status": "PASS",
        "checked": ["EQ1", "EQ2-settings", "EQ3", "EQ4-settings", "EQ9", "EQ11-settings"],
        "run_evidence_required": [
            "EQ2-trace",
            "EQ4-resume",
            "EQ5",
            "EQ6",
            "EQ7",
            "EQ8",
            "EQ10",
            "EQ11-sampling",
        ],
        "arms": {"kafka": kafka, "pg": pg},
    }


def collect(context, namespace, selector, arm, execution_id, observations, siblings=None):
    def kubectl(*args):
        return subprocess.run(
            ["kubectl", "--context", context, "-n", namespace, *args],
            check=True,
            capture_output=True,
            text=True,
            timeout=15,
        ).stdout

    def pods():
        data = json.loads(kubectl("get", "pods", "-l", selector, "-o", "json"))
        require(not data["metadata"].get("continue"), "INCOMPLETE_PODS", namespace)
        return data["items"]

    before = pods()
    roles = {}
    for pod in before:
        meta, spec, status = (pod[k] for k in ("metadata", "spec", "status"))
        role = meta["labels"][ROLE_LABEL]
        name = meta["annotations"]["j6.durable-agent/container"]
        container = index(spec["containers"], lambda row: row["name"], "DUPLICATE_CONTAINER")[name]
        running = index(
            status["containerStatuses"], lambda row: row["name"], "DUPLICATE_CONTAINER_STATUS"
        )[name]
        env = index(container.get("env", []), lambda row: row["name"], "DUPLICATE_ENV")
        require(not container.get("envFrom"), "INDIRECT_RUNTIME_SWITCHES", meta["name"])
        require(
            all("value" in env[k] for k in SWITCHES & env.keys()),
            "INDIRECT_RUNTIME_SWITCHES",
            meta["name"],
        )
        logs = []
        if role in {"task", "event", "scheduler", "consumer", "worker-control"}:
            for line in kubectl("logs", meta["name"], "-c", name).splitlines():
                if SETTINGS_LOG in line:
                    logs.append(json.loads(line))
        roles.setdefault(role, []).append(
            {
                "pod_uid": meta["uid"],
                "ready": running["ready"] and not meta.get("deletionTimestamp"),
                "restart_count": running["restartCount"],
                "image": container["image"],
                "image_id": running["imageID"],
                "resources": container["resources"],
                "slot_annotation": meta["annotations"].get("j6.durable-agent/slots"),
                "switches": {key: env.get(key, {}).get("value") for key in SWITCHES},
                "logs": logs,
            }
        )

    def container_id(pod, c):
        # Only after readiness: a container without an ID has not started, so the
        # generation cannot be compared and the arm is invalid, with a typed reason.
        require(c.get("containerID"), "CONTAINER_ID_MISSING", (pod["metadata"]["uid"], c["name"]))
        return c["containerID"]

    def generation(data):
        return sorted(
            (
                pod["metadata"]["uid"],
                pod["metadata"].get("deletionTimestamp") or "",
                sorted(
                    (c["name"], container_id(pod, c), c["restartCount"], c["ready"])
                    for c in pod["status"]["containerStatuses"]
                ),
            )
            for pod in data
        )

    match(generation(before), generation(pods()), "POD_GENERATION_CHANGED", namespace)
    if siblings is not None:
        require(
            set(siblings) == {"postgres", "kafka"} and not (siblings.keys() & roles.keys()),
            "SIBLING_ROLE_COVERAGE",
            namespace,
        )
        roles.update(siblings)
    return {"arm": arm, "execution_id": execution_id, "roles": roles, "observations": observations}


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    capture = commands.add_parser("collect")
    for name in ("context", "namespace", "selector", "execution-id"):
        capture.add_argument(f"--{name}", required=True)
    capture.add_argument("--arm", choices=("kafka", "pg"), required=True)
    capture.add_argument("--observations", type=Path, required=True)
    gate = commands.add_parser("compare")
    for name in ("kafka", "pg", "pins"):
        gate.add_argument(f"--{name}", type=Path, required=True)
    gate.add_argument("--output", type=Path, default=Path("equivalence.json"))
    admit = commands.add_parser("admit")
    for name in ("input", "pins", "output"):
        admit.add_argument(f"--{name}", type=Path, required=True)
    capture.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    def load(path):
        return json.loads(path.read_bytes())

    try:
        if args.command == "collect":
            result = collect(
                args.context,
                args.namespace,
                args.selector,
                args.arm,
                args.execution_id,
                load(args.observations),
            )
        elif args.command == "admit":
            evidence = load(args.input)
            arm = evidence["arm"]
            require(arm in {"kafka", "pg"}, "ARM_IDENTITY", arm)
            check_arm(arm, evidence, load(args.pins))
            result = {"status": "PASS", "scope": "pre_sender", "arm": evidence}
        else:
            result = compare(load(args.kafka), load(args.pg), load(args.pins))
    except EvidenceError as err:
        result = {"status": "FAIL", "reason": err.reason, "identity": err.identity}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as err:
        result = {"status": "FAIL", "reason": "UNREADABLE_RUNNING_EVIDENCE", "detail": str(err)}
    args.output.write_text(json.dumps(result, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    return int(result.get("status") == "FAIL")


if __name__ == "__main__":
    sys.exit(main())
