"""Render the J6-only namespace and record its candidate inventory."""

import argparse
import hashlib
import json
import re
from ipaddress import IPv4Address
from pathlib import Path
from urllib.parse import urlsplit

from j2_overlay import registered_budget

ROOT = Path(__file__).resolve().parents[1]
ROLE = "j6.durable-agent/role"
CONTAINER = "j6.durable-agent/container"
SLOTS = "j6.durable-agent/slots"
STATE = "/j6-state"
SECRETS = "/j6-secrets"
KUBE = "/var/run/secrets/j6-kubernetes"
CONFIG = "/j6-config/config.json"
CONSUMERS = ("consumer-01", "consumer-23")
LANES = {lane: (lane // 2, CONSUMERS[lane // 4]) for lane in range(8)}
PORTS = {"api": 8080, "worker-control": 8080, "consumer": 8081, "witness": 8082}
FIXTURE = ROOT / "deploy/k8s/tools.lock.json"
# Amendment 3: J6 runs its own checker lock; the J2 lock stays J2 evidence.
CHECKER = ROOT / "deploy/j6/checker.lock.json"
RUNTIME = ("100m", "64Mi", "1000m", "256Mi")
WORKER = ("200m", "128Mi", "1000m", "512Mi")
OBSERVER = ("100m", "512Mi", "1000m", "2Gi")
WITNESS = ("100m", "64Mi", "500m", "256Mi")
TOPOLOGY = {
    "api": (2, 1, 4),
    "worker-control": (2, 1, 4),
    "scheduler": (2, 1, 6),
    "task": (1, 0, 3),
    "event": (1, 0, 3),
    "witness": (1, 0, 1),
    "checker": (1, 0, 0),
    "sender": (1, 0, 0),
    **{consumer: (1, 0, 0) for consumer in CONSUMERS},
}


def encode(data):
    return (json.dumps(data, sort_keys=True, indent=2) + "\n").encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def image_digest(image):
    if not re.fullmatch(r"[^@\s]+@sha256:[0-9a-f]{64}", image):
        raise ValueError("J6 image requires an immutable manifest digest")
    return image.rsplit("@", 1)[1]


def migrations():
    directory = ROOT / "migrations"
    registry = json.loads((ROOT / "deploy/runtime-switches.json").read_bytes())
    registered = registry["migration_inventories"]["J6"]
    result = [
        {
            "path": f.relative_to(ROOT).as_posix(),
            "version": int(f.name.split("_")[0]),
            "sha256": sha(f.read_bytes()),
        }
        for f in sorted(directory.glob("*.up.sql")) + sorted((directory / "j6").glob("*.up.sql"))
    ]
    if (
        registered["base"] != "runtime_base"
        or [row["version"] for row in result if "/j6/" not in row["path"]] != [*range(1, 24), 27]
        or [row["path"] for row in result if "/j6/" in row["path"]] != registered["additional"]
    ):
        raise ValueError("J6 migration inventory differs from its registry")
    return result


def connections(docs):
    deployments = {o["metadata"]["name"]: o["spec"] for o in docs if o["kind"] == "Deployment"}
    if set(deployments) != TOPOLOGY.keys():
        raise ValueError("J6 connection budget is missing a deployment")
    active = {}
    for name, spec in deployments.items():
        role = spec["template"]["metadata"]["labels"][ROLE]
        pod = spec["template"]["spec"]["containers"][0]
        values = {x["name"]: x.get("value") for x in pod.get("env", [])}
        replicas, surge, pool = TOPOLOGY[name]
        strategy = spec["strategy"]
        rendered_surge = (
            0 if strategy["type"] == "Recreate" else strategy["rollingUpdate"]["maxSurge"]
        )
        rendered_pool = int(values.get("RUNTIME_DB_MAX_CONNS", 0))
        if role == "witness":
            rendered_pool = 1  # Hard limit in j6witness.OpenPostgres.
        if (spec["replicas"], rendered_surge, rendered_pool) != (replicas, surge, pool):
            raise ValueError(f"J6 connection budget topology drift: {name}")
        active[name] = (replicas + surge) * (pool + (role in {"task", "event"}))
    baseline = registered_budget()
    other = sum(baseline["jobs"].values()) + sum(baseline["future_clients"].values())
    for role in ("operator", "demand"):
        other += (baseline["role_replicas"][role] + baseline["max_surges"][role]) * baseline[
            "role_pools"
        ][role]
    total = sum(active.values()) + other + baseline["reserved_and_admin"]
    if total > 87 or baseline["max_connections"] != 100:
        raise ValueError("J6 rendered connection budget exceeds its registered bound")
    return {
        "active_role_bounds": active,
        "other_clients_and_reserves": total - sum(active.values()),
        "with_admin": total,
        "registered_bound": 87,
        "max_connections": 100,
        "headroom": 100 - total,
    }


def render(
    namespace,
    arm,
    execution,
    images,
    *,
    kafka,
    witness_broker,
    node_url,
    postgres="192.0.2.3",
    kube_service="192.0.2.4",
    kube_node="192.0.2.5",
    kill=False,
):
    if not re.fullmatch(r"j6-[a-z0-9-]{1,58}[a-z0-9]", namespace):
        raise ValueError("J6 requires a dedicated namespace")
    if arm not in {"kafka", "pg"} or not re.fullmatch(r"j6-[a-z0-9-]{1,59}", execution):
        raise ValueError("invalid J6 arm or execution")
    if set(images) != {"runtime", "worker"}:
        raise ValueError("J6 requires the pinned runtime and worker images")
    for image in images.values():
        image_digest(image)
    docs = [{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": namespace}}]

    def add(kind, name, api="v1", **fields):
        docs.append(
            {
                "apiVersion": api,
                "kind": kind,
                "metadata": {"name": name, "namespace": namespace},
                **fields,
            }
        )

    def config(name, value):
        add("ConfigMap", name, immutable=True, data={"config.json": encode(value).decode()})

    def service(name, port):
        add(
            "Service",
            name,
            spec={
                "type": "ClusterIP",
                "selector": {"app": name},
                "ports": [{"port": port, "targetPort": port}],
            },
        )

    def deployment(
        name,
        role,
        image,
        quantities,
        *,
        env=None,
        cfg=None,
        secrets=(),
        slots=None,
        port=None,
        ready=None,
        command=None,
    ):
        replicas, surge, pool = TOPOLOGY[name]
        labels = {"app": name, ROLE: role}
        annotations = {CONTAINER: role}
        if slots:
            annotations[SLOTS] = ",".join(map(str, slots))
        values = dict(env or {})
        if pool and role != "witness":
            values["RUNTIME_DB_MAX_CONNS"] = str(pool)
        entries = [{"name": k, "value": v} for k, v in values.items()]
        volumes, mounts = [], []

        def mount(name, path, readonly=False, **source):
            volumes.append({"name": name, **source})
            mounts.append({"name": name, "mountPath": path, "readOnly": readonly})

        if role in {"api", "worker-control", "scheduler", "task", "event", "sender", "checker"}:
            entries.append(
                {
                    "name": "DATABASE_URL",
                    "valueFrom": {"secretKeyRef": {"name": "runtime-database", "key": "dsn"}},
                }
            )
        if role in {"consumer", "witness", "checker", "sender"}:
            mount(
                "arm-state",
                STATE,
                hostPath={"path": f"{STATE}/{execution}/{name}", "type": "Directory"},
            )
        if role == "consumer":
            entries.append(
                {"name": "POD_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}
            )
            entries.append(
                {"name": "POD_UID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}}}
            )
            mount(
                "arm-marker",
                "/j6-marker",
                hostPath={"path": f"{STATE}/{execution}/marker", "type": "Directory"},
            )
        if cfg is not None:
            config(name, cfg)
            mount("config", "/j6-config", True, configMap={"name": name})
        if secrets:
            mount(
                "credentials",
                SECRETS,
                True,
                projected={"sources": [{"secret": {"name": secret}} for secret in secrets]},
            )
        if role == "witness":
            mount(
                "kube-reader",
                KUBE,
                True,
                projected={
                    "sources": [
                        {"serviceAccountToken": {"expirationSeconds": 7200, "path": "token"}},
                        {
                            "configMap": {
                                "name": "kube-root-ca.crt",
                                "items": [{"key": "ca.crt", "path": "ca.crt"}],
                            }
                        },
                    ]
                },
            )
        container = {
            "name": role,
            "image": image,
            "imagePullPolicy": "Never",
            "env": entries,
            "volumeMounts": mounts,
            "resources": {
                "requests": dict(zip(("cpu", "memory"), quantities[:2], strict=True)),
                "limits": dict(zip(("cpu", "memory"), quantities[2:], strict=True)),
            },
            "securityContext": {
                "allowPrivilegeEscalation": False,
                "capabilities": {"drop": ["ALL"]},
                "runAsUser": 65532,
                "runAsGroup": 65532,
                "runAsNonRoot": True,
            },
        }
        if command:
            container["command"] = command
        if port:
            container["ports"] = [{"containerPort": port}]
        if ready:
            container["readinessProbe"] = {**ready, "periodSeconds": 1, "failureThreshold": 3}
        strategy = (
            {"type": "Recreate"}
            if not surge
            else {
                "type": "RollingUpdate",
                "rollingUpdate": {"maxSurge": surge, "maxUnavailable": 0},
            }
        )
        spec = {
            "automountServiceAccountToken": False,
            "volumes": volumes,
            "securityContext": {"seccompProfile": {"type": "RuntimeDefault"}},
            "containers": [container],
        }
        if role == "witness":
            spec["serviceAccountName"] = "witness"
        add(
            "Deployment",
            name,
            "apps/v1",
            spec={
                "replicas": replicas,
                "strategy": strategy,
                "selector": {"matchLabels": {"app": name}},
                "template": {
                    "metadata": {"labels": labels, "annotations": annotations},
                    "spec": spec,
                },
            },
        )

    for role in ("api", "worker-control", "scheduler", "task", "event"):
        repaired = role in {"task", "event"}
        env = {
            "RUNTIME_NAMESPACE": namespace,
            "RUNTIME_ROLE": role,
            "RUNTIME_ROLES": {
                "scheduler": "scheduler,ingestor",
                "task": "relay",
                "event": "relay",
            }.get(role, role),
            "RUNTIME_ADDR": ":8080",
            "RUNTIME_TOKEN_AUTH": "disabled",
        }
        if role != "api":
            env["RUNTIME_J6_CLAIM_BEFORE_ACK"] = "1"
        if role in {"task", "event", "scheduler"}:
            env["KAFKA_BOOTSTRAP_SERVERS"] = kafka
        if repaired:
            env.update(
                RUNTIME_RELAY_FULL_BATCH_LOOP="1",
                RUNTIME_J6_RELAY_SCOPE=role,
                RUNTIME_J6_TASK_TRANSPORT=arm,
            )
        relay = None
        if role == "task" and arm == "pg":
            env["RUNTIME_J6_CONFIG"] = CONFIG
            relay = {
                "slots": [f"http://{CONSUMERS[slot // 2]}:8084" for slot in range(4)],
                "delivery_token_file": f"{SECRETS}/delivery-token",
            }
        deployment(
            role,
            role,
            images["runtime"],
            RUNTIME,
            env=env,
            cfg=relay,
            secrets=("delivery",) if relay else (),
            port=8080,
            ready={"httpGet": {"path": "/readyz", "port": 8080}},
        )
    for role in ("api", "worker-control", "witness"):
        service(role, PORTS[role])
    config(
        "lane-map",
        {"lanes": [{"lane": n, "slot": s, "deployment": d} for n, (s, d) in LANES.items()]},
    )
    for i, name in enumerate(CONSUMERS):
        slots = (i * 2, i * 2 + 1)
        env = {
            "RUNTIME_J6_CLAIM_BEFORE_ACK": "1",
            "RUNTIME_J6_TASK_TRANSPORT": arm,
            "RUNTIME_J6_CONFIG": CONFIG,
            "CONTROL_API_URL": "http://worker-control:8080",
            "DUR053_WITNESS_DIR": STATE,
        }
        config_worker = {
            "slots": slots,
            "trace_file": f"{STATE}/worker.jsonl",
            "permit_url": "http://witness:8082/v1/j6/permit",
            "permit_token_file": f"{SECRETS}/permit-token",
        }
        if kill:
            env["RUNTIME_J6_KILL_AT_ACK_FILE"] = "/j6-marker/armed"
        if arm == "kafka":
            env["KAFKA_BOOTSTRAP_SERVERS"] = kafka
            config_worker.update(offset_group=execution, fresh_topic=True)
        else:
            service(name, 8084)
            config_worker.update(
                delivery_address="0.0.0.0:8084", delivery_token_file=f"{SECRETS}/delivery-token"
            )
        deployment(
            name,
            "consumer",
            images["worker"],
            WORKER,
            env=env,
            cfg=config_worker,
            secrets=("permit", "delivery") if arm == "pg" else ("permit",),
            slots=slots,
            port=8081,
            ready={"httpGet": {"path": "/readyz", "port": 8081}},
        )
    add("ServiceAccount", "witness", automountServiceAccountToken=False)
    add(
        "Role",
        "witness",
        "rbac.authorization.k8s.io/v1",
        rules=[{"apiGroups": [""], "resources": ["pods"], "verbs": ["get", "list"]}],
    )
    add(
        "RoleBinding",
        "witness",
        "rbac.authorization.k8s.io/v1",
        roleRef={"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "witness"},
        subjects=[{"kind": "ServiceAccount", "name": "witness", "namespace": namespace}],
    )
    deployment(
        "witness",
        "witness",
        images["runtime"],
        WITNESS,
        port=8082,
        ready={"tcpSocket": {"port": 8082}},
        command=["/j6-witness", "-config", CONFIG],
        secrets=("permit", "witness-reader"),
        cfg={
            "address": ":8082",
            "arm": arm,
            "namespace": namespace,
            "journal": f"{STATE}/witness.jsonl",
            "dsn_file": f"{SECRETS}/dsn",
            "permit_token_file": f"{SECRETS}/permit-token",
            "observer_token_file": f"{SECRETS}/observer-token",
            "kafka_address": witness_broker,
            "kafka_user_file": f"{SECRETS}/kafka-user",
            "kafka_password_file": f"{SECRETS}/kafka-password",
            "kafka_ca_file": f"{SECRETS}/kafka-ca.crt",
            "offset_group": execution,
            "kube_url": "https://kubernetes.default.svc",
            "kube_ca_file": f"{KUBE}/ca.crt",
            "kube_token_file": f"{KUBE}/token",
            "pod_selector": f"{ROLE}=consumer",
            "container": "consumer",
            "node_url": node_url,
            "node_ca_file": f"{SECRETS}/node-ca.crt",
            "node_token_file": f"{SECRETS}/node-token",
            "direct_probe_port": 8084,
        },
    )
    for role, resources in (("checker", OBSERVER), ("sender", RUNTIME)):
        deployment(
            role,
            role,
            images["worker"],
            resources,
            command=["sleep", "infinity"],
            env={"GOMEMLIMIT": "1200MiB"} if role == "checker" else {},
        )

    for name, targets, port in (
        ("api", ["sender"], 8080),
        ("worker-control", ["consumer"], 8080),
        ("witness", ["consumer"], 8082),
        ("consumer", ["task", "witness"], 8084),
    ):
        add(
            "NetworkPolicy",
            f"{name}-private",
            "networking.k8s.io/v1",
            spec={
                "podSelector": {"matchLabels": {ROLE: name}},
                "policyTypes": ["Ingress"],
                "ingress": [
                    {
                        "from": [
                            {"podSelector": {"matchLabels": {ROLE: source}}} for source in targets
                        ],
                        "ports": [{"protocol": "TCP", "port": port}],
                    }
                ],
            },
        )
    node_reader = urlsplit(node_url)
    broker_ip, broker_port = witness_broker.split(":")
    endpoints = [
        (postgres, 5432),
        (broker_ip, int(broker_port)),
        (kube_service, 443),
        (kube_node, 6443),
        (node_reader.hostname, node_reader.port),
    ]
    add(
        "NetworkPolicy",
        "witness-egress",
        "networking.k8s.io/v1",
        spec={
            "podSelector": {"matchLabels": {ROLE: "witness"}},
            "policyTypes": ["Egress"],
            "egress": [
                *(
                    {
                        "to": [{"ipBlock": {"cidr": f"{IPv4Address(ip)}/32"}}],
                        "ports": [{"protocol": "TCP", "port": port}],
                    }
                    for ip, port in endpoints
                ),
                {
                    "to": [{"podSelector": {"matchLabels": {ROLE: "consumer"}}}],
                    "ports": [{"protocol": "TCP", "port": 8084}],
                },
                {
                    "to": [
                        {
                            "namespaceSelector": {
                                "matchLabels": {"kubernetes.io/metadata.name": "kube-system"}
                            },
                            "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}},
                        }
                    ],
                    "ports": [{"protocol": p, "port": 53} for p in ("UDP", "TCP")],
                },
            ],
        },
    )
    connections(docs)
    return docs


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("arm", choices=("kafka", "pg"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    images = {k: f"example.invalid/j6-{k}@sha256:{'0' * 64}" for k in ("runtime", "worker")}
    docs = render(
        "j6-overlay",
        args.arm,
        "j6-offline",
        images,
        kafka="192.0.2.1:19092",
        witness_broker="192.0.2.1:19093",
        node_url="https://192.0.2.2:8443/termination",
    )
    args.output.write_bytes(encode({"apiVersion": "v1", "kind": "List", "items": docs}))


if __name__ == "__main__":
    main()
