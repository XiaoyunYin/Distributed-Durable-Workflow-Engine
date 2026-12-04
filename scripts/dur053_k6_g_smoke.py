"""Collect Phase G engineering evidence on the hosted kind harness."""

from __future__ import annotations

import argparse
import base64
import copy
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, ExitStack, contextmanager, nullcontext, suppress
from datetime import datetime
from pathlib import Path
from typing import cast
from uuid import uuid4

from dur053_k3 import CLUSTER, K8S, LABEL, LOCK, ROOT, Driver
from dur053_k6_b_evidence import Evidence, SmokeFailure
from dur053_k6_b_smoke import (
    ENGINE_ROLE,
    Smoke,
    json_data,
    legacy_env,
    private_file,
    require,
    subject,
)
from dur053_k6_c_deploy import (
    ENGINE_CONTAINER,
    EXPORTER,
    RELAY_PEER,
    SINK_DB,
    SINK_PEER,
    encoded,
)
from dur053_k6_c_render import PORT, RELAY, SINK
from dur053_k6_c_smoke import make_output
from dur053_k6_d2b_smoke import Matrix as D2bMatrix
from dur053_k6_d_render import CONTROL, OBSERVER, ROLES, base, mount, render, set_env
from dur053_k6_d_render import NS as D_NAMESPACE
from dur053_k6_d_smoke import SQL, Matrix, definition_sql
from dur053_k6_e1_join import EVENTS, GROUP, TASKS
from dur053_k6_g_bundle import (
    BROKER_PATH,
    CONTROL_PATH,
    STALE_CELLS,
    STALE_PATH,
    Json,
    canonical,
    idle_sources,
    make_plan,
    quiet_summary,
    read_json,
    replay,
    select_cells,
    sha,
    verify_retake,
    wire,
    write_fence,
)
from dur053_k6_g_registration import AUDIENCE, INTAKE, bind_registration, observe_runtime, utc
from dur053_k6_g_stale import PEER, StaleDriver
from dur053_k6_g_timings import ledger_cost
from dur053_k6_identity import REVIEWER, WORKER, obj
from dur053_k6_registry import REGISTRY, read_registry

NODE = CLUSTER + "-control-plane"
KAFKA = CLUSTER + "-kafka"
PUBLISHER = "outbox-publisher"
SUBMIT_WIRE = """
import http.client, sys
from pathlib import Path
from typing import cast

token = Path('/identity/token').read_text().strip()
connection = http.client.HTTPConnection('api', 8080, timeout=5)
try:
    connection.request('POST', '/v1/workflows', sys.stdin.buffer.read(), {
        'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json',
    })
    response = connection.getresponse()
    print(response.status, response.read().hex())
finally:
    connection.close()
"""


class PhaseGEvidence(Evidence):
    schema = "dur053.k6-phase-g-smoke.v1"

    def __init__(self, root: Path) -> None:
        self.current_step = "setup"
        self.current_substep = ""
        super().__init__(root)

    @contextmanager
    def step(self, name: str) -> Iterator[Json]:
        previous_step, previous_substep = self.current_step, self.current_substep
        self.current_step, self.current_substep = name, ""
        started = time.monotonic_ns()
        try:
            with super().step(name) as row:
                yield row
                row["elapsed_ns"] = time.monotonic_ns() - started
        except BaseException:
            raise
        else:
            self.current_step, self.current_substep = previous_step, previous_substep

    @contextmanager
    def setup_substep(self, name: str) -> Iterator[None]:
        previous = self.current_substep
        self.current_substep = name
        try:
            yield
        except BaseException:
            raise
        else:
            self.current_substep = previous

    def safe_reason(self, error: BaseException) -> str:
        if isinstance(error, SmokeFailure):
            return super().safe_reason(error)
        if self.current_step != "hosted-engineering-setup":
            return super().safe_reason(error)
        detail = (
            f"UNEXPECTED_{type(error).__name__.upper()}"
            f" step={self.current_step}"
            f" substep={self.current_substep or 'unknown'}"
            f" message={str(error)[:300]}"
        )
        try:
            self.check(detail.encode())
        except SmokeFailure:
            return "CREDENTIAL_SCAN_FAILED"
        return detail

    def retain_broker_diagnostics(self, raw: bytes) -> None:
        for history in json.loads(raw).values():
            for attempt in history["first"] + history["last"]:
                for read in attempt["member_file_reads"]:
                    if read["bytes"] is not None:
                        self.check(base64.b64decode(read["bytes"], validate=True))
        self.write_bytes("broker-snapshot-diagnostics.json", raw)


def atomic(path: Path, data: bytes) -> None:
    temp = path.with_suffix(".pending")
    temp.write_bytes(data)
    temp.replace(path)


def obs_lines(logs: bytes, event: str) -> list[Json]:
    prefix = f"DUR053_K6_OBSERVATION {event} ".encode()
    return [
        json.loads(line[len(prefix) :]) for line in logs.splitlines() if line.startswith(prefix)
    ]


def components(objects: list[Json], database: str) -> list[Json]:
    out = [{"kind": "database", "name": database.replace("_", "-"), "role": "engine"}]
    for item in objects:
        kind, meta = item["kind"].lower(), item["metadata"]
        if kind in {"deployment", "service"}:
            out.append(
                {"kind": kind, "name": meta["name"], "role": meta["labels"]["dur053.io/component"]}
            )
    return sorted(out, key=lambda row: (row["kind"], row["name"]))


class Episode(Matrix):
    inputs_schema = "dur053.k6-phase-g-inputs.v1"

    def __init__(
        self,
        evidence: PhaseGEvidence,
        scratch: Path,
        harness: Driver,
        shared: Path,
        cell: Json,
        *,
        idle: bool,
    ) -> None:
        self.effect = cell["workload"] == "COOPERATING_EFFECT"
        self.idle = idle
        self.arm = "effect" if self.effect else "pure"
        self.stale: StaleDriver | None = None
        instance = "idle" if idle else "stale" if cell["cell"] in STALE_CELLS else self.arm
        self.namespace = "dur053-g-" + instance
        self.database = f"dur053_g_{instance}"
        self.sink_container = CLUSTER + "-g-sink-db"
        self.sink_volume = self.sink_container + "-data"
        super().__init__(evidence, scratch, harness)  # type: ignore[no-untyped-call]
        self.shared = shared
        self.cell = cell
        self.binding = dict(
            episode=cell["episode"],
            namespace=self.namespace,
            reset_id=str(uuid4()),
            barrier_id=str(uuid4()),
        )
        self.witness_dir = scratch / "witness"
        self.witness = scratch / "ingress-receiver"
        self.bootstrap_dir = scratch / "bootstrap"
        self.allocator_dir = scratch / "allocator"
        self.frames = scratch / "frames"
        for path in (self.witness_dir, self.bootstrap_dir, self.allocator_dir, self.frames):
            path.mkdir()
        self.command(
            "G_WRITER_VOLUME_OWNERSHIP",
            "docker",
            "exec",
            NODE,
            "chown",
            "65532:65532",
            str(self.witness_dir),
            str(self.allocator_dir),
        )
        self.registrations = scratch / "registrations.json"
        self.registrations.write_bytes(b"[]\n")
        self.fence = scratch / "fence.json"
        self.members = scratch / "members.json"
        self.decisions = scratch / "decisions.jsonl"
        self.allocator = self.allocator_dir / "allocator.jsonl"
        self.intake: list[Json] = []
        self.coordinator: list[Json] = []
        self.boot_nonces: dict[str, str] = {}

    def pods_for(self, role: str) -> list[Json]:
        report: Json = json.loads(
            self.k("G_PODS", "-n", self.namespace, "get", "pods", "-l", f"app={role}", "-o", "json")
        )
        return cast(list[Json], report["items"])

    def pod_document(self, name: str) -> Json:
        body = self.k("G_POD_RUNTIME", "-n", self.namespace, "get", "pod", name, "-o", "json")
        return cast(Json, json.loads(body))

    def exec_worker(self, name: str, *command: str) -> bytes:
        return self.k(
            "G_WORKER_EXEC", "-n", self.namespace, "exec", name, "-c", "worker", "--", *command
        )

    def logs_for(self, name: str) -> bytes:
        return self.k("G_WORKER_LOGS", "-n", self.namespace, "logs", name, "-c", "worker")

    def ready(self, name: str) -> None:
        try:
            super().ready(name)
        except SmokeFailure:
            label = "relay" if name == PUBLISHER else name
            for previous in (False, True):
                with suppress(SmokeFailure):
                    logs = self.k(
                        "G_ROLLOUT_DIAGNOSTICS",
                        "-n",
                        self.namespace,
                        "logs",
                        "-l",
                        f"app={label}",
                        "--all-containers=true",
                        "--tail=20",
                        *(["--previous"] if previous else []),
                    )
                    self.evidence.write_bytes(f"{name}-previous-{previous}.log", logs)
            raise

    def register(self, observation: Json, account_uid: str) -> Json:
        name = observation["pod_name"]
        identity = observation["identity"]

        def boot_nonce() -> str | None:
            raw = self.exec_worker(
                name, "sh", "-c", "test ! -f /tmp/g-boot || cat /tmp/g-boot"
            ).decode()
            return (
                raw
                if re.fullmatch(r"[a-f0-9]{32}", raw) and self.boot_nonces.get(name) != raw
                else None
            )

        nonce = self.wait_for(boot_nonce, "G_BOOT_NONCE", seconds=10)
        self.boot_nonces[name] = nonce
        token = self.exec_worker(name, "cat", "/identity/token").decode().strip()
        self.evidence.secret(token)
        review = json.loads(
            self.k(
                "G_TOKEN_REVIEW",
                "create",
                "--raw",
                "/apis/authentication.k8s.io/v1/tokenreviews",
                "-f",
                "-",
                data=json_data(
                    {
                        "apiVersion": "authentication.k8s.io/v1",
                        "kind": "TokenReview",
                        "spec": {"token": token, "audiences": [AUDIENCE]},
                    }
                ),
            )
        )
        claimant = f"{subject(self.namespace, WORKER)}:pod:{name}:uid:{identity['pod_uid']}"
        started = int(datetime.fromisoformat(observation["startedAt"]).timestamp()) * 10**9
        atomic(
            self.bootstrap_dir / nonce,
            canonical(
                {
                    "CONTAINER_ID": identity["container_id"],
                    "CONTAINER_STARTED_NS": str(started),
                    "CONTAINER_RESTART_COUNT": str(identity["restart"]),
                    "DUR053_K6_G_CLAIMANT": claimant,
                }
            ),
        )

        def startup() -> Json | None:
            sessions = obs_lines(self.logs_for(name), "k6_g_session")
            return sessions[0] if len(sessions) == 1 else None

        session = self.wait_for(startup, "G_WORKER_STARTUP_NOT_REPORTED", seconds=30)
        after = observe_runtime(self.pod_document(name))
        registration = bind_registration(observation, after, review, account_uid, session)
        status = review["status"]
        self.intake.append(
            {
                "received_utc": utc(),
                "intake": INTAKE,
                "runtime": observation,
                "verified_after": after,
                "tokenreview": {
                    "authenticated": status["authenticated"],
                    "audiences": status["audiences"],
                    "username": status["user"]["username"],
                    "service_account_uid": status["user"]["uid"],
                    "pod_uid": status["user"]["extra"]["authentication.kubernetes.io/pod-uid"][0],
                },
                "registration": registration,
            }
        )
        atomic(self.registrations, canonical([entry["registration"] for entry in self.intake]))
        self.evidence.write("registration-intake.json", self.intake)
        return session

    def running(self, count: int, *, name: str = "", restart: int = 0) -> list[Json] | None:
        pods = [p for p in self.pods_for("worker") if not name or p["metadata"]["name"] == name]
        try:
            runtimes = [observe_runtime(pod) for pod in pods]
        except KeyError:
            return None
        if len(runtimes) == count and all(
            row["identity"]["restart"] == restart for row in runtimes
        ):
            return sorted(runtimes, key=lambda row: row["pod_name"])
        return None

    def worker_bootstrap(self, worker: Json) -> None:
        body = worker["spec"]
        body["replicas"] = 2
        pod = body["template"]["spec"]
        container = pod["containers"][0]
        container["command"] = ["python", "/g-entry/worker.py"]
        # The identity handoff is read-only for the pod. Only the ledger mount is writable.
        mount(pod, "g-entry", "/g-entry", {"configMap": {"name": "g-entry"}})
        mount(
            pod,
            "g-bootstrap",
            "/g-bootstrap",
            {"hostPath": {"path": str(self.bootstrap_dir), "type": "Directory"}},
        )
        mount(
            pod,
            "g-worker-ledgers",
            "/g-worker-ledgers",
            {"hostPath": {"path": str(self.witness_dir), "type": "Directory"}},
        )
        container["volumeMounts"][-1]["readOnly"] = False
        set_env(
            container,
            RUNTIME_NAMESPACE=self.namespace,
            DUR053_K6_G_WORKER_DIR="/g-worker-ledgers",
            **self.g_env(),
        )

    def g_env(self) -> dict[str, str]:
        return {
            f"DUR053_K6_G_{name}": self.binding[key]
            for name, key in (
                ("EPISODE", "episode"),
                ("RESET", "reset_id"),
                ("BARRIER", "barrier_id"),
            )
        }

    def engine_manifests(self, addresses: dict[str, str], key: str, plan_hash: str) -> list[Json]:
        objects = render(self.harness.images, addresses, key, plan_hash, namespace=self.namespace)
        stock = base()
        for item in objects:
            kind, name = item["kind"], item["metadata"]["name"]
            if kind in {"Service", "Deployment"}:
                item["metadata"].setdefault("labels", {})["dur053.io/component"] = (
                    PUBLISHER if name == "relay" else name
                )
            if kind != "Deployment":
                continue
            if name == "relay":
                item["metadata"]["name"] = PUBLISHER
            pod = item["spec"]["template"]["spec"]
            container = pod["containers"][0]
            if not self.effect and name in {CONTROL, "worker", "scheduler"}:
                orig = stock["Deployment", name]["spec"]["template"]["spec"]
                container["env"] = [
                    row
                    for row in orig["containers"][0]["env"]
                    if row["name"] != "DUR053_WITNESS_DIR"
                ]
                if name == CONTROL:
                    pod.pop("initContainers")
                    pod["volumes"] = orig["volumes"]
                    container["volumeMounts"] = orig["containers"][0]["volumeMounts"]
                    for probe in ("startupProbe", "readinessProbe", "livenessProbe"):
                        if probe in container:
                            container[probe] = orig["containers"][0][probe]
                elif name == "worker":
                    pod["volumes"] = [row for row in orig["volumes"] if row["name"] != "witness"]
                    container["volumeMounts"] = [
                        row
                        for row in orig["containers"][0]["volumeMounts"]
                        if row["name"] != "witness"
                    ]
                else:
                    pod["volumes"] = orig["volumes"]
                    container["volumeMounts"] = orig["containers"][0]["volumeMounts"]
            if name in {"api", CONTROL, "scheduler", "relay"}:
                set_env(container, DUR053_K4_CAMPAIGN="1", DUR053_K6_CAPTURE="1")
                # The Go audit tags its process with pod identity, as in Phase F.
                # The G worker session uses the actual runtime ID and start time.
                container["env"].extend(
                    {
                        "name": variable,
                        "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}},
                    }
                    for variable in ("POD_UID", "CONTAINER_ID")
                    if not any(row["name"] == variable for row in container["env"])
                )
            if name == CONTROL:
                set_env(container, RUNTIME_TOKEN_SERVICE_ACCOUNT=WORKER)
            if name == "scheduler":
                item["spec"]["replicas"] = 2
            if name in {"worker", OBSERVER}:
                container["env"] = [
                    row for row in container["env"] if row["name"] != "DUR048_ACTIVITY_DELAY_MS"
                ]
            if name == CONTROL and self.effect:
                mount(
                    pod,
                    "g-allocator",
                    "/g-allocator",
                    {"hostPath": {"path": str(self.allocator_dir), "type": "Directory"}},
                )
                container["volumeMounts"][-1]["readOnly"] = False
                set_env(
                    container,
                    DUR053_K6_G_ALLOCATOR_FILE="/g-allocator/allocator.jsonl",
                    **self.g_env(),
                )
            if name == "worker":
                self.worker_bootstrap(item)
        return objects

    def setup(self, addresses: dict[str, str]) -> tuple[list[Json], Json]:
        self.address = addresses["192.0.2.1"]
        self.harness.databases.add(self.database)
        if self.effect:
            self.evidence.write("engine-tls.json", self.bootstrap(self.address))
            instance_rows = self.create_databases()
            self.evidence.write("database-instances.json", instance_rows)
            self.evidence.write("effect-tls.json", self.tls())
            engine_instance = instance_rows["engine"]["instance"]
        else:
            self.sql("G_ENGINE_DATABASE", f'CREATE DATABASE "{self.database}";')
            self.engine_created = True
            engine_instance = self.sql(
                "G_ENGINE_INSTANCE", "SELECT system_identifier FROM pg_control_system();"
            )
        plan, self.requests, self.allocator_plan = make_plan(
            self.binding, self.cell["seed"], self.effect, idle=self.idle
        )
        self.public_plan = plan
        plan_raw = canonical(plan)
        self.plan_file = self.scratch / "plan.json"
        self.plan_file.write_bytes(plan_raw)
        allocator_raw = json_data(self.allocator_plan)
        self.identity_created = True
        if self.effect:
            migration, episode = self.install_topology()
        else:
            identities, episode = self.identities(self.namespace)
            migration = next(item for item in identities if item["kind"] == "Job")
            self.create(
                "G_ENGINE_DB_SECRET",
                obj(
                    "Secret",
                    "campaign-db",
                    self.namespace,
                    stringData={"url": self.admin_dsn},
                    type="Opaque",
                ),
            )
        self.migrate(self.namespace, migration, "G_ENGINE_MIGRATE")
        self.db((ROOT / "migrations/k6_capture/000024_k6_capture.up.sql").read_text())
        self.db(definition_sql())
        reset_id = self.binding["reset_id"]
        self.sql(
            "G_ENGINE_BINDING",
            f"COMMENT ON DATABASE {self.database} IS 'dur053.k6.v1|{engine_instance}|{reset_id}';",
        )
        sink = None
        key = ""
        if self.effect:
            self.migrate_sink()
            sink = {"database": SINK_DB, "instance": instance_rows["sink"]["instance"]}
            self.psql(
                "sink",
                "admin",
                f"COMMENT ON DATABASE {SINK_DB} IS 'dur053.k6.v1|{sink['instance']}|{reset_id}';",
            )
            self.seed, key = self.signing_key()
            for name, data in (
                ("k6-load-plan", {"plan.json": allocator_raw.decode()}),
                ("k6-effect-ca", {"ca.crt": self.effect_ca.read_text()}),
            ):
                self.create(
                    "G_PLAN_CONFIGMAP",
                    obj("ConfigMap", name, self.namespace, immutable=True, data=data),
                )
        self.create(
            "G_WORKER_BOOTSTRAP",
            obj(
                "ConfigMap",
                "g-entry",
                self.namespace,
                immutable=True,
                data={"worker.py": (ROOT / "scripts/dur053_k6_g_worker.py").read_text()},
            ),
        )
        objects = self.engine_manifests(addresses, key, sha(allocator_raw))
        if self.stale:
            self.stale.render(objects, self.address)
        self.evidence.write("deployed-topology.json", objects)
        image_set = {**self.harness.images, **({"effect": self.image} if self.effect else {})}
        component_list = components(objects, self.database)
        self.manifest = {
            **self.binding,
            "schema": "dur053.k6-evidence.v2",
            "campaign": "g2c-engineering",
            "job": "k6-phase-g-smoke",
            "run_id": os.environ["GITHUB_RUN_ID"],
            **{field: self.cell[field] for field in ("ordinal", "cell", "workload", "seed")},
            "database": self.database,
            "engine_instance": str(engine_instance),
            "sink": sink,
            **({"receipt_public_key": key} if self.effect else {}),
            "plan_sha256": sha(plan_raw),
            "registry_sha256": sha(REGISTRY.read_bytes()),
            "source_tree_sha256": sha(
                self.command("G_SOURCE_TREE", "git", "ls-tree", "-rz", "HEAD")
            ),
            "image_set_sha256": sha(canonical(image_set)),
            "freeze_sha256": read_registry()["freeze_sha256"],
            "topology_sha256": sha(
                canonical(component_list if not self.effect else [*component_list, *self.rendered])
            ),
            "instrumentation": ["engine.k6_write_capture"],
            "required_sources": json.loads(
                self.command(
                    "G_SOURCE_LIST",
                    str(self.shared / "collector"),
                    "--required-sources",
                    "capture-" + self.arm,
                )
            ),
        }
        self.manifest["required_sources"] = sorted(
            [*self.manifest["required_sources"], STALE_PATH if self.stale else CONTROL_PATH]
        )
        self.evidence.write(
            "reset-provisioning.json",
            {
                "cell": self.cell,
                "binding": self.binding,
                "engine_instance": str(engine_instance),
                "sink": sink,
                **({"receipt_public_key": key} if self.effect else {}),
                "image_set": image_set,
                "measurement_claim": False,
                "charged_seconds": 0,
            },
        )
        for item in objects:
            if item["kind"] != "Deployment":
                self.create("G_ENGINE_NETWORK", item)
        if not self.effect:
            self.capture_pure_inventory(component_list)
        return objects, episode

    def capture_pure_inventory(self, rendered: list[Json]) -> None:
        actual = sorted(
            self.command(
                "G_PLATFORM_CONTAINERS",
                "docker",
                "ps",
                "--filter",
                f"label={LABEL}",
                "--format",
                "{{.Names}}",
            )
            .decode()
            .splitlines()
        )
        expected = sorted((ENGINE_CONTAINER, KAFKA, CLUSTER + "-registry"))
        require(actual == expected, "G_PURE_PLATFORM_CONTAINERS")
        dbs = self.sql(
            "G_PLATFORM_DATABASES",
            "SELECT datname FROM pg_database WHERE datallowconn ORDER BY datname;",
        ).splitlines()
        require(set(dbs) == {"postgres", "template1", self.database}, "G_PURE_DATABASE_INVENTORY")
        require(not self.journal.exists(), "G_PURE_INGRESS_JOURNAL")
        platform = {
            "revision": sha(canonical({"docker": actual, "databases": dbs})),
            "scanned": ["database", "journal", "relay"],
            "objects": [
                {"kind": "database", "name": self.database.replace("_", "-"), "role": "engine"}
            ],
        }
        self.evidence.write(
            "platform-census.json",
            {"containers": actual, "databases": dbs, "ingress_journals": [], "inventory": platform},
        )
        (self.scratch / "platform.json").write_bytes(canonical(platform))
        (self.scratch / "rendered.json").write_bytes(
            canonical(
                {
                    "kind": "rendered",
                    "observer": "arm-renderer",
                    "revision": self.binding["reset_id"],
                    "components": rendered,
                    "scanned": ["database", "deployment", "journal", "relay", "service"],
                }
            )
        )

    def topic_ids(self) -> dict[str, str]:
        names = [TASKS, EVENTS]
        if self.effect:
            # The barrier's independent write races observation without
            # injecting an unattempted record into an engine-owned topic.
            self.command(
                "G_KAFKA_PROBE_TOPIC",
                "docker",
                "exec",
                KAFKA,
                "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server",
                "localhost:19092",
                "--create",
                "--topic",
                "dur053-g-barrier-probe",
                "--partitions",
                "1",
                "--replication-factor",
                "1",
            )
            names.append("dur053-g-barrier-probe")
        raw = self.command(
            "G_KAFKA_TOPIC_IDS",
            "docker",
            "exec",
            KAFKA,
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "localhost:19092",
            "--describe",
        )
        ids = dict(re.findall(rb"Topic:\s+(\S+)\s+TopicId:\s+(\S+)", raw))
        topics = {name: ids[name.encode()].decode() for name in names}
        self.evidence.write("broker-topics.json", topics)
        return topics

    @contextmanager
    def collector(self) -> Iterator[None]:
        ready = self.scratch / "watch-ready"
        context = (
            self.command(
                "G_NODE_KUBECONFIG",
                "docker",
                "exec",
                "-e",
                "KUBECONFIG=/etc/kubernetes/admin.conf",
                NODE,
                str(self.harness.scratch / "bin/kubectl"),
                "config",
                "current-context",
            )
            .decode()
            .strip()
        )
        self.coordinator_topics = self.topic_ids()
        config = {
            "manifest": self.manifest,
            "output": str(self.frames),
            "context": context,
            "worker_selector": "app=worker",
            "worker_container": "worker",
            "receiver": str(self.scratch),
            "registrations": str(self.registrations),
            "brokers": ["kafka:19092"],
            "group": GROUP,
            "topics": self.coordinator_topics,
            "members": str(self.members),
            "rendered": str(self.scratch / "rendered.json") if not self.effect else "",
            "platform": str(self.scratch / "platform.json") if not self.effect else "",
            "relay_journal": str(self.journal) if self.effect else "",
            "relay_peer": RELAY_PEER if self.effect else "",
            "sink_peer": SINK_PEER if self.effect else "",
            "allocator": str(self.allocator) if self.effect else "",
            "decisions": str(self.decisions) if self.effect else "",
            "fence": str(self.fence),
            "watch_ready": str(ready),
        }
        path = self.scratch / "collector.json"
        private_file(path, canonical(config))
        logs = self.scratch / "collector.log"
        with logs.open("wb") as diagnostics:
            process = subprocess.Popen(
                (
                    "docker",
                    "exec",
                    "-e",
                    "KUBECONFIG=/etc/kubernetes/admin.conf",
                    "-e",
                    "GOMAXPROCS=2",
                    NODE,
                    "env",
                    "PATH=" + str(self.harness.scratch / "bin") + ":/usr/bin:/bin",
                    str(self.shared / "collector"),
                    str(path),
                ),
                env=self.env,
                stdout=diagnostics,
                stderr=diagnostics,
            )
            try:
                self.collector_process = process
                cursor = self.wait_for(
                    lambda: self.root_read(ready).decode().strip() if ready.is_file() else None,
                    "G_WATCH_NOT_READY",
                    seconds=18,
                )
                self.evidence.write(
                    "watch-start.json", {"cursor": cursor, "observed_before_worker_creation": utc()}
                )
                yield
            finally:
                if process.poll() is None:
                    self.command(
                        "G_COLLECTOR_STOP",
                        "docker",
                        "exec",
                        NODE,
                        "pkill",
                        "-TERM",
                        "-f",
                        "^" + str(self.shared / "collector") + " " + str(path),
                        codes=(0, 1),
                    )
                try:
                    process.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
                self.evidence.write_bytes("collector.log", logs.read_bytes())
                broker_diagnostics = self.scratch / "broker-snapshot-diagnostics.json"
                if broker_diagnostics.is_file():
                    self.evidence.retain_broker_diagnostics(self.root_read(broker_diagnostics))

    def coordinator_state(self, worker_names: list[str]) -> Json | None:
        rows = [
            row
            for name in worker_names
            for row in obs_lines(self.logs_for(name), "k6_g_coordinator")
        ]
        assigned = [row for row in rows if row["event"] == "assigned" and row["generation"] >= 0]
        if not assigned:
            return None
        generation = max(row["generation"] for row in assigned)
        latest = {row["consumer_session"]: row for row in rows if row["generation"] == generation}
        members = {
            row["member_id"]: generation for row in latest.values() if row["event"] == "assigned"
        }
        if len(members) != 4:
            return None
        self.coordinator = rows
        self.evidence.write(
            "worker-coordinator.json", {"provenance": "producer-side", "rows": rows}
        )
        assignments = [
            {
                "id": row["member_id"],
                "client_id": row["consumer"],
                "generation": generation,
                "assignments": sorted(
                    (
                        {
                            "topic_id": self.coordinator_topics[p["topic"]],
                            "partition": p["partition"],
                        }
                        for p in row["partitions"]
                    ),
                    key=lambda p: (p["topic_id"], p["partition"]),
                ),
            }
            for row in latest.values()
            if row["event"] == "assigned"
        ]
        state = {
            "generation": generation,
            "members": members,
            "coordinator": {
                "generation": generation,
                "members": sorted(assignments, key=lambda row: row["id"]),
            },
        }
        atomic(self.members, canonical(state))
        return state

    def corroborated_coordinator(self, worker_names: list[str]) -> Json | None:
        state = self.coordinator_state(worker_names)
        if state is None:
            return None

        def matches(folder: Path) -> bool:
            lines = self.root_read(folder / BROKER_PATH).splitlines()
            broker = json.loads(lines[-2])["data"] if len(lines) > 2 else {}
            return (
                broker.get("state") == "stable"
                and broker.get("coordinator") == state["coordinator"]
            )

        return state if self.frame(matches) is not None else None

    def frame(self, predicate: Callable[[Path], bool]) -> Path | None:
        require(self.collector_process.poll() is None, "G_COLLECTOR_EXITED")
        current = self.frames / "current"
        if not current.is_file():
            return None
        folder = self.frames / self.root_read(current).decode().strip()
        return folder if predicate(folder) else None

    def root_read(self, path: Path) -> bytes:
        return self.command("G_READ_ROOT_ARTIFACT", "sudo", "cat", str(path))

    def launch_workers(self, worker: Json) -> tuple[list[str], int]:
        self.create("G_WORKER_DEPLOYMENT", worker)
        initial = self.wait_for(lambda: self.running(2), "G_WORKER_RUNTIME_NOT_READY")
        sa_uid = self.uid(self.namespace, "serviceaccount", WORKER)
        sessions = [self.register(runtime, sa_uid) for runtime in initial]
        if not self.effect:
            # Leave the killed container's checkpoint for the receiver.
            target = initial[0]["pod_name"]
            self.ready("worker")
            timing = self.witness_dir / f"{sessions[0]['id']}.timings.json"
            self.wait_for(lambda: timing if timing.is_file() else None, "G_RESTART_TIMING_MISSING")
            self.command(
                "G_RESTART_CONTAINER",
                "docker",
                "exec",
                NODE,
                "crictl",
                "stop",
                "--timeout",
                "0",
                sessions[0]["container_id"],
            )
            after = self.wait_for(
                lambda: self.running(1, name=target, restart=1), "G_WORKER_RESTART_NOT_OBSERVED"
            )
            restarted = self.register(after[0], sa_uid)
            require(
                restarted["pod_uid"] == sessions[0]["pod_uid"]
                and restarted["container_id"] != sessions[0]["container_id"]
                and restarted["container_started_utc"] > sessions[0]["container_started_utc"]
                and restarted["id"] != sessions[0]["id"],
                "G_WORKER_RESTART_IDENTITY_REUSED",
            )
            self.evidence.write("worker-restart.json", {"before": sessions[0], "after": restarted})
        self.ready("worker")
        names = [runtime["pod_name"] for runtime in initial]
        self.wait_for(
            lambda: self.coordinator_state(names), "G_COORDINATOR_ASSIGNMENT_MISSING", seconds=70
        )
        state = self.wait_for(
            lambda: self.corroborated_coordinator(names), "G_COLLECTOR_FRAME_MISSING", seconds=20
        )
        return names, state["generation"]

    def effect_admissions(self, episode: Json) -> tuple[Path, str, AbstractContextManager[None]]:
        reviewer = self.reviewer(self.namespace, REVIEWER)
        token, cutoff, uncertainty = self.warmup(
            episode, self.admin_dsn, sealed_plan=self.allocator_plan
        )
        credentials = self.go(
            "provision",
            DSN=self.admin_dsn,
            Episode=episode,
            Cutoff=cutoff,
            Uncertainty=uncertainty,
            EngineRoles=[ENGINE_ROLE],
        )
        self.provisioned = True
        reader, decision = credentials["ReaderPassword"], credentials["DecisionPassword"]
        for password in (reader, decision):
            self.evidence.secret(password)
        self.start_witness()
        self.deploy_effect(reviewer, reader, uncertainty, signing_seed=self.seed)
        allocator_config = {
            "SinkURL": f"https://{SINK}:{PORT}",
            "SinkPeer": SINK_PEER,
            "AllocatorTLS": self.engine_tls,
            "WorkerControlTLS": self.cert(CONTROL, "DNS:" + CONTROL, "serverAuth"),
        }
        self.create(
            "G_ALLOCATOR_SECRET",
            obj(
                "Secret",
                "k6-allocator",
                self.namespace,
                data={"config.json": encoded(json_data(allocator_config))},
                immutable=True,
            ),
        )
        jail = self.scratch / "jail"
        jail.mkdir(mode=0o700)
        shutil.copy2(self.approver, jail / "approver")
        dsn = self.dsn("k6_decision_writer", decision, "verify-full", str(self.ca))
        dsn += "&durable.k4_campaign=on&durable.k6_capture=on"
        adapter = self.adapter_socket(
            self.scratch,
            jail / "live",
            episode,
            reviewer,
            dsn,
            evidence_config={"Path": str(self.decisions), "Binding": self.binding},
        )
        return jail, token, adapter

    def offers(self, jail: Path, token: str) -> None:
        arrivals = []
        removal = None
        proof = None
        operations = {row["submission_key"]: row for row in self.allocator_plan["operations"]}
        for window in self.public_plan["windows"] if not self.idle else ():
            [entry] = window["submissions"]
            key = entry["submission_key"]
            challenge = self.stale if self.stale and self.stale.workflow == key else None
            if challenge:
                challenge.arm()
            sent = utc()
            status, body = (
                self.k(
                    "G_WORKFLOW_SUBMIT",
                    "-n",
                    self.namespace,
                    "exec",
                    "-i",
                    "deployment/" + OBSERVER,
                    "--",
                    "python",
                    "-c",
                    SUBMIT_WIRE,
                    data=self.requests[key],
                )
                .decode()
                .split()
            )
            require(status == "201", "G_SUBMISSION_STATUS_" + status)
            raw = bytes.fromhex(body)
            response = json.loads(raw)
            require(
                response["created"] and response["workflow"]["workflow_id"] == key,
                "G_SUBMISSION_RESPONSE",
            )
            arrivals.append(
                {
                    "window": window["name"],
                    "sequence": 0,
                    "submission_key": key,
                    "disposition": "sent",
                    "unsent_reason": None,
                    "attempts": [
                        {
                            "attempt": 1,
                            "sent_utc": sent,
                            "observed_utc": utc(),
                            "body_sha256": entry["body_sha256"],
                            "request": entry["request"],
                            "response": wire(raw),
                            "outcome": "accepted",
                            "http_status": 201,
                            "workflow_id": key,
                            "payload_hash": response["workflow"]["payload_hash"],
                        }
                    ],
                }
            )
            if challenge:
                proof, removal = challenge.finish()
            if self.effect:
                operation = operations[key]

                def pending(key: str = key) -> Json | None:
                    row = self.outcomes().get(key, {})
                    approvals = cast(list[Json], row.get("approvals", []))
                    return (
                        approvals[0]
                        if len(approvals) == 1 and approvals[0]["decision"] == "PENDING"
                        else None
                    )

                intent = self.wait_for(pending, "G_APPROVAL_INTENT_NOT_PENDING")["intent_id"]
                proposal = {
                    "Namespace": self.namespace,
                    "WorkflowID": key,
                    "NodeID": operation["node_id"],
                    "Target": operation["resource"],
                    "ResourceRevision": "0",
                    "Key": operation["logical_key"],
                    "Arguments": operation["arguments"],
                }
                answer = self.approve(jail, "live", proposal, token)
                require(
                    answer.get("identity", {}).get("intent_id") == intent, "G_APPROVAL_PENDING_READ"
                )
                approved = self.approve(
                    jail, "live", proposal, token, IntentID=intent, Choice="APPROVED"
                )
                require(
                    approved.get("identity", {}).get("decision") == "APPROVED", "G_APPROVAL_WRITE"
                )
        self.arrivals_file = self.scratch / "arrivals.json"
        self.arrivals_file.write_bytes(
            canonical(
                {
                    "schema": "dur053.k6-arrivals.v1",
                    "episode": self.binding["episode"],
                    "reset_id": self.binding["reset_id"],
                    "plan_sha256": self.manifest["plan_sha256"],
                    "removal_utc": removal,
                    "sealed_utc": utc(),
                    "rows": arrivals,
                }
            )
        )

        def terminal() -> Json | None:
            outcomes = self.outcomes()
            return (
                outcomes
                if len(outcomes) == len(arrivals)
                and all(row["state"] == "SUCCEEDED" for row in outcomes.values())
                else None
            )

        self.evidence.write(
            "producer-result.json",
            {"status": "PASS", "outcomes": self.wait_for(terminal, "G_PRODUCER_TERMINAL")},
        )
        if self.stale and proof is not None:
            self.stale.complete(proof)
            path = self.frames / STALE_PATH
            path.parent.mkdir()
            atomic(path, canonical(proof))

    def outcomes(self) -> Json:
        return {
            row["workflow_id"]: row
            for row in json.loads(self.db(SQL.replace(D_NAMESPACE, self.namespace)))
        }

    def control_snapshot(self) -> Json:
        before = utc()
        # The kubectl printer can replace a server list and omit its resource version.
        crds = cast(
            Json,
            json.loads(
                self.k(
                    "G_CONTROL_CRDS",
                    "get",
                    "--raw",
                    "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
                )
            ),
        )
        pods = cast(
            Json,
            json.loads(
                self.k(
                    "G_CONTROL_PODS", "get", "--raw", f"/api/v1/namespaces/{self.namespace}/pods"
                )
            ),
        )
        after = utc()
        inventory = []
        for pod in pods["items"]:
            if pod["status"]["phase"] == "Succeeded":
                continue
            require(pod["metadata"]["namespace"] == self.namespace, "G_CONTROL_NAMESPACE")
            spec = pod["spec"]
            legacy = legacy_env(spec)
            init = spec.get("initContainers", [])
            ephemeral = spec.get("ephemeralContainers", [])
            require(
                len(spec["containers"]) == 1
                and not any(c.get("restartPolicy") == "Always" for c in init)
                and not ephemeral,
                "G_CONTROL_CONTAINER_COUNT",
            )
            containers = [
                *spec["containers"],
                *init,
            ]
            runtime = observe_runtime(pod, containers[0]["name"])["identity"]
            runtime["started_utc"] = runtime.pop("container_started_utc")
            inventory.append(
                {
                    "role": pod["metadata"].get("labels", {}).get("app", "unclassified"),
                    "runtime": runtime,
                    "env_names": sorted(
                        {entry["name"] for c in containers for entry in c.get("env", [])}
                    ),
                    "env_from": any(c.get("envFrom") for c in containers),
                    **({"legacy_env": legacy} if legacy else {}),
                }
            )
        return {
            "before_utc": before,
            "after_utc": after,
            "crd_resource_version": crds["metadata"]["resourceVersion"],
            "pod_resource_version": pods["metadata"]["resourceVersion"],
            "chaos_crds": sorted(
                row["metadata"]["name"]
                for row in crds["items"]
                if row["spec"]["group"] == "chaos-mesh.org"
            ),
            "pods": sorted(inventory, key=lambda row: row["runtime"]["pod_uid"]),
        }

    def stop_roles(self, names: dict[str, str]) -> None:
        if not names:
            return
        self.k(
            "G_STOP_ADMISSION",
            "-n",
            self.namespace,
            "scale",
            *("deployment/" + name for name in names),
            "--replicas=0",
        )
        self.wait_for(
            lambda: (
                {"drained": True}
                if all(not self.pods_for(label) for label in names.values())
                else None
            ),
            "G_ADMISSION_DRAIN_TIMEOUT",
            seconds=50,
        )

    def checker(self) -> None:
        output = self.evidence.root
        config = {
            "schema": "dur053.k6-live-config.v1",
            "database_url": self.admin_dsn,
            "sink_database_url": self.sink_dsn(EXPORTER, self.export_password, self.effect_ca)
            if self.effect
            else "",
            "episode_dir": str(output / "bundle"),
            "manifest": self.manifest,
            "plan_file": str(self.plan_file),
            "arrivals_file": str(self.arrivals_file),
            "external_dir": str(self.frames),
        }
        path = self.scratch / "checker.json"
        private_file(path, canonical(config))
        checker = str(self.shared / "checker-smoke")

        def invoke(args: tuple[str, ...], name: str, timeout: int) -> tuple[int, bytes]:
            run = subprocess.run(
                args, env=self.env, timeout=timeout, check=False, capture_output=True
            )
            for suffix, data in (
                (".stdout.json", run.stdout),
                (".stderr.txt", run.stderr),
                (".exit.json", canonical({"exit_code": run.returncode})),
            ):
                self.evidence.check(data)
                atomic(self.evidence.root / (name + suffix), data)
            return run.returncode, run.stdout

        launch = (checker, "-k6-live-v1", str(path))
        receipts = []
        if self.effect:
            gates = self.scratch / "observation-gates"
            gates.mkdir()
            with ThreadPoolExecutor(max_workers=1) as executor:
                result = executor.submit(
                    invoke,
                    ("sudo", "env", f"DUR053_K6_G_OBSERVATION_GATE={gates}", *launch),
                    "live",
                    140,
                )
                for phase in ("before-pre", "mid-cut"):
                    receipts.append(self.inject(gates, phase, result.done))
                code, live = result.result()
        else:
            code, live = invoke(("sudo", *launch), "live", 140)
        require(code == (3 if self.idle else 0), f"G_LIVE_EXIT_{code}")

        def offline(directory: Path, name: str, executable: str = checker) -> tuple[int, bytes]:
            return invoke(
                ("sudo", "unshare", "--net", "--", executable, "-k6-offline-v1", str(directory)),
                name,
                20,
            )

        replay(
            output,
            live,
            "witness/effect-ingress.jsonl" if self.effect else "witness/topology.json",
            offline,
            idle=self.idle,
        )
        bundle = output / "bundle"
        if not self.effect:
            code, default = offline(bundle, "default-offline", str(self.shared / "checker-default"))
            require(code == (3 if self.idle else 0), f"G_DEFAULT_OFFLINE_EXIT_{code}")
            require(default == live, "G_DEFAULT_BUILD_PARITY")
        if self.stale:
            self.stale_parity(config, checker, invoke)
        quiet = quiet_summary(bundle)
        self.evidence.write("quiet-generations.json", quiet)
        if self.effect:
            verify_retake(quiet, receipts, self.fenced_utc)
        sessions = [entry["registration"]["session"]["id"] for entry in self.intake]
        if self.idle:
            self.evidence.write("idle-sources.json", idle_sources(bundle, sessions))
        timings = [
            json.loads(self.root_read(self.witness_dir / f"{session}.timings.json"))
            for session in sessions
        ]
        self.evidence.write("worker-ledger-timings.json", timings)
        self.evidence.write(
            "worker-ledger-cost.json", ledger_cost(bundle, timings, effect=self.effect)
        )

    def stale_parity(
        self,
        config: Json,
        checker: str,
        invoke: Callable[[tuple[str, ...], str, int], tuple[int, bytes]],
    ) -> None:
        source = self.frames / STALE_PATH
        original = read_json(source)
        cases: list[tuple[str, str, str, object, str]] = [
            ("N5Harness", "call", "pid", 73, "STALE_CHALLENGE_ORIGIN"),
            ("WrongOrder", "call", "at_ns", 1, "STALE_CHALLENGE_ORDER"),
            ("MissingRejection", "call", "outcome", "OTHER_ERROR", "stale_challenge_rejection"),
            ("MissingBackend", "hold", "backends", [], "stale_challenge_backend"),
            ("MissingACK", "", "journal", "", "stale_challenge_ack"),
            (
                "MissingProgress",
                "",
                "progress_transaction",
                "",
                "stale_challenge_successor_progress",
            ),
        ]
        if self.cell["cell"] == "medium-3":
            part = original["partition"]
            lock = "stale_challenge_lock_probe"
            network = "stale_challenge_partition"
            route = "stale_challenge_route_restoration"
            active = "stale_challenge_backend_execution"
            order = "STALE_CHALLENGE_ORDER"
            old_action = next(
                row["at_ns"]
                for line in original["journal"].splitlines()
                if (row := json.loads(line))["event"] == "action"
            )
            cases += [
                ("Committed", "rejected", "attempts", 1, "STALE_CHALLENGE_COMMITTED"),
                (
                    "UncorroboratedCommit",
                    "call",
                    "outcome",
                    "COMMITTED",
                    "stale_challenge_rejection",
                ),
                ("WrongProbeEpoch", "partition.lock", "epoch", -1, lock),
                ("LockNotAcquired", "partition.lock", "sqlstate", "55P03", lock),
                ("LockNotRolledBack", "partition.lock", "rollback", "25P02", lock),
                ("NoRisingCounters", "partition", "rules_during", part["rules_before"], network),
                (
                    "WrongDestination",
                    "partition",
                    "sets",
                    part["sets"].replace(part["address"], "192.0.2.199"),
                    network,
                ),
                (
                    "WrongInjectionOrder",
                    "partition",
                    "confirmed_ns",
                    original["takeover"]["end_ns"],
                    order,
                ),
                ("RuleStillPresent", "partition", "rules_after", part["rules_during"], route),
                ("RoutingStillBlocked", "partition.restored", "exit", 124, route),
                ("WrongBackend", "partition.execution", "start_us", 1, active),
                ("WrongQuery", "partition.execution", "query", "SELECT 1", active),
                ("UnrelatedBlocker", "partition.execution", "blocked_by", [1], active),
                ("ObserverDidNotRollback", "partition.execution", "rolled_back", "", active),
                (
                    "EarlyExecution",
                    "partition.execution",
                    "start_ns",
                    part["restored"]["end_ns"],
                    order,
                ),
                (
                    "WrongPartitionTarget",
                    "partition",
                    "pod_uid",
                    "harness",
                    "STALE_CHALLENGE_ORIGIN",
                ),
                ("MissingLockProbe", "partition", "lock", None, "stale_challenge_lock_probe"),
                (
                    "UnobservedPartition",
                    "partition",
                    "rules_during",
                    "",
                    "stale_challenge_partition",
                ),
                ("MissingController", "partition", "controller", None, "stale_challenge_partition"),
                ("MissingDaemon", "partition", "daemon", None, "stale_challenge_partition"),
                ("MissingFailedRoute", "partition", "failed", None, "stale_challenge_partition"),
                ("FailedRouteConnects", "partition.failed", "exit", 0, network),
                (
                    "MissingRestoration",
                    "partition",
                    "restored",
                    None,
                    "stale_challenge_route_restoration",
                ),
                (
                    "LateRestoration",
                    "partition.restored",
                    "end_ns",
                    old_action,
                    "STALE_CHALLENGE_ORDER",
                ),
                (
                    "MissingExecution",
                    "partition",
                    "execution",
                    None,
                    "stale_challenge_backend_execution",
                ),
                (
                    "IdleBackend",
                    "partition.execution",
                    "state",
                    "idle",
                    "stale_challenge_backend_execution",
                ),
            ]
        else:
            cases.append(("Committed", "call", "outcome", "COMMITTED", "STALE_CHALLENGE_COMMITTED"))

        def exercise(name: str, section: str, field: str, value: object, reason: str) -> None:
            variant = copy.deepcopy(original)
            target = variant
            for key in section.split(".") if section else ():
                target = target[key]
            target[field] = value
            fault = self.scratch / f"stale-proof-{name}.json"
            atomic(fault, canonical(variant))
            folder = self.evidence.root / "stale-parity" / name
            folder.mkdir(parents=True)
            bundle = folder / "public"
            private = self.scratch / f"stale-parity-{name}.json"
            private_file(private, canonical({**config, "episode_dir": str(bundle)}))
            label = "stale-parity/" + name
            # Each checker sees the live collector and its own immutable fault
            # file. The bind mount disappears with the checker process.
            code, live = invoke(
                (
                    "sudo",
                    "unshare",
                    "--mount",
                    "--propagation",
                    "private",
                    "--",
                    "sh",
                    "-ec",
                    'mount --bind "$1" "$2"; shift 2; exec "$@"',
                    "stale-parity",
                    str(fault),
                    str(source),
                    checker,
                    "-k6-live-v1",
                    str(private),
                ),
                label + "/live",
                140,
            )
            offline_code, offline = invoke(
                ("sudo", "unshare", "--net", "--", checker, "-k6-offline-v1", str(bundle)),
                label + "/offline",
                20,
            )
            kind = "violation" if reason.startswith("STALE_CHALLENGE_") else "missing"
            expected = reason if kind == "violation" else "required_proof_missing:" + reason
            require(code == offline_code == 1 and live == offline, "G_STALE_FIXTURE_PARITY")
            result = json.loads(live)
            require(
                len(result["findings"]) == 1
                and result["findings"][0]["code"] == expected
                and result["findings"][0]["kind"] == kind
                and result["confirmation"]["reason"] == expected,
                "G_STALE_FIXTURE_RESULT_" + name,
            )

        # Quiet cuts keep their original per-episode deadline. Replay only
        # after fencing writers. Acquisition is read-only and runs no role or
        # grant setup. Reporting stays on the coordinator thread.
        with ThreadPoolExecutor(max_workers=3) as workers:
            futures = [(case[0], workers.submit(exercise, *case)) for case in cases]
            for name, result in futures:
                with self.evidence.step("stale-parity-" + name):
                    result.result()

    def inject(self, gates: Path, phase: str, checker_done: Callable[[], bool]) -> Json:
        request = gates / f"{phase}.json"

        def signal() -> Path | None:
            require(not checker_done(), "G_CHECKER_EXITED_BEFORE_" + phase.upper())
            return request if request.is_file() else None

        self.wait_for(signal, "G_GATE_MISSING_" + phase.upper(), seconds=75)
        observer = read_json(request)
        marker = f"g2c2-{phase}-{self.binding['barrier_id']}"
        receipt: Json = json.loads(
            self.command(
                "G_EXTERNAL_BROKER_WRITE",
                "docker",
                "exec",
                NODE,
                str(self.shared / "injector"),
                "kafka:19092",
                "dur053-g-barrier-probe",
                marker,
                timeout=4,
            )
        )
        receipt.update(marker=marker, observer=observer)
        self.evidence.write(f"inject-{phase}.json", receipt)

        def saw_write(folder: Path) -> bool:
            _, *observations, seal = [
                json.loads(line) for line in self.root_read(folder / BROKER_PATH).splitlines()
            ]
            row = observations[-1]
            if seal["mode"] != "terminal" or not any(
                p["topic"] == receipt["topic"]
                and p["partition"] == receipt["partition"]
                and p["end"] == receipt["end"]
                for p in row["data"]["partitions"]
            ):
                return False
            receipt.update(
                frame=folder.name, frame_sequence=row["position"]["sequence"], broker=row
            )
            return True

        self.wait_for(lambda: self.frame(saw_write), "G_INJECT_WRITE_NOT_OBSERVED", seconds=3)
        (gates / f"{phase}.ack").touch()
        self.evidence.write(f"inject-{phase}.json", receipt)
        return receipt

    def execute(self, addresses: dict[str, str]) -> None:
        with self.evidence.step("reset-and-deployment"):
            objects, episode = self.setup(addresses)
            self.worker = next(
                item
                for item in objects
                if item["kind"] == "Deployment" and item["metadata"]["name"] == "worker"
            )
            jail, token, adapter = (
                self.effect_admissions(episode)
                if self.effect
                else (self.scratch, "", nullcontext())
            )
            for item in objects:
                if item["kind"] == "Deployment" and item != self.worker:
                    self.create("G_ENGINE_ROLLOUT", item)
            for name in ROLES:
                if name != "worker":
                    self.ready(PUBLISHER if name == "relay" else name)
        with self.collector():
            with adapter:
                with self.evidence.step("list-watch-runtime-and-registration"):
                    names, generation = self.launch_workers(self.worker)
                with self.evidence.step("deployed-workloads"):
                    before = None if self.stale else self.control_snapshot()
                    self.offers(jail, token)
                    last = self.wait_for(
                        lambda: self.corroborated_coordinator(names),
                        "G_FINAL_COORDINATOR_STATE",
                        seconds=20,
                    )
                    generation = last["generation"]
                    if before is not None:
                        control = self.frames / CONTROL_PATH
                        control.parent.mkdir()
                        atomic(
                            control,
                            canonical(
                                {
                                    "schema": "dur053.k6-control-observation.v1",
                                    "binding": self.binding,
                                    "before": before,
                                    "after": self.control_snapshot(),
                                }
                            ),
                        )
                with self.evidence.step("stop-worker-relay-and-allocator-admission"):
                    self.stop_roles({"worker": "worker"})
                    stops = {"worker": utc()}
                    self.stop_roles({PUBLISHER: "relay", **({RELAY: RELAY} if self.effect else {})})
                    if self.effect:
                        self.stop_witness()
                    stops["relay"] = utc()
                    self.stop_roles(
                        {
                            CONTROL: CONTROL,
                            "scheduler": "scheduler",
                            "api": "api",
                            **({PEER: "scheduler"} if self.stale else {}),
                        }
                    )
                    stops["allocator"] = utc()
            with self.evidence.step("observe-drained-sources"):
                stops["decision"] = utc()
                atomic(self.members, canonical({"generation": generation, "members": {}}))
                if self.effect:
                    self.evidence.write_bytes(
                        "host-ingress-journal.jsonl", self.journal.read_bytes()
                    )
                    self.evidence.write_bytes(
                        "allocator-journal.jsonl",
                        self.command(
                            "G_ALLOCATOR_RAW", "docker", "exec", NODE, "cat", str(self.allocator)
                        ),
                    )
                    self.evidence.write_bytes("decision-journal.jsonl", self.decisions.read_bytes())
                write_fence(self.fence, self.binding, stops)
                self.fenced_utc = utc()
                self.evidence.write(
                    "writer-fence.json",
                    {
                        "fence": self.binding,
                        "admission_stopped_utc": stops,
                        "fenced_utc": self.fenced_utc,
                    },
                )

                def fenced(folder: Path) -> bool:
                    rows = self.root_read(folder / "broker/positions.jsonl").splitlines()
                    seal: Json = json.loads(rows[-1])
                    mode = seal["mode"]
                    return isinstance(mode, str) and mode == "terminal"

                selected = self.wait_for(
                    lambda: self.frame(fenced), "G_TERMINAL_FRAME_MISSING", seconds=30
                )
                captured = self.evidence.root / "pre-checker-frame"
                self.command("G_RETAIN_FRAME", "sudo", "cp", "-R", str(selected), str(captured))
                self.command(
                    "G_RETAIN_FRAME_OWNER",
                    "sudo",
                    "chown",
                    "-R",
                    f"{os.getuid()}:{os.getgid()}",
                    str(captured),
                )
            with self.evidence.step("bundle-parity-and-incomplete-export"):
                self.checker()


def check_source(evidence: PhaseGEvidence, revision: str) -> None:
    fields = {}
    for label, ref in (("checkout", "HEAD"), ("source_head", revision)):
        commit, tree = (
            subprocess.check_output(["git", "rev-parse", item], cwd=ROOT, text=True).strip()
            for item in (ref, ref + "^{tree}")
        )
        fields[label] = {"commit": commit, "tree": tree}
    evidence.write("source.json", fields)
    require(fields["checkout"]["tree"] == fields["source_head"]["tree"], "G_SOURCE_TREE_DRIFT")


def run(output: Path) -> int:
    evidence = PhaseGEvidence(make_output(output))
    harness = None
    scratch = None
    try:
        with evidence.step("hosted-engineering-setup"):
            with evidence.setup_substep("preflight"):
                require(
                    os.name == "posix"
                    and bool(os.getenv("RUNNER_TEMP"))
                    and bool(os.getenv("GITHUB_ACTIONS")),
                    "HOSTED_LINUX_RUNNER_REQUIRED",
                )
                check_source(evidence, os.environ["DUR053_HEAD_SHA"])
            with evidence.setup_substep("scratch"):
                scratch = Path(
                    tempfile.mkdtemp(prefix="dur053-k6-g-", dir=os.environ["RUNNER_TEMP"])
                )
                kind, shared = scratch / "kind", scratch / "bin"
                kind.mkdir()
                shared.mkdir()
                nested = scratch / "kind-evidence"
                nested.mkdir()
                harness = Driver(nested, kind)
            with evidence.setup_substep("install"):
                harness.install()
            with evidence.setup_substep("build"):
                harness.build(runtime_tags="dur053_k6")
            for name, addon in LOCK["addons"].items():
                with evidence.setup_substep("addon:" + name):
                    if addon["installed_in_k3a"]:
                        harness.prepare_addon(name)
            with evidence.setup_substep("cluster-config"):
                config = json.loads((K8S / "kind-cluster.yaml").read_bytes())
                config["nodes"][0]["extraMounts"] = [
                    {"hostPath": str(scratch), "containerPath": str(scratch)}
                ]
                kind_config = kind / "phase-g-cluster.json"
                kind_config.write_bytes(canonical(config))
            with evidence.setup_substep("cluster"):
                addresses = harness.cluster(config=kind_config)
            for name, package, flags in (
                ("collector", "dur053-k6-collect", []),
                ("checker-smoke", "dur049-checker", ["-tags=k6g2c_smoke"]),
                ("checker-default", "dur049-checker", []),
                ("injector", "dur053-k6-g-inject", []),
            ):
                with evidence.setup_substep("go-build:" + name):
                    harness.command(
                        [
                            "go",
                            "build",
                            "-p",
                            "1",
                            "-trimpath",
                            *flags,
                            "-o",
                            str(shared / name),
                            "./cmd/" + package,
                        ],
                        env=dict(harness.env, CGO_ENABLED="0", GOFLAGS=""),
                        timeout=300,
                    )
        registry = read_registry()
        pure, effect = select_cells(registry)
        hook, partition = (
            next(row for row in registry["episodes"] if row["episode"] == episode)
            for episode in ("hook-5-0", "medium-3-0")
        )
        for cell, idle in (
            (pure, False),
            (pure, True),
            (hook, False),
            (effect, False),
            (partition, False),
        ):
            name = cell["episode"] + ("-idle" if idle else "")
            with evidence.step("episode-" + name):
                episode_path = output / "episodes" / name
                episode_path.mkdir(parents=True)
                arm_evidence = PhaseGEvidence(episode_path)
                private = scratch / name
                private.mkdir()
                arm = Episode(arm_evidence, private, harness, shared, cell, idle=idle)
                try:
                    if arm.effect:
                        Smoke.build(arm)
                        arm.build_effect()
                    with ExitStack() as stack:
                        if cell["cell"] == "medium-3":
                            D2bMatrix.chaos(arm)  # type: ignore[arg-type]
                        if cell["cell"] in STALE_CELLS:
                            arm.stale = StaleDriver(arm, stack)
                        try:
                            arm.execute(addresses)
                        finally:
                            if arm.stale and arm.stale.path.exists():
                                arm_evidence.write_bytes(
                                    "host-hook-journal.jsonl", arm.stale.path.read_bytes()
                                )
                finally:
                    try:
                        arm.teardown()
                    finally:
                        evidence.secrets.update(arm_evidence.secrets)
                        arm_evidence.scan()
                arm_evidence.report.update(status="PASS", reason="DEPLOYED_PARITY_VERIFIED")
                arm_evidence.checkpoint()
                if cell != partition:
                    harness.command(["docker", "rm", "-f", KAFKA])
                    harness.start_kafka(KAFKA)
                    harness.topics("--create")
                    addresses["192.0.2.2"] = harness.kind_address(KAFKA)
        evidence.report.update(status="PASS", reason="DEPLOYED_PARITY_VERIFIED")
    except (Exception, KeyboardInterrupt) as error:
        evidence.report.update(status="FAIL", reason=evidence.safe_reason(error))
    finally:
        if harness is not None:
            try:
                evidence.write("cleanup.json", harness.cleanup())
            except Exception as error:
                evidence.report.update(status="FAIL", reason=evidence.safe_reason(error))
        if scratch is not None:
            subprocess.run(
                ["sudo", "chown", "-R", f"{os.getuid()}:{os.getgid()}", str(scratch), str(output)],
                check=True,
            )
            shutil.rmtree(scratch)
        evidence.scan()
        evidence.checkpoint()
    print(f"DUR-053 K6 Phase G {evidence.report['status']} {evidence.report['reason']}", flush=True)
    return 0 if evidence.report["status"] == "PASS" else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-root", type=Path, required=True)
    raise SystemExit(run(parser.parse_args().output_root))
