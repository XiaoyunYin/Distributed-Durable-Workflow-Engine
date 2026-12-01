"""Hosted J4 infrastructure. Job-owned kind, forwards, pods and read-only DB exports."""

from __future__ import annotations

import gzip
import hashlib
import http.client
import json
import os
import re
import subprocess
import tarfile
import time
from collections.abc import Callable
from contextlib import ExitStack, contextmanager, suppress
from functools import partial
from pathlib import Path
from tempfile import TemporaryFile

from deploy.j4.capacity import require_cell_cpu
from deploy.j4.diagnostics import (
    FORWARD_RESTART_INTERVAL_NS,
    HEALTH_ROLES,
    MAX_FORWARD_RESTARTS,
    MAX_STARTUP_ATTEMPTS,
    CommandFailure,
    ForwardPace,
    HealthProbe,
    HealthWaitTimeout,
    Scan,
    ServiceStartupTimeout,
    StartupAttempt,
    StartupContainerExited,
    StartupService,
    capture_state,
    environment_values,
    forward_log_prefix,
    write_failure,
)
from deploy.j4.evidence import digest, read_jsonl, write_json
from deploy.j4.kafka_admin import KAFKA_ADMIN
from deploy.j4.overlay import ROOT, Overlay, kind_config
from deploy.j4.qualification import (
    require_calico_policies,
    require_calico_ready,
    require_probe_evidence,
)

LOCK = json.loads((ROOT / "deploy/k8s/tools.lock.json").read_bytes())
TASK = "durable-agent.tasks.v1"
EVENT = "durable-agent.events.v1"
DEFINITION = "j4.recorded-llm-recovery"
PROVIDER = "j4.recorded-llm"
GRAPH = {
    "entry": PROVIDER,
    "nodes": [
        {"id": PROVIDER, "kind": "activity", "next": "pure.echo"},
        {"id": "pure.echo", "kind": "activity"},
    ],
}
MODES = {role: port for role, (port, _) in HEALTH_ROLES.items()} | {
    "private": 8083,
    "postgres": 5432,
}
ROLES = ("runtime", "worker", "stub", "wrong-pod", "outside", "dns-decoy")
MIGRATIONS = sorted((ROOT / "migrations").glob("*.up.sql"))
B2_MIGRATION = ROOT / "migrations/j4_b2/000025_j4_provider_resilience.up.sql"

# One read-only statement gives all tables the same committed snapshot. The
# claim UUIDs are hashed in PostgreSQL, before data can reach the exporter.
SNAPSHOT = """
SELECT jsonb_build_object(
 'workflows', COALESCE((SELECT jsonb_agg(to_jsonb(w)) FROM engine.workflow_executions w), '[]'),
 'nodes', COALESCE((SELECT jsonb_agg(to_jsonb(n) ORDER BY node_id, iteration)
                    FROM engine.node_instances n), '[]'),
 'attempts', COALESCE((SELECT jsonb_agg((to_jsonb(a) - 'claim_token') ||
                    jsonb_build_object('claim_token_hash',
                      encode(sha256(convert_to(a.claim_token::text, 'UTF8')), 'hex'),
                      'transaction_id', a.xmin::text,
                      'committed_at', pg_xact_commit_timestamp(a.xmin))
                    ORDER BY node_id, iteration, attempt_number) FROM engine.activity_attempts a),
                    '[]'),
 'history', COALESCE((SELECT jsonb_agg(to_jsonb(h) || jsonb_build_object(
                    'transaction_id', h.xmin::text,
                    'committed_at', pg_xact_commit_timestamp(h.xmin))
                    ORDER BY revision) FROM engine.transition_history h), '[]'),
 'outbox', COALESCE((SELECT jsonb_agg(to_jsonb(o) - 'claim_owner'
                     ORDER BY aggregate_revision, event_id)
                     FROM engine.outbox o), '[]'),
 'inbox', COALESCE((SELECT jsonb_agg(to_jsonb(i) ORDER BY consumer_id, event_id)
                    FROM engine.event_inbox i), '[]'),
 'offsets', COALESCE((SELECT jsonb_agg(to_jsonb(p) ORDER BY consumer_id, topic, kafka_partition)
                      FROM engine.consumer_offsets p), '[]'),
 'publications', COALESCE((SELECT jsonb_agg(to_jsonb(p) ORDER BY event_id, relay_attempt)
                           FROM engine.outbox_publications p), '[]'),
 'unexpected_results', (SELECT count(*) FROM engine.attempt_result_evidence),
 'reservations', %s)
"""
B2_ROWS = """COALESCE((SELECT jsonb_agg(to_jsonb(r) || jsonb_build_object(
    'transaction_id', r.xmin::text, 'committed_at', pg_xact_commit_timestamp(r.xmin))
    ORDER BY sequence) FROM engine.j4_provider_attempts r), '[]')"""


def wait_for(probe, until_ns: int, label: str, interval: float = 0.025):
    while time.monotonic_ns() < until_ns:
        if result := probe():
            if time.monotonic_ns() < until_ns:
                return result
            break
        time.sleep(interval)
    raise TimeoutError(label)


def request(
    port: int,
    path: str,
    body: dict | None = None,
    timeout: float = 1,
    *,
    on_status: Callable[[int], None] | None = None,
) -> tuple[int, dict]:
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        connection.request(
            "GET" if body is None else "POST",
            path,
            body=None if body is None else json.dumps(body),
            headers={"Content-Type": "application/json", "Connection": "close"},
        )
        response = connection.getresponse()
        if on_status is not None:
            on_status(response.status)
        raw = response.read(65537)
        if len(raw) > 65536:
            raise ValueError("unexpected J4 HTTP response length")
        return response.status, json.loads(raw) if raw.startswith(b"{") else {}
    finally:
        connection.close()


class Host:
    def __init__(self, scratch: Path, raw: Path, campaign: str, images: dict, deadline_ns: int):
        self.scratch, self.raw = scratch, raw
        self.name = campaign
        self.images = images
        self.deadline_ns = deadline_ns
        self.env = {
            **os.environ,
            "KUBECONFIG": str(scratch / "kubeconfig"),
            "PATH": str(scratch / "bin") + os.pathsep + os.environ["PATH"],
        }
        self.started = False
        self.loaded = set()
        self.namespace: str | None = None
        self.mark("bootstrap.images")

    def mark(self, stage: str, namespace: str | None = None) -> None:
        self.stage = stage
        if namespace is not None:
            self.namespace = namespace

    def retain_failure(self, output: Path, error: Exception) -> None:
        def diagnostic(args: list[str], timeout: float) -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                args,
                cwd=ROOT,
                env=self.env,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                check=False,
            )

        scan = write_failure(output, self.stage, error, run=diagnostic)
        if scan is None or not self.started:
            return
        try:
            capture_state(
                output,
                self.name,
                self.namespace,
                diagnostic,
                scan,
                failed_pod=error.pod if isinstance(error, StartupContainerExited) else None,
            )
        except Exception as exc:
            write_json(output / "cluster-state.json", {"error_type": type(exc).__name__})

    @contextmanager
    def failure_guard(self, output: Path):
        try:
            yield
        except Exception as error:
            self.retain_failure(output, error)
            raise

    def seconds(self, ceiling: float) -> float:
        budget = min(ceiling, (self.deadline_ns - time.monotonic_ns()) / 1e9)
        if budget <= 0:
            raise TimeoutError("J4 stage deadline")
        return budget

    def cmd(self, args, *, data=None, timeout=30, check=True, env=None):
        environment = self.env if env is None else env
        try:
            result = subprocess.run(
                args,
                cwd=ROOT,
                env=environment,
                input=data,
                encoding="utf-8",
                errors="replace",
                capture_output=True,
                timeout=self.seconds(timeout),
                check=False,
            )
            if check:
                result.check_returncode()
        except TimeoutError:
            raise CommandFailure(args, subprocess.TimeoutExpired(args, 0)) from None
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, OSError) as error:
            raise CommandFailure(args, error, data=data, env=environment) from None
        return result.stdout if check else result

    def kube(self, *args, ns=None, **options):
        return self.cmd(["kubectl", *([] if ns is None else ["-n", ns]), *args], **options)

    def apply(self, manifests, ns=None):
        self.kube(
            "apply",
            "-f",
            "-",
            data=json.dumps({"apiVersion": "v1", "kind": "List", "items": manifests}),
            ns=ns,
            timeout=60,
        )

    def bootstrap(self, output: Path) -> None:
        self.mark("bootstrap.tools", "kube-system")
        import yaml
        from dur053_k3 import configure_calico, download, lock_addon_images

        tools = self.scratch / "bin"
        tools.mkdir()
        for name in ("kind", "kubectl"):
            pin = LOCK["tools"][name]
            path = tools / name
            path.write_bytes(download(pin["url"], pin["sha256"]))
            path.chmod(0o755)
        self.mark("bootstrap.calico-config")
        cfg = kind_config(self.raw)
        config = self.scratch / "kind.json"
        write_json(config, cfg)
        addon = LOCK["addons"]["calico"]
        manifests = list(filter(None, yaml.safe_load_all(download(addon["url"], addon["sha256"]))))
        configure_calico(manifests, cfg)
        pinned = lock_addon_images(manifests, addon["images"])
        self.mark("bootstrap.kind-create")
        self.started = True
        self.cmd(
            [
                "kind",
                "create",
                "cluster",
                "--retain",
                "--name",
                self.name,
                "--image",
                LOCK["node"],
                "--config",
                str(config),
                "--kubeconfig",
                self.env["KUBECONFIG"],
            ],
            timeout=420,
        )
        self.mark("bootstrap.node-images")
        self.load_node_images(pinned | {LOCK["postgres"], LOCK["kafka"]})
        self.mark("bootstrap.calico-apply")
        self.apply(manifests)
        self.mark("bootstrap.calico-rollout")
        self.kube(
            "-n",
            "kube-system",
            "rollout",
            "status",
            "ds/calico-node",
            "--timeout=240s",
            timeout=245,
        )
        self.mark("bootstrap.node-ready")
        self.kube("wait", "--for=condition=Ready", "node", "--all", "--timeout=120s", timeout=125)
        self.mark("bootstrap.calico-attestation")
        require_calico_ready(
            json.loads(self.kube("-n", "kube-system", "get", "ds/calico-node", "-o", "json")),
            LOCK["images"],
        )
        node = self.single_node()
        allocatable = node["status"]["allocatable"]
        scan = Scan(environment_values(self.env))
        write_json(
            output / "infrastructure.json",
            {
                "node": LOCK["node"],
                "node_versions": node["status"]["nodeInfo"],
                "node_allocatable": {
                    resource: scan.text(value)
                    for resource in ("cpu", "memory", "ephemeral-storage", "pods")
                    if isinstance(value := allocatable.get(resource), str) and len(value) <= 64
                },
                "calico": manifests,
                "images": sorted(pinned),
                "lock_sha256": digest(ROOT / "deploy/k8s/tools.lock.json"),
            },
        )

    def single_node(self) -> dict:
        nodes = json.loads(self.kube("get", "nodes", "-o", "json", timeout=10))["items"]
        if len(nodes) != 1:
            raise ValueError("J4 requires exactly one live kind node")
        return nodes[0]

    def require_cell_cpu(self) -> dict[str, int]:
        allocatable = self.single_node()["status"]["allocatable"]["cpu"]
        pods = json.loads(self.kube("get", "pods", "-A", "-o", "json", timeout=10))["items"]
        return require_cell_cpu(allocatable, pods)

    def load_node_images(self, digests: set[str]) -> None:
        nodes = self.cmd(["kind", "get", "nodes", "--name", self.name]).splitlines()
        if len(nodes) != 1:
            raise ValueError("J4 requires exactly one kind node for image loading")
        cri = ["docker", "exec", nodes[0], "crictl"]
        # A Docker archive import does not guarantee the registry digest is
        # resolvable in CRI. Calico's Never policy needs that exact reference.
        for image in sorted(digests):
            self.cmd([*cri, "pull", image], timeout=240)
            status = json.loads(self.cmd([*cri, "inspecti", image]))["status"]
            name, digest_value = image.rsplit("@", 1)
            repository = name.rsplit(":", 1)[0]
            if "/" not in repository:
                repository = f"docker.io/library/{repository}"
            elif "." not in repository.split("/", 1)[0]:
                repository = f"docker.io/{repository}"
            if f"{repository}@{digest_value}" not in status.get("repoDigests", []):
                raise ValueError(f"J4 node image digest differs from pin for {repository}")
        tags = [spec["tag"] for spec in self.images.values()]
        self.cmd(["kind", "load", "docker-image", "--name", self.name, *tags], timeout=420)
        for spec in self.images.values():
            args = [*cri, "inspecti", spec["tag"]]
            # kind imports via ctr. Give the CRI store time to see the import.
            status = json.loads(
                self.wait_command(
                    partial(self.cmd, args, timeout=5),
                    30,
                    "J4 candidate registration in CRI",
                )
            )["status"]
            if status["id"] != spec["id"]:
                raise ValueError(f"J4 node image config differs from seal for {spec['tag']}")

    def wait_command(self, command: Callable[[], str], timeout: float, label: str) -> str:
        last_error = None

        def ready():
            nonlocal last_error
            try:
                return (command(),)
            except CommandFailure as error:
                last_error = error
                return None

        try:
            return wait_for(
                ready,
                min(self.deadline_ns, time.monotonic_ns() + int(timeout * 1e9)),
                label,
                0.1,
            )[0]
        except TimeoutError:
            if last_error is not None:
                last_error.details["timeout"] = True
                raise last_error from None
            raise

    def remove_namespace(self, namespace: str) -> None:
        self.kube(
            "delete",
            "ns",
            namespace,
            "--ignore-not-found=true",
            "--wait=true",
            "--timeout=100s",
            timeout=105,
        )
        if self.kube("get", "ns", namespace, "--ignore-not-found=true", "-o", "name").strip():
            raise ValueError("J4 namespace still exists after reset")

    def destroy(self) -> None:
        if self.started:
            self.cmd(["kind", "delete", "cluster", "--name", self.name], timeout=150)
            nodes = self.cmd(
                ["docker", "ps", "-aq", "--filter", f"label=io.x-k8s.kind.cluster={self.name}"]
            )
            if nodes.strip() or self.name in self.cmd(["kind", "get", "clusters"]).splitlines():
                raise ValueError("J4 job-owned kind resources survived teardown")
            self.started = False

    def start(
        self,
        args,
        output: Path,
        stack: ExitStack,
        ready,
        timeout,
        stdin=None,
        *,
        stderr_path: Path | None = None,
        deadline_ns: int | None = None,
    ):
        stream = stack.enter_context(output.open("wb"))
        with stderr_path.open("w+b") if stderr_path else TemporaryFile(dir=self.scratch) as stderr:
            try:
                proc = subprocess.Popen(
                    args,
                    cwd=ROOT,
                    env=self.env,
                    stdin=stdin,
                    stdout=stream,
                    stderr=stderr,
                )
                stack.callback(stop_process, proc)

                def check_ready():
                    if (exit_code := proc.poll()) is not None:
                        raise subprocess.CalledProcessError(exit_code, args)
                    return ready()

                result = wait_for(
                    check_ready,
                    min(
                        self.deadline_ns,
                        self.deadline_ns if deadline_ns is None else deadline_ns,
                        time.monotonic_ns() + int(timeout * 1e9),
                    ),
                    "J4 subprocess readiness",
                )
            except (OSError, subprocess.CalledProcessError) as error:
                if isinstance(error, TimeoutError):
                    error = subprocess.TimeoutExpired(args, timeout)
                if isinstance(error, (subprocess.CalledProcessError, subprocess.TimeoutExpired)):
                    stderr.seek(0)
                    error.stderr, error.output = stderr.read(), output.read_bytes()
                raise CommandFailure(args, error, env=self.env) from None
        return proc, result


def stop_process(proc) -> None:
    if proc.stdin:
        proc.stdin.close()
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(2)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(2)


def archive_config_id(archive: Path, tag: str) -> str:
    # The host engine's ImageInspect.Id can be an OCI manifest or index digest.
    # Hash the saved configuration so the seal uses the same identity as CRI.
    with tarfile.open(archive) as image:
        manifest_file = image.extractfile("manifest.json")
        if manifest_file is None:
            raise ValueError("J4 candidate archive has no Docker manifest")
        with manifest_file:
            config_paths = [
                entry["Config"]
                for entry in json.load(manifest_file)
                if tag in (entry.get("RepoTags") or [])
            ]
        if len(config_paths) != 1:
            raise ValueError("J4 candidate archive requires one config for its sealed tag")
        config_file = image.extractfile(config_paths[0])
        if config_file is None:
            raise ValueError("J4 candidate archive has no image config")
        with config_file:
            return "sha256:" + hashlib.file_digest(config_file, "sha256").hexdigest()


def seal_images(host: Host, images: dict, output: Path, prior: Path | None) -> dict:
    if prior:
        host.mark("bootstrap.image-restore")
        for role, spec in images.items():
            archive = prior / "images" / f"{role}.tar.gz"
            if digest(archive) != spec["archive_sha256"]:
                raise ValueError("J4 candidate archive differs from qualification")
            if archive_config_id(archive, spec["tag"]) != spec["id"]:
                raise ValueError("J4 candidate image config differs from qualification")
            host.cmd(["docker", "load", "--input", str(archive)], timeout=240)
            host.loaded.add(spec["tag"])
    else:
        host.mark("bootstrap.image-build")
        runtime, worker = (images[key]["tag"] for key in ("runtime", "worker"))
        base = f"j4-base:{runtime.split(':')[1]}"
        for role, tag in (("runtime", runtime), ("worker", base)):
            host.cmd(
                [
                    "docker",
                    "build",
                    "-f",
                    "deploy/k8s/Dockerfile",
                    "--target",
                    role,
                    "-t",
                    tag,
                    ".",
                ],
                timeout=720,
            )
            host.loaded.add(tag)
        host.cmd(
            [
                "docker",
                "build",
                "-f",
                "deploy/j4/Dockerfile",
                "--build-arg",
                f"WORKER_IMAGE={base}",
                "-t",
                worker,
                ".",
            ],
            timeout=360,
        )
        host.loaded.add(worker)
        host.mark("bootstrap.image-archive")
        (output / "images").mkdir()
        for role, spec in images.items():
            archive = output / "images" / f"{role}.tar.gz"
            pending = host.scratch / f"{role}.tar"
            host.cmd(["docker", "save", "-o", str(pending), spec["tag"]], timeout=180)
            spec["id"] = archive_config_id(pending, spec["tag"])
            with pending.open("rb") as source, gzip.open(archive, "wb", compresslevel=1) as zipped:
                while batch := source.read(1024 * 1024):
                    host.seconds(180)
                    zipped.write(batch)
            pending.unlink()
            spec["archive_sha256"] = digest(archive)
    return images


class Topology:
    def __init__(self, host: Host, overlay: Overlay, out: Path, stack: ExitStack):
        self.host, self.overlay, self.out, self.stack = host, overlay, out, stack
        self.raw = host.raw / overlay.cell
        self.raw.mkdir()
        self.ports = {}
        self.manifests = []
        self.forwards = {}
        self.forward_logs: dict[str, list[Path]] = {}
        # Registered first, so it runs after every forward process has stopped.
        stack.callback(self.retain_forward_logs)
        for role in ROLES:
            path = self.raw / role
            path.mkdir()
            # Each pod mounts only its own segment. The worker runs as GID 0
            # without DAC_OVERRIDE, so it needs group write access as well.
            host.cmd(["sudo", "chgrp", "0" if role == "worker" else "65532", str(path)])
            path.chmod(0o775)

    def kube(self, *args, **options):
        return self.host.kube(*args, ns=self.overlay.namespace, **options)

    def apply(self, manifests):
        self.manifests.extend(manifests)
        write_json(self.out / "overlay.json", self.manifests)
        self.host.apply(manifests)

    def object(self, kind, name, **options):
        return json.loads(self.kube("get", kind, name, "-o", "json", **options))

    def ip(self, role):
        return self.object("pod", role)["status"]["podIP"]

    def service(self, role):
        return self.object("service", role)["spec"]["clusterIP"]

    def ready(self, *roles, timeout: float = 70):
        self.kube(
            "wait",
            "--for=condition=Ready",
            *(f"pod/{r}" for r in roles),
            "--timeout=65s",
            timeout=timeout,
        )

    def exec(self, role, *args, **options):
        return self.kube("exec", "-i", role, "--", *args, **options)

    def forward(self, role, *, deadline_ns: int | None = None):
        if role in self.forwards:
            stop_process(self.forwards.pop(role))
        logs = self.forward_logs.setdefault(role, [])
        path = self.host.scratch / f"{self.overlay.cell}-forward-{role}-{len(logs)}.log"
        logs.append(path)
        pod = "runtime" if role == "private" else role

        def selected_port():
            return re.search(r"Forwarding from 127\.0\.0\.1:(\d+)", path.read_text())

        with ExitStack() as attempt:
            proc, match = self.host.start(
                [
                    "kubectl",
                    "-n",
                    self.overlay.namespace,
                    "port-forward",
                    "--address=127.0.0.1",
                    f"pod/{pod}",
                    f":{MODES[role]}",
                ],
                path,
                attempt,
                selected_port,
                8,
                stderr_path=path.with_suffix(".stderr.log"),
                deadline_ns=deadline_ns,
            )
            self.stack.enter_context(attempt.pop_all())
        with (self.out / f"forward-{role}.log").open("a", encoding="utf-8") as log:
            log.write(match[0] + "\n")
        self.forwards[role] = proc
        self.ports[role] = int(match[1])
        return self.ports[role]

    def retain_forward_logs(self) -> None:
        """Keep every forward's redacted streams; job scratch is deleted at closeout."""
        if not self.forward_logs:
            return
        path = self.out / "forward-logs.json"
        try:
            scan = Scan(environment_values(os.environ))
            forwards = {
                role: [
                    {
                        "start": start,
                        "stdout": forward_log_prefix((log,), scan),
                        "stderr": forward_log_prefix((log.with_suffix(".stderr.log"),), scan),
                    }
                    for start, log in enumerate(logs)
                ]
                for role, logs in self.forward_logs.items()
            }
            write_json(path, {"schema": "j4.forward-logs.v1", "forwards": forwards})
        except Exception as error:
            # Retention must not mask the failure that is unwinding the stack.
            with suppress(Exception):
                write_json(
                    path, {"schema": "j4.forward-logs.v1", "error_type": type(error).__name__}
                )

    def keep_forward(
        self,
        role,
        pace: ForwardPace,
        probe: HealthProbe,
        deadline_ns: int,
        *,
        on_dead: Callable[[], None] | None = None,
    ) -> bool:
        """Revive a dead forward at the paced rate. False means skip this tick's health poll.

        kubectl exits on each refused connection while the role is not yet listening, so every
        wait that polls through a forward restarts it here: no sooner than
        FORWARD_RESTART_INTERVAL_NS after the previous start, at most MAX_FORWARD_RESTARTS
        times, and never past the caller's deadline.
        """
        proc = self.forwards.get(role)
        if proc is not None and proc.poll() is not None:
            pace.pending = True
        if not pace.pending:
            return True
        if on_dead is not None:
            on_dead()
        now = time.monotonic_ns()
        if probe.forward_restarts >= MAX_FORWARD_RESTARTS or now >= deadline_ns:
            return False
        if now < pace.next_ns:
            # Pace the restarts so the budget lasts for the whole window.
            return False
        pace.next_ns = now + FORWARD_RESTART_INTERVAL_NS
        probe.forward_restarts += 1
        try:
            self.forward(role, deadline_ns=deadline_ns)
        except CommandFailure:
            # The failed attempt's streams are retained alongside the other forwards.
            return False
        pace.pending = False
        return True

    def health(self, role, *, timeout: float = 0.2, probe: HealthProbe | None = None):
        _, path = HEALTH_ROLES[role]
        if probe is not None:
            probe.attempts += 1
        try:
            status, body = request(
                self.ports[role],
                path,
                timeout=timeout,
                on_status=probe.status if probe is not None else None,
            )
            return body if status == 200 else None
        except (OSError, http.client.HTTPException, ValueError) as error:
            if probe is not None:
                probe.last_exception = (type(error).__name__, str(error))
            return None

    def http_ready(self, role):
        deadline = min(self.host.deadline_ns, time.monotonic_ns() + 25_000_000_000)
        next_status_poll = 0
        evidence = HealthProbe()
        pace = ForwardPace()

        def check_startup_exit() -> None:
            nonlocal next_status_poll
            now = time.monotonic_ns()
            if not next_status_poll <= now < deadline:
                return
            next_status_poll = now + 1_000_000_000
            try:
                status = self.object(
                    "pod",
                    role,
                    timeout=min(2, (deadline - now) / 1e9),
                ).get("status", {})
            except CommandFailure:
                # A status read is advisory while the application health check is pending.
                return
            for container in status.get("containerStatuses", []):
                if container.get("name") != role:
                    continue
                state = container.get("state", {})
                if state.get("waiting", {}).get("reason") == "CrashLoopBackOff" or (
                    container.get("restartCount", 0) >= 1
                    and ("terminated" in state or "terminated" in container.get("lastState", {}))
                ):
                    raise StartupContainerExited(role)

        def probe():
            if not self.keep_forward(role, pace, evidence, deadline, on_dead=check_startup_exit):
                return None
            remaining = (deadline - time.monotonic_ns()) / 1e9
            if remaining <= 0:
                return None
            if report := self.health(role, timeout=min(1, remaining), probe=evidence):
                return report
            check_startup_exit()
            return None

        try:
            return wait_for(probe, deadline, f"J4 {role} health")
        except TimeoutError:
            raise HealthWaitTimeout(
                role, self.overlay.namespace, tuple(self.forward_logs.get(role, ())), evidence
            ) from None

    def setup_infra(self):
        self.host.mark("overlay.namespace", self.overlay.namespace)
        self.apply(self.overlay.bootstrap())
        self.broker = self.service("kafka")
        self.host.mark("overlay.services-apply")
        self.apply(self.overlay.service_pods(self.broker, LOCK["postgres"], LOCK["kafka"]))
        self.host.mark("overlay.services-ready")
        self.wait_service(
            ("postgres", "kafka"),
            lambda timeout: self.ready(
                "postgres",
                "kafka",
                "stub",
                "wrong-pod",
                "outside",
                "dns-decoy",
                "probe",
                timeout=timeout,
            ),
            budget=70,
            attempt_timeout=70,
        )
        self.host.mark("overlay.postgres-startup")
        self.wait_service(
            ("postgres",),
            lambda timeout: self.exec(
                "postgres", "pg_isready", "-h", "127.0.0.1", "-U", "postgres", timeout=timeout
            ),
            budget=12,
            attempt_timeout=6,
            retry=True,
        )
        self.host.mark("overlay.kafka-startup")
        self.wait_service(
            ("kafka",),
            partial(self.kafka_admin, "list"),
            budget=16,
            attempt_timeout=8,
            retry=True,
        )
        self.host.mark("overlay.kafka-topics")
        self.wait_service(
            ("kafka",),
            partial(self.kafka_admin, "create"),
            budget=12,
            attempt_timeout=12,
        )
        self.host.mark("overlay.services-forward")
        self.wait_service(
            ("postgres",),
            lambda timeout: self.forward(
                "postgres", deadline_ns=time.monotonic_ns() + int(timeout * 1e9)
            ),
            budget=8,
            attempt_timeout=8,
        )
        self.forward("stub")
        self.host.mark("overlay.stub-health")
        self.http_ready("stub")

    def kafka_admin(self, operation: str, timeout: float) -> None:
        # The broker returns its Service address in metadata. The probe already has Kafka access.
        self.exec(
            "probe",
            "python",
            "-c",
            KAFKA_ADMIN,
            operation,
            f"{self.broker}:9092",
            str(int(timeout * 1000)),
            *((TASK, EVENT) if operation == "create" else ()),
            timeout=timeout,
        )

    def wait_service(
        self,
        services: tuple[StartupService, ...],
        operation: Callable[[float], object],
        *,
        budget: float,
        attempt_timeout: float,
        retry: bool = False,
    ) -> None:
        until = min(self.host.deadline_ns, time.monotonic_ns() + int(budget * 1e9))
        attempts: list[StartupAttempt] = []
        command = None
        while (started := time.monotonic_ns()) < until and len(attempts) < MAX_STARTUP_ATTEMPTS:
            try:
                operation(min(attempt_timeout, (until - started) / 1e9))
            except CommandFailure as error:
                command = error
                timed_out = bool(error.details["timeout"] or error.details["exit_code"] == 124)
                if not retry and not timed_out:
                    raise
            except TimeoutError:
                command, timed_out = None, True
            else:
                if time.monotonic_ns() < until:
                    return
                command, timed_out = None, True
            attempts.append(
                {
                    "duration_ms": (time.monotonic_ns() - started) // 1_000_000,
                    "outcome": "timeout" if timed_out else "failed",
                }
            )
            remaining = until - time.monotonic_ns()
            if not retry or remaining <= 0:
                break
            time.sleep(min(0.5, remaining / 1e9))
        raise ServiceStartupTimeout(self.overlay.namespace, services, attempts, command) from None

    def postgres(self, *, readonly: bool):
        import psycopg

        conn = psycopg.connect(
            host="127.0.0.1",
            port=self.ports["postgres"],
            dbname="postgres",
            user="postgres",
            connect_timeout=3,
            autocommit=True,
            options="-c statement_timeout=2000",
        )
        conn.read_only = readonly
        if readonly:
            conn.execute("SET default_transaction_read_only=on")
        return conn

    def seed(self):
        self.host.mark("overlay.migrations")
        migrations = MIGRATIONS + ([B2_MIGRATION] if self.overlay.b2 else [])
        expected = [*range(1, 24), *([25] if self.overlay.b2 else [])]
        if [int(path.name.split("_")[0]) for path in migrations] != expected:
            raise ValueError("J4 intended migration inventory differs from the registered profile")
        # The fresh DB cannot have a persisted engine result yet.
        self.exec(
            "postgres",
            "psql",
            "-X",
            "-q",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "postgres",
            data="\n".join(path.read_text() for path in migrations),
            timeout=45,
        )
        with self.postgres(readonly=False) as conn:
            actual = [
                n
                for (n,) in conn.execute(
                    "SELECT version FROM engine.schema_migrations ORDER BY version"
                ).fetchall()
            ]
            if actual != expected:
                raise ValueError(
                    "J4 deployed migration inventory differs from the selected profile"
                )
            conn.execute(
                "INSERT INTO engine.workflow_definitions "
                "(definition_id, version, definition_hash, graph, "
                "activity_versions, effect_classes) "
                "VALUES (%s, 1, %s, %s::jsonb, %s::jsonb, %s::jsonb)",
                (
                    DEFINITION,
                    "j4.fixture.graph.v1",
                    json.dumps(GRAPH),
                    json.dumps({PROVIDER: "v1", "pure.echo": "v1"}),
                    json.dumps({PROVIDER: "PURE_ACTIVITY", "pure.echo": "PURE_ACTIVITY"}),
                ),
            )
        write_json(
            self.out / "migrations.json",
            {
                "ledger": actual,
                "files": {str(p.relative_to(ROOT)): digest(p) for p in migrations},
            },
        )
        self.snapshot_connection = self.stack.enter_context(self.postgres(readonly=True))

    def snapshot(self) -> dict:
        requested = time.monotonic_ns()
        rows = self.snapshot_connection.execute(
            SNAPSHOT % (B2_ROWS if self.overlay.b2 else "'[]'::jsonb")
        ).fetchone()[0]
        return {"request_ns": requested, "observed_ns": time.monotonic_ns(), "db": rows}

    def start_runtime(self, selection, revision):
        self.host.mark("overlay.runtime-apply")
        desired = self.overlay.runtime(self.service("postgres"), self.broker)
        self.apply([desired])
        self.host.mark("overlay.runtime-ready")
        self.ready("runtime")
        self.host.mark("overlay.runtime-environment")
        running = self.object("pod", "runtime")["spec"]["containers"]
        if (
            len(running) != 1
            or running[0].get("envFrom")
            or running[0].get("env") != desired["spec"]["containers"][0]["env"]
        ):
            raise ValueError("J4 running runtime environment differs from the rendered overlay")
        self.host.mark("overlay.runtime-forward")
        self.forward("runtime")
        self.forward("private")
        self.host.mark("overlay.runtime-health")
        report = self.http_ready("runtime")
        # These fields must be reported by the running J9a relay. The
        # desired PodSpec environment cannot prove which mode was selected.
        relay = selection.confirm_health(
            report, revision, self.image_id("runtime"), self.host.images["runtime"]["id"]
        )
        if (report.get("recorded_activity"), report.get("provider_resilience")) != (
            True,
            self.overlay.b2,
        ):
            raise ValueError("J4 runtime switch did not take effect")
        write_json(self.out / "relay.json", relay)
        self.host.mark("overlay.runtime-routes")
        base = (
            f"/v1/workflows/{self.overlay.workflow_id}/nodes/{PROVIDER}"
            "/iterations/0/provider-attempts"
        )
        statuses = {
            role: {
                route: request(self.ports[role], f"{base}/{route}", {})[0]
                for route in ("reserve", "outcome")
            }
            for role in ("runtime", "private")
        }
        expected_private = 400 if self.overlay.b2 else 404
        if list(statuses["runtime"].values()) != [404, 404] or (
            list(statuses["private"].values()) != [expected_private, expected_private]
        ):
            raise ValueError("J4 private provider route inventory mismatch")
        write_json(self.out / "routes.json", statuses)

    def start_worker(self):
        self.host.mark("overlay.worker-policy")
        manifests = self.overlay.worker(
            self.ip("stub"),
            self.broker,
            self.service("worker-control"),
            self.ip("wrong-pod"),
            self.ip("outside"),
            self.ip("dns-decoy"),
        )
        self.plan = manifests[0]["data"]["probes.json"]
        live = json.loads(self.kube("get", "networkpolicy", "-o", "json"))
        require_calico_policies(self.overlay, live["items"])
        write_json(self.out / "running-policies.json", live["items"])
        self.host.mark("overlay.worker-apply")
        self.apply(manifests)
        self.host.mark("overlay.worker-ready")
        self.ready("worker")
        self.host.mark("overlay.worker-forward")
        self.forward("worker")
        self.host.mark("overlay.worker-health")
        return self.http_ready("worker")

    def image_id(self, role):
        image = self.object("pod", role)["status"]["containerStatuses"][0]["imageID"]
        match = re.search(r"sha256:[0-9a-f]{64}$", image)
        if match is None:
            raise ValueError(f"missing live J4 {role} image ID")
        if "@sha256:" in image and role not in {"postgres", "kafka"}:
            # CRI can return a manifest reference. Compare its actual
            # configuration digest to the one from docker image inspect.
            node = self.host.name + "-control-plane"
            report = json.loads(
                self.host.cmd(
                    ["docker", "exec", node, "crictl", "inspecti", image.split("://")[-1]]
                )
            )
            config = report["status"]["id"]
            if not re.fullmatch(r"sha256:[0-9a-f]{64}", config):
                raise ValueError(f"missing live J4 {role} image config ID")
            return config
        return match[0]

    def verify_worker(self, health):
        self.host.mark("overlay.worker-attestation")
        if (health.get("recorded_activity"), health.get("provider_resilience")) != (
            True,
            self.overlay.b2,
        ):
            raise ValueError("J4 worker switches differ from runtime switches")
        witness = next(
            row["fields"]
            for row in self.traces()["worker"]
            if row["process_session"] == health["process_session"]
            and row["hook"] == "isolation_verified"
        )
        reach = json.loads(
            self.exec(
                "probe",
                "python",
                "-m",
                "deploy.j4.probes",
                "reachable",
                self.ip("stub"),
                data=self.plan,
            )
        )
        decoys = {
            "wrong_port": "stub",
            "wrong_pod": "wrong-pod",
            "outside": "outside",
            "dns": "dns-decoy",
        }
        rows = {key: read_jsonl(self.raw / role / "decoy.jsonl") for key, role in decoys.items()}
        probe_ip, worker_ip = self.ip("probe"), self.ip("worker")
        require_probe_evidence(witness, reach, rows, probe_ip, worker_ip)
        inventory = read_jsonl(self.raw / "stub/inventory.jsonl")
        if not inventory or any(
            r["provider_credentials"] or r["engine_credentials"] for r in inventory
        ):
            raise ValueError("J4 stub credential inventory is absent or nonempty")
        caller = witness["caller"]["inventory"]
        if (
            witness["worker"]["provider_credentials"]
            or caller["provider_credentials"]
            or caller["engine_credentials"]
            or caller["uid"] != 65533
        ):
            raise ValueError("J4 provider credentials present")
        write_json(
            self.out / f"probes-{health['process_session']}.json",
            {
                "inventory": inventory,
                "worker": witness,
                "reachability": reach,
                "decoys": rows,
                "probe_ipv4": probe_ip,
                "worker_ipv4": worker_ip,
            },
        )

    def parity(self):
        self.host.mark("overlay.registry-parity")
        runtime = json.loads(self.exec("runtime", "/runtime", "activity-registry"))
        worker = json.loads(self.exec("worker", "python", "-m", "workers", "activity-registry"))
        if not any(r["name"] == PROVIDER and r["version"] == "v1" for r in worker):
            raise ValueError("J4 worker did not register the fixture")
        worker_file = self.raw / "runtime/worker-registry.json"
        write_json(worker_file, worker)
        check = self.exec(
            "runtime",
            "/runtime",
            "compatibility-check",
            "--namespace",
            self.overlay.namespace,
            "--no-surviving-workers",
            "--worker-registry",
            "/evidence/worker-registry.json",
        )
        write_json(self.out / "parity.json", {"runtime": runtime, "worker": worker, "check": check})

    def start_broker(self):
        self.host.mark("overlay.broker-witness")
        self.broker_file = self.out / "broker.jsonl"
        self.broker_proc, _ = self.host.start(
            [
                "kubectl",
                "-n",
                self.overlay.namespace,
                "exec",
                "-i",
                "probe",
                "--",
                "python",
                "-m",
                "deploy.j4.kafka",
                f"{self.broker}:9092",
            ],
            self.broker_file,
            self.stack,
            lambda: any(r["kind"] == "ready" for r in read_jsonl(self.broker_file)),
            12,
            stdin=subprocess.PIPE,
        )

    def traces(self):
        return {
            "worker": read_jsonl(self.raw / "worker/worker.jsonl"),
            "stub": read_jsonl(self.raw / "stub/stub.jsonl"),
            "scheduler": read_jsonl(self.raw / "runtime/scheduler.jsonl"),
            "broker": read_jsonl(self.out / "broker.jsonl"),
        }
