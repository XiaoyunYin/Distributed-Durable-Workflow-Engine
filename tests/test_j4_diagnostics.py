"""Exercise the hosted stop paths without starting a cluster."""

import hashlib
import io
import json
import subprocess
import sys
import tarfile
import threading
import time
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, HTTPServer
from math import ceil
from types import SimpleNamespace

import pytest
from kafka import admin as kafka_admin_module
from kafka.errors import RequestTimedOutError
from kafka.protocol.admin import CreateTopicsResponse

from deploy.j4 import campaign, diagnostics
from deploy.j4 import cells as cells_module
from deploy.j4 import host as host_module
from deploy.j4.cells import CELL_SETUP_SECONDS, Cell
from deploy.j4.diagnostics import (
    FORWARD_RESTART_INTERVAL_NS,
    MAX_FORWARD_RESTARTS,
    REDACTED,
    CommandFailure,
    HealthWaitTimeout,
    ServiceStartupTimeout,
    StartupContainerExited,
    redact_argv,
)
from deploy.j4.evidence import BOOTSTRAP, CELL, SECOND, registered_plan, seal, verify_index
from deploy.j4.host import Host, Topology, archive_config_id, seal_images
from deploy.j4.kafka_admin import KAFKA_ADMIN
from deploy.j4.overlay import Overlay
from deploy.j4.relay_preflight import RelaySelection
from scripts.dur053_k6_b_evidence import Evidence

NS = "j4-c0-1"
PIN = "sha256:" + "a" * 64
WORKER_ID = "sha256:" + "b" * 64
ARGV = ["kubectl", "-n", NS, "exec", "-i", "probe", "--", "python", "secret_abcdefghij"]


@pytest.fixture
def host(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    images = {
        role: {"tag": f"j4-{role}:sealed", "id": value}
        for role, value in (("runtime", PIN), ("worker", WORKER_ID))
    }
    return Host(tmp_path, raw, "j4-101-1", images, time.monotonic_ns() + 30 * SECOND)


@pytest.mark.parametrize("phase", ("bootstrap", "overlay", "cell"))
def test_each_controller_phase_retains_failed_command(monkeypatch, tmp_path, host, phase):
    out = tmp_path / "evidence"
    selection = RelaySelection()
    expected = {
        "bootstrap": "bootstrap.image-build",
        "overlay": "overlay.namespace",
        "cell": "cell.worker-identity",
    }[phase]

    def fail(args, **_):
        return subprocess.CompletedProcess(
            args, int(args[0] != "sudo"), "safe stdout", "safe stderr"
        )

    monkeypatch.setattr(subprocess, "run", fail)
    if phase == "bootstrap":
        with pytest.raises(CommandFailure), host.failure_guard(out):
            seal_images(host, host.images, out, None)
        argv = [
            "docker",
            "build",
            "-f",
            "deploy/k8s/Dockerfile",
            "--target",
            "runtime",
            "-t",
            "j4-runtime:sealed",
            ".",
        ]
    elif phase == "overlay":
        overlay = Overlay(
            NS, NS, "C0", "j4-cell", "j4-runtime:sealed", "j4-worker:sealed", selection
        )
        cell = out / NS
        cell.mkdir(parents=True)
        with ExitStack() as stack:
            topology = Topology(host, overlay, cell, stack)
            with pytest.raises(CommandFailure), host.failure_guard(out):
                topology.setup_infra()
        argv = ["kubectl", "apply", "-f", "-"]
    else:

        class PrepareOnly(Topology):
            def __init__(self, host, overlay, out, stack):
                self.host, self.overlay, self.out = host, overlay, out

            def traces(self):
                return {}

        monkeypatch.setattr(campaign, "Topology", PrepareOnly)
        monkeypatch.setattr(campaign.Cell, "run_case", lambda self, *_: self.worker_identity())
        monkeypatch.setattr(campaign, "runner_inventory", lambda _: {})
        monkeypatch.setattr(campaign, "require_runner_capacity", lambda *_: None)
        monkeypatch.setattr(Host, "require_cell_cpu", lambda self: {})

        def reset(self, ns):
            assert ns == NS and (out / "stage-failure.json").exists()

        monkeypatch.setattr(Host, "remove_namespace", reset)
        record = {"source_revision": "a" * 40, "cells": registered_plan("qualification")}
        status, _ = campaign.run_cells(host, out, record, selection, time.monotonic(), {})
        assert status == "invalid"
        argv = ["kubectl", "-n", NS, "get", "pod", "worker", "-o", "json"]
    report = json.loads((out / "stage-failure.json").read_bytes())
    assert report["stage"] == expected
    assert report["argv"] == argv
    assert report["exit_code"] == 1 and report["timeout"] is False
    assert report["stderr_tail"] == "safe stderr"
    assert report["stdout_tail"] == "safe stdout"
    assert not (out / "cluster-state.json").exists()


@pytest.mark.parametrize(
    ("stage", "argv"),
    (
        (
            "bootstrap.calico-rollout",
            [
                "kubectl",
                "-n",
                "kube-system",
                "rollout",
                "status",
                "ds/calico-node",
                "--timeout=240s",
            ],
        ),
        (
            "bootstrap.calico-attestation",
            ["kubectl", "-n", "kube-system", "get", "ds/calico-node", "-o", "json"],
        ),
        (None, None),
    ),
)
def test_bootstrap_distinguishes_calico_failures_and_seals_node_allocatable(
    monkeypatch,
    tmp_path,
    host,
    stage,
    argv,
):
    out = tmp_path / "evidence"
    monkeypatch.setitem(sys.modules, "yaml", SimpleNamespace(safe_load_all=lambda _: []))
    monkeypatch.setitem(
        sys.modules,
        "dur053_k3",
        SimpleNamespace(
            download=lambda *_: b"fixture",
            configure_calico=lambda *_: None,
            lock_addon_images=lambda *_: set(),
        ),
    )
    monkeypatch.setattr(Host, "load_node_images", lambda *_: None)
    monkeypatch.setattr(host_module, "require_calico_ready", lambda *_: None)
    secret = "opaque-node-evidence-token"
    monkeypatch.setitem(host.env, "TEST_TOKEN", secret)

    def run(args, **_):
        code = int(args == argv)
        stdout = "{}"
        if args[:3] == ["kubectl", "get", "nodes"]:
            stdout = json.dumps(
                {
                    "items": [
                        {
                            "status": {
                                "nodeInfo": {},
                                "allocatable": {"cpu": "4", "memory": secret, "pods": "0" * 65},
                            }
                        }
                    ]
                }
            )
        return subprocess.CompletedProcess(
            args,
            code,
            stdout,
            "failed Calico call" if code else "",
        )

    monkeypatch.setattr(subprocess, "run", run)
    if stage:
        with pytest.raises(CommandFailure), host.failure_guard(out):
            host.bootstrap(out)
        report = json.loads((out / "stage-failure.json").read_bytes())
        assert report["stage"] == stage
        assert report["argv"] == argv
        assert not (out / "infrastructure.json").exists()
    else:
        host.bootstrap(out)
        evidence = json.loads((out / "infrastructure.json").read_bytes())
        assert evidence["node_allocatable"] == {"cpu": "4", "memory": REDACTED}


@pytest.mark.parametrize("allocatable", ("3.7", "3699000u"))
def test_cell_cpu_preflight_uses_live_requests_before_topology_creation(
    monkeypatch,
    tmp_path,
    host,
    allocatable,
):
    out = tmp_path / "evidence"
    pods = [
        {
            "status": {"phase": "Running"},
            "spec": {
                "containers": [{"resources": {"limits": {"cpu": "900m"}}}],
            },
        },
        {
            "metadata": {"deletionTimestamp": "2026-11-30T11:07:18Z"},
            "status": {"phase": "Running"},
            "spec": {
                "containers": [{"resources": {"requests": {"cpu": "50m"}}}],
            },
        },
        {
            "status": {"phase": "Pending"},
            "spec": {
                "containers": [{"resources": {"requests": {"cpu": "250m"}}}],
                "initContainers": [
                    {"restartPolicy": "Always", "resources": {"requests": {"cpu": "25m"}}},
                    {"resources": {"requests": {"cpu": "500m"}}},
                ],
                "overhead": {"cpu": "25m"},
            },
        },
        {
            "status": {"phase": "Succeeded"},
            "spec": {
                "containers": [{"resources": {"requests": {"cpu": "5"}}}],
            },
        },
        {
            "status": {"phase": "Failed"},
            "spec": {
                "containers": [{"resources": {"requests": {"cpu": "5"}}}],
            },
        },
    ]
    commands = []

    def run(args, **_):
        commands.append(args)
        if args == ["kubectl", "get", "nodes", "-o", "json"]:
            items = [{"status": {"allocatable": {"cpu": allocatable}}}]
        else:
            assert args == ["kubectl", "get", "pods", "-A", "-o", "json"]
            items = pods
        return subprocess.CompletedProcess(args, 0, json.dumps({"items": items}), "")

    monkeypatch.setattr(subprocess, "run", run)
    if allocatable == "3.7":
        assert host.require_cell_cpu() == {
            "allocatable_millicores": 3700,
            "existing_requests_millicores": 1500,
            "cell_requests_millicores": 1950,
            "replacement_millicores": 250,
            "required_millicores": 2200,
            "available_millicores": 2200,
        }
    else:
        monkeypatch.setattr(campaign, "runner_inventory", lambda _: {"cpus": 4})
        monkeypatch.setattr(campaign, "require_runner_capacity", lambda *_: None)
        monkeypatch.setattr(Host, "remove_namespace", lambda *_: None)
        monkeypatch.setattr(campaign, "Topology", lambda *_: pytest.fail("overlay applied"))
        record = {"source_revision": "a" * 40, "cells": registered_plan("qualification")}
        status, _ = campaign.run_cells(host, out, record, RelaySelection(), time.monotonic(), {})
        assert status == "invalid" and record["cells"][0]["cleanup"] == "pass"
        report = json.loads((out / "stage-failure.json").read_bytes())
        assert report["stage"] == "cell.cpu-preflight"
        assert report["reason"] == "J4_CELL_CPU_UNSCHEDULABLE"
        assert report["cpu_preflight"]["required_millicores"] == 2200
        assert report["cpu_preflight"]["available_millicores"] == 2199
        assert "required 2200m, available 2199m" in record["cells"][0]["error"]
    assert len(commands) == 2


def test_services_ready_timeout_retains_pending_pod_scheduling(monkeypatch, tmp_path, host):
    out = tmp_path / "evidence"
    secret = "scheduler-private-token"
    message = "0/1 nodes are available: 1 Insufficient cpu."
    pods = [
        {
            "metadata": {"name": name},
            "spec": {"containers": [{"env": [{"name": "API_KEY", "value": secret}]}]},
            "status": {
                "phase": phase,
                "conditions": [
                    {"type": "Ready", "reason": "ContainersNotReady"},
                    {
                        "type": "PodScheduled",
                        "reason": "Unschedulable",
                        "message": f"{message} {secret}",
                    },
                ],
            },
        }
        for name, phase in (("dns-decoy", "Pending"), ("probe", "Pending"), ("stub", "Running"))
    ]

    def run(args, **_):
        if args[:2] == ["sudo", "chgrp"]:
            return subprocess.CompletedProcess(args, 0, "", "")
        assert args[:3] == ["kubectl", "-n", NS]
        if args[3] == "wait":
            return subprocess.CompletedProcess(
                args,
                1,
                "",
                "timed out waiting for the condition on pods/probe\n",
            )
        if args[3] == "logs":
            assert args[4:] == [args[4], "-c", args[4], "--tail=40"]
            return subprocess.CompletedProcess(args, 0, f"{args[4]} still starting", "")
        if args[3:5] == ["get", "pod"]:
            return subprocess.CompletedProcess(args, 0, "{}", "")
        assert args[3:] == ["get", "pods", "--field-selector=status.phase=Pending", "-o", "json"]
        return subprocess.CompletedProcess(args, 0, json.dumps({"items": pods}), "")

    monkeypatch.setattr(host, "env", {"PYTHONDONTWRITEBYTECODE": "1"})
    monkeypatch.setattr(subprocess, "run", run)
    overlay = Overlay(
        NS, NS, "C0", "j4-cell", "j4-runtime:sealed", "j4-worker:sealed", RelaySelection()
    )
    with ExitStack() as stack:
        topology = Topology(host, overlay, out, stack)
        monkeypatch.setattr(topology, "apply", lambda _: None)
        monkeypatch.setattr(topology, "service", lambda _: "10.96.0.6")
        with pytest.raises(ServiceStartupTimeout), host.failure_guard(out):
            topology.setup_infra()

    raw = (out / "stage-failure.json").read_bytes()
    assert secret.encode() not in raw
    report = json.loads(raw)
    assert report["stage"] == "overlay.services-ready" and report["timeout"] is True
    assert report["pending_scheduling"]["pods"] == [
        {"name": role, "reason": "Unschedulable", "message": f"{message} {REDACTED}"}
        for role in ("dns-decoy", "probe")
    ]
    assert report["service_startup"]["attempts"][0]["outcome"] == "timeout"
    assert {
        role: result["stdout_tail"] for role, result in report["service_startup"]["logs"].items()
    } == {"kafka": "kafka still starting", "postgres": "postgres still starting"}


@pytest.fixture
def startup_clock(monkeypatch, host):
    now = 0

    def advance(seconds):
        nonlocal now
        now += round(seconds * SECOND)

    monkeypatch.setattr(
        host_module, "time", SimpleNamespace(monotonic_ns=lambda: now, sleep=advance)
    )
    host.deadline_ns = 100 * SECOND
    return advance


def test_startup_retries_slow_kafka_from_probe_then_creates_topics_once(
    monkeypatch, tmp_path, host, startup_clock
):
    overlay = Overlay(
        NS, NS, "C0", "j4-cell", "j4-runtime:sealed", "j4-worker:sealed", RelaySelection()
    )
    calls = []

    def run(args, **options):
        if args[:2] == ["sudo", "chgrp"]:
            return subprocess.CompletedProcess(args, 0, "", "")
        if args[3] == "wait":
            return subprocess.CompletedProcess(args, 0, "", "")
        if args[5] == "postgres":
            assert args[7:] == ["pg_isready", "-h", "127.0.0.1", "-U", "postgres"]
            return subprocess.CompletedProcess(args, 0, "", "")
        assert args[3:10] == ["exec", "-i", "probe", "--", "python", "-c", KAFKA_ADMIN]
        operation, address, budget, *topics = args[10:]
        assert address == "10.96.0.6:9092"
        calls.append((operation, topics, int(budget)))
        if len(calls) == 1:
            startup_clock(7)
            return subprocess.CompletedProcess(args, 124, "", "")
        startup_clock(min(7, options["timeout"]))
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(subprocess, "run", run)
    with ExitStack() as stack:
        topology = Topology(host, overlay, tmp_path, stack)
        monkeypatch.setattr(topology, "apply", lambda _: None)
        monkeypatch.setattr(topology, "service", lambda _: "10.96.0.6")
        monkeypatch.setattr(topology, "forward", lambda *_, **__: None)
        monkeypatch.setattr(topology, "http_ready", lambda _: None)
        topology.setup_infra()
    assert calls == [
        ("list", [], 8000),
        ("list", [], 8000),
        ("create", [host_module.TASK, host_module.EVENT], 12000),
    ]


@pytest.mark.parametrize("timed_out", (False, True))
def test_kafka_admin_payload_checks_topic_acknowledgments_and_closes(
    monkeypatch, capsys, timed_out
):
    topics = [host_module.TASK, host_module.EVENT]
    calls = []

    class Admin:
        def __init__(self, *, bootstrap_servers, request_timeout_ms):
            assert bootstrap_servers == ["10.96.0.6:9092"] and request_timeout_ms == 6000

        def create_topics(self, requested, *, timeout_ms):
            assert timeout_ms == 5750
            calls.extend(
                (topic.name, topic.num_partitions, topic.replication_factor) for topic in requested
            )
            if timed_out:
                raise RequestTimedOutError
            return CreateTopicsResponse[3](0, [(topic, 0, None) for topic in topics])

        def close(self):
            calls.append("closed")

    monkeypatch.setattr(kafka_admin_module, "KafkaAdminClient", Admin)
    monkeypatch.setattr(sys, "argv", ["-c", "create", "10.96.0.6:9092", "12000", *topics])
    program = compile(KAFKA_ADMIN, "<kafka-admin>", "exec")
    if timed_out:
        with pytest.raises(SystemExit) as stop:
            exec(program, {})
        assert stop.value.code == 124
        assert capsys.readouterr().err == "RequestTimedOutError\n"
    else:
        exec(program, {})
    assert calls == [(topics[0], 1, 1), (topics[1], 1, 1), "closed"]


@pytest.mark.parametrize(
    ("role", "stage", "budget", "attempt_timeout"),
    (
        ("kafka", "overlay.kafka-startup", 16, 8),
        ("postgres", "overlay.postgres-startup", 12, 6),
        ("kafka", "overlay.kafka-topics", 12, 12),
    ),
)
def test_service_startup_timeout_retains_attempt_timings_and_ready_container_tail(
    monkeypatch, tmp_path, host, startup_clock, role, stage, budget, attempt_timeout
):
    overlay = Overlay(
        NS, NS, "C0", "j4-cell", "j4-runtime:sealed", "j4-worker:sealed", RelaySelection()
    )
    retry = stage != "overlay.kafka-topics"
    secret = "service-private-secret"
    pod = {
        "spec": {"containers": [{"env": [{"name": "API_KEY", "value": secret}]}]},
        "status": {"conditions": [{"type": "Ready", "status": "True"}]},
    }
    calls = []

    def run(args, **options):
        if args[:2] == ["sudo", "chgrp"]:
            return subprocess.CompletedProcess(args, 0, "", "")
        assert args[:3] == ["kubectl", "-n", NS]
        if args[3] == "get":
            assert args[4:] == ["pod", role, "-o", "json"]
            return subprocess.CompletedProcess(args, 0, json.dumps(pod), "")
        if args[3] == "logs":
            assert args[4:] == [role, "-c", role, "--tail=40"]
            lines = [f"log-{n:02} " + "x" * 300 for n in range(45)]
            return subprocess.CompletedProcess(args, 0, "\n".join([*lines, secret]), "")
        assert args[3] == "exec"
        timeout = options["timeout"]
        calls.append(timeout)
        startup_clock(timeout)
        if retry and len(calls) == 1:
            return subprocess.CompletedProcess(args, 1, "", "not ready")
        if not retry:
            return subprocess.CompletedProcess(args, 124, "", "")
        raise subprocess.TimeoutExpired(args, timeout)

    monkeypatch.setattr(subprocess, "run", run)
    host.mark(stage, NS)
    with ExitStack() as stack:
        topology = Topology(host, overlay, tmp_path, stack)
        with pytest.raises(ServiceStartupTimeout), host.failure_guard(tmp_path):
            topology.wait_service(
                (role,),
                lambda timeout: topology.exec(role, "startup-test", timeout=timeout),
                budget=budget,
                attempt_timeout=attempt_timeout,
                retry=retry,
            )
    evidence = (tmp_path / "stage-failure.json").read_bytes()
    assert secret.encode() not in evidence
    report = json.loads(evidence)
    assert report["stage"] == stage and report["timeout"] is True
    startup = report["service_startup"]
    assert calls == ([attempt_timeout, budget - attempt_timeout - 0.5] if retry else [budget])
    assert startup["attempts"] == (
        [
            {"duration_ms": attempt_timeout * 1000, "outcome": "failed"},
            {"duration_ms": (budget - attempt_timeout) * 1000 - 500, "outcome": "timeout"},
        ]
        if retry
        else [{"duration_ms": budget * 1000, "outcome": "timeout"}]
    )
    assert startup["logs"].keys() == {role}
    tail = startup["logs"][role]["stdout_tail"]
    assert len(tail.encode()) == 8192 and len(tail.splitlines()) <= 40
    assert "log-00" not in tail and "log-44" in tail and tail.endswith(REDACTED)


def test_cell_setup_reserves_registered_observation_windows():
    submit = 3
    # C2 can republish up to 2 s after terminal and observe 30 s after its 5 s disposition.
    core = submit + 90 + 2 + 5 + 30
    # B4's fourth timeout precedes terminal. The second republish can take place at L+3 s.
    b4 = ceil(submit + 120 + 16.039 + 0.750 + 18 + 3 + 5 + 5)
    reconciliation = 10
    assert BOOTSTRAP == 1500
    assert (core, b4) == (130, 171)
    assert CELL - CELL_SETUP_SECONDS - max(core, b4) - reconciliation == 9


@pytest.mark.parametrize("setup_seconds", (109, 110))
def test_cell_setup_deadline_is_enforced_before_submission(host, startup_clock, setup_seconds):
    host.deadline_ns = CELL * SECOND

    def prepare(*_):
        assert host.deadline_ns == CELL_SETUP_SECONDS * SECOND
        startup_clock(setup_seconds)
        return {}, None

    submitted = []
    cell = SimpleNamespace(
        arm="C0",
        host=host,
        prepare=prepare,
        submit=lambda: submitted.append(host.deadline_ns),
        finish=lambda: "reconciled",
    )
    if setup_seconds == CELL_SETUP_SECONDS:
        with pytest.raises(TimeoutError):
            Cell.run_case(cell, None, None)
        assert not submitted
    else:
        assert Cell.run_case(cell, None, None) == "reconciled"
        assert submitted == [CELL * SECOND]
    assert host.deadline_ns == CELL * SECOND


def test_timeout_redacts_exec_flag_stdin_env_and_credentials(monkeypatch, tmp_path, host):
    out = tmp_path / "evidence"
    flag, stdin, env, scram = (
        "arbitrary flag contents",
        "opaque stdin fixture",
        "opaque env value",
        "SCRAM-SHA-256$4096:fixture",
    )
    jwt = "eyJ" + "a" * 15 + "." + "b" * 15 + "." + "c" * 15
    args = [*ARGV[:3], "--token", flag, f"--password={flag}", *ARGV[3:]]
    body = json.dumps({"payload": stdin})

    def fail(argv, **kwargs):
        assert kwargs["input"] == body
        assert kwargs["env"]["TEST_J4_SECRET"] == env
        echoes = "\n".join([flag, body, stdin, env, ARGV[-1], scram, jwt, "late diagnostic"])
        raise subprocess.TimeoutExpired(
            argv,
            2,
            output=("a" * 5000 + "\n" + echoes).encode(),
            stderr=echoes.encode(),
        )

    monkeypatch.setattr(subprocess, "run", fail)
    host.mark("overlay.worker-attestation", NS)
    with pytest.raises(CommandFailure), host.failure_guard(out):
        host.cmd(args, data=body, env={"TEST_J4_SECRET": env})
    path = out / "stage-failure.json"
    saved = path.read_text()
    report = json.loads(saved)
    assert report["argv"] == [
        *ARGV[:3],
        "--token",
        REDACTED,
        "--password=" + REDACTED,
        *ARGV[3:7],
        REDACTED,
        REDACTED,
    ]
    assert report["stage"] == "overlay.worker-attestation"
    assert report["exit_code"] is None and report["timeout"] is True
    assert len(report["stdout_tail"].encode()) == 4096
    assert report["stdout_tail"].endswith("late diagnostic")
    assert report["stderr_tail"].endswith("late diagnostic")
    assert all(secret not in saved for secret in (flag, stdin, env, ARGV[-1], scram, jwt))
    assert redact_argv(["kubectl", "patch", "pod", "-p", stdin])[0][-1] == REDACTED
    assert redact_argv(["docker", "build", f"--build-arg=TOKEN={flag}"])[0][-1] == (
        "--build-arg=" + REDACTED
    )


@pytest.mark.parametrize("inherit_env", (False, True))
def test_environment_scan_keeps_public_values_and_redacts_credentials(monkeypatch, inherit_env):
    public_env = {
        "GOMAXPROCS": "2",
        "PYTHONDONTWRITEBYTECODE": "1",
        "CI": "true",
        "ImageOS": "ubuntu24",
        "MOUNT_ROOT": "/opt/actions/working-directory",
        "WINDOWS_ROOT": r"D:\actions\working-directory",
        "RELATIVE_ROOT": "../actions/working-directory",
        "GITHUB_SHA": "public-source-revision",
    }
    secret_env = {
        "GH_TOKEN": "gh-fixture",
        "GITHUB_TOKEN": "github-fixture",
        "api_key": "abc",
        "POSTGRES_DSN": "postgresql://fixture:db%40pw@postgres/db",
        "DATABASE_DSN": "host=postgres password='db two' dbname=fixture",
        "UNCLASSIFIED": "opaque-credential-123456",
        "KEY_FILE": "/opt/actions/private-key-file",
    }
    environment = public_env | secret_env
    public = list(public_env.values())
    secrets = [*secret_env.values(), "db@pw", "db%40pw", "db two"]
    if inherit_env:
        monkeypatch.setattr(diagnostics, "os", SimpleNamespace(environ=environment))
    args = ["kubectl", "get", "pod", *public, *secrets]
    output = "\n".join([*public, *secrets, "process exited with status 1"])
    failure = CommandFailure(
        args,
        subprocess.CalledProcessError(1, args, output=output, stderr=output),
        env=None if inherit_env else environment,
    )
    assert failure.details["argv"] == [*args[:3], *public, *([REDACTED] * len(secrets))]
    for stream in ("stdout_tail", "stderr_tail"):
        tail = failure.details[stream]
        assert tail.splitlines()[: len(public)] == public
        assert tail.endswith("process exited with status 1")
        assert all(secret not in tail for secret in secrets)


def test_streaming_kubectl_failure_retains_stderr(monkeypatch, tmp_path, host):
    out = tmp_path / "evidence"
    host.mark("overlay.broker-witness", NS)

    def start(args, **kwargs):
        assert args == ARGV
        kwargs["stderr"].write(b"container is waiting\n")
        kwargs["stderr"].flush()
        return SimpleNamespace(stdin=None, poll=lambda: 1)

    monkeypatch.setattr(subprocess, "Popen", start)
    with pytest.raises(CommandFailure), ExitStack() as stack, host.failure_guard(out):
        host.start(ARGV, tmp_path / "stream", stack, lambda: False, 1)
    report = json.loads((out / "stage-failure.json").read_bytes())
    assert report["stage"] == "overlay.broker-witness"
    assert report["argv"] == [*ARGV[:-2], REDACTED, REDACTED]
    assert report["stderr_tail"] == "container is waiting\n"
    assert report["exit_code"] == 1


@pytest.mark.parametrize(
    ("role", "stage", "status"),
    (
        (
            "stub",
            "bootstrap.journal-stub-health",
            {"restartCount": 0, "state": {"waiting": {"reason": "CrashLoopBackOff"}}},
        ),
        (
            "runtime",
            "overlay.runtime-health",
            {"restartCount": 1, "state": {"terminated": {"exitCode": 1}}},
        ),
        (
            "worker",
            "overlay.worker-health",
            {
                "restartCount": 1,
                "state": {"running": {}},
                "lastState": {"terminated": {"exitCode": 1}},
            },
        ),
    ),
)
def test_health_wait_retains_early_exit_and_pod_logs(
    monkeypatch, tmp_path, host, role, stage, status
):
    out = tmp_path / "evidence"
    journal = role == "stub"
    namespace = "j4-journal" if journal else NS
    overlay = Overlay(
        namespace,
        namespace,
        "C0",
        "j4-health",
        "j4-runtime:sealed",
        "j4-worker:sealed",
        RelaySelection(),
    )
    host.started = True
    pod = {
        "kind": "Pod",
        "metadata": {"name": role},
        "spec": {"containers": [{"name": role}]},
        "status": {
            "conditions": [{"type": "Ready", "status": "True" if role == "worker" else "False"}],
            "containerStatuses": [{"name": role, **status}],
        },
    }
    status_reads = 0

    def run(args, **kwargs):
        nonlocal status_reads
        stdout = ""
        if args[0] == "sudo" or args[1] == "apply" or args[3:4] == ["wait"]:
            pass
        elif args[:2] == ["docker", "ps"]:
            assert (out / "stage-failure.json").is_file()
            stdout = "kind-first\n"
        elif args[:2] == ["docker", "exec"]:
            assert args[3:] == ["crictl", "images", "--digests"]
        elif args[1:3] in (["delete", "ns"], ["get", "ns"]):
            assert (out / "cluster-state.json").is_file()
        elif args[3:5] == ["get", "service"]:
            stdout = '{"spec": {"clusterIP": "10.96.0.3"}}'
        elif args[3:5] == ["get", "pod"]:
            assert args[2] == namespace and args[5] == role and kwargs["timeout"] <= 2
            status_reads += 1
            stdout = json.dumps(pod)
        elif args[3:5] == ["get", "pods,events"]:
            stdout = json.dumps({"items": [pod] if args[2] == namespace else []})
        elif args[3:5] == ["logs", role]:
            stdout = "startup failure\n" if "--previous" in args else "current log\n"
        else:
            pytest.fail(f"unexpected command {args}")
        return subprocess.CompletedProcess(args, 0, stdout, "")

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(Topology, "health", lambda *_, **__: None)

    def dead_forward(topology, role, **options):
        assert not options, "a pod startup exit should stop the wait before a rebind"
        topology.forwards[role] = SimpleNamespace(poll=lambda: 1)
        return 8080

    monkeypatch.setattr(Topology, "forward", dead_forward)
    reason = f"J4_{role.upper()}_EXITED"
    out.mkdir()
    if journal:
        with pytest.raises(StartupContainerExited, match=reason):
            campaign.verify_stub_reopen(host, overlay, out / "journal-reopen")
    else:
        with pytest.raises(StartupContainerExited, match=reason), ExitStack() as stack:
            topology = Topology(host, overlay, out, stack)
            topology.forward(role)
            host.mark(stage, namespace)
            with host.failure_guard(out):
                topology.http_ready(role)
    seal(out)
    verify_index(out)
    assert status_reads == 1
    report = json.loads((out / "stage-failure.json").read_bytes())
    assert report["stage"] == stage and report["reason"] == reason
    assert report["timeout"] is False
    logs = json.loads((out / "cluster-state.json").read_bytes())["container_logs"]
    assert [(log["pod"], log["previous"], log["stdout_tail"]) for log in logs] == [
        (role, False, "current log\n"),
        (role, True, "startup failure\n"),
    ]


def test_health_wait_allows_initial_termination_before_restart_is_observed(monkeypatch, host):
    topology = Topology.__new__(Topology)
    topology.host = host
    topology.forwards = {}
    health = iter([None, {"status": "ok"}])
    monkeypatch.setattr(topology, "health", lambda *_, **__: next(health))

    def pod(*args, **_):
        assert args == ("pod", "stub")
        return {
            "status": {
                "containerStatuses": [
                    {"name": "stub", "restartCount": 0, "state": {"terminated": {"exitCode": 1}}},
                ],
            },
        }

    monkeypatch.setattr(topology, "object", pod)
    assert topology.http_ready("stub") == {"status": "ok"}


def test_forward_health_accepts_a_300_millisecond_response(host):
    class DelayedHealth(BaseHTTPRequestHandler):
        def do_GET(self):
            assert self.path == "/readyz"
            time.sleep(0.3)
            body = b'{"status":"ok"}'
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with HTTPServer(("127.0.0.1", 0), DelayedHealth) as server:
        server.timeout = 2
        thread = threading.Thread(target=server.handle_request)
        thread.start()
        try:
            topology = Topology.__new__(Topology)
            topology.host = host
            topology.ports = {"stub": server.server_port}
            topology.forwards = {}
            assert topology.http_ready("stub") == {"status": "ok"}
        finally:
            thread.join(3)


def test_recovery_health_keeps_the_short_poll_timeout(monkeypatch):
    topology = Topology.__new__(Topology)
    topology.ports = {"worker": 12345}

    def request(port, path, *, timeout, on_status):
        assert (port, path, timeout, on_status) == (12345, "/healthz", 0.2, None)
        return 200, {"status": "ok"}

    monkeypatch.setattr(host_module, "request", request)
    assert topology.health("worker") == {"status": "ok"}


def test_forward_log_reports_truncation_without_retaining_a_partial_line(tmp_path, monkeypatch):
    monkeypatch.setattr(diagnostics, "FORWARD_LOG_BYTES", 20)
    first, second = tmp_path / "first.log", tmp_path / "second.log"
    first.write_bytes(b"first\n")
    second.write_bytes(b"second\ncredential-line")
    assert diagnostics.forward_log_prefix((first, second), diagnostics.Scan()) == {
        "text": "first\nsecond",
        "truncated": True,
        "error_type": None,
    }


def test_loopback_self_check_rejects_extra_fields():
    result = {
        "exit_code": 0,
        "error_type": None,
        "stdout": '{"http_status": 200, "unexpected": "must not be retained"}',
    }
    assert diagnostics.self_check_result(result, diagnostics.Scan()) == {
        "http_status": None,
        "error_type": "InvalidDiagnosticResult",
        "message": "",
    }


@pytest.mark.parametrize("target", ("pod", "namespace", "gone"))
def test_delete_wait_timeout_retains_terminating_state_and_logs(
    monkeypatch,
    tmp_path,
    host,
    target,
):
    out = tmp_path / "evidence"
    namespace = "j4-journal"
    secret = "pod-only-credential"
    pod = {
        "metadata": {
            "name": "stub",
            "deletionTimestamp": "2026-11-30T03:50:33Z",
            "deletionGracePeriodSeconds": 30,
        },
        "spec": {
            "containers": [
                {
                    "name": "stub",
                    "env": [{"name": "API_KEY", "value": secret}],
                }
            ]
        },
        "status": {
            "containerStatuses": [
                {
                    "name": "stub",
                    "restartCount": 1,
                    "state": {
                        "terminated": {"exitCode": 137, "reason": "Error", "message": secret}
                    },
                    "lastState": {"running": {"startedAt": "2026-11-30T03:50:03Z"}},
                }
            ]
        },
    }
    commands = []

    def run(args, *, timeout, **_):
        commands.append(args)
        if args[1:3] == ["delete", "ns"]:
            raise subprocess.TimeoutExpired(args, timeout, output=b"namespace deleted")
        if args[3:5] == ["delete", "pod"]:
            return subprocess.CompletedProcess(
                args,
                1,
                'pod "stub" deleted\n',
                "error: timed out waiting for the condition on pods/stub\n",
            )
        assert args[:3] == ["kubectl", "-n", namespace]
        assert 0 < timeout <= 5
        if args[3] == "get":
            assert "--ignore-not-found=true" in args
            stdout = (
                json.dumps({"items": [pod]})
                if target == "namespace"
                else ""
                if target == "gone"
                else json.dumps(pod)
            )
        else:
            assert args[3:8] == ["logs", "stub", "-c", "stub", "--tail=100"]
            stdout = f"{'x' * 5000} last log line {secret}\n"
        return subprocess.CompletedProcess(args, 0, stdout, "")

    monkeypatch.setattr(subprocess, "run", run)
    stage = "cell.namespace-reset" if target == "namespace" else "bootstrap.journal-stub-delete"
    host.mark(stage, namespace)
    with pytest.raises(CommandFailure), host.failure_guard(out):
        if target == "namespace":
            host.remove_namespace(namespace)
        else:
            host.kube("delete", "pod", "stub", "--wait=true", "--timeout=30s", ns=namespace)
    seal(out)
    verify_index(out)
    raw = (out / "stage-failure.json").read_bytes()
    assert secret.encode() not in raw
    report = json.loads(raw)
    assert report["stage"] == stage and report["timeout"] is True
    diagnostic = report["delete_timeout"]
    assert diagnostic["namespace"] == namespace
    assert diagnostic["pod"] == (None if target == "namespace" else "stub")
    assert diagnostic["lookup"] == {"exit_code": 0, "error_type": None, "stderr_tail": ""}
    if target == "gone":
        assert diagnostic["pods"] == [] and len(commands) == 2
    else:
        (retained,) = diagnostic["pods"]
        assert retained["deletionTimestamp"] == "2026-11-30T03:50:33Z"
        assert retained["deletionGracePeriodSeconds"] == 30
        (container,) = retained["containers"]
        assert container["state"]["terminated"] == {
            "exitCode": 137,
            "reason": "Error",
            "message": REDACTED,
        }
        assert container["lastState"]["running"]["startedAt"] == "2026-11-30T03:50:03Z"
        for key in ("current", "previous"):
            tail = container[key]["stdout_tail"]
            assert tail.endswith(f"last log line {REDACTED}\n") and len(tail.encode()) == 4096
        assert len(commands) == 4


def test_delete_error_without_a_wait_timeout_does_not_collect_pod_diagnostics(
    monkeypatch,
    tmp_path,
    host,
):
    out = tmp_path / "evidence"

    def run(args, **_):
        assert args[3:5] == ["delete", "pod"]
        return subprocess.CompletedProcess(args, 1, "", "error: forbidden")

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(CommandFailure), host.failure_guard(out):
        host.kube("delete", "pod", "stub", "--wait=true", ns=NS)
    failure = json.loads((out / "stage-failure.json").read_bytes())
    assert failure["timeout"] is False and "delete_timeout" not in failure


@pytest.mark.parametrize(
    ("role", "port", "path", "restarts", "check_reply", "expected_check"),
    (
        (
            "stub",
            8082,
            "/readyz",
            0,
            {"http_status": 200},
            {"http_status": 200, "error_type": None, "message": ""},
        ),
        (
            "worker",
            8081,
            "/healthz",
            1,
            {"error_type": "TimeoutError", "message": "socket timed out"},
            {"http_status": None, "error_type": "TimeoutError", "message": "socket timed out"},
        ),
        (
            "runtime",
            8080,
            "/healthz",
            0,
            None,
            {"status": "unavailable", "reason": "no_interpreter_in_runtime_image"},
        ),
    ),
)
def test_health_timeout_seals_bounded_diagnostics(
    monkeypatch,
    tmp_path,
    host,
    role,
    port,
    path,
    restarts,
    check_reply,
    expected_check,
):
    out = tmp_path / "evidence"
    out.mkdir()
    overlay = Overlay(
        NS, NS, "C0", "j4-health", "j4-runtime:sealed", "j4-worker:sealed", RelaySelection()
    )
    host.started = True
    secret = "opaque-health-credential"
    monkeypatch.setenv("J4_TEST_SECRET", secret)
    clock = 0
    host.deadline_ns = 35 * SECOND
    attempts = []
    commands = []

    def sleep(seconds):
        nonlocal clock
        clock += round(seconds * SECOND)

    monkeypatch.setattr(
        host_module, "time", SimpleNamespace(monotonic_ns=lambda: clock, sleep=sleep)
    )

    def request(local_port, endpoint, *, timeout, on_status):
        assert (local_port, endpoint) == (39719, path)
        assert 0 < timeout <= min(1, (25 * SECOND - clock) / SECOND)
        attempts.append(timeout)
        if len(attempts) == 1:
            on_status(503)
            return 503, {}
        sleep(timeout)
        raise TimeoutError("x" * 400 + f" request timed out ({secret})")

    def popen(args, **kwargs):
        assert args[-2:] == [f"pod/{role}", f":{port}"]
        kwargs["stdout"].write(b"Forwarding from 127.0.0.1:39719 -> 8082\nHandling connection\n")
        kwargs["stdout"].flush()
        kwargs["stderr"].write(f"error forwarding: {secret}\n".encode())
        kwargs["stderr"].flush()
        return SimpleNamespace(
            stdin=None, poll=lambda: None, terminate=lambda: None, wait=lambda _: 0
        )

    def run(args, **_):
        completed = subprocess.CompletedProcess(args, 0, "", "")
        if args[0] == "sudo":
            return completed
        if args[:2] == ["docker", "ps"]:
            assert (out / "stage-failure.json").is_file()
            return completed
        assert args[:3] == ["kubectl", "-n", NS]
        commands.append(args[3:])
        if args[3:6] == ["get", "pod", role]:
            completed.stdout = json.dumps(
                {
                    "status": {
                        "conditions": [{"type": "Ready", "status": "True"}],
                        "containerStatuses": [{"name": role, "restartCount": restarts}],
                    }
                }
            )
        elif args[3:7] == ["logs", role, "-c", role]:
            completed.stdout = f"pod log ({secret})\n"
        elif args[3:10] == ["exec", role, "-c", role, "--", "python", "-c"]:
            assert role in {"stub", "worker"}
            assert "timeout=2" in args[10]
            assert args[11:] == [f"http://127.0.0.1:{port}{path}"]
            completed.stdout = json.dumps(check_reply)
        else:
            pytest.fail(f"unexpected command {args}")
        return completed

    monkeypatch.setattr(subprocess, "Popen", popen)
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(host_module, "request", request)
    stage = f"overlay.{role}-health"
    with pytest.raises(HealthWaitTimeout), ExitStack() as stack, host.failure_guard(out):
        topology = Topology(host, overlay, out, stack)
        topology.forward(role)
        host.mark(stage, NS)
        topology.http_ready(role)

    assert 25 * SECOND <= clock < 25.1 * SECOND
    assert attempts[0] == 1 and attempts[-1] < 1
    assert sum(command[0] == "exec" for command in commands) == (role != "runtime")
    assert sum("--previous" in command for command in commands) == bool(restarts)
    seal(out)
    verify_index(out)
    raw = (out / "stage-failure.json").read_bytes()
    report = json.loads(raw)
    assert report["stage"] == stage and report["timeout"] is True
    evidence = report["health_timeout"]
    assert set(evidence) == {"role", "probe", "port_forward", "pod_logs", "self_check"}
    assert evidence["role"] == role
    assert evidence["probe"]["attempts"] == len(attempts)
    assert evidence["probe"]["forward_restarts"] == 0
    assert evidence["probe"]["last_http_status"] == 503
    last_error = evidence["probe"]["last_exception"]
    assert last_error["error_type"] == "TimeoutError"
    assert len(last_error["message"].encode()) == 256
    assert evidence["port_forward"]["stdout"]["text"].endswith("Handling connection\n")
    assert evidence["port_forward"]["stderr"]["text"] == f"error forwarding: {REDACTED}\n"
    assert evidence["pod_logs"]["current"]["stdout_tail"] == f"pod log ({REDACTED})\n"
    assert bool(evidence["pod_logs"]["previous"]) == bool(restarts)
    assert evidence["self_check"] == expected_check
    credential_scan = Evidence(tmp_path)
    credential_scan.secret(secret)
    credential_scan.check(raw)


@pytest.mark.parametrize("role", ("stub", "runtime"))
def test_health_recovers_after_one_refused_forward(monkeypatch, tmp_path, host, role):
    out = tmp_path / "evidence"
    out.mkdir()
    overlay = Overlay(
        NS,
        NS,
        "C0",
        "j4-health",
        "j4-runtime:sealed",
        "j4-worker:sealed",
        RelaySelection(),
    )
    processes = []
    restart_counts = []
    endpoint = "/readyz" if role == "stub" else "/healthz"
    original_health = Topology.health

    def start(args, *, stdin, stdout, stderr, **_):
        process = SimpleNamespace(stdin=stdin, exit_code=None)
        process.poll = lambda: process.exit_code
        process.terminate = lambda: setattr(process, "exit_code", 0)
        process.wait = lambda _: process.exit_code
        processes.append(process)
        stdout.write(f"Forwarding from 127.0.0.1:{40000 + len(processes)}\n".encode())
        stdout.flush()
        return process

    def run(args, **_):
        assert args[0] == "sudo" or args[3:6] == ["get", "pod", role]
        return subprocess.CompletedProcess(args, 0, "{}", "")

    def health(topology, role, *, timeout, probe):
        restart_counts.append(probe.forward_restarts)
        return original_health(topology, role, timeout=timeout, probe=probe)

    def request(port, path, *, timeout, on_status):
        assert path == endpoint and 0 < timeout <= 1
        if port == 40001:
            processes[0].exit_code = 1
            raise ConnectionRefusedError("first forward lost connection")
        assert port == 40002
        on_status(200)
        return 200, {"status": "ok"}

    monkeypatch.setattr(subprocess, "Popen", start)
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(host_module, "request", request)
    monkeypatch.setattr(Topology, "health", health)
    with ExitStack() as stack:
        topology = Topology(host, overlay, out, stack)
        assert topology.forward(role) == 40001
        assert topology.http_ready(role) == {"status": "ok"}
        assert topology.ports[role] == 40002
    assert restart_counts == [0, 1]
    assert len(processes) == 2


def test_forward_restart_budget_spans_the_health_window():
    assert FORWARD_RESTART_INTERVAL_NS >= SECOND
    assert MAX_FORWARD_RESTARTS * FORWARD_RESTART_INTERVAL_NS >= 25 * SECOND


@pytest.mark.parametrize("role", ("stub", "runtime", "worker"))
def test_health_waits_for_a_role_that_binds_its_port_late(monkeypatch, tmp_path, host, role):
    """Each forward dies on its first refused connection until the role listens at 3 s."""
    out = tmp_path / "evidence"
    out.mkdir()
    overlay = Overlay(
        NS, NS, "C0", "j4-health", "j4-runtime:sealed", "j4-worker:sealed", RelaySelection()
    )
    clock = 0
    host.deadline_ns = 35 * SECOND
    processes = []
    start_times = []
    serving_at = 3 * SECOND

    def sleep(seconds):
        nonlocal clock
        clock += round(seconds * SECOND)

    monkeypatch.setattr(
        host_module, "time", SimpleNamespace(monotonic_ns=lambda: clock, sleep=sleep)
    )

    def start(args, *, stdin, stdout, stderr, **_):
        process = SimpleNamespace(stdin=stdin, exit_code=None)
        process.poll = lambda: process.exit_code
        process.terminate = lambda: setattr(process, "exit_code", 0)
        process.wait = lambda _: process.exit_code
        processes.append(process)
        start_times.append(clock)
        stdout.write(f"Forwarding from 127.0.0.1:{40000 + len(processes)}\n".encode())
        stdout.flush()
        return process

    def run(args, **_):
        assert args[0] == "sudo" or args[3:6] == ["get", "pod", role]
        return subprocess.CompletedProcess(args, 0, "{}", "")

    def request(port, path, *, timeout, on_status):
        assert port == 40000 + len(processes)
        if clock < serving_at:
            processes[-1].exit_code = 1
            raise ConnectionRefusedError("lost connection to pod")
        on_status(200)
        return 200, {"status": "ok"}

    monkeypatch.setattr(subprocess, "Popen", start)
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(host_module, "request", request)
    with ExitStack() as stack:
        topology = Topology(host, overlay, out, stack)
        topology.forward(role)
        try:
            report = topology.http_ready(role)
        except HealthWaitTimeout as error:
            pytest.fail(
                f"forward restarts must be paced: {error.probe.forward_restarts} restarts "
                f"were spent by {clock / SECOND:.1f} s"
            )
        assert report == {"status": "ok"}
        assert topology.ports[role] == 40000 + len(processes)
    # An unpaced loop would have spent 20 restarts within the first two seconds.
    assert 2 <= len(processes) - 1 <= 4
    assert serving_at <= clock < 5 * SECOND
    assert all(
        later - earlier >= FORWARD_RESTART_INTERVAL_NS
        for earlier, later in zip(start_times[1:], start_times[2:], strict=False)
    )


class ReplacementWindow:
    """A fake kill arm: the worker container is replaced and listens later, on a fake clock."""

    old_session, new_session = "session-old", "session-new"

    def __init__(self, monkeypatch, tmp_path, host, *, running_at, serving_at, stale_until=None):
        self.clock = 100 * SECOND
        self.kill_ns = self.clock
        self.running_at, self.serving_at = running_at * SECOND, round(serving_at * SECOND)
        self.stale_until = None if stale_until is None else stale_until * SECOND
        self.processes, self.start_times, self.requests = [], [], []
        host.deadline_ns = 1000 * SECOND
        host.cmd = lambda *args, **options: ""
        fake_time = SimpleNamespace(monotonic_ns=lambda: self.clock, sleep=self.sleep)
        monkeypatch.setattr(host_module, "time", fake_time)
        monkeypatch.setattr(cells_module, "time", fake_time)
        monkeypatch.setattr(cells_module, "boundary_ready", lambda *_: True)
        monkeypatch.setattr(Topology, "snapshot", lambda topology: {"db": {}})
        monkeypatch.setattr(Topology, "traces", lambda topology: {"stub": []})
        monkeypatch.setattr(Topology, "object", self.pod)
        monkeypatch.setattr(Topology, "verify_worker", lambda topology, health: None)
        monkeypatch.setattr(subprocess, "Popen", self.popen)
        monkeypatch.setattr(subprocess, "run", self.run)
        monkeypatch.setattr(host_module, "request", self.request)
        self.out = tmp_path / "evidence"
        self.out.mkdir()
        overlay = Overlay(
            NS, NS, "C1", "j4-health", "j4-runtime:sealed", "j4-worker:sealed", RelaySelection()
        )
        self.stack = ExitStack()
        self.topology = Topology(host, overlay, self.out, self.stack)
        self.topology.forward("worker")
        self.cell = Cell(self.topology, {"cell": NS, "arm": "C1", "repeat": 1})

    def sleep(self, seconds):
        self.clock += round(seconds * SECOND)

    def since_kill(self):
        return self.clock - self.kill_ns

    def popen(self, args, *, stdin, stdout, stderr, **_):
        process = SimpleNamespace(stdin=stdin, exit_code=None)
        process.poll = lambda: process.exit_code
        process.terminate = lambda: setattr(process, "exit_code", 0)
        process.wait = lambda _: process.exit_code
        self.processes.append(process)
        self.start_times.append(self.clock)
        stdout.write(f"Forwarding from 127.0.0.1:{40000 + len(self.processes)}\n".encode())
        stdout.flush()
        stderr.write(f"forward {len(self.processes)} stderr\n".encode())
        stderr.flush()
        return process

    def run(self, args, **_):
        assert args[0] == "sudo"
        return subprocess.CompletedProcess(args, 0, "", "")

    def pod(self, kind, name, **_):
        assert (kind, name) == ("pod", "worker")
        replaced = self.since_kill() >= self.running_at
        status = {
            "containerID": "containerd://new" if replaced else "containerd://old",
            "state": {"running": {"startedAt": "now"}}
            if replaced
            else {"terminated": {"exitCode": 137}},
            "lastState": {"terminated": {"exitCode": 137, "containerID": "containerd://old"}},
        }
        return {"status": {"containerStatuses": [status]}}

    def request(self, port, path, *, timeout, on_status):
        assert path == "/healthz" and 0 < timeout <= 1
        self.requests.append((port, self.since_kill()))
        process = self.processes[port - 40001]
        if process.exit_code is not None:
            raise ConnectionRefusedError("local forward port is closed")
        if self.since_kill() < self.serving_at:
            # kubectl exits when the pod refuses the connection it was asked to carry.
            process.exit_code = 1
            raise ConnectionRefusedError("lost connection to pod")
        on_status(200)
        stale = self.stale_until is not None and self.since_kill() < self.stale_until
        return 200, {"process_session": self.old_session if stale else self.new_session}

    def cut(self):
        with self.stack:
            self.cell.cut({"process_session": self.old_session}, ("old", 9813, "start"))
        return self.cell.run["cut"]


def test_replacement_wait_revives_the_forward_the_kill_terminated(monkeypatch, tmp_path, host):
    """The pod refuses the first poll after SIGKILL, so the worker forward exits (R487)."""
    window = ReplacementWindow(monkeypatch, tmp_path, host, running_at=1, serving_at=2.78)
    cut = window.cut()
    assert cut["new_container"] == "new" and cut["new_session"] == window.new_session
    assert cut["ready_ns"] - cut["death_ns"] <= 18 * SECOND
    forward = cut["replacement_forward"]
    # The caller's forward died on the first refusal and each restart died until 2.78 s.
    assert forward["live_at_kill"] == 0
    assert forward["restarts"] == len(window.processes) - 1 >= 2
    assert forward["started_in_window"] == list(range(1, len(window.processes)))
    assert window.requests[0][0] == 40001
    assert window.requests[-1][0] == 40000 + len(window.processes)
    assert window.topology.ports["worker"] == window.requests[-1][0]
    retained = json.loads((window.out / "forward-logs.json").read_bytes())
    starts = retained["forwards"]["worker"]
    assert [row["start"] for row in starts] == list(range(len(window.processes)))
    assert starts[1]["stderr"]["text"] == "forward 2 stderr\n"
    assert starts[0]["stdout"]["text"].endswith(":40001\n")
    seal(window.out)
    verify_index(window.out)


def test_replacement_wait_never_accepts_the_old_session_through_a_live_forward(
    monkeypatch, tmp_path, host
):
    window = ReplacementWindow(
        monkeypatch, tmp_path, host, running_at=1, serving_at=0, stale_until=5
    )
    cut = window.cut()
    # The forward never died, and nothing before 5 s may count as ready.
    assert len(window.processes) == 1 and cut["replacement_forward"]["restarts"] == 0
    assert cut["new_session"] == window.new_session
    assert cut["ready_ns"] - cut["death_ns"] >= 5 * SECOND
    assert any(since < 5 * SECOND for _, since in window.requests)


def test_replacement_wait_paces_forward_restarts(monkeypatch, tmp_path, host):
    window = ReplacementWindow(monkeypatch, tmp_path, host, running_at=1, serving_at=9)
    cut = window.cut()
    # An unpaced loop would spend the 25-restart budget within a few seconds.
    assert 7 <= cut["replacement_forward"]["restarts"] <= 9
    assert all(
        later - earlier >= FORWARD_RESTART_INTERVAL_NS
        for earlier, later in zip(window.start_times[1:], window.start_times[2:], strict=False)
    )


def test_replacement_wait_times_out_without_a_new_session(monkeypatch, tmp_path, host):
    window = ReplacementWindow(monkeypatch, tmp_path, host, running_at=1, serving_at=1000)
    with pytest.raises(TimeoutError, match="J4 replacement readiness"):
        window.cut()
    assert 18 * SECOND <= window.since_kill() < 18.5 * SECOND
    assert all(since < 18 * SECOND for _, since in window.requests)
    cut = window.cell.run["cut"]
    assert 1 <= cut["replacement_forward"]["restarts"] <= 18 and "ready_ns" not in cut
    assert (window.out / "forward-logs.json").is_file()


def test_forward_logs_are_redacted_and_survive_scratch_cleanup(monkeypatch, tmp_path, host):
    secret = "forward-private-credential"
    monkeypatch.setenv("J4_TEST_TOKEN", secret)
    host.cmd = lambda *args, **options: ""
    out = tmp_path / "evidence"
    out.mkdir()
    overlay = Overlay(
        NS, NS, "C0", "j4-health", "j4-runtime:sealed", "j4-worker:sealed", RelaySelection()
    )
    with ExitStack() as stack:
        topology = Topology(host, overlay, out, stack)
        log = tmp_path / "stub-forward-0.log"
        log.write_bytes(b"Handling connection for 40001\n")
        log.with_suffix(".stderr.log").write_bytes(f"error {secret}\n".encode())
        topology.forward_logs.setdefault("stub", []).append(log)
    stub = json.loads((out / "forward-logs.json").read_bytes())["forwards"]["stub"]
    assert stub[0]["stdout"]["text"] == "Handling connection for 40001\n"
    assert stub[0]["stderr"]["text"] == f"error {REDACTED}\n"
    assert secret not in (out / "forward-logs.json").read_text(encoding="utf-8")


def test_journal_posts_use_the_rebound_port_for_both_pods(monkeypatch, tmp_path, host):
    out = tmp_path / "evidence"
    out.mkdir()
    overlay = Overlay(
        "j4-journal",
        "j4-journal",
        "C0",
        "j4-health",
        "j4-runtime:sealed",
        "j4-worker:sealed",
        RelaySelection(),
    )
    starts = iter((40001, 40003))
    pod_ids = iter(("original", "replacement"))
    ports = []

    def forward(topology, role):
        topology.ports[role] = next(starts)
        return topology.ports[role]

    def ready(topology, role):
        topology.ports[role] += 1
        return {"status": "ok"}

    def run(args, **_):
        stdout = ""
        if args[3:5] == ["get", "service"]:
            stdout = '{"spec":{"clusterIP":"10.96.0.3"}}'
        elif args[3:5] == ["get", "pod"]:
            stdout = json.dumps({"metadata": {"uid": next(pod_ids)}})
        return subprocess.CompletedProcess(args, 0, stdout, "")

    def connect(address, port, *, timeout):
        assert address == "127.0.0.1" and timeout == 2
        ports.append(port)
        first = len(ports) == 1
        payload = {}
        headers = {}

        def begin(method, path, *, skip_accept_encoding):
            assert method == "POST" and path == campaign.STUB_PATH and skip_accept_encoding

        def post(body):
            assert int(headers["Content-Length"]) == len(body)
            payload["provider_call_id"] = headers["X-J4-Call"]
            journal = host.raw / overlay.cell / "stub/stub.jsonl"
            with journal.open("a", encoding="utf-8") as stream:
                branch = "success" if first else "duplicate_id"
                stream.write((json.dumps({"branch": branch}) + "\n") * 3)

        return SimpleNamespace(
            putrequest=begin,
            putheader=headers.__setitem__,
            endheaders=post,
            getresponse=lambda: SimpleNamespace(
                status=200 if first else 400,
                read=lambda: json.dumps(payload).encode(),
            ),
            close=lambda: None,
        )

    monkeypatch.setattr(Topology, "forward", forward)
    monkeypatch.setattr(Topology, "http_ready", ready)
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(campaign.http.client, "HTTPConnection", connect)
    campaign.verify_stub_reopen(host, overlay, out / "journal-reopen")
    assert ports == [40002, 40004]


@pytest.mark.parametrize("limit", ("restart-cap", "deadline"))
def test_health_timeout_keeps_all_forward_streams(monkeypatch, tmp_path, host, limit):
    out = tmp_path / "evidence"
    out.mkdir()
    overlay = Overlay(
        NS,
        NS,
        "C0",
        "j4-health",
        "j4-runtime:sealed",
        "j4-worker:sealed",
        RelaySelection(),
    )
    clock = 0
    host.deadline_ns = 35 * SECOND
    processes = []
    start_times = []
    secret = "forward-private-credential"
    monkeypatch.setenv("J4_TEST_SECRET", secret)

    def sleep(seconds):
        nonlocal clock
        clock += round(seconds * SECOND)

    monkeypatch.setattr(
        host_module, "time", SimpleNamespace(monotonic_ns=lambda: clock, sleep=sleep)
    )

    def start(args, *, stdin, stdout, stderr, **_):
        process = SimpleNamespace(stdin=stdin, exit_code=None)
        process.poll = lambda: process.exit_code
        process.terminate = lambda: setattr(process, "exit_code", 0)
        process.wait = lambda _: process.exit_code
        processes.append(process)
        number = len(processes)
        stdout.write(f"forward stdout attempt-{number}\n".encode())
        stderr.write(f"forward stderr attempt-{number} {secret}\n".encode())
        if number == 2 and limit == "restart-cap":
            # One restart exits before it can publish a local port.
            process.exit_code = 1
        elif number != 2:
            stdout.write(f"Forwarding from 127.0.0.1:{40000 + number}\n".encode())
        stdout.flush()
        stderr.flush()
        return process

    def request(port, path, **_):
        nonlocal clock
        assert path == "/healthz" and port == 40000 + len(processes)
        processes[-1].exit_code = 1
        if limit == "deadline":
            clock = 24 * SECOND
        raise ConnectionRefusedError

    def run(args, **_):
        if args[0] == "sudo" or args[3:5] == ["logs", "runtime"]:
            return subprocess.CompletedProcess(args, 0, "", "")
        assert args[3:6] == ["get", "pod", "runtime"]
        status = {"containerStatuses": [{"name": "runtime", "restartCount": 0}]}
        return subprocess.CompletedProcess(args, 0, json.dumps({"status": status}), "")

    monkeypatch.setattr(subprocess, "Popen", start)
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(host_module, "request", request)
    with pytest.raises(HealthWaitTimeout), ExitStack() as stack, host.failure_guard(out):
        topology = Topology(host, overlay, out, stack)
        topology.forward("runtime")
        host.mark("overlay.runtime-health", NS)
        topology.http_ready("runtime")

    report = json.loads((out / "stage-failure.json").read_bytes())["health_timeout"]
    restarts = MAX_FORWARD_RESTARTS if limit == "restart-cap" else 1
    assert 25 * SECOND <= clock <= 25.05 * SECOND
    assert len(processes) == restarts + 1
    # The first start is the caller's; every later start is a paced restart.
    assert all(
        later - earlier >= FORWARD_RESTART_INTERVAL_NS
        for earlier, later in zip(start_times[1:], start_times[2:], strict=False)
    )
    assert all(process.exit_code is not None for process in processes)
    assert report["probe"]["forward_restarts"] == restarts
    assert report["self_check"] == {
        "status": "unavailable",
        "reason": "no_interpreter_in_runtime_image",
    }
    streams = report["port_forward"]
    assert all(not record["truncated"] for record in streams.values())
    assert [
        line for line in streams["stdout"]["text"].splitlines() if line.startswith("forward ")
    ] == [f"forward stdout attempt-{number}" for number in range(1, restarts + 2)]
    assert streams["stderr"]["text"].splitlines() == [
        f"forward stderr attempt-{number} {REDACTED}" for number in range(1, restarts + 2)
    ]


@pytest.mark.parametrize("nodes", ([], ["kind-first", "kind-second"]))
def test_state_is_captured_before_namespace_deletion(monkeypatch, tmp_path, host, nodes):
    out = tmp_path / "evidence"
    destination = out / "journal-reopen"
    out.mkdir()
    overlay = Overlay(
        "j4-journal",
        "j4-journal",
        "C0",
        "j4-reopen",
        "j4-runtime:sealed",
        "j4-worker:sealed",
        RelaySelection(),
    )
    host.started = True
    monkeypatch.setattr(host, "env", {"GOMAXPROCS": "2", "PYTHONDONTWRITEBYTECODE": "1"})
    secret = "opaque pod env value"
    scram = "SCRAM-SHA-256$4096:log-secret"
    scheduling = "0/1 nodes are available: 1 node(s) had untolerated taint"

    def pod(name, ready):
        return {
            "kind": "Pod",
            "metadata": {"name": name, "annotations": {"unretained": "pod configuration"}},
            "spec": {
                "containers": [
                    {
                        "name": "stub",
                        "env": [
                            {"name": "PASS", "value": secret},
                            {"name": "J4_RECORDED_LLM_ACTIVITY", "value": "1"},
                        ],
                    }
                ],
                "initContainers": [{"name": "init"}],
            },
            "status": {
                "phase": "Running" if ready else "Pending",
                "conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
                "containerStatuses": [
                    {
                        "name": "stub",
                        "state": {"waiting": {"reason": "ErrImageNeverPull"}},
                    }
                ],
            },
        }

    commands = []

    def run(args, **kwargs):
        commands.append(args)
        stdout, stderr, status = "", "", 0
        if args[0] == "sudo":
            pass
        elif args[:2] == ["docker", "ps"]:
            assert (out / "stage-failure.json").is_file()
            stdout = "\n".join(nodes)
        elif args[:2] == ["docker", "exec"]:
            assert args[3:] == ["crictl", "images", "--digests"]
            stdout = f"j4-worker {PIN}"
        elif args[1:3] == ["apply", "-f"]:
            status, stderr = 1, "apply failed with exit status 1"
        elif args[3:5] == ["get", "pods,events"]:
            items = (
                []
                if args[2] == "kube-system"
                else [
                    pod("waiting", False),
                    pod("ready", True),
                    {
                        "kind": "Event",
                        "metadata": {"name": "image-event"},
                        "reason": "Failed",
                        "message": f"{scheduling} ({secret})",
                        "count": 3,
                    },
                ]
            )
            stdout = json.dumps({"items": items})
        elif args[3] == "logs":
            assert args[4] == "waiting"
            stdout = f"startup detail\n{secret}\n{scram}\n"
        elif args[1:3] == ["delete", "ns"]:
            assert (out / "cluster-state.json").exists() == bool(nodes)
        elif args[1:3] == ["get", "ns"]:
            pass
        else:
            pytest.fail(f"unexpected command {args}")
        return subprocess.CompletedProcess(args, status, stdout, stderr)

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(CommandFailure):
        campaign.verify_stub_reopen(host, overlay, destination)
    seal(out)
    verify_index(out)
    report = json.loads((out / "stage-failure.json").read_bytes())
    assert report["stderr_tail"] == "apply failed with exit status 1"
    if nodes:
        state = json.loads((out / "cluster-state.json").read_bytes())
        snapshot = state["namespaces"]["j4-journal"]
        assert snapshot["pods"][0]["status"]["containerStatuses"][0]["state"] == {
            "waiting": {"reason": "ErrImageNeverPull"},
        }
        assert snapshot["events"] == [
            {
                "name": "image-event",
                "reason": "Failed",
                "message": f"{scheduling} ({REDACTED})",
                "count": 3,
                "involvedObject": {},
            }
        ]
        assert set(state["node_images"]) == set(nodes)
        assert {(log["container"], log["previous"]) for log in state["container_logs"]} == {
            ("stub", False),
            ("stub", True),
            ("init", False),
            ("init", True),
        }
        assert all(
            log["stdout_tail"].startswith("startup detail") for log in state["container_logs"]
        )
    else:
        assert not any(args[1:3] == ["-n", "j4-journal"] for args in commands)
    credential_scan = Evidence(tmp_path)
    credential_scan.secret(secret)
    credential_scan.secret(scram)
    for path in out.rglob("*.json"):
        credential_scan.check(path.read_bytes())


@pytest.mark.parametrize("problem", (None, "registry-digest", "candidate-id", "late-registration"))
def test_node_pins_are_resolved_through_cri(monkeypatch, host, problem):
    image = f"docker.io/calico/node:v3@{PIN}"
    args_seen = []

    def run(args, **kwargs):
        args_seen.append(args)
        stdout = ""
        if args[:3] == ["kind", "get", "nodes"]:
            stdout = "kind-control-plane\n"
        elif args[3:5] == ["crictl", "inspecti"]:
            if (
                problem == "late-registration"
                and args[-1] == "j4-runtime:sealed"
                and args_seen.count(args) == 1
            ):
                return subprocess.CompletedProcess(args, 1, "", "image not yet registered")
            value = {
                image: {
                    "repoDigests": [
                        "docker.io/calico/node@"
                        + (WORKER_ID if problem == "registry-digest" else PIN)
                    ]
                },
                "j4-runtime:sealed": {"id": WORKER_ID if problem == "candidate-id" else PIN},
                "j4-worker:sealed": {"id": WORKER_ID},
            }[args[-1]]
            stdout = json.dumps({"status": value})
        return subprocess.CompletedProcess(args, 0, stdout, "")

    monkeypatch.setattr(subprocess, "run", run)
    if problem in {"registry-digest", "candidate-id"}:
        with pytest.raises(ValueError, match="J4 node image"):
            host.load_node_images({image})
    else:
        host.load_node_images({image})
    assert args_seen[1][3:] == ["crictl", "pull", image]
    assert args_seen[2][3:] == ["crictl", "inspecti", image]
    if problem != "registry-digest":
        assert args_seen[3] == [
            "kind",
            "load",
            "docker-image",
            "--name",
            host.name,
            "j4-runtime:sealed",
            "j4-worker:sealed",
        ]
        assert args_seen[4][3:] == ["crictl", "inspecti", "j4-runtime:sealed"]
        if problem == "late-registration":
            assert args_seen[5] == args_seen[4]


@pytest.mark.parametrize("config_path", ("config.json", "blobs/sha256/config"))
def test_candidate_seal_hashes_archived_config(tmp_path, config_path):
    archive = tmp_path / "candidate.tar.gz"
    config = b'{"architecture":"amd64","os":"linux"}'
    manifest = json.dumps(
        [
            {"Config": config_path, "RepoTags": ["j4-runtime:sealed"]},
            {"Config": "different-config.json", "RepoTags": None},
        ]
    ).encode()
    with tarfile.open(archive, "w:gz") as image:
        for name, content in (("manifest.json", manifest), (config_path, config)):
            entry = tarfile.TarInfo(name)
            entry.size = len(content)
            image.addfile(entry, io.BytesIO(content))
    assert archive_config_id(archive, "j4-runtime:sealed") == (
        "sha256:" + hashlib.sha256(config).hexdigest()
    )
