"""Redacted evidence for a stopped hosted J4 controller."""

from __future__ import annotations

import base64
import json
import os
import re
import subprocess
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, TypedDict
from urllib.parse import quote, unquote, urlsplit

from psycopg import ProgrammingError
from psycopg.conninfo import conninfo_to_dict

from deploy.j4.capacity import CellCpuUnschedulable
from deploy.j4.evidence import write_json
from scripts.dur053_k6_b_evidence import CREDENTIAL_PATTERN

REDACTED = "<redacted>"
TAIL_BYTES = 4096
HEALTH_MESSAGE_BYTES = 256
FORWARD_LOG_BYTES = 128 * 1024
HEALTH_ROLES = {
    "stub": (8082, "/readyz"),
    "runtime": (8080, "/healthz"),
    "worker": (8081, "/healthz"),
}
MAX_HEALTH_ATTEMPTS = 1001  # The 25-second wait polls no faster than every 25 ms.
MAX_FORWARD_RESTARTS = 20
MAX_STARTUP_ATTEMPTS = 32
SERVICE_LOG_LINES = 40
SERVICE_LOG_BYTES = 8 * 1024
StartupService = Literal["kafka", "postgres"]
DiagnosticCommand = Callable[[list[str], float], subprocess.CompletedProcess[str]]
SELF_CHECK = """\
import http.client
import json
import sys
from urllib.parse import urlsplit

url = urlsplit(sys.argv[1])
connection = http.client.HTTPConnection(url.hostname, url.port, timeout=2)
try:
    connection.request("GET", url.path, headers={"Connection": "close"})
    print(json.dumps({"http_status": connection.getresponse().status}))
except (OSError, http.client.HTTPException) as error:
    print(json.dumps({"error_type": type(error).__name__, "message": str(error)}))
finally:
    connection.close()
"""
CONTENT_FLAGS = {
    "--build-arg",
    "--data",
    "--data-raw",
    "--data-binary",
    "--env",
    "--field",
    "--from-literal",
    "--header",
    "--inline",
    "--overrides",
    "--password",
    "--patch",
    "--raw-field",
    "--secret",
    "--token",
    "--docker-email",
    "--docker-password",
    "--docker-username",
}
PRIVATE_KEY = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|\Z)",
    re.DOTALL,
)
ASSIGNMENT = re.compile(
    r"(?i)\b(?:authorization|password|passwd|token|client[-_]secret|api[-_]key)"
    r"\s*[:=]\s*(?:bearer\s+|basic\s+)?(?:\"[^\"]*\"|'[^']*'|[^\s,;]+)"
)
SECRET_ENV_KEY = re.compile(r"TOKEN|SECRET|PASSWORD|PASSWD|KEY|CREDENTIAL|AUTH|DSN|COOKIE|SESSION")
PUBLIC_ENV_KEYS = {"PATH", "KUBECONFIG", "GITHUB_REPOSITORY", "GITHUB_RUN_ID", "GITHUB_SHA"}
# Match explicit path syntax on both the Linux runner and Windows.
FILESYSTEM_PATH = re.compile(r"^(?:[A-Za-z]:|[\\/]|\.{1,2}[\\/]|~[\\/])")


def redact_argv(args: list[str]) -> tuple[list[str], set[str]]:
    argv: list[str] = []
    private: set[str] = set()
    binary = Path(args[0]).stem
    prefix = args[: args.index("--")] if "--" in args else args
    kube_globals = CONTENT_FLAGS | {
        "-n",
        "--namespace",
        "--context",
        "--cluster",
        "--user",
        "--kubeconfig",
        "--server",
        "--request-timeout",
        "--as",
        "--as-group",
        "--as-uid",
    }
    kube_command = next(
        (
            arg
            for previous, arg in zip(prefix, prefix[1:], strict=False)
            if not arg.startswith("-") and previous not in kube_globals
        ),
        None,
    )
    content_flags = CONTENT_FLAGS
    if binary == "gh":
        content_flags = content_flags | {"-f", "-F", "-H"}
    if binary == "docker":
        content_flags = content_flags | {"-e", "-ec", "-c"}
    if binary == "kubectl" and kube_command == "patch":
        content_flags = content_flags | {"-p"}
    hide_next = remote = False
    for arg in args:
        flag, separator, value = arg.partition("=")
        if remote or hide_next:
            private.add(arg)
            if hide_next and separator:
                private.add(value)
            argv.append(REDACTED)
            hide_next = False
        elif flag in content_flags:
            private.add(value)
            if "=" in value:
                private.add(value.partition("=")[2])
            argv.append(flag + separator + REDACTED if separator else flag)
            hide_next = not separator
        else:
            argv.append(arg)
            remote = binary == "kubectl" and kube_command == "exec" and arg == "--"
    return argv, private


def environment_values(env: Mapping[str, str]) -> Iterable[str]:
    for name, value in env.items():
        key = name.upper()
        if not value or key in PUBLIC_ENV_KEYS:
            continue
        if (
            key in {"GH_TOKEN", "GITHUB_TOKEN"}
            or SECRET_ENV_KEY.search(key)
            or (len(value) >= 16 and not FILESYSTEM_PATH.match(value))
        ):
            yield value
            # Drivers can echo just the password rather than the full connection string.
            if "DSN" in key or value.startswith(("postgres://", "postgresql://")):
                try:
                    password = conninfo_to_dict(value).get("password")
                except ProgrammingError:
                    try:
                        encoded = urlsplit(value).password
                    except ValueError:
                        encoded = None
                    password = unquote(encoded) if encoded else None
                if isinstance(password, str) and password:
                    yield password


def json_values(value: Any) -> Iterable[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, list):
        for item in value:
            yield from json_values(item)
    elif isinstance(value, dict):
        for item in value.values():
            yield from json_values(item)


class Scan:
    def __init__(self, values: Iterable[str] = ()) -> None:
        self.values = tuple(values)
        private: set[str] = set()
        for value in self.values:
            if value:
                private.update((value, base64.b64encode(value.encode()).decode()))
                private.add(quote(value, safe=""))
                private.add(json.dumps(value)[1:-1])
                private.update(line for line in value.splitlines() if line.strip())
        tokens = sorted(private, key=lambda value: (-len(value), value))
        self.echoes = (
            re.compile(
                "|".join(
                    re.escape(token)
                    if len(token) >= 8
                    else r"(?<![\w-])" + re.escape(token) + r"(?![\w-])"
                    for token in tokens
                )
            )
            if tokens
            else None
        )

    def text(self, value: str) -> str:
        value = PRIVATE_KEY.sub(REDACTED, value)
        if self.echoes:
            value = self.echoes.sub(REDACTED, value)
        value = ASSIGNMENT.sub(REDACTED, value)
        return "".join(
            REDACTED + ("\n" if line.endswith("\n") else "")
            if CREDENTIAL_PATTERN.search(line.encode())
            else line
            for line in value.splitlines(keepends=True)
        )

    def tail(
        self, value: str | bytes | None, *, limit: int = TAIL_BYTES, lines: int | None = None
    ) -> str:
        if isinstance(value, bytes):
            value = value.decode("utf-8", errors="replace")
        safe = self.text(value or "")
        if lines is not None:
            safe = "".join(safe.splitlines(keepends=True)[-lines:])
        return safe.encode()[-limit:].decode("utf-8", errors="ignore")

    def json(self, value: Any) -> Any:
        if isinstance(value, str):
            return self.text(value)
        if isinstance(value, list):
            return [self.json(item) for item in value]
        if isinstance(value, dict):
            return {key: self.json(item) for key, item in value.items()}
        return value


@dataclass(frozen=True)
class DeleteWaitTarget:
    namespace: str
    pod: str | None


def timed_out_wait(
    error: subprocess.CalledProcessError | subprocess.TimeoutExpired | OSError,
) -> bool:
    if isinstance(error, subprocess.CalledProcessError):
        stderr = error.stderr or ""
        if isinstance(stderr, bytes):
            stderr = stderr.decode("utf-8", errors="replace")
        return "timed out waiting for the condition" in stderr
    return isinstance(error, subprocess.TimeoutExpired)


def delete_wait_target(
    args: list[str],
    error: subprocess.CalledProcessError | subprocess.TimeoutExpired | OSError,
) -> DeleteWaitTarget | None:
    if not timed_out_wait(error):
        return None
    if args[:2] == ["kubectl", "-n"] and args[3:5] == ["delete", "pod"] and len(args) > 6:
        target = DeleteWaitTarget(args[2], args[5])
        flags = args[6:]
    elif args[:3] == ["kubectl", "delete", "ns"] and len(args) > 4:
        target = DeleteWaitTarget(args[3], None)
        flags = args[4:]
    else:
        return None
    if ("--wait" in flags or "--wait=true" in flags) and "--wait=false" not in flags:
        return target
    return None


class CommandFailure(RuntimeError):
    def __init__(
        self,
        args: list[str],
        error: subprocess.CalledProcessError | subprocess.TimeoutExpired | OSError,
        *,
        data: str | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        argv, private = redact_argv(args)
        env_values = tuple(environment_values(os.environ if env is None else env))
        argv_scan = Scan(env_values)
        self.scan = Scan([*private, *env_values, *stdin_values(data)])
        self.delete_wait = delete_wait_target(args, error)
        self.ready_wait_namespace = (
            args[2]
            if args[:2] == ["kubectl", "-n"]
            and args[3:5] == ["wait", "--for=condition=Ready"]
            and timed_out_wait(error)
            else None
        )
        self.details = {
            "argv": [
                arg if arg == REDACTED or arg.endswith("=" + REDACTED) else argv_scan.text(arg)
                for arg in argv
            ],
            "exit_code": error.returncode
            if isinstance(error, subprocess.CalledProcessError)
            else None,
            "timeout": (
                isinstance(error, subprocess.TimeoutExpired)
                or self.delete_wait is not None
                or self.ready_wait_namespace is not None
            ),
            "stderr_tail": self.scan.tail(getattr(error, "stderr", None)),
            "stdout_tail": self.scan.tail(getattr(error, "stdout", None)),
            "error_type": type(error).__name__,
        }
        super().__init__(f"J4 command failed ({type(error).__name__})")


class StartupContainerExited(RuntimeError):
    def __init__(self, pod: str) -> None:
        self.pod = pod
        self.reason = {
            "stub": "J4_STUB_EXITED",
            "runtime": "J4_RUNTIME_EXITED",
            "worker": "J4_WORKER_EXITED",
        }[pod]
        super().__init__(self.reason)


def valid_http_status(value: object) -> bool:
    return type(value) is int and 100 <= value <= 599


@dataclass
class HealthProbe:
    attempts: int = 0
    forward_restarts: int = 0
    last_status: int | None = None
    last_exception: tuple[str, str] | None = None

    def status(self, code: int) -> None:
        if valid_http_status(code):
            self.last_status = code


class HealthWaitTimeout(TimeoutError):
    def __init__(
        self,
        role: str,
        namespace: str,
        forward_logs: tuple[Path, ...],
        probe: HealthProbe,
    ) -> None:
        self.role, self.namespace, self.forward_logs, self.probe = (
            role,
            namespace,
            forward_logs,
            probe,
        )
        super().__init__(f"J4 {role} health")


class StartupAttempt(TypedDict):
    duration_ms: int
    outcome: Literal["failed", "timeout"]


class ServiceStartupTimeout(TimeoutError):
    def __init__(
        self,
        namespace: str,
        services: tuple[StartupService, ...],
        attempts: list[StartupAttempt],
        command: CommandFailure | None,
    ) -> None:
        self.namespace = namespace
        self.services = services
        self.attempts = attempts
        self.command = command
        super().__init__(f"J4 {' and '.join(services)} startup")


def diagnostic_command(run: DiagnosticCommand, args: list[str], timeout: float) -> dict[str, Any]:
    try:
        result = run(args, timeout)
    except (OSError, subprocess.TimeoutExpired) as error:
        return {
            "exit_code": None,
            "error_type": type(error).__name__,
            "stdout": getattr(error, "stdout", None),
            "stderr": getattr(error, "stderr", None),
        }
    return {
        "exit_code": result.returncode,
        "error_type": None,
        "stdout": result.stdout,
        "stderr": result.stderr,
    }


def short_message(value: str | bytes | None, scan: Scan) -> str:
    return scan.tail(value).encode()[-HEALTH_MESSAGE_BYTES:].decode("utf-8", errors="ignore")


def pod_log(
    kube: list[str],
    pod: str,
    container: str,
    previous: bool,
    run: DiagnosticCommand,
    scan: Scan,
    *,
    lines: int = 100,
    limit: int = TAIL_BYTES,
) -> dict[str, Any]:
    result = diagnostic_command(
        run,
        [
            *kube,
            "logs",
            pod,
            "-c",
            container,
            f"--tail={lines}",
            *(["--previous"] if previous else []),
        ],
        5,
    )
    return {
        "exit_code": result["exit_code"],
        "error_type": result["error_type"],
        "stdout_tail": scan.tail(result["stdout"], limit=limit, lines=lines),
        "stderr_tail": scan.tail(result["stderr"]),
    }


def container_state(value: object, scan: Scan) -> dict[str, dict[str, str | int]]:
    evidence: dict[str, dict[str, str | int]] = {}
    if not isinstance(value, dict):
        return evidence
    for kind in ("waiting", "running", "terminated"):
        state = value.get(kind)
        if not isinstance(state, dict):
            continue
        fields: dict[str, str | int] = {}
        for key in ("reason", "message", "startedAt", "finishedAt", "containerID"):
            if isinstance(text := state.get(key), str):
                fields[key] = short_message(text, scan)
        for key in ("exitCode", "signal"):
            if type(number := state.get(key)) is int and -(2**31) <= number < 2**31:
                fields[key] = number
        evidence[kind] = fields
    return evidence


def object_rows(value: object) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, dict)]


def scan_pod_environment(pod: dict[str, Any], scan: Scan) -> Scan:
    spec = pod.get("spec")
    if not isinstance(spec, dict):
        return scan
    env = {
        entry["name"]: entry["value"]
        for key in ("containers", "initContainers")
        for container in object_rows(spec.get(key))
        for entry in object_rows(container.get("env"))
        if isinstance(entry.get("name"), str) and isinstance(entry.get("value"), str)
    }
    return Scan((*scan.values, *environment_values(env)))


def service_startup_evidence(
    error: ServiceStartupTimeout, run: DiagnosticCommand, scan: Scan
) -> dict[str, Any]:
    kube = ["kubectl", "-n", error.namespace]
    logs = {}
    for role in error.services:
        pod_scan = scan
        result = diagnostic_command(run, [*kube, "get", "pod", role, "-o", "json"], 3)
        raw = result["stdout"]
        if result["exit_code"] == 0 and isinstance(raw, str) and len(raw) <= 256 * 1024:
            try:
                pod = json.loads(raw)
                if isinstance(pod, dict):
                    pod_scan = scan_pod_environment(pod, scan)
            except (ValueError, RecursionError):
                pass
        logs[role] = pod_log(
            kube, role, role, False, run, pod_scan, lines=SERVICE_LOG_LINES, limit=SERVICE_LOG_BYTES
        )
    return {"attempts": error.attempts, "logs": logs}


def pending_scheduling(namespace: str, run: DiagnosticCommand, scan: Scan) -> dict[str, Any]:
    result = diagnostic_command(
        run,
        [
            "kubectl",
            "-n",
            namespace,
            "get",
            "pods",
            "--field-selector=status.phase=Pending",
            "-o",
            "json",
        ],
        5,
    )
    pods: list[dict[str, Any]] = []
    evidence: dict[str, Any] = {
        "pods": pods,
        "truncated": False,
        "exit_code": result["exit_code"],
        "error_type": result["error_type"],
        "stderr_tail": scan.tail(result["stderr"]),
    }
    if result["exit_code"] != 0:
        return evidence
    raw = result["stdout"]
    if len(raw.encode()) > 256 * 1024:
        evidence["truncated"] = True
        return evidence
    try:
        items = json.loads(raw)["items"]
        if not isinstance(items, list):
            raise ValueError
    except (KeyError, TypeError, ValueError, RecursionError):
        evidence["error_type"] = "InvalidDiagnosticResult"
        return evidence
    evidence["truncated"] = len(items) > 16
    for pod in object_rows(items[:16]):
        metadata, status = pod.get("metadata"), pod.get("status")
        if not isinstance(metadata, dict) or not isinstance(status, dict):
            continue
        name = metadata.get("name")
        if (
            status.get("phase") != "Pending"
            or not isinstance(name, str)
            or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,252}", name)
        ):
            continue
        scheduled = next(
            (
                item
                for item in object_rows(status.get("conditions"))
                if item.get("type") == "PodScheduled"
            ),
            {},
        )
        pod_scan = scan_pod_environment(pod, scan)
        pods.append(
            {
                "name": name,
                "reason": short_message(reason, pod_scan)
                if isinstance(reason := scheduled.get("reason"), str)
                else None,
                "message": pod_scan.tail(message)
                if isinstance(message := scheduled.get("message"), str)
                else None,
            }
        )
    return evidence


def delete_timeout_evidence(
    target: DeleteWaitTarget,
    run: DiagnosticCommand,
    scan: Scan,
) -> dict[str, Any]:
    kube = ["kubectl", "-n", target.namespace]
    until = time.monotonic() + 30

    def bounded_run(args: list[str], timeout: float) -> subprocess.CompletedProcess[str]:
        available = until - time.monotonic()
        if available <= 0:
            raise TimeoutError
        return run(args, min(timeout, available))

    resource = ["pod", target.pod] if target.pod else ["pods"]
    result = diagnostic_command(
        bounded_run,
        [*kube, "get", *resource, "-o", "json", "--ignore-not-found=true"],
        3,
    )
    pods: list[dict[str, Any]] = []
    evidence: dict[str, Any] = {
        "namespace": target.namespace,
        "pod": target.pod,
        "pods": pods,
        "truncated": False,
        "lookup": {
            "exit_code": result["exit_code"],
            "error_type": result["error_type"],
            "stderr_tail": scan.tail(result["stderr"]),
        },
    }
    raw = result["stdout"]
    if result["exit_code"] != 0 or not raw:
        return evidence
    if len(raw.encode()) > 256 * 1024:
        evidence["truncated"] = True
        return evidence
    try:
        document = json.loads(raw)
        items = [document] if target.pod else document["items"]
        if not isinstance(items, list):
            raise ValueError
    except (KeyError, TypeError, ValueError, RecursionError):
        evidence["lookup"]["error_type"] = "InvalidDiagnosticResult"
        return evidence

    evidence["truncated"] = len(items) > 16
    for pod in items[:16]:
        if not isinstance(pod, dict) or not isinstance(metadata := pod.get("metadata"), dict):
            continue
        name = metadata.get("name")
        if not isinstance(name, str) or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,252}", name):
            continue
        if target.pod and name != target.pod:
            continue
        statuses = pod.get("status")
        statuses = statuses if isinstance(statuses, dict) else {}
        # A pod's own credential-valued literals can appear in a state message or log.
        pod_scan = scan_pod_environment(pod, scan)
        grace = metadata.get("deletionGracePeriodSeconds")
        timestamp = metadata.get("deletionTimestamp")
        row: dict[str, Any] = {
            "name": name,
            "deletionTimestamp": short_message(timestamp, pod_scan)
            if isinstance(timestamp, str)
            else None,
            "deletionGracePeriodSeconds": grace
            if type(grace) is int and 0 <= grace < 2**63
            else None,
            "containers": [],
        }
        for status_key in ("containerStatuses", "initContainerStatuses"):
            entries = object_rows(statuses.get(status_key))
            evidence["truncated"] |= len(entries) > 8
            for entry in entries[:8]:
                container = entry.get("name")
                if not isinstance(container, str) or not re.fullmatch(
                    r"[a-z0-9][a-z0-9-]{0,62}", container
                ):
                    continue
                count = entry.get("restartCount")
                row["containers"].append(
                    {
                        "name": container,
                        "state": container_state(entry.get("state"), pod_scan),
                        "lastState": container_state(entry.get("lastState"), pod_scan),
                        "current": pod_log(kube, name, container, False, bounded_run, pod_scan),
                        "previous": pod_log(kube, name, container, True, bounded_run, pod_scan)
                        if type(count) is int and count > 0
                        else None,
                    }
                )
        pods.append(row)
    return evidence


def exception_evidence(kind: str, message: str, scan: Scan) -> dict[str, str]:
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", kind):
        return {"error_type": "InvalidDiagnosticResult", "message": ""}
    return {"error_type": scan.text(kind), "message": short_message(message, scan)}


def forward_log_prefix(paths: Iterable[Path], scan: Scan) -> dict[str, Any]:
    raw = bytearray()
    error_type = None
    truncated = False
    for path in paths:
        remaining = FORWARD_LOG_BYTES - len(raw)
        try:
            with path.open("rb") as log:
                part = log.read(remaining + 1)
        except OSError as error:
            error_type = type(error).__name__
            continue
        if len(part) > remaining:
            raw.extend(part[:remaining].rpartition(b"\n")[0])
            truncated = True
            break
        raw.extend(part)
    safe = scan.text(raw.decode("utf-8", errors="replace")).encode()
    return {
        "text": safe[:FORWARD_LOG_BYTES].decode("utf-8", errors="ignore"),
        "truncated": truncated or len(safe) > FORWARD_LOG_BYTES,
        "error_type": error_type,
    }


def self_check_result(result: dict[str, Any], scan: Scan) -> dict[str, Any]:
    report: dict[str, Any] = {
        "http_status": None,
        "error_type": result["error_type"],
        "message": "",
    }
    if result["exit_code"] != 0:
        report["error_type"] = report["error_type"] or "KubectlExecError"
        report["message"] = short_message(result["stderr"] or result["stdout"], scan)
        return report
    try:
        raw = result["stdout"]
        value = json.loads(raw) if len(raw) <= TAIL_BYTES else None
    except (TypeError, ValueError, RecursionError):
        value = None
    if isinstance(value, dict):
        if value.keys() == {"http_status"} and valid_http_status(value["http_status"]):
            report["http_status"] = value["http_status"]
            return report
        if value.keys() == {"error_type", "message"} and all(
            isinstance(item, str) for item in value.values()
        ):
            report.update(exception_evidence(value["error_type"], value["message"], scan))
            return report
    report["error_type"] = "InvalidDiagnosticResult"
    return report


class UnavailableSelfCheck(TypedDict):
    status: Literal["unavailable"]
    reason: Literal["no_interpreter_in_runtime_image"]


def health_timeout_evidence(
    error: HealthWaitTimeout,
    run: DiagnosticCommand,
    scan: Scan,
) -> dict[str, Any]:
    role = error.role
    port, path = HEALTH_ROLES[role]
    kube = ["kubectl", "-n", error.namespace]
    pod = diagnostic_command(run, [*kube, "get", "pod", role, "-o", "json"], 3)
    restart_count = None
    try:
        if pod["exit_code"] == 0 and len(pod["stdout"]) <= 256 * 1024:
            spec = json.loads(pod["stdout"])
            containers = spec.get("spec", {}).get("containers", [])
            env = {
                entry["name"]: entry["value"]
                for container in containers
                if container["name"] == role
                for entry in container.get("env", [])
                if isinstance(entry.get("value"), str)
            }
            scan = Scan((*scan.values, *environment_values(env)))
            for container in spec.get("status", {}).get("containerStatuses", []):
                count = container.get("restartCount")
                if container.get("name") == role and type(count) is int and 0 <= count <= 2**31 - 1:
                    restart_count = count
                    break
    except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
        pass

    logs: dict[str, Any] = {"restart_count": restart_count, "current": None, "previous": None}
    for previous in (False, True):
        if previous and restart_count == 0:
            break
        logs["previous" if previous else "current"] = pod_log(kube, role, role, previous, run, scan)
    self_check: UnavailableSelfCheck | dict[str, Any]
    if role == "runtime":
        unavailable: UnavailableSelfCheck = {
            "status": "unavailable",
            "reason": "no_interpreter_in_runtime_image",
        }
        self_check = unavailable
    else:
        check = diagnostic_command(
            run,
            [
                *kube,
                "exec",
                role,
                "-c",
                role,
                "--",
                "python",
                "-c",
                SELF_CHECK,
                f"http://127.0.0.1:{port}{path}",
            ],
            5,
        )
        self_check = self_check_result(check, scan)
    probe = error.probe
    return {
        "role": role,
        "probe": {
            "attempts": min(max(probe.attempts, 0), MAX_HEALTH_ATTEMPTS),
            "forward_restarts": min(max(probe.forward_restarts, 0), MAX_FORWARD_RESTARTS),
            "last_exception": exception_evidence(*probe.last_exception, scan)
            if probe.last_exception
            else None,
            "last_http_status": probe.last_status,
        },
        "pod_logs": logs,
        "port_forward": {
            "stdout": forward_log_prefix(error.forward_logs, scan),
            "stderr": forward_log_prefix(
                (path.with_suffix(".stderr.log") for path in error.forward_logs),
                scan,
            ),
        },
        "self_check": self_check,
    }


def stdin_values(data: str | None) -> Iterable[str]:
    if data:
        yield data
        try:
            value = json.loads(data)
        except ValueError:
            return
        yield from json_values(value)


def write_failure(
    output: Path,
    stage: str,
    error: Exception,
    *,
    run: DiagnosticCommand | None = None,
) -> Scan | None:
    path = output / "stage-failure.json"
    if path.exists():
        return None
    startup = error if isinstance(error, ServiceStartupTimeout) else None
    if startup is not None and startup.command is not None:
        error = startup.command
    if isinstance(error, (subprocess.CalledProcessError, subprocess.TimeoutExpired)):
        error = CommandFailure(error.cmd, error)
    scan = error.scan if isinstance(error, CommandFailure) else Scan(environment_values(os.environ))
    details: dict[str, Any] = (
        dict(error.details)
        if isinstance(error, CommandFailure)
        else {
            "argv": [],
            "exit_code": None,
            "timeout": isinstance(error, TimeoutError),
            "stderr_tail": "",
            "stdout_tail": "",
            "error_type": type(error).__name__,
        }
    )
    if isinstance(error, StartupContainerExited):
        details["reason"] = error.reason
    if isinstance(error, CellCpuUnschedulable):
        details.update(reason=error.reason, cpu_preflight=error.capacity)
    if isinstance(error, HealthWaitTimeout) and run is not None:
        details["health_timeout"] = health_timeout_evidence(error, run, scan)
    if startup is not None:
        details["timeout"] = True
        if run is not None:
            details["service_startup"] = service_startup_evidence(startup, run, scan)
    if isinstance(error, CommandFailure) and error.delete_wait is not None and run is not None:
        details["delete_timeout"] = delete_timeout_evidence(error.delete_wait, run, scan)
    if (
        stage == "overlay.services-ready"
        and isinstance(error, CommandFailure)
        and error.ready_wait_namespace is not None
        and run is not None
    ):
        details["pending_scheduling"] = pending_scheduling(error.ready_wait_namespace, run, scan)
    write_json(path, {"stage": stage, **details})
    return scan


def capture_state(
    output: Path,
    cluster: str,
    namespace: str | None,
    run: DiagnosticCommand,
    scan: Scan,
    *,
    failed_pod: str | None = None,
) -> None:
    """Take a bounded, best-effort snapshot while the job still owns the nodes."""
    deadline = time.monotonic() + 45

    def collect(args: list[str]) -> dict[str, Any]:
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            result = run(args, min(5, remaining))
        except (OSError, subprocess.TimeoutExpired) as error:
            return {
                "error_type": type(error).__name__,
                "stdout": scan.tail(getattr(error, "stdout", None)),
                "stderr": scan.tail(getattr(error, "stderr", None)),
            }
        return {"exit_code": result.returncode, "stdout": result.stdout, "stderr": result.stderr}

    listing = collect(
        [
            "docker",
            "ps",
            "--filter",
            f"label=io.x-k8s.kind.cluster={cluster}",
            "--format",
            "{{.Names}}",
        ]
    )
    nodes = listing["stdout"].splitlines() if listing.get("exit_code") == 0 else []
    if not nodes:
        if listing.get("exit_code") != 0:
            write_json(output / "cluster-state.json", {"node_discovery": scan.json(listing)})
        return

    images = {}
    for node in nodes:
        if re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", node):
            result = collect(["docker", "exec", node, "crictl", "images", "--digests"])
            images[node] = result
    namespaces = {}
    pod_values: list[str] = []
    logs = []
    for ns in dict.fromkeys(filter(None, (namespace, "kube-system"))):
        kube = ["kubectl", "-n", ns]
        result = collect([*kube, "get", "pods,events", "-o", "json"])
        if result.get("exit_code") != 0:
            namespaces[ns] = {
                **result,
                "stdout": scan.tail(result["stdout"]),
                "stderr": scan.tail(result["stderr"]),
            }
            continue
        try:
            items = json.loads(result["stdout"])["items"]
        except (ValueError, TypeError, KeyError):
            namespaces[ns] = {"error_type": "InvalidKubernetesList"}
            continue
        pods = []
        events = []
        for item in items:
            name = item["metadata"]["name"]
            if item["kind"] == "Event":
                events.append(
                    {
                        "name": name,
                        "involvedObject": {
                            key: value
                            for key, value in item.get("involvedObject", {}).items()
                            if key in {"kind", "name"}
                        },
                        **{
                            key: item[key]
                            for key in ("reason", "message", "count", "type")
                            if key in item
                        },
                    }
                )
            if item["kind"] != "Pod":
                continue
            status = item.get("status", {})
            pods.append({"name": name, "status": status})
            ready = any(
                c["type"] == "Ready" and c["status"] == "True" for c in status.get("conditions", [])
            )
            for key in ("containers", "initContainers", "ephemeralContainers"):
                for container in item.get("spec", {}).get(key, []):
                    pod_values.extend(
                        environment_values(
                            {
                                entry["name"]: entry["value"]
                                for entry in container.get("env", [])
                                if "value" in entry
                            }
                        )
                    )
                    if not ready or (ns == namespace and name == failed_pod):
                        logs.append((ns, name, container["name"]))
        namespaces[ns] = {"pods": pods, "events": events}
    # Snapshot all namespaces and node image stores before spending time on logs.
    scan = Scan((*scan.values, *pod_values))
    log_tails = []
    for ns, pod, container in logs:
        for previous in (False, True):
            result = collect(
                [
                    "kubectl",
                    "-n",
                    ns,
                    "logs",
                    pod,
                    "-c",
                    container,
                    "--tail=100",
                    *(["--previous"] if previous else []),
                ]
            )
            log_tails.append(
                {
                    "namespace": ns,
                    "pod": pod,
                    "container": container,
                    "previous": previous,
                    **{key: val for key, val in result.items() if key not in {"stdout", "stderr"}},
                    "stdout_tail": scan.tail(result["stdout"]),
                    "stderr_tail": scan.tail(result["stderr"]),
                }
            )
    write_json(
        output / "cluster-state.json",
        {
            "namespaces": scan.json(namespaces),
            "node_images": scan.json(images),
            "container_logs": log_tails,
        },
    )
