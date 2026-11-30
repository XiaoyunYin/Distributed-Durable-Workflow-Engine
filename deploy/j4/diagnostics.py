"""Redacted evidence for a stopped hosted J4 controller."""

from __future__ import annotations

import base64
import json
import os
import re
import subprocess
import time
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote, urlsplit

from psycopg import ProgrammingError
from psycopg.conninfo import conninfo_to_dict

from deploy.j4.evidence import write_json
from scripts.dur053_k6_b_evidence import CREDENTIAL_PATTERN

REDACTED = "<redacted>"
TAIL_BYTES = 4096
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

    def tail(self, value: str | bytes | None) -> str:
        if isinstance(value, bytes):
            value = value.decode("utf-8", errors="replace")
        return self.text(value or "").encode()[-TAIL_BYTES:].decode("utf-8", errors="ignore")

    def json(self, value: Any) -> Any:
        if isinstance(value, str):
            return self.text(value)
        if isinstance(value, list):
            return [self.json(item) for item in value]
        if isinstance(value, dict):
            return {key: self.json(item) for key, item in value.items()}
        return value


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
        self.details = {
            "argv": [
                arg if arg == REDACTED or arg.endswith("=" + REDACTED) else argv_scan.text(arg)
                for arg in argv
            ],
            "exit_code": error.returncode
            if isinstance(error, subprocess.CalledProcessError)
            else None,
            "timeout": isinstance(error, subprocess.TimeoutExpired),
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


def stdin_values(data: str | None) -> Iterable[str]:
    if data:
        yield data
        try:
            value = json.loads(data)
        except ValueError:
            return
        yield from json_values(value)


def write_failure(output: Path, stage: str, error: Exception) -> Scan | None:
    path = output / "stage-failure.json"
    if path.exists():
        return None
    if isinstance(error, (subprocess.CalledProcessError, subprocess.TimeoutExpired)):
        error = CommandFailure(error.cmd, error)
    scan = error.scan if isinstance(error, CommandFailure) else Scan(environment_values(os.environ))
    details = (
        error.details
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
    write_json(path, {"stage": stage, **details})
    return scan


def capture_state(
    output: Path,
    cluster: str,
    namespace: str | None,
    run: Callable[[list[str], float], subprocess.CompletedProcess[str]],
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
