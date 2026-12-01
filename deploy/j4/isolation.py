"""J4 startup probe using the measured caller's identity and network namespace."""

from __future__ import annotations

import errno
import http.client
import io
import json
import os
import socket
import subprocess
import sys
import time
import traceback
from collections.abc import Callable, Iterator
from contextlib import contextmanager, redirect_stderr
from ipaddress import IPv4Address
from pathlib import Path
from typing import Any, Literal, TypedDict, cast, get_args

from workers.recorded_caller import verify_caller
from workers.recorded_probe import (
    clock_sample,
    connects,
    inventory,
    probe_targets,
    stub_ready,
    udp_reachable,
)
from workers.recorded_wire import (
    CALLER_UID,
    MAX_IPC,
    DeadlineReader,
    caller_environment,
    remaining,
    strict_json,
)

from deploy.j4.redaction import Scan, secret_environment

ISOLATION_NS = 15_000_000_000
# Six TCP checks and one UDP check take up to 1.75 s. Leave time for the proof and exit.
CALLER_DENIAL_RESERVE_NS = 2_250_000_000
INTERVAL_NS = 500_000_000
MAX_ATTEMPTS = (ISOLATION_NS - CALLER_DENIAL_RESERVE_NS + INTERVAL_NS - 1) // INTERVAL_NS
STDERR_BYTES = 1024
ROOT = Path(__file__).resolve().parents[2]
AttemptReason = Literal[
    "ready", "connection_refused", "timeout", "unreachable", "socket_error", "invalid_response"
]


class ProbeAttempt(TypedDict):
    started_ns: int
    duration_ns: int
    reason: AttemptReason


def wait_stub(
    target: tuple[str, int], deadline_ns: int, record: Callable[[ProbeAttempt], None]
) -> dict[str, str | int]:
    last = None
    while (started := time.monotonic_ns()) < deadline_ns:
        reason: AttemptReason
        try:
            clock = stub_ready(target)
        except (ValueError, http.client.HTTPException):
            record(
                {
                    "started_ns": started,
                    "duration_ns": time.monotonic_ns() - started,
                    "reason": "invalid_response",
                }
            )
            raise
        except OSError as error:
            if isinstance(error, ConnectionRefusedError):
                reason = "connection_refused"
            elif isinstance(error, TimeoutError):
                reason = "timeout"
            elif error.errno in {errno.EHOSTUNREACH, errno.ENETUNREACH}:
                reason = "unreachable"
            else:
                reason = "socket_error"
            now = time.monotonic_ns()
            record({"started_ns": started, "duration_ns": now - started, "reason": reason})
            if reason == "socket_error":
                raise
            last = error
            if now < deadline_ns:
                time.sleep(min(INTERVAL_NS, deadline_ns - now) / 1e9)
        else:
            ended = time.monotonic_ns()
            reason = "ready" if ended < deadline_ns else "timeout"
            record({"started_ns": started, "duration_ns": ended - started, "reason": reason})
            if reason == "timeout":
                raise TimeoutError("J4 stub answered after the reachability deadline")
            return clock
    raise TimeoutError("J4 isolated caller could not reach the stub before the deadline") from last


def denied_targets(
    role: str, targets: dict[str, tuple[str, int]], names: tuple[str, ...]
) -> dict[str, bool]:
    denied = {}
    for name in names:
        if connects(targets[name]):
            raise RuntimeError(f"{role} reached forbidden J4 target: {name}")
        denied[name] = True
    if udp_reachable(targets["dns"]):
        raise RuntimeError(f"{role} reached forbidden J4 target: dns_udp")
    denied["dns_udp"] = True
    return denied


def caller_proof(
    stub: IPv4Address, deadline_ns: int, record: Callable[[ProbeAttempt], None]
) -> dict[str, object]:
    targets = probe_targets(stub)
    credential_inventory = inventory("caller")
    positive = wait_stub(targets["stub"], deadline_ns - CALLER_DENIAL_RESERVE_NS, record)
    denied = denied_targets(
        "provider caller", targets, tuple(name for name in targets if name != "stub")
    )
    return {
        "stub": positive,
        "denied": denied,
        "inventory": credential_inventory,
        "targets": targets,
        **clock_sample(),
    }


@contextmanager
def startup_caller(
    stub: IPv4Address, deadline_ns: int
) -> Iterator[tuple[socket.socket, subprocess.Popen[bytes]]]:
    if sys.platform != "linux":
        raise RuntimeError("J4 provider caller requires Linux")
    parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    with parent, child:
        process = subprocess.Popen(
            [
                sys.executable,
                "-B",
                "-s",
                "-m",
                "deploy.j4.isolation",
                str(child.fileno()),
                str(stub),
                str(deadline_ns),
            ],
            cwd=ROOT,
            env=caller_environment(ROOT / "python"),
            user=CALLER_UID,
            group=CALLER_UID,
            extra_groups=(),
            close_fds=True,
            pass_fds=(child.fileno(),),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        child.close()
        try:
            yield parent, process
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()


def valid_attempt(row: object, deadline_ns: int) -> bool:
    return (
        isinstance(row, dict)
        and row.keys() == {"started_ns", "duration_ns", "reason"}
        and type(row["started_ns"]) is int
        and deadline_ns - ISOLATION_NS <= row["started_ns"] < deadline_ns
        and type(row["duration_ns"]) is int
        and 0 <= row["duration_ns"] <= ISOLATION_NS
        and row["reason"] in get_args(AttemptReason)
    )


def read_proof(stub: IPv4Address, deadline_ns: int) -> tuple[dict[str, Any], list[ProbeAttempt]]:
    attempts: list[ProbeAttempt] = []
    stderr = ""
    proof = None
    issue = None
    with startup_caller(stub, deadline_ns) as (sock, process):
        try:
            with DeadlineReader(sock, deadline_ns).makefile("rb") as stream:
                while True:
                    raw = stream.readline(MAX_IPC + 1)
                    if len(raw) > MAX_IPC:
                        issue = "oversize"
                        break
                    if not raw.endswith(b"\n"):
                        issue = "no_proof_line"
                        break
                    frame = strict_json(raw)
                    if not isinstance(frame, dict):
                        raise ValueError("invalid startup probe frame")
                    if frame.keys() == {"attempt"}:
                        row = frame["attempt"]
                        if len(attempts) == MAX_ATTEMPTS or not valid_attempt(row, deadline_ns):
                            raise ValueError("invalid startup probe attempt")
                        attempts.append(cast(ProbeAttempt, row))
                    elif frame.keys() == {"proof", "stderr"} and isinstance(frame["stderr"], str):
                        proof, stderr = frame["proof"], frame["stderr"]
                        break
                    else:
                        raise ValueError("invalid startup probe frame")
            if issue != "oversize":
                process.wait(timeout=remaining(deadline_ns))
        except (ValueError, RecursionError):
            issue = "invalid_proof"
        except (TimeoutError, subprocess.TimeoutExpired):
            issue = "timeout"

    if issue is None:
        if process.returncode != 0:
            issue = "non_zero_exit"
        elif proof is None:
            issue = "no_proof_line"
        elif isinstance(proof, dict) and attempts and attempts[-1]["reason"] == "ready":
            return proof, attempts
        else:
            issue = "invalid_proof"
    # The subprocess receives only caller_environment(). Also scan the parent's environment.
    scan = Scan(value for _, value in secret_environment(os.environ))
    safe_attempts = scan.text(json.dumps(attempts, separators=(",", ":")))
    stderr_tail = scan.tail(stderr, limit=STDERR_BYTES)
    raise RuntimeError(
        f"J4 provider-isolation probe failed: {issue}, exit_code={process.returncode}, "
        f"attempts={safe_attempts}, stderr_tail={json.dumps(stderr_tail, ensure_ascii=False)}"
    )


def main() -> None:
    fd, addr, deadline = sys.argv[1:]
    # Keep the real descriptors identical to the measured caller. Send Python stderr inside
    # the private IPC frame so only the parent can scan it before it reaches container logs.
    with socket.socket(fileno=int(fd)) as ipc, io.StringIO() as stderr:

        def send(frame: dict[str, object]) -> None:
            ipc.sendall(json.dumps(frame, separators=(",", ":")).encode() + b"\n")

        proof = None
        with redirect_stderr(stderr):
            try:
                verify_caller(ipc)
                proof = caller_proof(
                    IPv4Address(addr), int(deadline), lambda attempt: send({"attempt": attempt})
                )
            except Exception:
                traceback.print_exc(limit=6)
        send({"proof": proof, "stderr": stderr.getvalue()})
    raise SystemExit(int(proof is None))


if __name__ == "__main__":
    main()
