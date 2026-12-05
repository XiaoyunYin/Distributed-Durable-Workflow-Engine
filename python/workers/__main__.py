"""Minimal worker process used to validate the DUR-001 runtime topology."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading
import time
import urllib.request
from collections.abc import Callable
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING

from workers import __version__
from workers.k6_evidence import initialize
from workers.lifecycle import WorkerLifecycle, worker_identity
from workers.witness import campaign_witness, configured_witness

if TYPE_CHECKING:
    from workers.k6_effect import EffectAdapter
    from workers.kafka_worker import ControlFactory
    from workers.runner import DeploymentHook


class HealthHandler(BaseHTTPRequestHandler):
    lifecycle: WorkerLifecycle | None = None
    health_details: Callable[[], dict[str, object]] | None = None
    """Process health; this is not a claim that dependencies are available."""

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        if self.path == "/witness":
            witness = configured_witness()
            body = json.dumps(
                witness.inventory() if witness is not None else {"complete": False}
            ).encode()
            self.send_response(200 if witness is not None else 503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path == "/metrics" and self.lifecycle is not None:
            body = self.lifecycle.render().encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path not in {"/healthz", "/readyz"}:
            self.send_error(404)
            return
        details = type(self).health_details
        body = json.dumps(
            {
                "status": "ok",
                "worker_id": worker_identity(),
                "version": __version__,
                **(details() if details is not None else {}),
            }
        ).encode()
        self.send_response(
            503
            if self.path == "/readyz"
            and self.lifecycle is not None
            and self.lifecycle.drain.is_set()
            else 200
        )
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        return


def run(
    effect_factory: Callable[[], EffectAdapter] | None = None,
    *,
    deployment_hook: DeploymentHook | None = None,
    control_factory: ControlFactory | None = None,
    health_details: Callable[[], dict[str, object]] | None = None,
) -> None:
    from faults.client import FailpointClient

    from workers.j6 import Config as J6Config
    from workers.j6 import start_workers as start_j6_workers
    from workers.kafka_worker import start_pool
    from workers.recorded_activity import ProviderConfig, recorded_activity_enabled

    j4 = recorded_activity_enabled()
    j6 = J6Config.from_environment()
    if j6 is not None and (j4 or effect_factory or deployment_hook or control_factory):
        raise ValueError("J6 requires the standalone pure activity worker")
    if j4:
        ProviderConfig.validate_worker()
    host, port_text = os.getenv("WORKER_ADDR", "0.0.0.0:8081").rsplit(":", 1)
    server = ThreadingHTTPServer((host, int(port_text)), HealthHandler)
    logging.basicConfig(level=logging.INFO)
    mode = os.getenv("WORKER_DRAIN_MODE", "drain")
    if mode not in {"drain", "legacy"}:
        raise ValueError("WORKER_DRAIN_MODE must be drain or legacy")
    if j4 and mode != "drain":
        raise ValueError("J4 requires the bounded worker executor")
    lifecycle = WorkerLifecycle(float(os.getenv("WORKER_DRAIN_SECONDS", "30")), mode == "legacy")
    HealthHandler.lifecycle = lifecycle
    HealthHandler.health_details = health_details
    configured_witness()
    k6_evidence = initialize()
    process_done = threading.Event()
    watchdog = start_abort_watchdog(lifecycle, process_done)
    stopping = lifecycle.drain

    # A Python handler can interrupt Event.wait while its non-reentrant
    # condition lock is held. Even Event.set is unsafe here. Publish one plain
    # tuple; the normal coordinator owns all persistence and shutdown work.
    received: tuple[int, float] | None = None

    def stop(_signum: int, _frame: object) -> None:
        nonlocal received
        if received is None:
            received = (_signum, time.monotonic())

    coordinate_lock = threading.Lock()
    coordinated = False

    def coordinate_once() -> None:
        nonlocal coordinated
        if received is None or not coordinate_lock.acquire(blocking=False):
            return
        try:
            if coordinated:
                return
            signum, at = received
            if witness := campaign_witness():
                witness.trace("signal", {"signal": signum}, at=at)
            lifecycle.begin_drain()
            coordinated = True
        finally:
            coordinate_lock.release()

    def coordinate_stop() -> None:
        while not process_done.wait(0.01):
            coordinate_once()
            if coordinated:
                return

    signal_thread = threading.Thread(
        target=coordinate_stop, name="worker-signal-coordinator", daemon=True
    )
    signal_thread.start()

    if not lifecycle.legacy:
        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)

    threads = []
    if j6 is not None:
        threads = start_j6_workers(
            j6,
            os.getenv("KAFKA_BOOTSTRAP_SERVERS", ""),
            os.getenv("CONTROL_API_URL", "http://127.0.0.1:8080"),
            worker_identity(),
            lifecycle,
        )
    elif brokers := os.getenv("KAFKA_BOOTSTRAP_SERVERS"):
        start = (
            partial(start_pool, effect_factory=effect_factory)
            if effect_factory is not None
            else start_pool
        )
        if deployment_hook is not None:
            start = partial(start, deployment_hook=deployment_hook)
        if control_factory is not None:
            start = partial(start, control_factory=control_factory)
        threads = start(
            brokers,
            os.getenv("CONTROL_API_URL", "http://127.0.0.1:8080"),
            worker_identity(),
            stopping,
            int(os.getenv("WORKER_SLOTS", "4")),
            lifecycle,
        )
    # A worker process can participate in deterministic M5 campaigns without
    # making fault control a production dependency. With no endpoint this is a
    # no-op; with one, startup is acknowledged at a named boundary.
    failpoint = FailpointClient.from_environment()
    if failpoint is not None:
        fields: dict[str, object] = {"worker_id": worker_identity()}
        try:
            failpoint.hit("worker_ready", fields)
            failpoint.emit("released", "worker_ready", fields)
        finally:
            failpoint.close()

    if lifecycle.legacy:
        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
    print(
        json.dumps(
            {
                "event": "worker_foundation_started",
                "listen": f"{host}:{port_text}",
                "worker_id": worker_identity(),
            }
        ),
        flush=True,
    )
    # Both modes keep the main thread executing Python, even when the C-level
    # signal handler ran on another thread. The coordinator also covers startup.
    health_thread = threading.Thread(target=server.serve_forever, daemon=True)
    health_thread.start()
    checkpoint_at = time.monotonic()
    while not lifecycle.drain.wait(0.1):
        coordinate_once()
        if k6_evidence is not None and time.monotonic() >= checkpoint_at:
            k6_evidence.checkpoint()
            checkpoint_at += 1
    if lifecycle.legacy:
        server.shutdown()
        for thread in threads:
            thread.join(timeout=2)
    else:
        finish_drain(lifecycle, threads)
        server.shutdown()
    health_thread.join(timeout=1)
    server.server_close()
    if k6_evidence is not None:
        k6_evidence.checkpoint(terminal=True)
    process_done.set()
    signal_thread.join(timeout=1)
    if watchdog is not None:
        watchdog.join(timeout=1)


def start_abort_watchdog(
    lifecycle: WorkerLifecycle, process_done: threading.Event
) -> threading.Thread | None:
    if lifecycle.legacy:
        return None

    def enforce() -> None:
        lifecycle.drain.wait()
        if not process_done.wait(lifecycle.remaining()):
            lifecycle.abort.set()
            os._exit(0)

    watchdog = threading.Thread(target=enforce, name="worker-abort-deadline", daemon=True)
    watchdog.start()
    return watchdog


def finish_drain(lifecycle: WorkerLifecycle, threads: list[threading.Thread]) -> None:
    while True:
        with lifecycle.lock:
            pending = lifecycle.in_flight
        if not pending and not any(thread.is_alive() for thread in threads):
            return
        if lifecycle.aborted():
            # Daemon executor threads may be uncooperative. Never manufacture a
            # failure/result or wait for Python's executor atexit hooks (I13).
            os._exit(0)
        time.sleep(min(0.05, lifecycle.remaining()))


def healthcheck() -> None:
    url = os.getenv("WORKER_HEALTH_URL", "http://127.0.0.1:8081/healthz")
    with urllib.request.urlopen(url, timeout=2) as response:  # noqa: S310 - fixed local URL
        if response.status != 200:
            raise RuntimeError(f"unexpected health status {response.status}")


def run_task(arguments: list[str]) -> None:
    from workers.registry import default_registry
    from workers.runner import ActivityTask, runner_for_url

    parser = argparse.ArgumentParser(prog="python -m workers run-task")
    parser.add_argument(
        "--control-url", default=os.getenv("CONTROL_API_URL", "http://127.0.0.1:8080")
    )
    parser.add_argument("--workflow-id", required=True)
    parser.add_argument("--node-id", required=True)
    parser.add_argument("--iteration", type=int, default=0)
    parser.add_argument("--worker-id", default=worker_identity())
    parser.add_argument("--request-id", required=True)
    parser.add_argument("--activity", default="pure.echo")
    parser.add_argument("--version", default="v1")
    parser.add_argument("--input", default="null", dest="activity_input")
    parser.add_argument("--max-workers", type=int, default=4)
    args = parser.parse_args(arguments)
    task = ActivityTask(
        workflow_id=args.workflow_id,
        node_id=args.node_id,
        iteration=args.iteration,
        worker_id=args.worker_id,
        request_id=args.request_id,
        activity_name=args.activity,
        activity_version=args.version,
        input=json.loads(args.activity_input),
    )
    result = runner_for_url(args.control_url, default_registry(), args.max_workers).run_task(task)
    print(json.dumps(result, separators=(",", ":")))


def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "run-task":
        run_task(sys.argv[2:])
        return
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "command",
        choices=("run", "healthcheck", "version", "activity-registry"),
        nargs="?",
        default="run",
    )
    args = parser.parse_args()

    if args.command == "run":
        run()
    elif args.command == "healthcheck":
        healthcheck()
    elif args.command == "activity-registry":
        from workers.registry import default_registry

        print(json.dumps(default_registry().manifest()))
    else:
        print(__version__)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"worker command failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
