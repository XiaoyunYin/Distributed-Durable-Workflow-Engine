#!/usr/bin/env python3
"""Run many real single-request loadgen invocations under two-CPU affinity."""

from __future__ import annotations

import argparse
import hashlib
import http.server
import json
import os
import platform
import subprocess
import tempfile
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

ROOT = Path(__file__).resolve().parents[1]
CPU_OVERAGE_REASON = "generator CPU exceeded 80% for more than 1% of the measurement window"
MAX_SUB_INTERVAL_CPU_INVALID = 5


def classify_run(
    returncode: int, summary_file: bytes | None, stdout: str
) -> Literal["pass", "sub_interval_cpu_invalid", "fail"]:
    try:
        summary = json.loads(summary_file if summary_file is not None else stdout)
    except ValueError:
        return "fail"
    if not isinstance(summary, dict) or not isinstance(cpu := summary.get("generator_cpu"), dict):
        return "fail"
    if (
        returncode == 0
        and summary_file is not None
        and summary.get("status") == cpu.get("status") == "PASS"
    ):
        return "pass"
    if (
        returncode != 1
        or summary.get("status") != "FAIL"
        or cpu.get("status") != "FAIL"
        or summary.get("invalid_reason") != CPU_OVERAGE_REASON
        # The nested reason can also expose R168's CPU sample coverage failure.
        or cpu.get("invalid_reason", CPU_OVERAGE_REASON) != CPU_OVERAGE_REASON
    ):
        return "fail"

    window = cpu.get("window_seconds")
    interval = cpu.get("sampling_interval_ms")
    samples = cpu.get("samples")
    if (
        type(window) not in (int, float)
        or type(interval) is not int
        or not 0 < window * 1000 < interval
        or not isinstance(samples, list)
        or len(samples) != 1
        or not isinstance(samples[0], dict)
    ):
        return "fail"
    expected_outcomes = {
        "accepted": 1,
        "rejected": 0,
        "ambiguous": 0,
        "generator_capacity_missed": 0,
    }
    for key, expected in expected_outcomes.items():
        actual = summary.get(key)
        if type(actual) is not int or actual != expected:
            return "fail"
    return "sub_interval_cpu_invalid"


class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802 - stdlib handler API
        size = int(self.headers.get("Content-Length", "0"))
        request = json.loads(self.rfile.read(size))
        body = json.dumps(
            {"created": True, "workflow": {"workflow_id": request["workflow_id"]}}
        ).encode()
        self.send_response(201)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, _format: str, *_args: object) -> None:
        return


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--record-json", type=Path)
    args = parser.parse_args()
    if not hasattr(os, "sched_getaffinity"):
        raise SystemExit("two-CPU affinity verification requires Linux")
    allowed = sorted(os.sched_getaffinity(0))
    if len(allowed) < 2:
        raise SystemExit(f"runner exposes fewer than two CPUs: {allowed}")
    selected = set(allowed[:2])
    os.sched_setaffinity(0, selected)
    if os.sched_getaffinity(0) != selected:
        raise SystemExit("could not constrain the test process to two CPUs")

    binary = ROOT / "bin/dur050-loadgen"
    if not binary.is_file():
        raise SystemExit("CI-built bin/dur050-loadgen is missing")
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    failures = 0
    sub_interval_cpu_invalid = 0
    count = 1000
    started = datetime.now(UTC)
    try:
        with tempfile.TemporaryDirectory(prefix="dur050-cpu-loop-") as directory:
            root = Path(directory)
            config = root / "config.json"
            config.write_text(
                json.dumps(
                    {
                        "api_url": f"http://127.0.0.1:{server.server_port}",
                        "namespace": "dur050-cpuloop",
                        "run_id": "cpuloop",
                        "seed": 50050,
                        "families": [
                            {
                                "name": "seq-8",
                                "definition_id": "seq-v1",
                                "definition_version": 1,
                                "initial_node_id": "activity-0",
                                "payload": {"profile": "seq-8"},
                                "initial_input": {},
                            },
                            {
                                "name": "fanout-8",
                                "definition_id": "fanout-v1",
                                "definition_version": 1,
                                "initial_node_id": "root",
                                "payload": {"profile": "fanout-8"},
                                "initial_input": {},
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )
            env = os.environ.copy()
            env.pop("HOME", None)
            for index in range(1, count + 1):
                run_id = f"loop-{index:07d}"
                output = root / f"{run_id}.csv"
                result = subprocess.run(
                    [
                        str(binary),
                        "-config",
                        str(config),
                        "-single-family",
                        "seq-8",
                        "-run-id",
                        run_id,
                        "-rate",
                        "1",
                        "-count",
                        "1",
                        "-request-timeout",
                        "2s",
                        "-output",
                        str(output),
                    ],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=10,
                    check=False,
                )
                summary_path = Path(str(output) + ".summary.json")
                summary_file = summary_path.read_bytes() if summary_path.is_file() else None
                verdict = classify_run(result.returncode, summary_file, result.stdout)
                if verdict == "sub_interval_cpu_invalid":
                    sub_interval_cpu_invalid += 1
                elif verdict == "fail":
                    failures += 1
                    if failures <= 5:
                        summary_output = (
                            result.stdout
                            if summary_file is None
                            else summary_file.decode("utf-8", errors="replace")
                        )
                        print(
                            f"FAIL {run_id}: exit={result.returncode} "
                            f"output={summary_output.strip()} stderr={result.stderr.strip()}"
                        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
    completed = datetime.now(UTC)
    source_commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
    ).strip()
    passed = failures == 0 and sub_interval_cpu_invalid <= MAX_SUB_INTERVAL_CPU_INVALID
    record = {
        "schema": "dur050-loadgen-cpu-window-campaign.v1",
        "classification": "VALIDATION ONLY - NOT CAPACITY RESULTS",
        "status": "PASS" if passed else "FAIL",
        "runs": count,
        "failed_runs": failures,
        "sub_interval_cpu_invalid": sub_interval_cpu_invalid,
        "cpu_affinity": sorted(selected),
        "host_platform": platform.platform(),
        "source_commit": source_commit,
        "loadgen_binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "started_at_utc": started.isoformat().replace("+00:00", "Z"),
        "completed_at_utc": completed.isoformat().replace("+00:00", "Z"),
        "api": "local fake POST /v1/workflows returning 201; no AWS, SSM, PostgreSQL, or Kafka",
    }
    if args.record_json:
        args.record_json.parent.mkdir(parents=True, exist_ok=True)
        args.record_json.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    if not passed:
        raise SystemExit(
            f"single-request loop: {failures}/{count} failed on CPUs {sorted(selected)}; "
            f"{sub_interval_cpu_invalid=} (limit {MAX_SUB_INTERVAL_CPU_INVALID})"
        )
    print(json.dumps(record, sort_keys=True))
    print(
        f"PASS: {count} single-request runs; failures=0; {sub_interval_cpu_invalid=}; "
        f"CPU affinity={sorted(selected)}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
