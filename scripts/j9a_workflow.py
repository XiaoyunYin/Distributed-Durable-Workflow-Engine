"""J9a adapter for the approved J2 continuous episode and offline replay."""

from __future__ import annotations

import base64
import hashlib
import importlib
import importlib.util
import json
import subprocess
import sys
import time
from functools import partial
from pathlib import Path
from threading import Event
from typing import Any

from j2_observation_errors import report_error

SECOND = 10**9
ABOUND = 21_002
J2_HEAD = "df1bc3117d0d903a69b4a052aa61f95f30a3ffa8"
J2_IMAGE_ARTIFACT = 15002748377
J2_RUN = 46167877628


def tool(name: str) -> Any:
    return importlib.import_module(name)


def load_hosted_tools(pinned_source: Path) -> dict[str, str]:
    """Use the reviewed J9a harness patches with the pinned J2 dependencies."""
    sys.path.insert(0, str(pinned_source / "scripts"))
    files = {}
    for name in (
        "j2_qualify_volume",
        "j2_harness",
        "j2_schedule_rehearsal",
        "j2_relay_diagnostics",
        "j2_step_rehearsal",
        "j2_integrated_diagnostics",
    ):
        path = Path(__file__).with_name(f"{name}.py")
        spec = importlib.util.spec_from_file_location(name, path)
        if spec is None or spec.loader is None:
            raise ImportError(f"J9a hosted harness module unavailable: {name}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
        files[f"scripts/{path.name}"] = sha(path)
    files["scripts/j2_observation_errors.py"] = sha(
        Path(__file__).with_name("j2_observation_errors.py")
    )
    return files


def read(path: Path) -> Any:
    return json.loads(path.read_bytes())


def json_bytes(data: object) -> bytes:
    return (json.dumps(data, sort_keys=True, separators=(",", ":")) + "\n").encode()


def write(path: Path, data: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(json_bytes(data))


def require(condition: bool, diagnostic: str) -> None:
    if not condition:
        raise ValueError(diagnostic)


def sha(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def schedule(
    campaign: str, job: int, mode: str, namespace: str, origin: int, purpose: str = "pair"
) -> dict[str, Any]:
    j2 = tool("j2_schedule")
    run_id = f"j9a-{campaign}-{job}-{mode}"
    if purpose != "pair":
        run_id += f"-{purpose}"
    row: dict[str, Any] = j2.registered_schedule(
        campaign, f"job-{job}", "soak", run_id, namespace, origin, "A"
    )
    row.update(
        campaign_clock=True,
        scope="J9a matched registered J2 episode",
        worker_sleep_ms=tool("j2_step_rehearsal").DrainHarness.worker_sleep_ms,
        dispatch_journal=tool("j2_dispatch_journal").DISPATCH_JOURNAL,
    )
    require(row["count"] == row["population_bound"] == ABOUND, "J2 A population differs")
    return row


def install(driver: Any, sender: Path, pin: Path) -> None:
    """Install through the J2 hash-bound precommit installer."""
    j2 = tool("j2_schedule_rehearsal")
    witness = read(pin)
    fingerprint = tool("j2_qualification_evidence").file_record(sender)
    require(
        witness["source"] == J2_HEAD
        and witness["binary"] == fingerprint
        and witness["dispatch_journal"] == "precommit-v1"
        and witness["source_files"],
        "the J2 sender build differs from its approved pin",
    )
    app = tool("j2_harness").APP
    installed = driver.k(
        "-n",
        app,
        "exec",
        "-i",
        driver.observer,
        "--",
        "python",
        "-c",
        j2.INSTALL,
        j2.CONTINUOUS,
        fingerprint["sha256"],
        data=base64.b64encode(sender.read_bytes()).decode(),
        timeout=60,
    )
    require(
        installed.stdout.strip() == fingerprint["sha256"], "J2 sender digest differs in observer"
    )
    write(driver.output / "sender-install.json", {"manifest": witness, "binary": fingerprint})


def normalized(value: Any, run_id: str) -> Any:
    if isinstance(value, dict):
        return {key: normalized(item, run_id) for key, item in value.items()}
    if isinstance(value, list):
        return [normalized(item, run_id) for item in value]
    if isinstance(value, str):
        return value.replace(run_id, "<run>")
    return value


def replay_episode(path: Path, mode: str, bundle: Path) -> dict[str, object]:
    j2 = tool("j2_integrated_evidence")
    result = j2.summarize_episode(path)
    spec, drain = read(path / "schedule.json"), read(path / "drain-result.json")
    checker = read(path / "independent-checker.json")
    require(
        checker["verdict"] == "PASS"
        and checker["identities"] == drain["admitted"]
        and checker["snapshot"]
        == tool("j2_qualification_evidence").file_record(path / "snapshot.json")
        and (path / "recomputed-checker.json").is_file(),
        "independent J2 checker did not reproduce the live cut",
    )
    for cut in ("before", "after"):
        scrape_text = (path / f"relay-{cut}.prom").read_text(encoding="utf-8")
        require(
            bool(scrape_text)
            and ("# TYPE durable_j9a_relay_stage_seconds histogram" in scrape_text)
            == (not spec["run_id"].endswith("-bridge")),
            "retained workflow relay scrape has the wrong timing mode",
        )
    require(result["sender_valid"] is True, "invalid J2 sender")
    require(
        spec["periods"]
        == [
            {"rate": "7.136100570066256", "seconds": 1920, "count": 13702},
            {"rate": "24.33102566649034", "seconds": 300, "count": 7300},
        ]
        and spec["warmup_end_ns"] - spec["origin_ns"] == 120 * SECOND,
        "different J2 schedule",
    )
    raw = (path / "sender-journal.jsonl").read_bytes()
    expected, _ = tool("j2_drain").expected_arrivals(
        raw, spec, schedule_sha256=sha(path / "schedule.json")
    )
    cohort = []
    plan = json.loads(raw.split(b"\n", 1)[0])["plan"]["rows"]
    for request in plan:
        item = expected[request["key"]]
        payload = request["request"]["initial_input"]
        cohort.append(
            (
                item["scheduled_ns"] - spec["origin_ns"],
                request["activity"],
                normalized(payload, spec["run_id"]),
                normalized(item["result"], spec["run_id"]),
            )
        )
    require(len(cohort) == ABOUND, "J2 checked sender population changed")
    plan_sha = hashlib.sha256(json.dumps(sorted(cohort), sort_keys=True).encode()).hexdigest()
    is_expiry = drain.get("classification") == "drain_failure"
    step = result["cohorts"]["step"]["gate"]
    require(step["status"] in {"pass", "failed_gate"}, "unchecked J2 overload-step gate")
    step_status = "overload_unconfirmed" if not step.get("sustained_growth") else step["status"]
    quiet = (
        0 if is_expiry else drain["quiet_end_lower_mono_ns"] - drain["quiet_start_upper_mono_ns"]
    )
    telemetry = tool("j2_measure_telemetry")
    scrape = read(path / "cell-scrape-evidence.json")
    require(
        scrape == telemetry.cell_samples(read(path / "prometheus-samples.json"), spec)
        and bool(scrape["coverage"])
        and not telemetry.coverage_gaps(scrape),
        "required J2 scrape coverage is incomplete",
    )
    return {
        "mode": mode,
        "seed": spec["seed"],
        "run_id": spec["run_id"],
        "normalized_slots_sha256": plan_sha,
        "origin_ns": spec["origin_ns"],
        "stop_ns": spec["stop_ns"],
        "checked_population": spec["count"],
        "admitted": drain["admitted"],
        "succeeded": drain["succeeded"],
        "unpublished": drain["unpublished"],
        "active_claims": drain["claimed"],
        "coverage_ok": True,
        "sender_valid": True,
        "checked": True,
        "replay_verified": True,
        "drain": "drain_failure" if is_expiry else "pass",
        "drain_ns": round(drain["drain_seconds"] * SECOND),
        "quiet_ns": quiet,
        "step_verdict": step_status,
        "checked_episode_path": path.relative_to(bundle).as_posix(),
    }


def run_episode(
    driver: Any, sender: Path, pin: Path, campaign: str, job: int, mode: str, purpose: str
) -> None:
    drain_tool = tool("j2_step_rehearsal")
    j2 = tool("j2_schedule_rehearsal")
    app = tool("j2_harness").APP
    driver.observer = driver.pod(app, "observer")["metadata"]["name"]
    driver.workers = driver.kube("pods", "-n", app, "-l", "app=worker")["items"]
    driver.pod_journal = j2.STEP_JOURNAL
    driver.journal_name = "sender-journal.jsonl"
    driver.install_checker()
    install(driver, sender, pin)
    diagnostics = tool("j2_integrated_diagnostics")
    cancelled = Event()
    runner_io = diagnostics.RunnerIOWatch(cancelled)
    try:
        with diagnostics.attribution_samples(driver, campaign=True, runner_io=runner_io):
            try:
                drain_tool.exercise_drain(
                    driver,
                    lambda: schedule(
                        campaign, job, mode, app, time.time_ns() + 30 * SECOND, purpose
                    ),
                    stepped=True,
                    execute=partial(j2.run_precommitted, cancelled=cancelled),
                    cancelled=cancelled,
                    check_abort=runner_io.check,
                )
            except tool("j2_drain").DrainExpired as error:
                require(error.result.get("check_status") == "PASS", "unchecked J2 expiry")
    except Exception as error:
        report_error(driver, error, "main")
        if runner_io.error is not None and runner_io.error is not error:
            raise runner_io.error from error
        raise
    runner_io.check()


def phase_histogram(binary: Path, path: Path) -> None:
    with (
        (path / "phase-rows.json").open("rb") as source,
        (path / "workflow.prom").open("wb") as out,
    ):
        subprocess.run([str(binary)], stdin=source, stdout=out, check=True, timeout=30)
