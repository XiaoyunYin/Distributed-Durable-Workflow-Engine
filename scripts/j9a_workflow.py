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
from decimal import Decimal
from functools import partial
from pathlib import Path
from threading import Event
from typing import Any

from j2_observation_errors import report_error

SECOND = 10**9
ABOUND = 21_002
MAXIMUM_GAP_NS = 5 * SECOND
ATTEMPT_LOG_LIMIT = 8 << 20
ATTEMPT_CLASSES = {
    "none",
    "statement_timeout",
    "context_deadline",
    "connection",
    "other_db",
    "decode",
    "unknown",
}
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


class StepStop(ValueError):
    def __init__(self, record: dict[str, Any]) -> None:
        self.record = record
        super().__init__(record["reason"])


def step_diagnostics(path: Path, spec: dict[str, Any]) -> dict[str, Any]:
    """Replay each registered series, preserving whatever evidence remains usable."""
    unavailable: list[str] = []
    metrics = tool("j2_qualify_volume").METRICS
    raw: dict[str, Any] = {}
    try:
        raw = read(path / "prometheus-samples.json")
        require(isinstance(raw, dict), "invalid Prometheus inventory")
    except (OSError, ValueError):
        raw = {}
        unavailable.append("prometheus-samples.json")
    points: dict[str, dict[Decimal, Decimal]] = {}
    for name in metrics:
        try:
            (series,) = raw[name]
            values = [(Decimal(str(t)), Decimal(str(v))) for t, v in series["values"]]
            require(all(t.is_finite() and v.is_finite() for t, v in values), "nonfinite")
            require(len(dict(values)) == len(values), "duplicate scrape time")
            if name in {"up", "j2_query_ok"}:
                require(all(v in (0, 1) for _, v in values), "invalid health observation")
            points[name] = dict(values)
        except (KeyError, TypeError, ValueError, ArithmeticError):
            unavailable.append(f"prometheus-samples.json:{name}")

    def schedule_time(key: str) -> int | None:
        value = spec.get(key)
        if type(value) is int:
            return value
        unavailable.append(f"schedule.json:{key}")
        return None

    origin, start, end = (schedule_time(key) for key in ("origin_ns", "hold_end_ns", "stop_ns"))
    if start is not None and end is not None and start >= end:
        unavailable.append("schedule.json:invalid step window")
    if origin is not None and end is not None and origin >= end:
        unavailable.append("schedule.json:invalid health count window")
    health = ("up", "j2_query_ok", "j2_sample_timestamp_seconds")
    stamps: dict[Decimal, int] = {}
    if all(name in points for name in health):
        up, ok, stamp = (points[name] for name in health)
        stamps = {t: int(ns * SECOND) for t, ns in stamp.items() if up.get(t) == ok.get(t) == 1}
    coverage = {}
    affected: list[str] = []
    for name in metrics:
        gap, empty = None, None
        if (
            start is not None
            and end is not None
            and start < end
            and name in points
            and all(key in points for key in health)
        ):
            edges = [start + (end - start) * i // 6 for i in range(7)]
            actual = sorted(
                {ns for t, ns in stamps.items() if t in points[name] and start <= ns < end}
            )
            ordered = [start, *actual, end]
            gap = max(b - a for a, b in zip(ordered, ordered[1:], strict=False))
            empty = [
                i + 1
                for i, (lo, hi) in enumerate(zip(edges, edges[1:], strict=False))
                if not any(lo <= ns < hi for ns in actual)
            ]
            if gap > MAXIMUM_GAP_NS or empty:
                affected.append(name)
        coverage[name] = {"maximum_gap_ns": gap, "empty_bins": empty}

    def count(name: str) -> int | None:
        if origin is None or end is None or origin >= end or name not in points:
            return None
        return sum(v == 0 for t, v in points[name].items() if origin <= t * SECOND < end)

    return {
        "cohort": "step",
        "start_ns": start,
        "end_ns": end,
        "allowed_maximum_gap_ns": MAXIMUM_GAP_NS,
        "affected_series": affected,
        "series": coverage,
        "failed_queries": count("j2_query_ok"),
        "failed_scrapes": count("up"),
        "health_count_window_ns": [origin, end],
        "unavailable_inputs": unavailable,
    }


def step_stop(
    path: Path,
    spec: dict[str, Any],
    cohort: dict[str, Any],
    diagnostics: dict[str, Any],
    reason: str,
    identity: dict[str, Any],
) -> StepStop:
    missing = list(diagnostics["unavailable_inputs"])

    def field(source: dict[str, Any], key: str, kind: type[Any], label: str) -> Any:
        value = source.get(key)
        if type(value) is kind:
            return value
        missing.append(f"{label}:{key}")
        return None

    gate = cohort.get("gate")
    if not isinstance(gate, dict):
        gate = {}
    context = {**spec, **identity}
    fields = {
        name: field(context, name, kind, "workflow identity")
        for name, kind in (
            ("campaign", str),
            ("head", str),
            ("kind", str),
            ("job", int),
            ("arm_index", int),
            ("mode", str),
        )
    }
    successes = field(cohort, "in_window_success", list, "cohorts.json:step")
    return StepStop(
        {
            "schema": "j9a.step-stop.v1",
            "reason": reason,
            **fields,
            **diagnostics,
            "run_id": field(spec, "run_id", str, "schedule.json"),
            "j2_status": field(gate, "status", str, "cohorts.json:step:gate"),
            "gate_maximum_gap_ns": field(
                gate, "maximum_sample_gap_ns", int, "cohorts.json:step:gate"
            ),
            **{
                name: field(cohort, name, int, "cohorts.json:step")
                for name in ("offered", "admitted", "checked_success")
            },
            "in_window_success_count": len(successes) if successes is not None else None,
            "episode_path": path.as_posix(),
            "unavailable_inputs": missing,
        }
    )


def replay_attempts(path: Path, spec: dict[str, Any]) -> dict[str, Any]:
    raw = path / "exporter-attempts.jsonl"
    capture = read(path / "exporter-attempt-capture.json")
    data = raw.read_bytes()
    require(
        capture["collector_loss"] is False
        and capture["truncated"] is False
        and 0 < len(data) < ATTEMPT_LOG_LIMIT
        and data.endswith(b"\n")
        and capture["sha256"] == sha(raw),
        "exporter attempt capture is incomplete",
    )
    utc_ns = tool("j2_offline").utc_ns
    starts = ends = 0
    sources: set[int] = set()
    classes = dict.fromkeys(sorted(ATTEMPT_CLASSES), 0)
    lines = data.splitlines()
    for sequence, line in enumerate(lines, 1):
        row = json.loads(line)
        start, end, duration = (row[k] for k in ("start_unix_ns", "end_unix_ns", "duration_ns"))
        require(
            type(row["sequence"]) is int
            and row["sequence"] == sequence
            and all(type(value) is int for value in (start, end, duration))
            and 0 < start <= end
            and start >= ends
            and duration >= 0,
            "invalid exporter attempt sequence or serial brackets",
        )
        if sequence == 1:
            starts = start
        ends = end
        failure_class, stamp = row["failure_class"], row["sampled_at"]
        require(
            failure_class in ATTEMPT_CLASSES
            and row["outcome"] == ("success" if failure_class == "none" else "failure")
            and (stamp is not None or failure_class != "none"),
            "invalid exporter attempt outcome or missing DB timestamp",
        )
        if stamp is not None:
            require(isinstance(stamp, str) and stamp.endswith("Z"), "invalid DB timestamp")
            try:
                source = utc_ns(stamp)
            except (AttributeError, ValueError) as error:
                raise ValueError("invalid DB timestamp") from error
            require(source % 1000 == 0, "DB timestamp differs from microsecond exposition")
            if failure_class == "none":
                sources.add(source)
        classes[failure_class] += 1
    lower, upper = (capture[k] for k in ("start_unix_ns", "end_unix_ns"))
    require(
        type(lower) is int
        and type(upper) is int
        and lower <= upper
        and starts <= spec["origin_ns"] < spec["stop_ns"] <= ends <= upper
        and ends >= lower - 5 * SECOND
        and bool(capture["pod_uid"]),
        "exporter attempt capture does not span the episode",
    )
    raw_series = read(path / "prometheus-samples.json")
    up, ok, timestamps = (
        dict(raw_series[name][0]["values"])
        for name in ("up", "j2_query_ok", "j2_sample_timestamp_seconds")
    )
    require(
        all(
            stamp in sources
            for at, value in timestamps.items()
            if Decimal(up.get(at, 0)) == Decimal(ok.get(at, 0)) == 1
            and spec["origin_ns"] <= (stamp := int(Decimal(value) * SECOND)) < spec["stop_ns"]
        ),
        "a healthy scrape has no successful DB attempt",
    )
    return {
        "records": len(lines),
        "failure_classes": classes,
        "sha256": capture["sha256"],
        "first_start_unix_ns": starts,
        "last_end_unix_ns": ends,
    }


def replay_episode(
    path: Path,
    mode: str,
    bundle: Path,
    *,
    identity: dict[str, Any] | None = None,
    coverage_out: dict[str, Any] | None = None,
) -> dict[str, object]:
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
    normalized_cohort = []
    plan = json.loads(raw.split(b"\n", 1)[0])["plan"]["rows"]
    for request in plan:
        item = expected[request["key"]]
        payload = request["request"]["initial_input"]
        normalized_cohort.append(
            (
                item["scheduled_ns"] - spec["origin_ns"],
                request["activity"],
                normalized(payload, spec["run_id"]),
                normalized(item["result"], spec["run_id"]),
            )
        )
    require(len(normalized_cohort) == ABOUND, "J2 checked sender population changed")
    plan_sha = hashlib.sha256(
        json.dumps(sorted(normalized_cohort), sort_keys=True).encode()
    ).hexdigest()
    is_expiry = drain.get("classification") == "drain_failure"
    cohort = result["cohorts"].get("step")
    if not isinstance(cohort, dict):
        cohort = {}
    gate = cohort.get("gate")
    step = gate if isinstance(gate, dict) else {}
    diagnostics = step_diagnostics(path, spec)
    stop_identity = {"mode": mode, **(identity or {})}
    status = step.get("status")
    if not isinstance(status, str) or status not in {"pass", "failed_gate"}:
        raise step_stop(
            path.relative_to(bundle),
            spec,
            cohort,
            diagnostics,
            "J9A_STEP_GATE_INVALID",
            stop_identity,
        )
    if diagnostics["affected_series"] or diagnostics["unavailable_inputs"]:
        raise step_stop(
            path.relative_to(bundle),
            spec,
            cohort,
            diagnostics,
            "J9A_STEP_COVERAGE_INVALID",
            stop_identity,
        )
    step_status = "overload_unconfirmed" if not step.get("sustained_growth") else status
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
    if coverage_out is not None:
        coverage_out.update(
            diagnostics,
            j2_status=step["status"],
            gate_maximum_gap_ns=step["maximum_sample_gap_ns"],
            attempts=replay_attempts(path, spec),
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
