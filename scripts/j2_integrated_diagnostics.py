"""Bounded, passive attribution samples outside the locked J2 exporter."""

import json
import time
from contextlib import contextmanager
from pathlib import Path
from threading import Event, Thread

from j2_observation_errors import report_error
from j2_qualification_evidence import write
from j2_relay_diagnostics import bracketed

INTERVAL_SECONDS = 15
IO_PRESSURE_PERCENT = 10.0
IOWAIT_PERCENT = 10.0


class RunnerIOFault(RuntimeError):
    classification = "runner-io-fault"

    def __init__(self, pressure, iowait, evidence):
        super().__init__(f"runner-io-fault: I/O some avg10={pressure:.2f}%, iowait={iowait:.2f}%")
        self.evidence = evidence


class RunnerIOWatch:
    """Classify a joint crossing on adjacent, valid runner samples."""

    def __init__(self, cancelled):
        self.cancelled = cancelled
        self.previous = None
        self.fault = None
        self.error = None
        self.sampler_error = None

    def observe(self, runner):
        previous, self.previous = self.previous, None
        if runner is None:
            return
        value = runner["value"]
        stamp = runner["upper_mono_ns"]
        (cpu,) = [line.split() for line in value["stat"].splitlines() if line.startswith("cpu ")]
        ticks = tuple(map(int, cpu[1:9]))  # guest fields are already included in user/nice
        (some,) = [
            line.split()[1:]
            for line in value["pressure/io"].splitlines()
            if line.startswith("some ")
        ]
        pressure = float(dict(part.split("=", 1) for part in some)["avg10"])
        if len(ticks) != 8 or min(ticks) < 0 or not 0 <= pressure <= 100:
            raise ValueError("invalid runner CPU counters or I/O pressure")
        self.previous = (stamp, ticks)
        if previous is None or self.error is not None:
            return
        first_stamp, first_ticks = previous
        change = tuple(end - start for start, end in zip(first_ticks, ticks, strict=True))
        total = sum(change)
        if stamp <= first_stamp or min(change) < 0 or total <= 0:
            return
        iowait = 100 * change[4] / total
        if pressure >= IO_PRESSURE_PERCENT and iowait >= IOWAIT_PERCENT:
            self.fault = {
                "previous_upper_mono_ns": first_stamp,
                "upper_mono_ns": stamp,
                "some_avg10_percent": pressure,
                "iowait_percent": iowait,
                "some_avg10_threshold_percent": IO_PRESSURE_PERCENT,
                "iowait_threshold_percent": IOWAIT_PERCENT,
            }
            self.error = RunnerIOFault(pressure, iowait, self.fault)
            self.cancelled.set()
            return self.fault

    def check(self):
        if self.error is not None:
            raise self.error
        if self.sampler_error is not None:
            raise RuntimeError("J9A_ATTRIBUTION_SAMPLER_FAILED") from self.sampler_error


# Projection from J3 R405's pg_stat_activity/pg_locks diagnostic (94f5373).
# DrainHarness.read_database supplies the read-only transaction and 2 s timeout.
PG_SNAPSHOT = """
SELECT json_build_object(
    'sampled_at', clock_timestamp(),
    'pg_stat_activity', (SELECT coalesce(json_agg(a), '[]') FROM (
        SELECT pid, leader_pid, datname, usename, application_name, backend_type, state,
               wait_event_type, wait_event, xact_start, query_start, state_change,
               backend_xid, backend_xmin, query_id
        FROM pg_catalog.pg_stat_activity WHERE pid <> pg_backend_pid()) AS a),
    'pg_locks', (SELECT coalesce(json_agg(l), '[]') FROM pg_catalog.pg_locks AS l)
);
"""
PG_DATABASE_COUNTERS = """
    'database_counters', (SELECT row_to_json(s) FROM (
        SELECT xact_commit, xact_rollback, blks_read, blks_hit, blk_read_time, blk_write_time
        FROM pg_catalog.pg_stat_database WHERE datname = current_database()) AS s),
"""


@contextmanager
def attribution_samples(driver, *, campaign=False, runner_io=None):
    output = driver.output
    done = Event()
    query = PG_SNAPSHOT
    if campaign:
        query = query.replace("    'sampled_at'", PG_DATABASE_COUNTERS + "    'sampled_at'")
    write(
        output / "attribution-sampler.json",
        {
            "interval_seconds": INTERVAL_SECONDS,
            "max_additional_database_sessions": 1,
            "connection_budget": "second existing future-monitor reservation",
            "node_samples": ["observer-resources.tsv", "relay-resources.tsv"],
        },
    )

    def sample_rows():
        target = time.monotonic()
        with (output / "attribution-samples.jsonl").open("a", encoding="utf-8") as stream:
            while not done.wait(max(0, target - time.monotonic())):
                started = time.monotonic_ns()
                row = {"unix_ns": time.time_ns(), "errors": {}}
                sources = {
                    "postgres": lambda: json.loads(driver.read_database(query)),
                    "kafka_groups": lambda: (
                        driver.kafka(
                            "consumer-groups",
                            "--describe",
                            "--offsets",
                            "--all-groups",
                            record=False,
                            timeout=5,
                        ).stdout
                    ),
                    "runner": lambda: {
                        name: (Path("/proc") / name).read_text()
                        for name in (
                            "stat",
                            "loadavg",
                            "pressure/cpu",
                            "pressure/io",
                            "pressure/memory",
                        )
                    },
                }
                # Publish a stop signal promptly even when the DB or broker probe is slow.
                if runner_io is not None:
                    sources = {"runner": sources.pop("runner"), **sources}
                for name, probe in sources.items():
                    if done.is_set() and "runner_io_fault" not in row:
                        break
                    try:
                        value, bounds = bracketed(probe)
                        row[name] = {**bounds, "value": value}
                        if name == "runner" and runner_io is not None:
                            fault = runner_io.observe(row[name])
                            if fault is not None:
                                row["runner_io_fault"] = fault
                    except (OSError, ValueError, KeyError) as error:
                        row["errors"][name] = str(error)
                        report_error(driver, error, f"attribution-sampler:{name}")
                        if name == "runner" and runner_io is not None:
                            runner_io.observe(None)
                row["wall_ns"] = time.monotonic_ns() - started
                stream.write(json.dumps(row) + "\n")
                stream.flush()
                target = max(time.monotonic(), target + INTERVAL_SECONDS)

    def sample():
        try:
            sample_rows()
        except Exception as error:
            if runner_io is None:
                raise
            runner_io.sampler_error = error
            report_error(driver, error, "attribution-sampler")
            runner_io.cancelled.set()

    thread = Thread(target=sample, name="j2-attribution-sampler", daemon=True)
    thread.start()
    try:
        yield
    finally:
        done.set()
        thread.join(15)
        if thread.is_alive():
            error = TimeoutError("bounded attribution sampler did not exit")
            report_error(driver, error, "attribution-sampler")
            raise error
