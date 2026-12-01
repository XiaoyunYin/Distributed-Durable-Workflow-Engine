"""Runner I/O classification for J9a (R480 thresholds, q6 persistence rule).

This module is dependency-free so the pre-arm runner screen can use it before
the pinned J2 tools load. ``j2_integrated_diagnostics`` re-exports it for the
qualification, pair and bridge workflow episodes and the seeded windows.

A joint crossing is ``some avg10`` and interval iowait both at least 10.00%.
q6 confirms a fault only on two consecutive crossings drawn from three
adjacent valid readings, each interval spanning at least 14 s and less than
30 s by the upper monotonic brackets. A non-crossing, ineligible, regressing
or non-positive interval breaks the streak. A missing or malformed reading
breaks adjacency. Each watcher starts fresh, so a seeded window and a workflow
episode never share a streak.
"""

from __future__ import annotations

from threading import Event
from typing import Any

IO_PRESSURE_PERCENT = 10.0
IOWAIT_PERCENT = 10.0
CONFIRMING_CROSSINGS = 2
MIN_INTERVAL_NS = 14 * 10**9
MAX_INTERVAL_NS = 30 * 10**9


class RunnerIOFault(RuntimeError):
    classification = "runner-io-fault"

    def __init__(self, pressure: float, iowait: float, evidence: dict[str, Any]) -> None:
        super().__init__(f"runner-io-fault: I/O some avg10={pressure:.2f}%, iowait={iowait:.2f}%")
        self.evidence = evidence


def parse_reading(runner: dict[str, Any]) -> tuple[int, tuple[int, ...], float]:
    """Return the upper monotonic stamp, aggregate CPU ticks and I/O some avg10."""
    value = runner["value"]
    stamp = int(runner["upper_mono_ns"])
    (cpu,) = [line.split() for line in value["stat"].splitlines() if line.startswith("cpu ")]
    ticks = tuple(map(int, cpu[1:9]))  # guest fields are already included in user/nice
    (some,) = [
        line.split()[1:] for line in value["pressure/io"].splitlines() if line.startswith("some ")
    ]
    pressure = float(dict(part.split("=", 1) for part in some)["avg10"])
    if len(ticks) != 8 or min(ticks) < 0 or not 0 <= pressure <= 100:
        raise ValueError("invalid runner CPU counters or I/O pressure")
    return stamp, ticks, pressure


class RunnerIOWatch:
    """Classify persistent joint crossings on adjacent, valid runner readings."""

    def __init__(self, cancelled: Event) -> None:
        self.cancelled = cancelled
        self.previous: tuple[int, tuple[int, ...]] | None = None
        self.streak: dict[str, Any] | None = None
        self.crossing: dict[str, Any] | None = None  # the crossing in the latest reading
        self.crossings: list[dict[str, Any]] = []  # every joint crossing, confirming or not
        self.fault: dict[str, Any] | None = None
        self.error: RunnerIOFault | None = None
        self.sampler_error: BaseException | None = None

    def observe(self, runner: dict[str, Any] | None) -> dict[str, Any] | None:
        # Only an eligible crossing below re-arms the streak, so every other
        # path (missing, malformed, non-crossing, ineligible) breaks it.
        previous, self.previous = self.previous, None
        streak, self.streak = self.streak, None
        self.crossing = None
        if runner is None:
            return None
        stamp, ticks, pressure = parse_reading(runner)
        self.previous = (stamp, ticks)
        if previous is None or self.error is not None:
            return None
        first_stamp, first_ticks = previous
        change = tuple(end - start for start, end in zip(first_ticks, ticks, strict=True))
        total = sum(change)
        if stamp <= first_stamp or min(change) < 0 or total <= 0:
            return None
        iowait = 100 * change[4] / total
        if pressure < IO_PRESSURE_PERCENT or iowait < IOWAIT_PERCENT:
            return None
        span = stamp - first_stamp
        interval: dict[str, Any] = {
            "previous_upper_mono_ns": first_stamp,
            "upper_mono_ns": stamp,
            "interval_seconds": span / 1e9,
            "eligible": MIN_INTERVAL_NS <= span < MAX_INTERVAL_NS,
            "some_avg10_percent": pressure,
            "iowait_percent": iowait,
            "some_avg10_threshold_percent": IO_PRESSURE_PERCENT,
            "iowait_threshold_percent": IOWAIT_PERCENT,
        }
        self.crossing = interval
        self.crossings.append(interval)
        if not interval["eligible"]:
            return None
        if streak is None or streak["upper_mono_ns"] != first_stamp:
            self.streak = interval
            return None
        self.fault = {
            **interval,
            "required_consecutive_crossings": CONFIRMING_CROSSINGS,
            "confirming_intervals": [streak, interval],
        }
        self.error = RunnerIOFault(pressure, iowait, self.fault)
        self.cancelled.set()
        return self.fault

    def check(self) -> None:
        if self.error is not None:
            raise self.error
        if self.sampler_error is not None:
            raise RuntimeError("J9A_ATTRIBUTION_SAMPLER_FAILED") from self.sampler_error
