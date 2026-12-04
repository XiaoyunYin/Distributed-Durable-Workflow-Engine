#!/usr/bin/env python3
"""Recompute K4 recovery clocks by fault cell from the committed K4 summary.

Reads only ``k4-v1/acceptance/k4-summary.json`` (its SHA-256 is checked against
``k4-v1/acceptance/provenance.json``) and writes ``k4-recovery-clocks.json`` and
``k4-recovery-clocks.md`` next to this script.

    python experiments/portfolio/k8s-recovery/k4_recovery_clocks.py write
    python experiments/portfolio/k8s-recovery/k4_recovery_clocks.py check

``check`` recomputes both outputs and fails if the committed bytes differ.
Only the standard library is used. No percentile is pooled across episodes:
the summary keeps per-episode populations (n, p50, p90, max), not per-workflow
values, so each cell reports the per-episode range and the worst episode.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ACCEPTANCE = HERE / "k4-v1" / "acceptance"
SUMMARY = ACCEPTANCE / "k4-summary.json"
PROVENANCE = ACCEPTANCE / "provenance.json"
OUT_JSON = HERE / "k4-recovery-clocks.json"
OUT_MD = HERE / "k4-recovery-clocks.md"
COMMAND = "python experiments/portfolio/k8s-recovery/k4_recovery_clocks.py write"
CLOCKS = ("replacement", "first_useful", "terminal")
CLOCK_LABEL = {
    "replacement": "replacement attempt claimed",
    "first_useful": "first durable progress",
    "terminal": "terminal state",
}


HEADER = (
    "| Fault | Workload | Arm | Episodes (retained/registered) "
    "| Intervention clock (UTC, first-last) "
    "| Fault window s | Affected workflows (episodes with any) "
    "| Replacement claim s: p50 range / worst (n, missing) "
    "| First progress s: p50 range / worst (n) "
    "| Terminal s: p50 range / worst (n, censored) |"
)
ROW = (
    "| {event} | {duration} | {arm}{kind} | {ret}/{reg}{failed} | {first} - {last} | {fw} "
    "| {aff} ({eps}) | {rep} | {fu} | {term} |"
)


def clock_text(c: dict, name: str, extra: str) -> str:
    v = c[name]
    if not v["n"]:
        return f"none (missing={v['missing']})" if c["affected_workflows"] else "-"
    lo, hi = v["episode_p50_min"], v["episode_p50_max"]
    rng = num(lo) if lo == hi else f"{num(lo)}-{num(hi)}"
    return f"{rng} / {num(v['worst_max'])} ({extra})"


def utc(epoch: float) -> str:
    return dt.datetime.fromtimestamp(epoch, dt.UTC).strftime("%Y-%m-%d %H:%M:%S")


def num(value: float | None) -> str:
    return "-" if value is None else f"{value:.3f}"


def load() -> dict:
    raw = SUMMARY.read_bytes()
    expected = json.loads(PROVENANCE.read_text())["output"]["sha256"]
    actual = hashlib.sha256(raw).hexdigest()
    if actual != expected:
        raise SystemExit(f"k4-summary.json digest {actual} != provenance {expected}")
    return json.loads(raw)


def episode_row(metric: dict, result: dict) -> dict:
    start = metric["fault_window"]["start"]
    end = metric["fault_window"]["end"]
    rec = metric["recovery"]
    row = {
        "episode": metric["episode"],
        "job": result["job"],
        "run_id": result["run_id"],
        "status": metric["status"],
        "valid": metric["valid"],
        "issues": metric["issues"],
        "intervention_epoch": start,
        "intervention_utc": utc(start),
        "fault_window_end_epoch": end,
        "fault_window_seconds": end - start,
        "affected_workflows": rec["count"],
        "censored_affected": rec["censored"],
        "offered_per_second": metric["pair_binding"]["rate"],
        "measured_window_seconds": metric["pair_binding"]["W"],
        "lower_bound_activity_seconds_L": metric["pair_binding"]["L"],
    }
    for name in CLOCKS:
        c = rec["components"][name]
        row[name] = {
            "n": c["n"],
            "missing": c["missing"],
            "p50": c["p50"],
            "p90": c["p90"],
            "max": c["max"],
        }
    return row


def span(values: list[float]) -> str:
    return "-" if not values else f"{min(values):.3f}-{max(values):.3f}"


def cell_row(cell: dict, rows: dict[str, dict]) -> dict:
    eps = [rows[e] for e in cell["episodes"]]
    out = {
        "event": cell["event"],
        "duration": cell["duration"],
        "arm": cell["arm"],
        "kind": cell["kind"],
        "registered_episodes": cell["registered_population"],
        "retained_episodes": len(eps),
        "failed_episodes": cell["failed"],
        "intervention_utc_first": min(r["intervention_utc"] for r in eps),
        "intervention_utc_last": max(r["intervention_utc"] for r in eps),
        "fault_window_seconds_min": min(r["fault_window_seconds"] for r in eps),
        "fault_window_seconds_max": max(r["fault_window_seconds"] for r in eps),
        "offered_per_second": eps[0]["offered_per_second"],
        "episodes_with_affected_work": sum(r["affected_workflows"] > 0 for r in eps),
        "affected_workflows": sum(r["affected_workflows"] for r in eps),
        "censored_affected": sum(r["censored_affected"] for r in eps),
    }
    for name in CLOCKS:
        have = [r[name] for r in eps if r[name]["n"]]
        out[name] = {
            "n": sum(c["n"] for c in have),
            "missing": sum(r[name]["missing"] for r in eps),
            "episode_p50_min": min((c["p50"] for c in have), default=None),
            "episode_p50_max": max((c["p50"] for c in have), default=None),
            "worst_max": max((c["max"] for c in have), default=None),
        }
    return out


def build() -> dict:
    summary = load()
    results = {r["episode"]: r for r in summary["episode_results"]}
    rows = {m["episode"]: episode_row(m, results[m["episode"]]) for m in summary["episode_metrics"]}
    cells = [cell_row(c, rows) for c in summary["cell_metrics"]]
    return {
        "schema": "k4-recovery-clocks.v1",
        "source": "k4-v1/acceptance/k4-summary.json",
        "source_sha256": hashlib.sha256(SUMMARY.read_bytes()).hexdigest(),
        "episodes": len(rows),
        "cells": cells,
        "episode_rows": [rows[m["episode"]] for m in summary["episode_metrics"]],
    }


def render(doc: dict) -> str:
    cells = doc["cells"]
    rows = doc["episode_rows"]
    invalid = [r for r in rows if not r["valid"]]
    passed = sum(r["status"] == "PASS" for r in rows)
    rates = {
        r["episode"].split("-")[0]: (r["offered_per_second"], r["measured_window_seconds"])
        for r in rows
    }
    assert abs(rates["short"][0] - 7.136) < 1e-3 and abs(rates["short"][1] - 180.0) < 1e-9, rates
    assert abs(rates["long"][0] - 0.0556) < 1e-4 and abs(rates["long"][1] - 360.017) < 1e-3, rates
    assert len(invalid) == 1 and invalid[0]["episode"].startswith("long-core-6-"), invalid
    lines = [
        "# K4 recovery clocks by fault cell",
        "",
        "Generated by `experiments/portfolio/k8s-recovery/k4_recovery_clocks.py` from",
        f"`k4-v1/acceptance/k4-summary.json` (SHA-256 `{doc['source_sha256']}`, matching",
        "`k4-v1/acceptance/provenance.json`). Regenerate with",
        f"`{COMMAND}`; `check` fails on any byte difference. Per-episode rows are in",
        "[`k4-recovery-clocks.json`](k4-recovery-clocks.json).",
        "",
        "## Scope and limits",
        "",
        "- Every episode ran on single-node kind on one GitHub-hosted runner, with",
        "  PostgreSQL, Kafka and the application colocated. These are application",
        "  lifecycle and process faults on that one node, not node loss, storage loss,",
        "  independent-host or dependency failover.",
        f"- {doc['episodes']} episodes were retained: {passed} passed and {len(invalid)} is",
        f"  retained as invalid (`{invalid[0]['episode']}`, flagged below). All are in the counts.",
        "- Workloads: `short` activities sleep 100 ms and arrive at 7.136 workflows/s",
        "  for a 180 s measured window; `long` activities sleep 45 s and arrive at",
        "  0.0556 workflows/s for a 360.017 s window. Both warm for 120 s and then",
        "  intervene once. Baseline sets the two legacy lifecycle flags and treatment",
        "  uses the new lifecycle defaults, both on the same image digest. Coverage",
        "  cells are treatment-only (3 episodes each), short workflows only.",
        "- Start clock: the intervention instant (`fault_window.start`, runner wall-clock",
        "  epoch, shown in UTC). The window end is `fault_window.end`. The affected",
        "  population is the workflows with attempts in flight at the intervention.",
        "- End clocks, all in seconds after the intervention instant: replacement is the",
        "  first claim of a different attempt of the same workflow; first progress is the",
        "  first durable transition, receipt or terminal record at or after the",
        "  intervention; terminal is the workflow's terminal transition. First progress",
        "  can be the original attempt finishing, so it is not by itself a failover time.",
        "  Replacement `missing` counts affected workflows with no later attempt claim.",
        "- Dash means no affected workflow in that cell. API, relay and scheduler events",
        "  mostly hold no in-flight activity, so most of those cells have none.",
        "- The summary keeps per-episode p50/p90/max, not per-workflow values. Percentiles",
        "  cannot be pooled across episodes, so each clock shows the range of per-episode",
        "  p50 values and the worst single value (`p50 range / worst`), with `n` summed.",
        "  p99 is not estimated at these sample sizes.",
        "- Not recorded here: node-loss recovery (single node), recovery timed from fault",
        "  detection rather than intervention, and any pooled cross-episode percentile.",
        "",
        "## Recovery clocks",
        "",
        HEADER,
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for c in cells:
        lines.append(
            ROW.format(
                event=c["event"],
                duration=c["duration"],
                arm=c["arm"],
                kind=" (coverage)" if c["kind"] == "coverage" else "",
                ret=c["retained_episodes"],
                reg=c["registered_episodes"],
                failed=f", {len(c['failed_episodes'])} invalid" if c["failed_episodes"] else "",
                first=c["intervention_utc_first"],
                last=c["intervention_utc_last"],
                fw=f"{c['fault_window_seconds_min']:.1f}-{c['fault_window_seconds_max']:.1f}",
                aff=c["affected_workflows"],
                eps=c["episodes_with_affected_work"],
                rep=clock_text(
                    c,
                    "replacement",
                    f"n={c['replacement']['n']}, missing={c['replacement']['missing']}",
                ),
                fu=clock_text(c, "first_useful", f"n={c['first_useful']['n']}"),
                term=clock_text(
                    c, "terminal", f"n={c['terminal']['n']}, censored={c['censored_affected']}"
                ),
            )
        )
    lines += [
        "",
        f"Retained invalid episode: `{invalid[0]['episode']}` (node drain/PDB eviction,",
        f"long, treatment) carries issue `{invalid[0]['issues'][0]}` and stays in",
        "the counts above.",
        "",
    ]
    return "\n".join(lines)


def main(argv: list[str]) -> int:
    if len(argv) != 2 or argv[1] not in {"write", "check"}:
        print(__doc__)
        return 2
    doc = build()
    js = json.dumps(doc, indent=1, sort_keys=True) + "\n"
    md = render(doc)
    if argv[1] == "write":
        OUT_JSON.write_text(js, encoding="utf-8", newline="\n")
        OUT_MD.write_text(md, encoding="utf-8", newline="\n")
        print(f"wrote {OUT_JSON.name} and {OUT_MD.name}")
        print(f"{len(doc['cells'])} cells, {doc['episodes']} episodes")
        return 0
    same = OUT_JSON.read_bytes() == js.encode() and OUT_MD.read_bytes() == md.encode()
    print("ok" if same else "MISMATCH")
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
