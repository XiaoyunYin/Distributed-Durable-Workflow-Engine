"""Derive per-cell and per-family J4 counts from a downloaded measurement artifact.

Usage: python -I derive_cell_summary.py <artifact_dir> <cell-summary.json>

Reads campaign.json, sha256.json and every cell.json in the artifact directory as data.
The cell.json stub journal and terminal database snapshot are counted independently of
the verdict counts stored in campaign.json, and the script exits non-zero if the two
disagree. It writes the per-cell summary file and prints the per-family table.
"""

import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

FAMILIES = ["C0", "C1", "C2", "C3", "C4", "B0", "B1", "B2", "B3", "B4", "B5"]
COLUMNS = [
    "cells",
    "pass",
    "arrivals",
    "matched",
    "rejected",
    "after_kill",
    "reservations",
    "unused",
    "success_receipts",
    "result_consumptions",
    "successful_consumptions",
    "exhaustions",
    "completions",
]


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def summarize_cell(root: Path, entry: dict, index: dict) -> dict:
    cell = load(root / entry["path"] / "cell.json")
    stub = cell["stub"]
    responses = {e["receipt_sequence"]: e for e in stub if e["event"] == "response"}
    death = (cell.get("cut") or {}).get("death_ns")
    arrivals = []
    for receipt in (e for e in stub if e["event"] == "receipt"):
        response = responses.get(receipt["sequence"])
        arrivals.append(
            {
                "ordinal": receipt.get("ordinal"),
                "matched": receipt["matched"],
                "branch": receipt.get("branch"),
                "response_status": response["status"] if response else None,
                "after_kill": death is not None and receipt["at_ns"] > death,
            }
        )
    db = cell["terminal_db"]["db"]
    reservations = db["reservations"]
    counts = entry["counts"]
    statuses = Counter(str(a["response_status"]) for a in arrivals)
    row = {
        "cell": entry["cell"],
        "arm": entry["arm"],
        "repeat": entry["repeat"],
        "status": entry["status"],
        "control": entry["verdict"]["control"],
        "elapsed_seconds": round(entry["elapsed_seconds"], 3),
        "cell_json_sha256": index[entry["path"] + "/cell.json"],
        "verdict_counts": counts,
        "stub_journal": {
            "arrivals": len(arrivals),
            "matched_arrivals": sum(a["matched"] for a in arrivals),
            "rejected_arrivals": sum(not a["matched"] for a in arrivals),
            "after_kill_arrivals": sum(a["after_kill"] for a in arrivals),
            "response_status_counts": dict(sorted(statuses.items())),
            "arrivals_detail": arrivals,
        },
        "reservations": len(reservations),
        "reservation_outcomes": dict(sorted(Counter(r["outcome"] for r in reservations).items())),
        "node_states": {n["node_id"]: n["state"] for n in db["nodes"]},
        "workflow_states": [w["state"] for w in db["workflows"]],
        "worker_attempts": len(db["attempts"]),
        "unexpected_results": db["unexpected_results"],
        "killed_exit_code": (cell.get("cut") or {}).get("exit_code"),
        "timing_rows": [
            {
                "ordinal": t["ordinal"],
                "verdict": t["verdict"],
                "issue_after_eligible_ms": round((t["next_issue_ns"] - t["eligible_ns"]) / 1e6, 3),
                "deadline_slack_ms": round(t["deadline_slack_ns"] / 1e6, 3),
                "restart_allowance_ms": t["restart_allowance_ns"] / 1e6,
            }
            for t in entry["verdict"]["timing"]
        ],
    }
    stub_view = row["stub_journal"]
    mismatches = [
        name
        for name, derived, recorded in (
            ("matched_arrivals", stub_view["matched_arrivals"], counts["matched_arrivals"]),
            ("rejected_calls", stub_view["rejected_arrivals"], counts["rejected_calls"]),
            ("calls_after_kill", stub_view["after_kill_arrivals"], counts["calls_after_kill"]),
            ("reservations", row["reservations"], counts["reservations"]),
        )
        if derived != recorded
    ]
    if mismatches:
        raise SystemExit(f"{entry['cell']}: derived and recorded counts disagree: {mismatches}")
    return row


def main(artifact: Path, out: Path) -> None:
    campaign = load(artifact / "campaign.json")
    index = load(artifact / "sha256.json")
    rows = [summarize_cell(artifact, entry, index) for entry in campaign["cells"]]
    families: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for r in rows:
        f, c, s = families[r["arm"]], r["verdict_counts"], r["stub_journal"]
        f["cells"] += 1
        f["pass"] += r["status"] == "pass"
        f["arrivals"] += s["arrivals"]
        f["matched"] += s["matched_arrivals"]
        f["rejected"] += s["rejected_arrivals"]
        f["after_kill"] += s["after_kill_arrivals"]
        f["reservations"] += r["reservations"]
        f["unused"] += c["unused"]
        f["success_receipts"] += c["success_receipts"]
        f["result_consumptions"] += c["result_consumptions"]
        f["successful_consumptions"] += c["successful_result_consumptions"]
        f["exhaustions"] += c["exhaustions"]
        f["completions"] += c["completions"]
    totals = {k: sum(families[a][k] for a in FAMILIES) for k in COLUMNS}
    recorded = campaign["counts"]
    expected = {
        "pass": recorded["pass"],
        "matched": recorded["matched_arrivals"],
        "rejected": recorded["rejected_calls"],
        "after_kill": recorded["calls_after_kill"],
        "reservations": recorded["reservations"],
        "unused": recorded["unused"],
        "success_receipts": recorded["success_receipts"],
        "result_consumptions": recorded["result_consumptions"],
        "successful_consumptions": recorded["successful_result_consumptions"],
        "exhaustions": recorded["exhaustions"],
        "completions": recorded["completions"],
    }
    bad = {k: (totals[k], v) for k, v in expected.items() if totals[k] != v}
    if bad:
        raise SystemExit(f"family totals disagree with campaign counts: {bad}")
    summary = {
        "campaign_id": campaign["campaign_id"],
        "derived_from": (
            "campaign.json cells[].verdict and counts, plus each cell.json stub journal "
            "and terminal_db snapshot"
        ),
        "families": {a: dict(families[a]) for a in FAMILIES},
        "totals": totals,
        "cells": rows,
    }
    with out.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write(json.dumps(summary, indent=1, sort_keys=True) + "\n")
    print("family", *COLUMNS)
    for arm in FAMILIES:
        print(arm, *(families[arm][k] for k in COLUMNS))
    print("TOTAL", *(totals[k] for k in COLUMNS))


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
