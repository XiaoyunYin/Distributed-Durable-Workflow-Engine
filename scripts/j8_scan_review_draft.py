"""Draft a J8 scan review and worklist from a downloaded seal."""

import argparse
import hashlib
import json
import os
import re
import subprocess
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROLES = ("runtime", "worker")
LOWER_SEVERITIES = {"medium", "low", "negligible"}
MEMBER_FIELDS = ("Role", "Index", "Hash")  # Go RawMatch field order.


def member_key(row):
    return row["Role"], row["Index"]


def membership(rows):
    members = [
        {field: row[field] for field in MEMBER_FIELDS} for row in sorted(rows, key=member_key)
    ]
    # RawMatch contains only fixed ASCII role names, integer indices and hex hashes.
    canonical = json.dumps(members, separators=(",", ":")).encode("ascii")
    return {
        "Members": members,
        "Count": len(members),
        "Multiplicity": dict(sorted(Counter(f"{m['Role']}:{m['Hash']}" for m in members).items())),
        "MembershipSHA256": hashlib.sha256(canonical).hexdigest(),
    }


def disposition(row):
    severity = row["Severity"].lower()
    if severity == "critical" or row["Disputed"]:
        return "block", "", ""
    if severity in LOWER_SEVERITIES:
        return "triage", "family", f"{row['Type']}:{row['Source']}"
    if (
        severity == "high"
        and not row["FixedVersions"]
        and row["FixState"] in {"not-fixed", "wont-fix"}
    ):
        return "exception", "source", f"{row['Type']}:{row['Source']}"
    return "block", "", ""


def needs_classification(row):
    return row["Disputed"] or row["Severity"].lower() not in LOWER_SEVERITIES | {"high", "critical"}


def window(start, days):
    if not 1 <= days <= 14:
        raise ValueError("draft approval window must be 1–14 days")
    if start.utcoffset() != timedelta(0):
        raise ValueError("draft approval window must start in UTC")
    return start, start + timedelta(days=days)


def utc_text(value):
    return value.isoformat().removesuffix("+00:00") + "Z"


def draft_decisions(rows, expires_at):
    grouped = defaultdict(list)
    classifications = []
    for row in sorted(rows, key=member_key):
        kind, scope, key = disposition(row)
        # Blocking decisions are always individual, even when the raw hash repeats.
        individual = member_key(row) if kind == "block" else None
        grouped[kind, scope, key, individual].append(row)
        if needs_classification(row):
            classifications.append(
                {
                    "Match": {field: row[field] for field in MEMBER_FIELDS},
                    "Severity": "",
                    "Rationale": "PLACEHOLDER: Claude to determine severity, attribution and fix.",
                    "Evidence": "",
                }
            )

    decisions = []
    groups = {}
    for number, ((kind, scope, key, _), members) in enumerate(grouped.items(), start=1):
        decision_id = f"{kind}-{number:03d}"
        decisions.append(
            {
                "ID": decision_id,
                "Kind": kind,
                "Scope": scope,
                "Key": key,
                "Rationale": "BLOCKING: see worklist."
                if kind == "block"
                else "PLACEHOLDER: Claude review.",
                "ExpiresAt": expires_at if kind == "exception" else None,
                "ReviewBy": expires_at if kind == "triage" else None,
                **membership(members),
            }
        )
        groups[decision_id] = members
    return decisions, classifications, groups


def build_draft(seal_dir, artifact_id, start, days):
    start, expires = map(utc_text, window(start, days))
    build_bytes = (seal_dir / "build.json").read_bytes()
    build = json.loads(build_bytes)
    files = build["Files"]
    rows = [
        row
        for role in ROLES
        for row in json.loads((seal_dir / f"{role}.matches.json").read_bytes())
    ]
    decisions, classifications, groups = draft_decisions(rows, expires)
    return (
        {
            "Schema": "j8.scan-review.v1",
            "Policy": "j8.scan-policy.r504-r505.v1",
            "Seal": {
                **{
                    key: build[key]
                    for key in (
                        "Repository",
                        "CandidateSHA",
                        "WorkflowSHA",
                        "Tag",
                        "Run",
                        "Attempt",
                    )
                },
                "ArtifactID": artifact_id,
                "ManifestSHA256": hashlib.sha256(build_bytes).hexdigest(),
            },
            "Images": {
                role: {
                    "Digest": build["Images"][role]["Digest"],
                    "ArchiveSHA256": build["Images"][role]["Archive"],
                    "SPDXSHA256": files[f"{role}.spdx.json"],
                    "SyftSHA256": files[f"{role}.syft.json"],
                    "ReportSHA256": files[f"{role}.grype.json"],
                }
                for role in ROLES
            },
            "DB": build["DB"],
            "DBMetadataSHA256": files["database.json"],
            # Claude fills these fields after review. Empty fields keep the draft inadmissible.
            "Reviewer": "",
            "ReviewRecord": "",
            "ReviewedAt": start,
            "valid_from": start,
            "expires_at": expires,
            "Decisions": decisions,
            "Classifications": classifications,
        },
        rows,
        groups,
    )


def row_text(row):
    fixed = ", ".join(row["FixedVersions"] or []) or "none listed"
    return (
        f"`{row['Role']}[{row['Index']}]` {row['Advisory']} — {row['Name']} "
        f"{row['Version']} (source {row['Type']}:{row['Source']} {row['SourceVersion']}, "
        f"{row['Namespace']}, {row['Severity']}, {row['FixState']}, "
        f"fixed versions {fixed}{', disputed' if row['Disputed'] else ''})"
    )


def worklist(draft, rows, groups, validation):
    lines = [f"# DRAFT scan review for `{draft['Seal']['CandidateSHA']}`", "", "## Counts", ""]
    for role in ROLES:
        counts = Counter((r["Severity"], r["FixState"]) for r in rows if r["Role"] == role)
        breakdown = ", ".join(f"{s}/{f} {n}" for (s, f), n in sorted(counts.items()))
        lines.append(f"- {role}: {sum(counts.values())} matches. {breakdown or 'No findings.'}")

    lines += ["", "## Offline validation", "", validation, ""]
    lines += [
        "Fill in the reviewer, review record and actual review time after independent review. "
        "Confirm the UTC approval window, triage review dates and High exception expiries. "
        "High exceptions require current fix checks and owner acceptance.",
    ]

    sections = {
        "BLOCKING fixable Highs": [],
        "Critical findings": [],
        "Unknown and disputed classifications": [],
        "Other Highs with unresolved fix state": [],
    }
    for row in sorted(rows, key=member_key):
        severity = row["Severity"].lower()
        if severity == "high" and (row["FixedVersions"] or row["FixState"] == "fixed"):
            sections["BLOCKING fixable Highs"].append(row)
        elif severity == "critical":
            sections["Critical findings"].append(row)
        elif severity == "high" and row["FixState"] not in {"not-fixed", "wont-fix"}:
            sections["Other Highs with unresolved fix state"].append(row)
        if needs_classification(row):
            sections["Unknown and disputed classifications"].append(row)
    for title, matches in sections.items():
        lines.extend(["", f"## {title} ({len(matches)})", ""])
        lines.extend(f"- {row_text(row)}" for row in matches)
        if not matches:
            lines.append("None.")

    exceptions = [d for d in draft["Decisions"] if d["Kind"] == "exception"]
    lines += ["", f"## Proposed High exceptions ({len(exceptions)})", ""]
    if exceptions:
        lines += [
            "For each group, verify vendor disposition and fix availability. Confirm that the "
            "members share exposure and compensating controls, then record evidence, "
            "rationale, exposure, control, remediation owner and tracking.",
        ]
    for decision in exceptions:
        rows_in_group = groups[decision["ID"]]
        lines += [
            "",
            f"### {decision['ID']} — {decision['Key']} ({decision['Count']})",
            "",
            f"Proposed expiry `{decision['ExpiresAt']}`.",
            "",
        ]
        lines.extend(f"- {row_text(row)}" for row in rows_in_group)
    triage = [d for d in draft["Decisions"] if d["Kind"] == "triage"]
    lines += ["", f"## Family triage ({len(triage)})", ""]
    if triage:
        lines += [
            "Confirm membership and record the rationale, owner, tracking and review date.",
            "",
        ]
    lines.extend(f"- `{d['ID']}` {d['Key']} ({d['Count']} matches)" for d in triage)
    return "\n".join(lines) + "\n"


def validate(seal_dir, draft_path, helper):
    command = [str(helper.resolve())] if helper else ["go", "run", "-p", "1", "./cmd/j8-release"]
    try:
        result = subprocess.run(
            [*command, "scan-review-draft-check", "-root", str(seal_dir), "-in", str(draft_path)],
            cwd=Path(__file__).resolve().parents[1],
            env={**os.environ, "GOPROXY": "off"},
            capture_output=True,
            text=True,
            check=True,
        )
        report = json.loads(result.stdout)
    except subprocess.CalledProcessError as error:
        return f"Go validation failed: {error.stderr.strip()}", False
    except (OSError, ValueError) as error:
        return f"Go validation unavailable: {error}", False
    summary = (
        f"Go verified the local seal and {report['VerifiedMembers']} members across "
        f"{report['Decisions']} decisions. "
    )
    if report["FirstPolicyError"]:
        return summary + f"First evaluator error: {report['FirstPolicyError']}.", True
    return (
        summary + f"Local evaluator reached {report['FixChecksNeeded']} pending fix checks.",
        True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("seal_dir", type=Path)
    parser.add_argument(
        "--artifact-id", required=True, help="artifact ID from Actions seal summary"
    )
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--days", type=int, choices=range(1, 15), default=14)
    parser.add_argument("--helper", type=Path, help="path to a locally built j8-release binary")
    args = parser.parse_args()
    if not re.fullmatch(r"[1-9][0-9]{0,17}", args.artifact_id):
        parser.error("--artifact-id must be the numeric Actions artifact ID")
    seal_dir = args.seal_dir.resolve()
    out_dir = args.out_dir.resolve()
    if out_dir.is_relative_to(seal_dir):
        parser.error("--out-dir must be outside the sealed input")
    start = datetime.now(UTC).replace(microsecond=0)
    draft, rows, groups = build_draft(seal_dir, args.artifact_id, start, args.days)
    out_dir.mkdir(parents=True, exist_ok=True)
    draft_path = out_dir / "scan-review.draft.json"
    draft_path.write_text(json.dumps(draft, indent=2) + "\n", encoding="utf-8", newline="\n")
    validation, verified = validate(seal_dir, draft_path, args.helper)
    (out_dir / "worklist.md").write_text(
        worklist(draft, rows, groups, validation), encoding="utf-8", newline="\n"
    )
    print(validation)
    return 0 if verified else 1


if __name__ == "__main__":
    raise SystemExit(main())
