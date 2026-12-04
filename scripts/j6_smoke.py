"""Out-of-campaign smoke for the J6 image route on a GitHub-hosted runner.

It builds both J6 targets with the registered recipe from the committed
bytes, pushes them to a job-local registry, checks that each pushed reference
is one linux/amd64 image manifest (not an index), pulls both by digest into the
pinned kind node through the `hosts.toml` and `ctr --hosts-dir` route, records
the image IDs, and removes the registry and cluster. It runs no workload, so it
never counts toward a J6 campaign ledger.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

from j6_cluster import Cluster
from j6_overlay import encode
from j6_plan import PLATFORM_MANIFESTS, build_registration, require

SCHEMA = "j6.build-smoke.v1"


def check(images, build, inventory):
    """Pure assertions over the build record and the node's view of the pulled images."""
    require(set(images) == {"runtime", "worker"}, "J6 smoke needs exactly two images")
    rows = {}
    for role, ref in images.items():
        manifest = build["registry_manifests"][role]
        node = inventory[role]
        require(
            len(ref.split("@")) == 2
            and manifest["media_type"] in PLATFORM_MANIFESTS
            and manifest["manifest_sha256"] == ref.split("@")[1]
            and (manifest["os"], manifest["architecture"]) == ("linux", "amd64")
            and node["image"] == ref
            and node["manifest"]["config"]["digest"] == manifest["config_digest"],
            f"J6 smoke image check failed: {role}",
        )
        rows[role] = {
            "reference": ref,
            "registry_media_type": manifest["media_type"],
            "image_id": node["manifest"]["config"]["digest"],
            "node_revision": node["config"]["config"]["Labels"][
                "org.opencontainers.image.revision"
            ],
        }
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    head = subprocess.run(
        ["git", "rev-parse", "HEAD"], capture_output=True, check=True, text=True
    ).stdout.strip()
    args.scratch.mkdir(mode=0o700, parents=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    cluster = Cluster(args.scratch, "smoke" + os.environ.get("GITHUB_RUN_ID", "local"))
    report = {"schema": SCHEMA, "head": head, "campaign_ledger": "not counted"}
    error = None
    try:
        images, build = cluster.build(head, build_registration())
        cluster.prepare_tools()
        cluster.create_node()
        cluster.pull_images(images, head)
        report["images"] = check(images, build, cluster.images)
        report["docker"] = build["docker"].get("Server", {}).get("Version")
        report["inputs_sha256"] = build["inputs_sha256"]
        require(
            all(row["node_revision"] == head for row in report["images"].values()),
            "J6 smoke image revision differs from the checkout",
        )
    except Exception as err:
        error = err
    cleanup = cluster.teardown()
    shutil.rmtree(args.scratch, ignore_errors=True)
    report["cleanup"] = cleanup
    report["status"] = "PASS" if not error and cleanup["verified"] else "FAIL"
    if error:
        report["error"] = str(error)
    args.output.write_bytes(encode(report))
    print(json.dumps(report, indent=2, sort_keys=True))
    return int(report["status"] != "PASS")


if __name__ == "__main__":
    sys.exit(main())
