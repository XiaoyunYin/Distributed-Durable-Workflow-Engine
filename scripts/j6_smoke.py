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
import signal
import subprocess
import sys
from pathlib import Path

from j6_cluster import Cluster
from j6_overlay import encode
from j6_plan import PLATFORM_MANIFESTS, build_registration, require

SCHEMA = "j6.build-smoke.v1"
# The workflow job is capped at 20 minutes. Work stops at 16 so that teardown
# (kind and registry removal, a few minutes at worst) and the report fit inside it.
JOB_CAP_SECONDS = 20 * 60
WORK_SECONDS = 16 * 60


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


class SmokeStop(Exception):
    """The smoke's work budget ended or the runner asked it to stop."""


def inside_work(frame):
    """Whether the interrupted code is running under `work`."""
    while frame is not None:
        if frame.f_code is work.__code__:
            return True
        frame = frame.f_back
    return False


def stop_handler(state):
    """Record the stop; raise it only where the interrupted code is inside `work`.

    A signal that lands anywhere else (while the handlers are being installed,
    between the work returning and the cleanup starting, or during the
    cleanup) only sets the flag, so it can never skip the teardown or the
    report. `work` and `main` read the flag on their own.
    """

    def handle(signum, frame):
        state["stop"] = state["stop"] or signal.Signals(signum).name
        if inside_work(frame):
            raise SmokeStop(f"J6 smoke stopped by {state['stop']}")

    return handle


def work(cluster, head, report, state):
    # A stop recorded before the work began means there is nothing to start.
    if state["stop"]:
        raise SmokeStop(f"J6 smoke stopped by {state['stop']} before the work began")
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


def finish(cluster, scratch, output, report, error, state):
    """Always tear down and always write the report, whatever stopped the work.

    This is the one report-finalization point. A stop recorded at any time up
    to the final report write, including during the teardown, fails the smoke
    with the signal named. The report is rewritten if a stop lands between the
    status decision and the write; a stop after the last check below leaves the
    report as written and only `main`'s exit code reflects it.
    """
    try:
        cleanup = cluster.teardown()
    except Exception as err:
        cleanup = {"verified": False, "errors": [f"J6 smoke teardown raised: {err}"]}
    shutil.rmtree(scratch, ignore_errors=True)
    report["cleanup"] = cleanup
    while True:
        stop = state["stop"]
        failure = error
        if failure is None and stop:
            failure = SmokeStop(f"J6 smoke stopped by {stop} outside the work")
        report["status"] = "PASS" if failure is None and cleanup.get("verified") else "FAIL"
        if stop:
            report["stop"] = stop
        if failure is not None:
            report["error"] = f"{type(failure).__name__}: {failure}"
        output.write_bytes(encode(report))
        if state["stop"] == stop:
            break
    print(json.dumps(report, indent=2, sort_keys=True))


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--work-seconds", type=int, default=WORK_SECONDS)
    args = parser.parse_args(argv)
    head = subprocess.run(
        ["git", "rev-parse", "HEAD"], capture_output=True, check=True, text=True
    ).stdout.strip()
    args.scratch.mkdir(mode=0o700, parents=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    cluster = Cluster(args.scratch, "smoke" + os.environ.get("GITHUB_RUN_ID", "local"))
    report = {"schema": SCHEMA, "head": head, "campaign_ledger": "not counted"}
    state = {"stop": None}
    handler = stop_handler(state)
    previous = {sig: signal.signal(sig, handler) for sig in (signal.SIGINT, signal.SIGTERM)}
    # The work budget ends well before the job cap so that teardown and the
    # report always have time. SIGALRM interrupts a blocked subprocess wait.
    alarm = hasattr(signal, "setitimer")
    if alarm:
        previous[signal.SIGALRM] = signal.signal(signal.SIGALRM, handler)
        signal.setitimer(signal.ITIMER_REAL, args.work_seconds)
    error = None
    try:
        try:
            work(cluster, head, report, state)
        except BaseException as err:
            error = err
        # The handler raises only inside `work`, so nothing below can be
        # interrupted. `finish` resolves any recorded stop after the teardown.
        if alarm:
            signal.setitimer(signal.ITIMER_REAL, 0)
        finish(cluster, args.scratch, args.output, report, error, state)
    finally:
        for sig, old in previous.items():
            signal.signal(sig, old)
    return int(report["status"] != "PASS" or state["stop"] is not None)


if __name__ == "__main__":
    sys.exit(main())
