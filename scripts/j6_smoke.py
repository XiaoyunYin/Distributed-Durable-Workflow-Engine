"""Out-of-campaign smoke for the J6 image route on a GitHub-hosted runner.

It builds both J6 targets with the registered recipe from the committed
bytes, pushes them to a job-local registry, and then runs the full
`Cluster.setup()` that a hosted job runs: the checker build, the pinned kind
node, the Calico apply and `calico-node` rollout, node Ready, the digest pulls
through the `hosts.toml` and `ctr --hosts-dir` route, the sibling image pulls
and PostgreSQL readiness. It then runs the first operations a hosted job
performs before an arm starts and that need no engine pod: the namespace reset,
the arm database reset (drop, create, migrations, witness grants and the
fresh-database checks), twice, so the second run takes the drop path, and the
Kafka broker (static address on the explicitly configured `kind` network, TLS
files, start, readiness, topics and ACLs). It stops before the engine pods and the
overlay. It checks that each pushed reference is one
linux/amd64 image manifest (not an index), records the image IDs and the time
of every setup step, and removes the registry, cluster and PostgreSQL. On a
setup failure it keeps the same bounded diagnostics a hosted packet would. It
runs no workload, so it never counts toward a J6 campaign ledger.
"""

import argparse
import ipaddress
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

from j6_cluster import (
    DIAGNOSTIC_BUDGET,
    Cluster,
    StopRequested,
    bounded,
    redact_tree,
    register_secret,
    render_diagnostics,
)
from j6_overlay import encode, migrations
from j6_plan import DIAGNOSTICS_SCHEMA, PLATFORM_MANIFESTS, build_registration, require

SCHEMA = "j6.build-smoke.v1"
# The workflow job is capped at 35 minutes and the work budget is counted from the
# job's start (the workflow records it before the checkout, in J6_JOB_STARTED), so
# the toolchain steps ahead of this script spend the same budget. The estimated run
# (not yet measured on a hosted runner; the first smoke records every step's time)
# is under 10 minutes: the image build and push (about 70-100 s), the checker
# build, the node and the pulls, the Calico rollout (bounded at 240 s) and node
# Ready (120 s), the PostgreSQL and Kafka image pulls (180 s each at worst) and
# PostgreSQL readiness (90 s), then the two database resets (a few seconds each,
# one `docker exec psql` per migration; about 40 s together) and the broker (the
# network is created before the node; Kafka starts in 30-60 s, then four short
# `docker exec` JVM calls for topics and ACLs, about 90 s together, bounded at 85 s
# for readiness). Work stops 25 minutes after the job started. The 10 minutes that
# remain are reserved, in the worst case, for what follows the work:
#   setup diagnostics after a deadline stop         90 s  (DIAGNOSTIC_BUDGET)
#   teardown, every command at its timeout         355 s  (see TEARDOWN_WORST_SECONDS)
#   report write and the artifact upload            60 s
#   job set-up before the first step, and the
#   runner's cancellation grace                      60 s
# which is 565 s of the 600 s. The reserve is enforced by a test.
JOB_CAP_SECONDS = 35 * 60
WORK_SECONDS = 25 * 60
# registry (10 + 30), PostgreSQL (10 + 30), kind delete (120), volume (10 + 30),
# network (10 + 30), then the residual container and volume listings (10 + 10) and
# the namespace probe (10), and the broker container's removal (45): the sum of the
# per-command timeouts in Cluster.teardown.
TEARDOWN_WORST_SECONDS = 355
UPLOAD_RESERVE_SECONDS = 60
SLACK_RESERVE_SECONDS = 60
RESERVE_SECONDS = (
    DIAGNOSTIC_BUDGET + TEARDOWN_WORST_SECONDS + UPLOAD_RESERVE_SECONDS + SLACK_RESERVE_SECONDS
)
SETUP_STEPS = (
    "tools",
    "checker",
    "kind-node",
    "addon-images",
    "image-pull",
    "calico-apply",
    "calico-rollout",
    "node-ready",
    "sibling-images",
    "postgres-start",
    "postgres-ready",
)
# The operations of a hosted arm reset (`Job.reset`) up to the broker, inclusive; none needs a pod.
POST_SETUP_STEPS = (
    "reset-namespace",
    "database-reset",
    "database-recreate",
    "broker-start",
)
SMOKE_EXECUTION = "j6-smoke-execution"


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


class SmokeStop(StopRequested):
    """The smoke's work budget ended or the runner asked it to stop."""


def work_budget(environ, now):
    """Seconds of work left, counted from the job's start and not from this script's."""
    raw = environ.get("J6_JOB_STARTED")
    if raw is None:
        return WORK_SECONDS
    started = int(raw)
    require(0 <= now - started <= JOB_CAP_SECONDS, "J6 smoke job start is not plausible")
    return max(1, WORK_SECONDS - (now - started))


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
        name = signal.Signals(signum).name
        state["stop"] = state["stop"] or name
        if inside_work(frame):
            # Only the work deadline leaves time for evidence; a signal ends everything at once.
            raise SmokeStop(f"J6 smoke stopped by {state['stop']}", diagnose=name == "SIGALRM")

    return handle


def post_setup(cluster):
    """Run the operations of an arm reset that precede the engine pods, over the shared code.

    This is `Job.reset` through `Cluster.broker`: the namespace reset, the arm database
    reset (twice, as consecutive arms do, so the second run drops a database that exists
    and must produce a different one), and the broker start with its readiness wait,
    topics and ACLs. It stops before the sibling evidence, the pods and the overlay.
    """
    with cluster.step("reset-namespace"):
        cluster.reset_namespace()
    inventory = migrations()
    witness_password = register_secret(os.urandom(24).hex())
    oids = []
    for name in ("database-reset", "database-recreate"):
        with cluster.step(name):
            oid = cluster.database(inventory, witness_password)["database_oid"]
            require(oid and oid not in oids, "J6 smoke database was not recreated")
            oids.append(oid)
    with cluster.step("broker-start"):
        address, _ = cluster.broker(SMOKE_EXECUTION, register_secret(os.urandom(24).hex()))
        network = getattr(cluster, "kind_network", None)
        require(
            network is None
            or ipaddress.ip_address(address) in ipaddress.ip_network(network["subnet"]),
            "J6 smoke broker address is outside the created kind network",
        )
    return {"address": address, "kind_network": network}


def keep_diagnostics(cluster, err):
    """Keep the bounded setup diagnostics for a failure after `Cluster.setup` returned.

    The same rule as `Cluster.setup`: a runner signal skips the probes so that cleanup is
    not delayed. `Cluster.diagnose` stores its record as it grows, so a stop that ends the
    probing leaves what was gathered.
    """
    if isinstance(err, InterruptedError) or (isinstance(err, StopRequested) and not err.diagnose):
        return
    try:
        cluster.setup_diagnostics = cluster.diagnose(err)
    except (InterruptedError, StopRequested) as stop:
        if cluster.setup_diagnostics is not None:
            cluster.setup_diagnostics["diagnostics_error"] = bounded(
                f"probing stopped: {type(stop).__name__}: {stop}", 500
            )
        raise
    except Exception as inner:
        cluster.setup_diagnostics = {
            "schema": DIAGNOSTICS_SCHEMA,
            "error": bounded(err),
            "error_type": type(err).__name__,
            "diagnostics_error": bounded(f"{type(inner).__name__}: {inner}", 500),
            "steps": cluster.setup_steps,
            "commands": [],
        }


def work(cluster, head, report, state):
    # A stop recorded before the work began means there is nothing to start.
    if state["stop"]:
        raise SmokeStop(f"J6 smoke stopped by {state['stop']} before the work began")
    images, build = cluster.build(head, build_registration())
    cluster.setup(images, head)
    report["setup_steps"] = cluster.setup_steps
    require(
        [row["step"] for row in cluster.setup_steps] == list(SETUP_STEPS)
        and all(row["status"] == "ok" for row in cluster.setup_steps),
        "J6 smoke did not run every setup step to completion",
    )
    try:
        report["broker"] = post_setup(cluster)
    except Exception as err:
        report["setup_steps"] = cluster.setup_steps
        keep_diagnostics(cluster, err)
        raise
    report["setup_steps"] = cluster.setup_steps
    require(
        [row["step"] for row in cluster.setup_steps] == [*SETUP_STEPS, *POST_SETUP_STEPS]
        and {row["status"] for row in cluster.setup_steps} == {"ok"},
        "J6 smoke did not run every post-setup step to completion",
    )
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
        cleanup = {"verified": False, "errors": [bounded(f"J6 smoke teardown raised: {err}", 2000)]}
    shutil.rmtree(scratch, ignore_errors=True)
    report["cleanup"] = cleanup
    # Captured inside `Cluster.setup` while the cluster still existed.
    diagnostics = getattr(cluster, "setup_diagnostics", None)
    if getattr(cluster, "setup_steps", None):
        report["setup_steps"] = cluster.setup_steps
    if diagnostics is not None:
        report["setup_diagnostics"] = diagnostics
    if getattr(cluster, "kind_network", None):
        report["kind_network"] = cluster.kind_network
    while True:
        stop = state["stop"]
        failure = error
        if failure is None and stop:
            failure = SmokeStop(f"J6 smoke stopped by {stop} outside the work")
        report["status"] = "PASS" if failure is None and cleanup.get("verified") else "FAIL"
        if stop:
            report["stop"] = stop
        if failure is not None:
            report["error"] = bounded(f"{type(failure).__name__}: {failure}")
        output.write_bytes(encode(redact_tree(report)))
        if state["stop"] == stop:
            break
    # The diagnostics are printed once, as text, not repeated inside the JSON.
    print(
        json.dumps(
            redact_tree({k: v for k, v in report.items() if k != "setup_diagnostics"}),
            indent=2,
            sort_keys=True,
        )
    )
    if diagnostics is not None:
        print(render_diagnostics(diagnostics))


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--work-seconds", type=int)
    args = parser.parse_args(argv)
    require(
        JOB_CAP_SECONDS - WORK_SECONDS >= RESERVE_SECONDS,
        "J6 smoke work budget leaves less than the cleanup reserve",
    )
    if args.work_seconds is None:
        args.work_seconds = work_budget(os.environ, int(time.time()))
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
