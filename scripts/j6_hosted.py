"""Run a first-attempt J6 job and retain digest-bound evidence."""

import argparse
import contextlib
import hashlib
import json
import math
import os
import re
import shutil
import signal
import subprocess
import sys
import time
import zipfile
from pathlib import Path

import psycopg
from j2_checker_report import indexed_report
from j6_cluster import (
    KAFKA_CONFIG,
    LOCK,
    TOPICS,
    Cluster,
    bounded,
    command,
    pod_ids,
    redact,
    redact_tree,
    register_secret,
    render_diagnostics,
    restart_summary,
    started_pod_id,
    stop_text,
    tail,
    wait_for,
    withhold,
)
from j6_equivalence import DB, ROLE_LABEL, SWITCHES, check_arm, collect, compare
from j6_observe import (
    Observer,
    Sampler,
    checked_clock,
    checker_evidence,
    checker_input,
    clean_outage,
    comparable_plan,
    delivery_order,
    drain,
    elapsed_interval,
    invocation_export,
    kill_chain,
    kill_consumers,
    lines,
    obligations,
    pod_name,
    quiet_state,
    readiness,
    restart_admission,
    retain,
    retain_marker,
    sleep_until,
    unchanged_generation,
    warmup_bound,
    worker_paths,
    write,
)
from j6_overlay import (
    CHECKER,
    CONSUMERS,
    ROOT,
    STATE,
    connections,
    encode,
    image_digest,
    migrations,
    render,
    sha,
)
from j6_plan import (
    CAP,
    PACKET_CAP,
    SECOND,
    admit,
    allowances,
    forecast,
    identity_precommit,
    measurement_forecast,
    pair_dir,
    plan,
    require,
    schedule,
)
from j6_results import markdown
from j6_verify import bracket, key, sender_rows, stamp

SCHEMA = "j6.hosted.v1"
SEALED_MEMBERS = (
    "identity-precommit.json",
    "identity-precommit.sha256",
    "image-build.json",
    "image-inventory.json",
)
EVIDENCE = Path("experiments/portfolio/backlog-recovery")
INSTRUMENTATION = {
    "sample_seconds": 1,
    "sample_gap_max_seconds": 5,
    "witness_pool": 1,
    "witness_statement_timeout_ms": 2000,
    "j6_stage_trace": True,
}
# Order-free checker report fields. Violations come from map iteration, and the
# two busy-time sums add floats in map order, so live and offline differ in order
# and in the last bits (R558; q10 busy_seconds ...982 vs ...004).
CHECKER_FLOAT_SUMS = ("busy_seconds", "reexecuted_seconds")
CHECKER_FLOAT_TOLERANCE = 1e-9


def checker_agreement(live, offline):
    """True when two checker reports agree up to violation order and float sum order."""

    def comparable(report):
        report = json.loads(json.dumps(report))
        sums = {}
        for part in (report, report.get("campaign")):
            if isinstance(part, dict) and isinstance(part.get("violations"), list):
                part["violations"] = sorted(part["violations"])
        if isinstance(report.get("campaign"), dict):
            sums = {name: report["campaign"].pop(name) for name in CHECKER_FLOAT_SUMS}
        return report, sums

    left, left_sums = comparable(live)
    right, right_sums = comparable(offline)
    return left == right and all(
        math.isclose(left_sums[k], right_sums[k], rel_tol=0, abs_tol=CHECKER_FLOAT_TOLERANCE)
        for k in left_sums
    )


# Amendment 3: the witness logs each permit refusal; keep a bounded, scrubbed tail.
WITNESS_LOG_LINES = 4000
WITNESS_LOG_BYTES = 1 << 20
LOG_MARKER_RESERVE = 64


def bounded_log(raw, limit=WITNESS_LOG_BYTES):
    """Scrubbed log bytes, newline-terminated, at most `limit` bytes in all (R567).

    The tail helper's omission marker, line withholding, replacement characters
    and the final newline are all counted; past the cap, whole leading lines are
    dropped behind a marker naming how many bytes were omitted.
    """
    data = (withhold(tail(raw, limit)) + "\n").encode("utf-8")
    if len(data) <= limit:
        return data
    body = data[len(data) - (limit - LOG_MARKER_RESERVE) :]
    newline = body.find(b"\n")
    body = body[newline + 1 :] if newline >= 0 else b""
    return f"[{len(data) - len(body)} earlier bytes omitted]\n".encode() + body


ROUTE_INVENTORY = {
    "public": "/v1/workflows",
    "private": ["/v1/j6/claim-delivery", "/v1/j6/publication-status"],
    "worker_delivery": ["/j6/deliver", "/j6/probe"],
}


def read(path):
    return json.loads(path.read_bytes())


def path_digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def child_environment():
    return {k: v for k, v in os.environ.items() if k not in {"GITHUB_TOKEN", "GH_TOKEN"}}


def new_credentials():
    """Fresh arm credentials, each masked in every later command error and diagnostic."""
    return {
        name: register_secret(os.urandom(24).hex())
        for name in ("pg", "kafka", "observer", "permit", "delivery")
    }


def write_best_effort(path, value):
    """Publish failure evidence atomically, and never let a failed write cost anything else.

    The member appears whole under its final name or not at all. Any failure to
    write it (a full disk, a permission error, an unencodable value) is returned as
    text so that teardown, the packet and the original stop go on unchanged. The one
    exception is the runner's stop, which is not a write failure.
    """
    partial = path.with_name(path.name + ".partial")
    try:
        partial.write_bytes(encode(redact_tree(value)))
        os.replace(partial, path)
    except InterruptedError:
        raise
    except Exception as err:
        with contextlib.suppress(OSError):
            partial.unlink()
        return bounded(f"{type(err).__name__}: {err}", 500)
    return None


def publish_seal(root, members):
    """Publish the seal members together or not at all.

    Every member is first written under a `.partial` name, which no reader
    accepts, and the final names appear only afterwards, the JSON that the
    sidecar digests last. An interruption anywhere leaves either no sealed name
    or an incomplete set, and `Job.discard_partial_seal` removes that set so the
    failed-before-seal form applies.
    """
    partial = {name: root / f"{name}.partial" for name in members}
    for name, data in members.items():
        partial[name].write_bytes(data)
    for name in sorted(members, key=lambda n: n.endswith(".json")):
        os.replace(partial[name], root / name)


def pod_rows(cluster):
    return json.loads(cluster.ns("get", "pods", "-l", ROLE_LABEL, "-o", "json"))["items"]


def containers(pods):
    return pod_ids(pods)


def pair_evidence(left, right):
    require(left["plan_sha256"] == right["plan_sha256"], "J6 paired workload bytes differ")
    baseline = [left["obligations"]["baseline"], right["obligations"]["baseline"]]
    reached = set(baseline[0]) | set(baseline[1])
    residual = {}
    for wid in sorted(reached):
        kafka, pg = (rows.get(wid, {}) for rows in baseline)
        if kafka == pg:
            continue
        pending = [
            x["status"] == "CENSORED_DRAIN" and wid in x["residual"]["workflows"]
            for x in (left, right)
        ]
        deltas = [
            {k: v - other.get(k, 0) for k, v in values.items() if v > other.get(k, 0)}
            for values, other in ((kafka, pg), (pg, kafka))
        ]
        require(
            (not deltas[0] or pending[1]) and (not deltas[1] or pending[0]),
            f"J6 EQ8 baseline obligations differ: {wid}",
        )
        residual[wid] = {"kafka_only": deltas[0], "pg_only": deltas[1]}
    return {
        "checked": ["EQ2-trace", "EQ4-resume", "EQ5", "EQ6", "EQ7", "EQ8", "EQ10", "EQ11-sampling"],
        "workload_sha256": left["plan_sha256"],
        "stage_residuals": residual,
        "exempt_counts": [len(x["obligations"]["exempt"]) for x in (left, right)],
    }


class Job:
    def __init__(self, args, registration, screen, campaign, receipt):
        self.args, self.registration, self.screen = args, registration, screen
        self.campaign, self.receipt = campaign, receipt
        self.grid = screen["selected"]
        self.inventory = migrations()
        self.path = args.output / EVIDENCE / campaign["campaign_id"]
        self.path.mkdir(parents=True, exist_ok=False)
        self.scratch = args.scratch
        self.scratch.mkdir(mode=0o700, parents=True, exist_ok=False)
        self.cluster = Cluster(self.scratch, campaign["run_id"])
        self.cluster.switches = SWITCHES
        self.started = time.monotonic() - max(0, time.time() - int(os.environ["J6_STARTED"]))
        self.job = campaign["job"]
        self.end = self.started + CAP[self.job] * 60
        self.observed = {}
        self.remaining = sum(len(pair["arms"]) for pair in campaign["pairs"])
        self.active = None
        self.images = None
        self.identity = None
        self.stop = None
        self.last_oid = None
        self.results = []
        self.ledger = {
            a["execution_id"]: {"status": "UNPERFORMED", **a, "cell": p["cell"]}
            for p in campaign["pairs"]
            for a in p["arms"]
        }

    def budget(self, label, *, setup=False, qualification_checks=True):
        observed = dict((self.receipt or {}).get("observed_seconds", {}))
        for name, value in self.observed.items():
            observed[name] = max(value, observed.get(name, 0))
        result = forecast(
            self.job,
            self.grid["outage"],
            elapsed=math.ceil(time.monotonic() - self.started),
            remaining=self.remaining,
            setup=setup,
            observed=observed,
            qualification_checks=qualification_checks,
        )
        write(self.path / f"forecast-{label}.json", result)
        return result

    def stage(self, name, start, excluded=0):
        elapsed = math.ceil(time.monotonic() - start) - excluded
        self.observed[name] = max(elapsed, self.observed.get(name, 0))
        registered = allowances(self.grid["outage"])[name]
        measured = (self.receipt or {}).get("observed_seconds", {}).get(name, 0)
        # Qualification can observe a longer arm stage while retaining the
        # full job reserve. Measurement spends only its reviewed allowance.
        if self.job != "qualification" or name == "setup":
            require(elapsed <= max(registered, measured), f"J6 {name} stage budget stop")
        require(time.monotonic() < self.end - 15 * 60, "J6 final evidence reserve reached")

    def seal_identity(self):
        """Write and hash every concrete identity before setup, build or any offer."""
        precommit = identity_precommit(self.registration, self.campaign, self.grid)
        raw = encode(precommit)
        digest = sha(raw)
        publish_seal(
            self.path,
            {
                "identity-precommit.json": raw,
                "identity-precommit.sha256": f"{digest}  identity-precommit.json\n".encode(),
            },
        )
        self.identity = {"sha256": digest, "pairs": precommit["pairs"]}
        return digest

    def discard_partial_seal(self):
        """A run that did not finish sealing keeps no seal member, whole or partial."""
        if self.identity is None:
            for member in self.path.glob("identity-precommit.*"):
                member.unlink()

    def sealed_pair(self, pair):
        require(self.identity is not None, "J6 identity precommit was not sealed before the offer")
        raw = (self.path / "identity-precommit.json").read_bytes()
        require(sha(raw) == self.identity["sha256"], "J6 identity precommit changed after sealing")
        (row,) = [
            p
            for p in json.loads(raw)["pairs"]
            if (p["cell"], p["repeat"]) == (pair["cell"], pair["repeat"])
        ]
        return row

    def check_identity(self, pair, arm, sched):
        row = self.sealed_pair(pair)
        require(
            all(
                row[name] == sched[source]
                for name, source in (
                    ("workload_id", "workload_id"),
                    ("seed", "seed"),
                    ("namespace", "namespace"),
                    ("count", "count"),
                    ("rate", "rate"),
                )
            )
            and arm["execution_id"] == sched["execution_id"]
            and arm in row["arms"],
            "J6 schedule differs from the sealed identity precommit",
        )

    def check_plan(self, pair, planned):
        require(
            comparable_plan(planned) == self.sealed_pair(pair)["planned_sha256"],
            "J6 sender plan differs from the sealed planned digest",
        )

    def reset(self, pair, arm, output):
        cluster = self.cluster
        prior = cluster.reset_namespace()
        execution = arm["execution_id"]
        cluster.namespace = pair["namespace"]
        credentials = new_credentials()
        reset = cluster.database(self.inventory, credentials["pg"])
        require(reset["database_oid"] != self.last_oid, "J6 database was not recreated")
        self.last_oid = reset["database_oid"]
        broker, tls = cluster.broker(execution, credentials["kafka"])
        base = cluster.state / execution
        base.mkdir()
        for role in (*CONSUMERS, "marker", "witness", "sender", "checker"):
            directory = base / role
            directory.mkdir()
            directory.chmod(0o777)
        checker = base / "checker" / "checker"
        shutil.copyfile(self.scratch / "checker", checker)
        checker.chmod(0o555)
        postgres_ip = cluster.address(cluster.postgres)
        runtime_dsn = (
            f"postgresql://durable:{cluster.password}@{postgres_ip}"
            f":5432/{cluster.db}?sslmode=disable"
        )
        reader_dsn = (
            runtime_dsn.replace(f"durable:{cluster.password}", f"j6_witness:{credentials['pg']}")
            + "&application_name=j6-witness"
        )
        kube_service = json.loads(cluster.k("get", "service", "kubernetes", "-o", "json"))
        kube_node = json.loads(cluster.k("get", "endpoints", "kubernetes", "-o", "json"))
        docs = render(
            pair["namespace"],
            arm["arm"],
            execution,
            self.images,
            kafka=broker + ":19092",
            witness_broker=broker + ":19093",
            node_url=cluster.node_reader.url,
            postgres=postgres_ip,
            kube_service=kube_service["spec"]["clusterIP"],
            kube_node=kube_node["subsets"][0]["addresses"][0]["ip"],
            kill=pair["cell"] == "kill-at-ack",
        )
        write(output / "overlay.json", {"apiVersion": "v1", "kind": "List", "items": docs})
        write(output / "connection-budget.json", connections(docs))
        cluster.k("create", "-f", "-", data=encode(docs[0]))
        cluster.secret("runtime-database", {"dsn": runtime_dsn.encode()})
        cluster.secret("delivery", {"delivery-token": credentials["delivery"].encode()})
        cluster.secret("permit", {"permit-token": credentials["permit"].encode()})
        cluster.secret(
            "witness-reader",
            {
                "dsn": reader_dsn.encode(),
                "observer-token": credentials["observer"].encode(),
                "kafka-user": b"j6_witness",
                "kafka-password": credentials["kafka"].encode(),
                "kafka-ca.crt": (tls / "cert.pem").read_bytes(),
                "node-ca.crt": (cluster.node_reader.tls / "cert.pem").read_bytes(),
                "node-token": cluster.node_reader.token.encode(),
            },
        )

        def apply(objects):
            cluster.ns(
                "apply",
                "-f",
                "-",
                data=encode({"apiVersion": "v1", "kind": "List", "items": objects}),
            )

        apply(
            [d for d in docs[1:] if d["kind"] != "Deployment" or d["metadata"]["name"] == "witness"]
        )
        cluster.ns("rollout", "status", "deploy/witness", "--timeout=60s", timeout=65)
        observer = Observer(cluster, output, credentials["observer"])
        observer.start()
        bootstrap = observer.get("positions")
        require(
            len(bootstrap["value"]) == 8
            and all(
                p["earliest"] == p["next"] == p["end"] == 0 and not p["has_commit"]
                for p in bootstrap["value"]
            ),
            "J6 bootstrap offsets are not empty",
        )
        require(
            (base / "witness" / "witness.jsonl").is_file(), "J6 witness bootstrap journal missing"
        )
        apply([d for d in docs if d["kind"] == "Deployment" and d["metadata"]["name"] != "witness"])
        cluster.ns(
            "wait", "--for=condition=Available", "deployment", "--all", "--timeout=90s", timeout=95
        )
        startup = wait_for(
            lambda: readiness(arm["arm"], observer, cluster.consumer_pods(), worker_paths(base)),
            time.monotonic() + 30,
            interval=0.25,
            label="initial consumer readiness",
        )
        write(output / "initial-ready.json", startup)
        reset.update(
            {
                "bootstrap": bootstrap,
                "namespace": cluster.namespace,
                "worker_state": str(base.relative_to(self.scratch)),
                "overlay_sha256": path_digest(output / "overlay.json"),
                "previous_arm_cleanup": prior,
            }
        )
        write(output / "reset.json", reset)
        return base, observer, runtime_dsn

    def ready_evidence(self, pair, arm, output):
        cluster = self.cluster
        topics = {}
        for topic in TOPICS:
            desc = cluster.kafka_cli("topics", "--describe", "--topic", topic)
            match = re.search(r"PartitionCount:\s*(\d+)\s+ReplicationFactor:\s*(\d+)", desc)
            require(match is not None, "J6 topic settings unavailable")
            configs = cluster.kafka_cli(
                "configs", "--describe", "--entity-type", "topics", "--entity-name", topic
            )
            require(
                all(
                    re.search(rf"(?:^|\s){re.escape(k)}={re.escape(v)}(?:[\s,]|$)", configs)
                    for k, v in KAFKA_CONFIG.items()
                ),
                "J6 retention or fetch size drift",
            )
            require(
                tuple(map(int, match.groups())) == (8, 1) and "Leader: -1" not in desc,
                "J6 topic health or topology drift",
            )
            topics[topic] = {"describe": desc, "configs": configs}
        durability = cluster.sql(
            "SHOW fsync; SHOW synchronous_commit; SHOW full_page_writes;SHOW max_connections;",
            cluster.db,
        ).splitlines()
        require(
            durability == ["on", "on", "on", "100"],
            "J6 PostgreSQL durability or max_connections drift",
        )
        schemas = cluster.sql(
            "SELECT nspname FROM pg_namespace WHERE nspname = 'engine';", cluster.db
        )
        require(schemas == "engine", "J6 engine schema missing")
        # The two routes are registered in worker-control and remain absent on
        # the public service. An empty request checks routing without a claim.
        route_script = """
import json,sys,urllib.request,urllib.error
result={}
service=sys.argv[1]
for path in ('claim-delivery','publication-status'):
 req=urllib.request.Request(f'http://{service}:8080/v1/j6/{path}',b'{}',
                            {'Content-Type':'application/json'},method='POST')
 try:
  with urllib.request.urlopen(req,timeout=3) as r: status=r.status
 except urllib.error.HTTPError as e: status=e.code
 result[f'{service}/{path}']=status
print(json.dumps(result))
"""
        routes = {}
        for source, target in (("sender", "api"), (CONSUMERS[0], "worker-control")):
            routes.update(
                json.loads(
                    cluster.ns(
                        "exec",
                        f"deploy/{source}",
                        "--",
                        "python",
                        "-c",
                        route_script,
                        target,
                        timeout=12,
                    )
                )
            )
        require(
            routes
            == {
                "api/claim-delivery": 404,
                "api/publication-status": 404,
                "worker-control/claim-delivery": 400,
                "worker-control/publication-status": 400,
            },
            "J6 live route inventory drift",
        )
        siblings, inspect = cluster.sibling_evidence()
        observations = {
            "overlay_sha256": self.registration["pins"]["overlay_sha256"],
            "migration_inventory": self.inventory,
            "schema": schemas,
            "checker_sha256": path_digest(self.scratch / "checker"),
            "broker": {
                "partitions": 8,
                "replication_factor": 1,
                "retention_ms": 86400000,
                "retention_bytes": -1,
                "cleanup_policy": "delete",
                "healthy": True,
            },
            "postgres": dict(zip(DB, durability[:3], strict=True)),
            "node_class": LOCK["node"],
            "runner_class": LOCK["runner"],
            "instrumentation": INSTRUMENTATION,
        }
        images = self.images
        pins = {
            **observations,
            "checker_sha256": read(CHECKER)["sha256"],
            "replicas": {
                role: (2 if role in {"api", "worker-control", "scheduler", "consumer"} else 1)
                for role in (
                    "api",
                    "worker-control",
                    "scheduler",
                    "consumer",
                    "task",
                    "event",
                    "witness",
                    "sender",
                    "checker",
                    "postgres",
                    "kafka",
                )
            },
            "images": {
                role: image_digest(image)
                for role, image in {
                    **{
                        r: images["runtime"]
                        for r in ("api", "worker-control", "scheduler", "task", "event", "witness")
                    },
                    **{r: images["worker"] for r in ("consumer", "checker", "sender")},
                    **{r: LOCK[r] for r in ("postgres", "kafka")},
                }.items()
            },
        }
        evidence = collect(
            cluster.context,
            pair["namespace"],
            ROLE_LABEL,
            arm["arm"],
            arm["execution_id"],
            observations,
            siblings=siblings,
        )
        write(output / "effective-settings.json", evidence)
        write(
            output / "infrastructure.json",
            {
                "routes": routes,
                "registered_routes": ROUTE_INVENTORY,
                "postgres": durability,
                "topics": topics,
                "siblings": inspect,
            },
        )
        check_arm(arm["arm"], evidence, pins)
        write(output / "pre-sender.json", {"status": "PASS", "pins": pins})
        return evidence, pins

    def capture_logs(self, pods, output):
        paths = []
        for p in pods:
            role = p["metadata"]["labels"].get(ROLE_LABEL)
            if role not in {"task", "event"}:
                continue
            path = output / (role + ".jsonl")
            raw = self.cluster.ns("logs", pod_name(p), "-c", role)
            path.write_bytes(
                b"".join(
                    line for line in raw.splitlines(keepends=True) if b'"msg":"j6 relay"' in line
                )
            )
            paths.append(path)
        require(len(paths) == 2, "J6 relay trace inventory is incomplete")
        return paths

    def capture_witness_log(self, output):
        """Retain the witness container's log tail, scrubbed and bounded, as witness.log."""
        raw = self.cluster.ns(
            "logs",
            "deploy/witness",
            "-c",
            "witness",
            f"--tail={WITNESS_LOG_LINES}",
            f"--limit-bytes={WITNESS_LOG_BYTES}",
        )
        (output / "witness.log").write_bytes(bounded_log(raw, WITNESS_LOG_BYTES))

    def run_checker(self, state, output, sender, schedule_row, pods, censored, close, kill=None):
        checker = state / "checker"
        invocations = invocation_export([state / name for name in CONSUMERS], pods)
        write(output / "invocations.json", invocations)
        write(checker / "invocations.json", invocations)
        # Amendment 3: delivery executions and kill.json for the J6 exemption.
        evidence = checker_evidence(
            [r for p in worker_paths(state) if p.is_file() for r in lines(p)], kill
        )
        write(output / "checker-evidence.json", evidence)
        write(checker / "j6-evidence.json", evidence)
        arrivals = checker_input(sender, schedule_row)
        write(output / "arrivals.json", arrivals)
        write(checker / "arrivals.json", arrivals)
        require(
            path_digest(checker / "checker") == read(CHECKER)["sha256"],
            "J6 locked checker binary changed",
        )
        proof_args = (
            []
            if censored
            else [
                "-require-terminal",
                "-arrivals",
                f"{STATE}/arrivals.json",
                "-witness-export",
                f"{STATE}/invocations.json",
                # Amendment 3: accept and report superseded TIMED_OUT claims,
                # cross-checked against the delivery executions and kill.json.
                "-j6-superseded-claims",
                "-j6-evidence",
                f"{STATE}/j6-evidence.json",
            ]
        )

        def run(label, *args):
            with (
                (output / f"checker-{label}.json").open("wb") as dest,
                (output / f"checker-{label}.log").open("wb") as err,
            ):
                return subprocess.run(
                    [
                        "kubectl",
                        "--context",
                        self.cluster.context,
                        "-n",
                        self.cluster.namespace,
                        "exec",
                        "deploy/checker",
                        "--",
                        STATE + "/checker",
                        *args,
                        *proof_args,
                    ],
                    stdout=dest,
                    stderr=err,
                    timeout=130,
                    env=child_environment(),
                ).returncode

        live_rc = run("live", "-namespace", self.cluster.namespace)
        live, _ = indexed_report(
            output / "checker-live.json",
            snapshot=output / "checker-snapshot.json",
            join_trace=True,
            verify_tables=True,
        )
        shutil.copyfile(output / "checker-snapshot.json", checker / "snapshot.json")
        offline_rc = run("offline", "-snapshot", f"{STATE}/snapshot.json")
        offline, _ = indexed_report(output / "checker-offline.json")
        for transient in ("workflow_ids", "trace"):
            live.pop(transient, None)
            offline.pop(transient, None)
        require(
            checker_agreement(live, offline) and live_rc == offline_rc,
            "J6 checker live/offline verdict drift",
        )
        require(live_rc == 0 and live["valid"], "J6 independent checker failed")
        superseded = None
        if not censored:
            superseded = live["campaign"]["j6_superseded_claims"]
            require(
                set(superseded) == {"unexecuted_claims", "unfinished_invocations"}
                and all(
                    isinstance(v, list) and v == sorted(v) and all(isinstance(i, str) for i in v)
                    for v in superseded.values()
                ),
                "J6 checker did not report its superseded claims",
            )
        trace = read(checker / "snapshot.json")["snapshot"]["engine.workflow_executions"]["rows"]
        require(
            {r["workflow_id"]: (r["state"], r["revision"]) for r in trace}
            == {
                r["workflow_id"]: (r["state"], r["revision"])
                for r in close["snapshot"]["tables"]["workflows"]
            },
            "J6 checker export does not match the observed closeout cut",
        )
        write(
            output / "checker-replay.json",
            {
                "status": "PASS",
                "coverage": "structural-with-W8-checked-residuals"
                if censored
                else "terminal-campaign",
                "j6_superseded_claims": superseded,
            },
        )

    def episode(self, pair, arm, output, state, observer, dsn):
        cluster = self.cluster
        kind, transport = pair["cell"], arm["arm"]
        original_pods = cluster.consumer_pods()
        all_initial = pod_rows(cluster)
        stable = containers(
            [p for p in all_initial if p["metadata"]["labels"][ROLE_LABEL] != "consumer"]
        )
        original = containers(original_pods)
        cluster.node_reader.follow(original_pods)
        require(len(original) == 2, "J6 original consumers are missing")
        paths = worker_paths(state)
        cluster_consumer = {"phase": "original", "identity": original}
        pg = psycopg.connect(dsn, autocommit=True, connect_timeout=3, application_name="j6-monitor")

        def resources():
            pods = pod_rows(cluster)
            other = containers(
                [p for p in pods if p["metadata"]["labels"][ROLE_LABEL] != "consumer"]
            )
            unchanged_generation(stable, other)
            status = [c for p in pods for c in p["status"].get("containerStatuses", [])]
            require(
                not any(
                    c.get(section, {}).get("terminated", {}).get("reason") == "OOMKilled"
                    for c in status
                    for section in ("state", "lastState")
                ),
                "J6 OOM stop",
            )
            phase = cluster_consumer.copy()
            actual = containers(
                [p for p in pods if p["metadata"]["labels"][ROLE_LABEL] == "consumer"]
            )
            if phase["phase"] != "transition" and cluster_consumer == phase:
                require(actual == phase["identity"], "J6 unexpected consumer restart")
            require(
                all(
                    c["ready"] and c["restartCount"] == 0
                    for p in pods
                    if p["metadata"]["labels"][ROLE_LABEL] != "consumer"
                    for c in p["status"].get("containerStatuses", [])
                ),
                "J6 unrelated restart",
            )
            with pg.cursor() as cursor:
                cursor.execute(
                    "SELECT application_name, count(*) FROM pg_stat_activity "
                    "WHERE backend_type='client backend' GROUP BY application_name"
                )
                sessions = dict(cursor.fetchall())
            require(
                sum(sessions.values()) <= 83 and sessions.get("j6-witness") == 1,
                "J6 runtime DB connection budget exceeded or witness pool changed",
            )
            node_stats = json.loads(
                cluster.k(
                    "get", "--raw", f"/api/v1/nodes/{cluster.node}/proxy/stats/summary", timeout=3
                )
            )
            stats = [
                {"pod": row["podRef"], "cpu": row.get("cpu"), "memory": row.get("memory")}
                for row in node_stats["pods"]
                if row["podRef"]["namespace"] == cluster.namespace
            ]
            return {
                "sessions": sessions,
                "pods": stats,
                "node_cpu": node_stats["node"]["cpu"],
                "node_memory": node_stats["node"]["memory"],
            }

        sampler = Sampler(observer, output / "samples.jsonl", resources, paths)
        sampler.thread.start()
        sender = None
        try:
            initial = observer.clock()
            wall, mono = time.time_ns(), time.monotonic()
            origin = wall + 8 * SECOND
            origin_mono = mono + 8
            sched = schedule(self.campaign["campaign_id"], pair, arm, self.grid, origin)
            self.check_identity(pair, arm, sched)
            write(output / "schedule.json", sched)
            write(state / "sender" / "schedule.json", sched)
            sender = subprocess.Popen(
                [
                    "kubectl",
                    "--context",
                    cluster.context,
                    "-n",
                    cluster.namespace,
                    "exec",
                    "deploy/sender",
                    "--",
                    "/j2-sender",
                    "-url",
                    "http://api:8080",
                    "-dispatch-journal",
                    "precommit-v1",
                    "-schedule",
                    STATE + "/schedule.json",
                    "-output",
                    STATE + "/dispatch.jsonl",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=child_environment(),
            )
            journal = state / "sender" / "dispatch.jsonl"

            def sealed_plan():
                if not journal.is_file():
                    return None
                raw = cluster.state_read(journal)
                rows = [
                    json.loads(line)
                    for line in raw.splitlines(keepends=True)
                    if line.endswith(b"\n")
                ]
                return rows if any(r["event"] == "precommit" for r in rows) else None

            preflight = wait_for(sealed_plan, origin_mono - 2, label="sealed plan preflight")
            planned = preflight[0]["plan"]["rows"]
            self.check_plan(pair, planned)
            write(
                output / "precommit-plan.json",
                {
                    "workload_sha256": comparable_plan(planned),
                    "precommit": preflight[len(planned) + 1],
                },
            )
            require(time.monotonic() < origin_mono, "J6 precommit was observed after offer origin")
            stop = origin_mono + (sched["stop_ns"] - origin) / SECOND
            killed = death = restarted = ready = None
            replacement = original_pods
            if kind == "kill-at-ack":
                sleep_until(origin_mono + 30)
                cluster_consumer["phase"] = "transition"
                marker = state / "marker" / "armed"
                marker.touch(exist_ok=False)
                write(output / "hook-armed.json", {"mono": time.monotonic()})

                def hook():
                    return next(
                        (r for p in paths for r in lines(p) if r["stage"] == "kill_at_ack"), None
                    )

                h = wait_for(hook, origin_mono + 40, interval=0.05, label="kill-at-ack hook")
                (uid,) = [started_pod_id(p)[0] for p in original_pods if pod_name(p) == h["worker"]]
                killed, death = kill_consumers(
                    cluster, observer, original_pods, None, self_exit=uid
                )
                require(not marker.exists(), "J6 consumed kill marker reappeared")
                restart_target = killed["monotonic"] + 45
            else:
                kill_target = origin_mono + 60
                sleep_until(kill_target - 1.5)
                pre = observer.get("snapshot", timeout=1)["value"]
                if kind != "no-outage":
                    cluster_consumer["phase"] = "transition"
                    killed, death = kill_consumers(cluster, observer, original_pods, kill_target)
                else:
                    sleep_until(kill_target)
                warm = observer.cut("warmup")
                write(output / "warmup-cut.json", {"prior": pre, "cut": warm})
                if killed:
                    write(output / "warmup-residual.json", warmup_bound(pre, warm["snapshot"]))
                    require(
                        stamp(pre["db_upper"]) <= bracket(killed)[0]
                        and stamp(warm["snapshot"]["db_lower"]) >= bracket(killed)[1],
                        "J6 warm-up residual does not bracket the kill command",
                    )
                restart_target = stop
            if killed:
                write(output / "kill.json", {"command": killed, "death": death})
                ledger_prefixes = [p.read_bytes() for p in paths]
                require(all(ledger_prefixes), "J6 original worker ledger is absent")
                cluster_consumer.update(phase="dead", identity=set())
                sleep_until(restart_target - 4)
                cut_error = None
                try:
                    restart_cut = observer.cut("restart", timeout=3.5)
                    if kind != "kill-at-ack":
                        restart_admission(restart_cut)
                except (ValueError, OSError) as err:
                    cut_error = err
                cluster_consumer["phase"] = "transition"
                restarted = observer.event_clock(
                    restart_target, lambda: cluster.scale(1), "restart-scale-up"
                )
                write(output / "restart-command.json", restarted)
                if cut_error:
                    raise cut_error
                interval = 45 if kind == "kill-at-ack" else self.grid["outage"]
                require(
                    abs(restarted["monotonic"] - killed["monotonic"] - interval) <= 1,
                    "J6 kill-to-restart command duration outside bound",
                )
                require(
                    stamp(restart_cut["snapshot"]["db_lower"]) >= bracket(restarted)[1] - 5 * SECOND
                    and stamp(restart_cut["after"]["db_upper"]) <= bracket(restarted)[0],
                    "J6 restart cut missed the registered pre-restart window",
                )
                max_ready = restarted["monotonic"] + 120

                def ready_pods():
                    pods = cluster.consumer_pods()
                    found = readiness(transport, observer, pods, paths)
                    if found:
                        require(
                            {uid for uid, _ in containers(pods)}.isdisjoint(
                                uid for uid, _ in original
                            ),
                            "J6 replaced consumer reused an identity",
                        )
                        return pods, found
                    return None

                replacement, ready = wait_for(
                    ready_pods, max_ready, interval=0.5, label="replacement consumer readiness"
                )
                write(output / "restart-ready.json", ready)
                for old, p in zip(ledger_prefixes, paths, strict=True):
                    retain(old, p)
                if kind == "kill-at-ack":
                    retain_marker(marker)
                write(
                    output / "replacement-storage.json",
                    {
                        "worker_prefixes": [
                            {"path": p.parent.name, "size": len(old), "sha256": sha(old)}
                            for old, p in zip(ledger_prefixes, paths, strict=True)
                        ],
                        "marker_consumed": kind == "kill-at-ack",
                    },
                )
                cluster_consumer.update(phase="restarted", identity=containers(replacement))
            else:
                sleep_until(restart_target)
                restart_cut = observer.cut("restart-live")
            write(output / "restart-cut.json", restart_cut)
            drain_origin = restarted["monotonic"] if kind in {"outage", "qualification"} else stop
            deadline = drain_origin + 600
            stdout, stderr = sender.communicate(timeout=max(2, stop + 20 - time.monotonic()))
            (output / "sender.log").write_bytes(stdout)
            (output / "sender.stderr").write_bytes(stderr)
            # The J2 sender's close verdict is diagnostic. W8 reconciles
            # uncertain HTTP acknowledgments against durable submissions.
            require(sender.returncode in {0, 1}, "J6 sender did not complete its dispatch journal")
            sender_report = sender_rows(
                cluster.state_read(journal), (output / "schedule.json").read_bytes()
            )
            quiet = None
            while time.monotonic() < deadline:
                quiet = drain(sampler.check(), deadline, max(drain_origin, stop))
                if quiet:
                    break
                time.sleep(min(0.25, max(0, deadline - time.monotonic())))
            requested = time.monotonic()
            label = "terminal" if quiet else "deadline"
            close = observer.cut(label)
            if quiet:
                drained, fingerprint = quiet_state(
                    close["snapshot"]["tables"], close["after"]["lanes"]
                )
                dispositions = [
                    sum(r["stage"] in {"disposition", "ack_complete"} for r in lines(p))
                    for p in paths
                ]
                require(
                    time.monotonic() <= deadline
                    and drained
                    and close["before"]["lanes"] == close["after"]["lanes"]
                    and fingerprint == quiet["state_fingerprint"]
                    and dispositions == quiet["dispositions"],
                    "J6 terminal cut missed quiet deadline or broker moved",
                )
            else:
                require(deadline <= requested <= deadline + 1, "J6 checked deadline capture missed")
            write(output / "close-cut.json", close)
            samples = sampler.check()
            require(
                samples
                and samples[0]["mono"] <= origin_mono
                and requested - samples[-1]["mono"] <= 5,
                "J6 samples do not span the arm",
            )
            final = observer.clock()
            clock = checked_clock(initial, final, origin, stamp(close["snapshot"]["db_upper"]))
            write(output / "clock.json", {"setup": initial, "measured": final, **clock})
            return {
                "quiet": quiet,
                "close": close,
                "restart": restart_cut,
                "killed": killed,
                "death": death,
                "restarted": restarted,
                "ready": ready,
                "schedule": sched,
                "sender_report": sender_report,
                "samples": samples,
                "clock": clock,
                "pods": all_initial,
                "original": original_pods,
                "replacement": replacement,
                "origin_mono": origin_mono,
            }
        finally:
            if sender and sender.poll() is None:
                sender.terminate()
                sender.wait(timeout=5)
            try:
                sampler.close()
            finally:
                pg.close()

    def export(self, state, output):
        if not state.exists():
            return
        for name, source in (
            ("dispatch.jsonl", state / "sender" / "dispatch.jsonl"),
            ("witness.jsonl", state / "witness" / "witness.jsonl"),
            *((f"{p.parent.name}.jsonl", p) for p in worker_paths(state)),
        ):
            if source.is_file():
                # Job-owned ledgers can be mode 0600 under their container UID.
                target = output / name
                if not target.exists():
                    target.write_bytes(self.cluster.state_read(source))

    def run_arm(self, pair, arm, output, peer=None):
        output.mkdir(parents=True)
        execution = arm["execution_id"]
        state = self.cluster.state / execution
        self.active = (state, output)
        start = time.monotonic()
        try:
            state, observer, dsn = self.reset(pair, arm, output)
            evidence, pins = self.ready_evidence(pair, arm, output)
            if peer:
                peer_evidence, peer_pins, _ = peer
                require(pins == peer_pins, "J6 pair infrastructure inventory differs")
                before_sender = {arm["arm"]: evidence, peer_evidence["arm"]: peer_evidence}
                write(
                    output / "paired-pre-sender.json",
                    compare(before_sender["kafka"], before_sender["pg"], pins),
                )
            self.stage("reset", start)
            start = time.monotonic()
            run = self.episode(pair, arm, output, state, observer, dsn)
            self.stage("run", run["origin_mono"])
            start = time.monotonic()
            self.export(state, output)
            relays = self.capture_logs(run["pods"], output)
            self.capture_witness_log(output)
            verifier_args = [
                sys.executable,
                str(ROOT / "scripts/j6_verify.py"),
                "--arm",
                arm["arm"],
                "--schedule",
                str(output / "schedule.json"),
                "--sender",
                str(output / "dispatch.jsonl"),
                "--witness",
                str(output / "witness.jsonl"),
                "--output",
                str(output / "j6-verdict.json"),
            ]
            for p in worker_paths(state):
                verifier_args += ["--worker", str(output / f"{p.parent.name}.jsonl")]
            for p in relays:
                verifier_args += ["--relay", str(p)]
            if pair["cell"] == "no-outage":
                verifier_args += ["--live-restart-cut"]
            if pair["cell"] in {"qualification", "outage"}:
                verifier_args += ["--require-backlog-floor"]
            if pair["cell"] == "qualification":
                verifier_args += ["--controls"]
            censored = run["close"]["label"] == "deadline"
            if censored:
                verifier_args += ["--deadline"]
            status = subprocess.run(verifier_args, timeout=60, env=child_environment()).returncode
            verdict = read(output / "j6-verdict.json")
            if verdict["status"] == "INTEGRITY_FAILURE":
                self.ledger[execution]["status"] = "INTEGRITY_FAILURE"
                self.ledger[execution]["finding"] = {
                    "reason": verdict.get("reason"),
                    "identity": verdict.get("identity"),
                }
            require(
                status == 0 and verdict["status"] == ("CENSORED_DRAIN" if censored else "PASS"),
                f"J6 verifier rejected the arm: {verdict.get('reason')}",
            )
            require(
                not censored or pair["cell"] == "outage",
                "J6 qualification or control did not drain",
            )
            if run["killed"]:
                clean_outage(
                    verdict["claim_brackets"],
                    run["death"],
                    run["restarted"],
                    run["original"],
                    run["replacement"],
                )
            tables = run["close"]["snapshot"]["tables"]
            rows = [r for p in worker_paths(state) for r in lines(p)]
            relay_rows = [r["trace"] for p in relays for r in lines(p)]
            delivery_order(
                arm["arm"], rows, relay_rows, run["restart"], run["original"], run["replacement"]
            )
            if pair["cell"] == "kill-at-ack":
                permits = [
                    r["data"] for r in lines(output / "witness.jsonl") if r["kind"] == "permit"
                ]
                chain = kill_chain(
                    rows, permits, tables, run["death"], run["restarted"], arm["arm"]
                )
                write(output / "kill-at-ack-chain.json", chain)
            pods = {started_pod_id(p): p for p in run["original"] + run["replacement"]}
            self.run_checker(
                state,
                output,
                output / "dispatch.jsonl",
                run["schedule"],
                list(pods.values()),
                censored,
                run["close"],
                {"command": run["killed"], "death": run["death"]} if run["killed"] else None,
            )
            workload = comparable_plan(run["sender_report"])
            timing = {}
            if pair["cell"] in {"qualification", "outage"}:
                backlog = {tuple(a) for a in verdict["restart"]["backlog_identities"]}
                first = [r for r in verdict["claim_brackets"] if key(r) in backlog]
                if first:
                    timing["m1_ns"] = elapsed_interval(
                        [
                            min(stamp(r["lower_bound"]) for r in first),
                            min(r["first_positive_upper_ns"] for r in first),
                        ],
                        run["restarted"],
                    )
                require(first or censored, "J6 completed arm has no witnessed first backlog claim")
                receipt = next(
                    (
                        i
                        for i, r in enumerate(run["samples"])
                        if any(tuple(k) in backlog for k in r["receipts"])
                    ),
                    None,
                )
                if receipt is not None:
                    a, b = run["samples"][max(0, receipt - 1)], run["samples"][receipt]
                    timing["first_result_ns"] = elapsed_interval(
                        [stamp(a["db_lower"]), stamp(b["db_upper"])], run["restarted"]
                    )
                if run["quiet"]:
                    timing["m2_ns"] = elapsed_interval(run["quiet"]["endpoint"], run["restarted"])
                timing["ready_ns"] = elapsed_interval(
                    bracket(run["ready"]["clock"]), run["restarted"]
                )
                timing["clock_uncertainty_ns"] = run["clock"]["uncertainty_ns"]
            summary = {
                "status": verdict["status"],
                "arm": arm["arm"],
                "timings": timing,
                "quiet": run["quiet"],
                "restart": verdict["restart"],
                "residual": verdict["residual"],
                "plan_sha256": workload,
                "obligations": obligations(tables),
            }
            write(output / "arm.json", summary)
            self.stage("export", start)
            return evidence, pins, summary
        finally:
            self.export(state, output)

    def run(self):
        self.seal_identity()
        self.budget("before-setup", setup=True)
        start = self.started
        built = time.monotonic()
        self.images, record = self.cluster.build(self.campaign["head"], self.registration["build"])
        write(self.path / "image-build.json", record)
        self.stage("build", built)
        spent = self.observed["build"]
        self.cluster.setup(self.images, self.campaign["head"])
        self.stage("setup", start, excluded=spent)
        write(self.path / "image-inventory.json", self.cluster.images)
        for pair in self.campaign["pairs"]:
            pair_path = self.path / pair_dir(self.job, pair)
            captures = {}
            for arm in pair["arms"]:
                execution = arm["execution_id"]
                self.budget(execution)
                self.ledger[execution]["status"] = "INVALID"
                captures[arm["arm"]] = self.run_arm(
                    pair, arm, pair_path / arm["arm"], next(iter(captures.values()), None)
                )
                self.ledger[execution]["status"] = captures[arm["arm"]][2]["status"]
                self.remaining -= 1
            kafka, pins, left = captures["kafka"]
            pg, pg_pins, right = captures["pg"]
            require(pins == pg_pins, "J6 pair infrastructure inventory differs")
            pre = compare(kafka, pg, pins)
            post = pair_evidence(left, right)
            write(pair_path / "equivalence.json", {**pre, "post_run": post})
            self.results.append(
                {
                    "cell": pair["cell"],
                    "repeat": pair["repeat"],
                    "equivalence": "PASS",
                    "kafka": left,
                    "pg": right,
                }
            )
        self.budget("before-final", qualification_checks=False)

    def finalize(self, error):
        report = {
            "schema": SCHEMA,
            **self.campaign,
            "registration": self.registration,
            "screen": self.screen,
            "run_attempt": 1,
            "identity_precommit_sha256": (self.identity or {}).get("sha256"),
            "images": self.images,
            "cell_ledger": self.ledger,
            "tooling_commit": self.campaign["head"],
            "protocol_commit": command(
                "git",
                "log",
                "-1",
                "--format=%H",
                "--",
                "experiments/portfolio/backlog-recovery/protocol.md",
            )
            .decode()
            .strip(),
            "artifact_name": f"j6-{self.job}-{self.campaign['run_id']}-1",
            "observation": "qualification" if self.job == "qualification" else "measurement",
        }
        if error:
            # Command failures carry their own bounded, redacted argument and output
            # tails, so this text is what the job log, results.md and the ledger show.
            self.stop = report["stop"] = stop_text(error)
        if self.receipt:
            report["qualification_campaign_id"] = self.receipt["campaign_id"]
        try:
            if self.active:
                self.export(*self.active)
                state, output = self.active
                path = output / "task.jsonl"
                if not path.exists() and self.cluster.namespace:
                    self.capture_logs(pod_rows(self.cluster), output)
                if not (output / "witness.log").exists() and self.cluster.namespace:
                    self.capture_witness_log(output)
        except (ValueError, OSError, KeyError, subprocess.SubprocessError) as err:
            report["export_error"] = bounded(err, 2000)
        # A pod that restarted or is not Ready is explained by its last termination and its
        # previous log, which teardown destroys: capture them before the cluster goes.
        restarts = None
        if error and self.cluster.namespace:
            try:
                restarts = self.cluster.restart_evidence()
            except Exception as err:
                report["restart_evidence_error"] = bounded(f"{type(err).__name__}: {err}", 2000)
        if restarts is not None:
            failed = write_best_effort(self.path / "pod-restarts.json", restarts)
            if failed:
                report["restart_write_error"] = failed
            self.stop = report["stop"] = "\n".join([report["stop"], *restart_summary(restarts)])
        # Each killed consumer's proof attempts, so a missing death proof is explained.
        proofs = getattr(self.cluster, "death_proofs", None)
        if error and proofs is not None:
            failed = write_best_effort(self.path / "death-proofs.json", proofs)
            if failed:
                report["death_proofs_write_error"] = failed
        # Captured inside `Cluster.setup` while the cluster still existed.
        diagnostics = getattr(self.cluster, "setup_diagnostics", None)
        if diagnostics is not None:
            failed = write_best_effort(self.path / "setup-diagnostics.json", diagnostics)
            if failed:
                report["diagnostics_write_error"] = failed
        self.discard_partial_seal()
        try:
            cleanup = self.cluster.teardown()
        except (ValueError, OSError, subprocess.SubprocessError) as err:
            cleanup = {"verified": False, "errors": [bounded(err, 2000)]}
        # Secrets, source TLS material and unselected raw files live only here.
        try:
            shutil.rmtree(self.scratch)
        except OSError:
            cleanup["verified"] = False
            cleanup["errors"].append("J6 scratch removal failed")
        cleanup["scratch_present"] = self.scratch.exists()
        cleanup["credentials_present"] = self.scratch.exists()
        write(self.path / "cleanup.json", redact_tree(cleanup))
        good = not error and not report.get("export_error") and cleanup["verified"]
        report.update(status="PASS" if good else "FAIL", observed_seconds=self.observed)
        for row in self.ledger.values():
            if row["status"] == "UNPERFORMED":
                row["reason"] = bounded(
                    report.get("stop", "prior gate did not pass").split("\n", 1)[0], 500
                )
        write(self.path / "campaign.json", redact_tree(report))
        write(self.path / "paired-summary.json", self.results)
        (self.path / "results.md").write_text(
            redact(markdown([(report, self.results)])), encoding="utf-8"
        )
        return good


def package(output, destination, root):
    def build(files):
        index = root / "index.json"
        write(
            index,
            {
                "schema": "j6.index.v1",
                "files": {
                    p.relative_to(root).as_posix(): {
                        "sha256": path_digest(p),
                        "bytes": p.stat().st_size,
                    }
                    for p in files
                },
            },
        )
        with zipfile.ZipFile(destination, "x", compression=zipfile.ZIP_DEFLATED) as archive:
            for path in [*files, index]:
                archive.write(path, path.relative_to(output).as_posix())

    build(sorted(p for p in root.rglob("*") if p.is_file() and p.name != "index.json"))
    # The artifact upload uses compression level zero, so this is the byte ceiling.
    if destination.stat().st_size > PACKET_CAP:
        size = destination.stat().st_size
        destination.unlink()
        write(root / "packet-stop.json", {"status": "FAIL", "bytes": size, "cap": PACKET_CAP})
        campaign = read(root / "campaign.json")
        # The reason the run already stopped for is kept beside the budget stop.
        earlier = {"earlier_stop": campaign["stop"]} if "stop" in campaign else {}
        write(
            root / "campaign.json",
            {
                **campaign,
                **earlier,
                "status": "FAIL",
                "stop": "J6 compressed evidence budget stop",
            },
        )
        write(root / "paired-summary.json", [])
        # The sealed identity and image records stay when they exist, so the
        # offline reader can still attribute the budget stop to this campaign.
        build(
            [
                root / name
                for name in (
                    "campaign.json",
                    "cleanup.json",
                    "paired-summary.json",
                    "packet-stop.json",
                    "pod-restarts.json",
                    "death-proofs.json",
                    "setup-diagnostics.json",
                    *SEALED_MEMBERS,
                )
                if (root / name).is_file()
            ]
        )
        if destination.stat().st_size > PACKET_CAP:
            destination.unlink()
        raise ValueError("J6 compressed evidence budget stop")


def qualification(args, registration, screen):
    receipt_raw = args.qualification.read_bytes()
    require(sha(receipt_raw) == args.qualification_sha, "J6 qualification receipt digest mismatch")
    receipt = json.loads(receipt_raw)
    require(
        receipt["schema"] == SCHEMA
        and receipt["status"] == "PASS"
        and receipt["job"] == "qualification"
        and receipt["run_attempt"] == 1
        and receipt["run_id"] == args.qualification_run
        and receipt["registration"] == registration
        and receipt["screen"] == screen,
        "J6 measurement requires matching first-attempt full-size qualification",
    )
    archive = args.qualification.with_name("j6.zip")
    require(
        archive.stat().st_size == receipt["packet_bytes"]
        and path_digest(archive) == receipt["packet_sha256"],
        "J6 qualification archive digest mismatch",
    )
    measurement_forecast(screen["selected"]["outage"], receipt, receipt["observed_seconds"])
    return receipt


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", required=True, choices=tuple(CAP))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--qualification", type=Path)
    parser.add_argument("--qualification-sha")
    parser.add_argument("--qualification-run")
    args = parser.parse_args()
    registration = json.loads(os.environ["J6_REGISTRATION"])
    head = command("git", "rev-parse", "HEAD").decode().strip()
    require(not command("git", "status", "--porcelain"), "J6 checkout has uncommitted inputs")
    event = read(Path(os.environ["GITHUB_EVENT_PATH"]))
    screen = admit(
        registration,
        job=args.job,
        head=head,
        event_head=os.environ["GITHUB_SHA"],
        ref=os.environ["GITHUB_REF"],
        attempt=os.environ["GITHUB_RUN_ATTEMPT"],
        event=os.environ["GITHUB_EVENT_NAME"],
        private=event["repository"]["private"],
        runner=os.environ["RUNNER_ENVIRONMENT"],
    )
    require(os.environ["GITHUB_WORKFLOW_SHA"] == head, "J6 workflow exact-head pin mismatch")
    receipt = None if args.job == "qualification" else qualification(args, registration, screen)
    campaign = plan(registration["campaign"], head, os.environ["GITHUB_RUN_ID"], args.job)
    job = Job(args, registration, screen, campaign, receipt)

    def stop(_signal, _frame):
        raise InterruptedError("J6 runner signaled its stop")

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    error = None
    try:
        job.run()
    except Exception as err:
        error = err
    final_started = time.monotonic()
    good = job.finalize(error)
    archive = args.output.parent / "j6.zip"
    package(args.output, archive, job.path)
    wall = math.ceil(time.monotonic() - job.started)
    final = math.ceil(time.monotonic() - final_started)
    job.observed["final"] = final
    good = (
        good
        and wall < CAP[args.job] * 60
        and final
        <= max(
            allowances(job.grid["outage"])["final"],
            (job.receipt or {}).get("observed_seconds", {}).get("final", 0),
        )
    )
    if args.job == "qualification":
        write(
            args.output.parent / "qualification.json",
            {
                "schema": SCHEMA,
                "status": "PASS" if good else "FAIL",
                "registration": registration,
                "screen": screen,
                "job": args.job,
                "run_attempt": 1,
                "run_id": campaign["run_id"],
                "campaign_id": campaign["campaign_id"],
                "observed_seconds": job.observed,
                "wall_seconds": wall,
                "packet_bytes": archive.stat().st_size,
                "packet_sha256": path_digest(archive),
            },
        )
    if not good:
        print(redact(f"J6 stopped: {job.stop or 'finalization or time budget'}"), file=sys.stderr)
        diagnostics = getattr(job.cluster, "setup_diagnostics", None)
        if diagnostics is not None:
            print(render_diagnostics(diagnostics), file=sys.stderr)
    return int(not good)


if __name__ == "__main__":
    sys.exit(main())
