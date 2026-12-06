"""Witness cuts, outage control and independent closeout checks."""

import base64
import json
import subprocess
import threading
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlencode

from j2_offline import clock_evidence
from j2_schedule import timestamp
from j6_cluster import clip, pod_ids, started_pod_id, wait_for
from j6_overlay import CONSUMERS, ROLE, encode, sha
from j6_plan import DEATH_SCHEMA, DEATH_TEXT_CHARS, SECOND, require
from j6_verify import DUPLICATE, STALE, bracket, key, stamp

SELECT = f"{ROLE}=consumer"
TERMINAL = {"SUCCEEDED", "FAILED", "CANCELED", "REJECTED", "ABANDONED"}


def write(path, data):
    path.write_bytes(encode(data))


def lines(path):
    # A concurrent append can expose a partial last line. Final exports still
    # give the untouched bytes to W8, where torn lines invalidate the arm.
    return [
        json.loads(line)
        for line in path.read_bytes().splitlines(keepends=True)
        if line.endswith(b"\n")
    ]


def pod_name(p):
    return p["metadata"]["name"]


def retain(before, path):
    require(
        path.is_file() and path.read_bytes().startswith(before),
        "J6 worker ledger was lost or rewritten across replacement",
    )


def retain_marker(path):
    require(not path.exists(), "J6 consumed marker was rearmed across replacement")


def unchanged_generation(expected, actual):
    require(actual == expected, "J6 unrelated pod or witness generation changed")


class Observer:
    def __init__(self, cluster, path, token):
        self.cluster, self.path, self.token = cluster, path, token
        self.port = None

    def start(self):
        with (self.path / "witness-forward.log").open("wb") as log:
            proc = subprocess.Popen(
                [
                    str(self.cluster.tools / "kubectl"),
                    "--kubeconfig",
                    str(self.cluster.kubeconfig),
                    "--context",
                    self.cluster.context,
                    "-n",
                    self.cluster.namespace,
                    "port-forward",
                    "service/witness",
                    ":8082",
                ],
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        self.cluster.forwarders.append(proc)

        def bound():
            require(proc.poll() is None, "J6 witness forwarding exited")
            for line in (
                (self.path / "witness-forward.log").read_text(encoding="utf-8").splitlines()
            ):
                if line.startswith("Forwarding from 127.0.0.1:"):
                    return int(line.split(":")[1].split()[0])
            return None

        self.port = wait_for(bound, time.monotonic() + 10, label="witness port-forward bound")

    def get(self, operation, *, timeout=5.5, **query):
        suffix = "?" + urlencode(query) if query else ""
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/v1/j6/{operation}{suffix}",
            headers={"Authorization": "Bearer " + self.token},
        )
        with urllib.request.urlopen(request, timeout=timeout) as response:
            result = json.load(response)
        bracket(result)
        return result

    def clock(self):
        before = time.time_ns()
        reply = self.get("clock", timeout=0.8)
        return {
            "observer_before": timestamp(before),
            "database": reply["value"],
            "observer_after": timestamp(time.time_ns()),
        }

    def event_clock(self, target, action, label=None):
        if target is not None:
            sleep_until(target)
        # The lower read follows the sleep so the bracket spans only the command.
        before = self.get("clock", timeout=0.8)
        actual = time.monotonic()
        with ThreadPoolExecutor(max_workers=1) as pool:
            issued = threading.Event()

            def dispatch():
                issued.set()
                action()

            running = pool.submit(dispatch)
            issued.wait()
            after = self.get("clock", timeout=0.8)
            running.result()
        result = {
            "db_lower": before["value"],
            "db_upper": after["value"],
            "monotonic": actual,
            "target": target,
        }
        lo, hi = bracket(result)
        late = None if target is None else actual - target
        require(
            hi - lo <= SECOND and (late is None or 0 <= late <= 1),
            "J6 command clock bracket or target bound failed: "
            + clock_failure(label or getattr(action, "__name__", "command"), hi - lo, late, result),
        )
        return result

    def cut(self, label, timeout=5.5):
        return self.get("cut", label=label, timeout=timeout)["value"]


def clock_failure(label, width, late, result):
    """Name a failed command bracket with bounded, non-secret values."""

    def bounded(value):
        return str(value)[:64]

    lateness = "none" if late is None else f"{late:.6f}"
    return (
        f"event={bounded(label)} width_ns={width} late_s={lateness} "
        f"db_lower={bounded(result['db_lower'])} db_upper={bounded(result['db_upper'])}"
    )


def sleep_until(target):
    while time.monotonic() < target:
        time.sleep(max(0, target - time.monotonic()))


def kill_consumers(cluster, observer, pods, target, *, self_exit=None):
    initial = pod_ids(observer.get("pods", timeout=0.8)["value"])
    require(
        initial == {started_pod_id(p) for p in pods} or self_exit in {uid for uid, _ in initial},
        "J6 witness could not bind original consumer generations",
    )

    record = getattr(getattr(cluster, "node_reader", None), "record", None)

    def kill(uid, cid):
        try:
            if uid != self_exit:
                cluster.node_exec("crictl", "stop", "--timeout", "0", cid.split("//")[1], timeout=4)
        finally:
            # R569: inspect the exited container on the node and keep its receipt
            # (or the reason there is none) before deletion lets the kubelet
            # remove it. The node stays the proof source; the cache answers later.
            if record is not None:
                record(uid, cid)

    def stop():
        # The CRI zero timeout sends SIGKILL to the exact live containers.
        # Scaling fences recreation and runs alongside; the API deletion has zero
        # grace, so it waits until every kill and inspection has returned.
        with ThreadPoolExecutor(max_workers=3) as pool:
            scale = pool.submit(cluster.scale, 0)
            kills = [pool.submit(kill, uid, cid) for uid, cid in map(started_pod_id, pods)]
            scale.result()
            failures = [command.exception() for command in kills]
            cluster.delete_consumers(pods)
            for failure in failures:
                if failure is not None:
                    raise failure

    event = observer.event_clock(target, stop, "kill-consumers")
    deadline = event["monotonic"] + 5
    proofs = {}
    record = death_record(pods, self_exit)
    cluster.death_proofs = record
    rows = {row["pod_uid"]: row for row in record["pods"]}
    reader = getattr(cluster, "node_reader", None)

    def death():
        for uid, cid in map(started_pod_id, pods):
            if uid not in proofs:
                row = rows[uid]
                row["attempts"] += 1
                try:
                    found = observer.get("termination", pod_uid=uid, container_id=cid, timeout=0.8)
                except (urllib.error.URLError, TimeoutError) as err:
                    row["last_error"], row["http_status"] = lookup_error(err)
                    row["reader"] = (
                        clip(reader.reason(uid, cid), DEATH_TEXT_CHARS) if reader else ""
                    )
                    continue
                row["exit_code"] = found["value"]["exit_code"]
                row["finished_at"] = found["value"].get("finished_at", "")
                row["last_error"], row["http_status"], row["reader"] = "", None, ""
                require(
                    row["exit_code"] == row["expected_exit_code"],
                    "J6 consumer death was not the requested kill",
                )
                row["found"] = True
                proofs[uid] = found
        try:
            record["pods_remaining"] = len(observer.get("pods", timeout=0.8)["value"])
            record.pop("pods_error", None)
        except (urllib.error.URLError, TimeoutError) as err:
            record["pods_error"] = lookup_error(err)[0]
            return False
        return len(proofs) == len(pods) and record["pods_remaining"] == 0

    wait_for(
        death,
        deadline,
        interval=0.05,
        label="consumer death proof within five seconds",
        last=lambda: death_summary(record),
    )
    confirmation = observer.get("clock", timeout=0.8)
    require(time.monotonic() <= deadline, "J6 consumer death was not witnessed within five seconds")
    return event, {"confirmation": confirmation, "receipts": proofs}


def death_record(pods, self_exit):
    """The per-pod proof attempts of one consumer kill, bounded and kept when the wait fails."""
    return {
        "schema": DEATH_SCHEMA,
        "bound_seconds": 5,
        "pods": [
            {
                "pod_uid": uid,
                "container_id": cid,
                "expected_exit_code": 86 if uid == self_exit else 137,
                "attempts": 0,
                "found": False,
            }
            for uid, cid in map(started_pod_id, pods)
        ],
    }


def lookup_error(err):
    """The type, HTTP status and redacted body tail of a failed proof lookup."""
    status = getattr(err, "code", None)
    text = type(err).__name__
    if isinstance(err, urllib.error.HTTPError):
        try:
            body = err.read(200).decode("utf-8", "replace").strip()
        except (OSError, ValueError):
            body = ""
        text += f" {status} {err.reason}" + (f": {body}" if body else "")
    else:
        text += f": {getattr(err, 'reason', err)}"
    return clip(text, DEATH_TEXT_CHARS), status if isinstance(status, int) else None


def death_summary(record):
    """One bounded line per pod for the expired-wait error."""
    bits = []
    for row in record["pods"]:
        state = f"exit {row['exit_code']}" if row["found"] else "no proof"
        detail = "; ".join(x for x in (row.get("last_error"), row.get("reader")) if x)
        bits.append(
            f"pod {row['pod_uid'][:8]} {state} after {row['attempts']} lookups"
            + (f" ({detail[:250]})" if detail else "")
        )
    listing = record.get("pods_error") or f"{record.get('pods_remaining', '?')} pods listed"
    return "; ".join(bits) + f"; {listing}"


def warmup_bound(before, after):
    left = {row["workflow_id"]: row["state"] for row in before["tables"]["workflows"]}
    right = {row["workflow_id"]: row["state"] for row in after["tables"]["workflows"]}
    require(left.keys() <= right.keys(), "J6 warm-up accepted IDs disappeared")
    crossing = right.keys() - left.keys()
    residual = crossing | {w for w, state in left.items() if state not in TERMINAL}
    require(len(residual) <= 10, "PRE_OUTAGE_NOT_DRAINED")
    return {"upper": len(residual), "identities": sorted(residual), "crossings": sorted(crossing)}


def restart_admission(cut):
    tables = cut["snapshot"]["tables"]
    proved = {key(row) for row in tables["claims"]}
    backlog = {
        key(row)
        for row in tables["attempts"]
        if row["is_current"] and row["state"] == "DISPATCHABLE" and key(row) not in proved
    }
    require(len(backlog) >= 200, "BACKLOG_BELOW_FLOOR")


def clean_outage(claims, death, restart, original, replacements):
    dead = stamp(death["confirmation"]["db_upper"])
    lo, hi = bracket(restart)
    require(dead < lo, "OUTAGE_NOT_CLEAN")
    for row in claims:
        start, end = stamp(row["lower_bound"]), row["first_positive_upper_ns"]
        pod = row["worker_id"].rsplit(":", 1)[0]
        if end < dead or start >= hi:
            continue
        if pod in {pod_name(p) for p in replacements}:
            continue  # The independently observed new pod UID is downstream of scale-up.
        require(
            pod in {pod_name(p) for p in original} and end <= dead,
            "OUTAGE_NOT_CLEAN: claim inside or crossing witnessed dead interval",
        )


def readiness(arm, observer, pods, worker_paths):
    if len(pods) != 2 or any(
        not p["status"].get("containerStatuses")
        or not p["status"]["containerStatuses"][0].get("ready")
        for p in pods
    ):
        return None
    if pod_ids(observer.get("pods")["value"]) != pod_ids(pods):
        return None
    workers = {pod_name(p): p["metadata"]["uid"] for p in pods}
    if arm == "pg":
        lanes = [observer.get("probe", lane=i) for i in range(8)]
        if any(
            r["value"]["pod_uid"] != workers.get(r["value"]["worker_id"].rsplit(":", 1)[0])
            or r["value"]["lane"] != i
            or r["value"]["slot"] != i // 2
            for i, r in enumerate(lanes)
        ):
            return None
    else:
        positions = observer.get("positions")["value"]
        lanes = {}
        for path in worker_paths:
            for row in lines(path):
                lane = row.get("lane")
                if lane is None or row["worker"] not in workers or lane // 2 != row["slot"]:
                    continue
                end = positions[lane]["end"]
                if (row["stage"] == "admitted" and row["offset"] < end) or (
                    row["stage"] == "fetch_empty" and row["offset"] == end
                ):
                    lanes[lane] = row
        if set(lanes) != set(range(8)):
            return None
    return {"clock": observer.get("clock"), "pods": workers, "lanes": lanes}


def kill_chain(rows, permits, tables, death, restart, arm):
    markers = [row for row in rows if row["stage"] == "kill_at_ack"]
    require(len(markers) == 1, "J6 kill-at-ack marker was not consumed exactly once")
    [hook] = markers
    claim = key(hook)
    permit = next((p for p in permits if p["permit_id"] == hook["permit_id"]), None)
    require(
        permit
        and key(permit["binding"]) == claim
        and permit["binding"]["delivery_id"] == hook["delivery_id"]
        and permit["binding"]["disposition"] == "CLAIMED"
        and not any(
            r.get("delivery_id") == hook["delivery_id"]
            and r["stage"] in {"ack_issue", "ack_complete", "execute_start"}
            for r in rows
        ),
        "J6 kill-at-ack lacks an unacknowledged durable claim",
    )
    exit_rows = [r for r in death["receipts"].values() if r["value"]["exit_code"] == 86]
    require(
        len(exit_rows) == 1
        and hook["time_ns"] <= stamp(exit_rows[0]["value"]["finished_at"])
        and stamp(permit["proof"]["read_upper"]) <= stamp(exit_rows[0]["db_upper"]),
        "J6 kill-at-ack death and permit are not linked",
    )
    redelivery = [
        r
        for r in rows
        if r["stage"] == "ack_complete"
        and r["event_id"] == hook["event_id"]
        and r["worker"] != hook["worker"]
        and r["time_ns"] >= stamp(restart["db_lower"])
        and key(r) == claim
        and r["disposition"] in {DUPLICATE, STALE}
        and (
            r["offset"] == hook["offset"]
            if arm == "kafka"
            else r["relay_attempt"] > hook["relay_attempt"]
        )
    ]
    receipts = [r for r in tables["receipts"] if key(r)[:3] == claim[:3]]
    require(
        redelivery
        and any(key(r) == claim and r["state"] == "TIMED_OUT" for r in tables["attempts"])
        and len(receipts) == 1
        and key(receipts[0])[-1] > claim[-1]
        and any(
            key(r) == key(receipts[0]) and r["state"] == "SUCCEEDED" for r in tables["attempts"]
        ),
        "J6 kill-at-ack redelivery, timeout or later result was not proved",
    )
    return {"claim": claim, "hook": hook, "redelivery": redelivery, "receipt": receipts[0]}


def invocation_export(paths, pods):
    ledgers = []
    for parent in paths:
        for path in sorted(parent.glob("*.jsonl")):
            if path.name == "worker.jsonl":
                continue
            raw = path.read_bytes()
            rows = lines(path)
            require(
                rows and raw.endswith(b"\n") and rows[0]["event"] == "session",
                "J6 invocation session is incomplete",
            )
            head = rows[0]
            # R560: the session numbers every write it attempts, so the last
            # sequence is the attempted count; a lost write stays visible as
            # errors instead of being hidden by counting surviving rows.
            sequences = [r.get("sequence") for r in rows]
            require(
                all(type(n) is int for n in sequences)
                and all(a < b for a, b in zip(sequences, sequences[1:], strict=False)),
                "J6 invocation session sequence is not increasing",
            )
            attempted = sequences[-1]
            ledgers.append(
                {
                    "inventory": {
                        "session": head["session"],
                        "pod_name": head["pod_name"],
                        "pod_uid": head["pod_uid"],
                        "file": path.name,
                        "attempted": attempted,
                        "written": len(rows),
                        "errors": attempted - len(rows),
                        "sha256": sha(raw),
                        "complete": attempted == len(rows),
                    },
                    "data": base64.b64encode(raw).decode(),
                }
            )
    expected = {p["metadata"]["uid"] for p in pods}
    require(
        {r["inventory"]["pod_uid"] for r in ledgers} == expected and len(ledgers) == len(expected),
        "J6 invocation pod coverage differs",
    )
    return {"expected_pods": sorted(expected), "ledgers": ledgers}


CHECKER_EVIDENCE_SCHEMA = "j6.checker-evidence.v1"
EXECUTION_FIELDS = (
    "workflow_id",
    "node_id",
    "iteration",
    "attempt_number",
    "stage",
    "claim_token_sha256",
    "worker",
)


def checker_evidence(worker_rows, kill):
    """The J6 checker's Amendment 3 evidence: delivery executions and the kill record.

    Every execute_start and execute_end row of the worker delivery ledgers, so
    the checker can cross-check them against the invocation ledgers, and the
    arm's kill.json (`{"command", "death"}`), or None when nothing was killed,
    as the independent kill evidence for an unfinished invocation.
    """
    return {
        "schema": CHECKER_EVIDENCE_SCHEMA,
        "executions": [
            {k: r[k] for k in EXECUTION_FIELDS}
            for r in worker_rows
            if r.get("stage") in {"execute_start", "execute_end"}
        ],
        "kill": kill,
    }


def checker_input(sender_path, schedule):
    rows = lines(sender_path)
    plan = rows[0]["plan"]
    outcomes = {r["sequence"]: r for r in rows if r["event"] == "outcome"}
    for row in plan["rows"]:
        outcome = outcomes[row["sequence"]]
        sent, finished = outcome["request_written_ns"], outcome["completed_ns"]
        row.update(
            outcome=outcome["outcome"].upper(),
            send_ns=sent,
            finished_ns=finished,
            sent_at=timestamp(schedule["origin_ns"] + sent),
            response=None,
            lateness_ns=sent - row["scheduled_ns"],
            http_status=outcome["status"],
        )
    return {**plan, "status": "PASS"}


def comparable_plan(sender):
    fields = ("workflow_id", "key", "activity", "scheduled_ns", "request")
    return sha(encode([{name: r[name] for name in fields} for r in sender]))


def delivery_order(arm, rows, relays, restart, original, replacement):
    by_lane = {lane: [] for lane in range(8)}
    for row in sorted(rows, key=lambda r: r["monotonic_ns"]):
        if row["stage"] in {"admitted", "ack_issue", "ack_complete", "fetch"}:
            by_lane[row["lane"]].append(row)
    if arm == "pg":
        starts = {
            (r["event_id"], r["relay_attempt"]): stamp(r["at"])
            for r in relays
            if r["topic"] == "durable-agent.tasks.v1" and r["stage"] == "publish_start"
        }
        for lane, entries in by_lane.items():
            times = [
                starts[(r["event_id"], r["relay_attempt"])]
                for r in entries
                if r["stage"] == "admitted"
            ]
            require(
                all(a <= b for a, b in zip(times, times[1:], strict=False)),
                f"J6 direct lane handoff order differs: {lane}",
            )
        return
    old_workers, new_workers = ({pod_name(p) for p in pods} for pods in (original, replacement))
    for lane, entries in by_lane.items():
        for names, offset in (
            (old_workers, 0),
            (new_workers, restart["after"]["lanes"][lane]["next"]),
        ):
            generation = [r for r in entries if r["worker"] in names]
            if names == new_workers == old_workers and offset != 0:
                continue
            require(
                generation
                and generation[0]["stage"] == "fetch"
                and generation[0]["offset"] == offset,
                f"J6 lane resume offset drift: {lane}",
            )
            issued = False
            for row in generation:
                if row["stage"] == "fetch" and issued and row["offset"] == offset + 1:
                    # W8 independently joins this durable advance to the
                    # permit even when the synchronous commit response was lost.
                    offset += 1
                    issued = False
                require(row["offset"] == offset, f"J6 Kafka lane delivery order differs: {lane}")
                if row["stage"] == "ack_issue":
                    issued = True
                if row["stage"] == "ack_complete":
                    offset += 1
                    issued = False


def obligations(tables):
    history = {(r["workflow_id"], r["revision"]): r for r in tables["history"]}
    attempts = {key(r): r for r in tables["attempts"]}
    baseline, exempt = {}, []
    for row in tables["outbox"]:
        event, wid = row["event_type"], row["workflow_id"]
        if event == "attempt.redispatch":
            require(
                key(row["payload"]) in attempts
                and history[(wid, row["aggregate_revision"])]["reason"] == "REDISPATCH_UNCLAIMED",
                "J6 redispatch exemption has no attempt/revision lineage",
            )
            exempt.append(row)
            continue
        if event == "attempt.dispatch" and row["payload"]["attempt_number"] > 1:
            payload = row["payload"]
            prior = (*key(payload)[:3], payload["attempt_number"] - 1)
            require(
                key(payload) in attempts
                and prior in attempts
                and attempts[prior]["state"] == "TIMED_OUT"
                and history[(wid, row["aggregate_revision"])]["reason"] == "TIMEOUT_REPLACEMENT",
                "J6 retry exemption has no attempt/revision lineage",
            )
            exempt.append(row)
            continue
        baseline.setdefault(wid, Counter())[event] += 1
    return {"baseline": baseline, "exempt": exempt}


def quiet_state(tables, lanes):
    state = {
        name: tables[name]
        for name in ("workflows", "attempts", "outbox", "claims", "receipts", "publications")
    }
    drained = (
        bool(tables["workflows"])
        and all(row["state"] == "SUCCEEDED" for row in tables["workflows"])
        and all(not row["is_current"] for row in tables["attempts"])
        and all(row["publish_state"] == "PUBLISHED" for row in tables["outbox"])
        and all(p["next"] == p["end"] for p in lanes)
    )
    return drained, sha(encode([state, lanes]))


class Sampler:
    def __init__(self, observer, output, resource_check, paths):
        self.observer, self.output, self.resource_check = observer, output, resource_check
        self.paths = paths
        self.samples, self.failure = [], None
        self.lock, self.stop = threading.Lock(), threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self):
        try:
            target = time.monotonic()
            with self.output.open("wb") as handle:
                while not self.stop.is_set():
                    instant = time.monotonic()
                    positions = self.observer.get("positions")["value"]
                    snapshot = self.observer.get("snapshot")["value"]
                    last_positions = self.observer.get("positions")["value"]
                    drained, fingerprint = quiet_state(snapshot["tables"], last_positions)
                    dispositions = [
                        sum(r["stage"] in {"disposition", "ack_complete"} for r in lines(path))
                        for path in self.paths
                    ]
                    row = {
                        "mono": instant,
                        "before": positions,
                        "after": last_positions,
                        "drained": drained and positions == last_positions,
                        "state_fingerprint": fingerprint,
                        "dispositions": dispositions,
                        "fingerprint": sha(encode([fingerprint, dispositions])),
                        "receipts": [key(r) for r in snapshot["tables"]["receipts"]],
                        "db_lower": snapshot["db_lower"],
                        "db_upper": snapshot["db_upper"],
                        "resources": self.resource_check(),
                    }
                    with self.lock:
                        require(
                            not self.samples or instant - self.samples[-1]["mono"] <= 5,
                            "J6 sample gap exceeded 5 seconds",
                        )
                        self.samples.append(row)
                        handle.write(encode(row).replace(b"\n", b"") + b"\n")
                        handle.flush()
                    target += 1
                    self.stop.wait(max(0, target - time.monotonic()))
        except Exception as err:
            self.failure = err

    def check(self):
        if self.failure:
            raise self.failure
        with self.lock:
            require(
                not self.samples or time.monotonic() - self.samples[-1]["mono"] <= 5,
                "J6 sampling stopped",
            )
            return list(self.samples)

    def close(self):
        self.stop.set()
        self.thread.join(timeout=25)
        require(not self.thread.is_alive(), "J6 sampler did not stop")
        self.check()


def drain(samples, deadline, eligible):
    quiet = None
    for i, row in enumerate(samples):
        if row["mono"] < eligible or row["mono"] > deadline or not row["drained"]:
            quiet = None
            continue
        if quiet is None or samples[quiet]["fingerprint"] != row["fingerprint"]:
            quiet = i
        if row["mono"] - samples[quiet]["mono"] >= 30:
            start = samples[quiet]
            previous = samples[quiet - 1] if quiet else start
            return {
                "quiet_start": start["mono"],
                "quiet_end": row["mono"],
                "endpoint": [stamp(previous["db_lower"]), stamp(start["db_upper"])],
                "state_fingerprint": start["state_fingerprint"],
                "dispositions": start["dispositions"],
            }
    return None


def checked_clock(initial, final, start, end):
    require(
        stamp(initial["observer_after"]) <= start <= end <= stamp(final["observer_before"]),
        "J6 missing setup or post-observation clock bracket",
    )
    return clock_evidence({"setup": initial, "measured": final}, start, end)


def elapsed_interval(endpoint, restart):
    lo, hi = bracket(restart)
    require(endpoint[1] >= lo, "J6 timing endpoint predates restart")
    return [max(0, endpoint[0] - hi), endpoint[1] - lo]


def worker_paths(state):
    return [state / name / "worker.jsonl" for name in CONSUMERS]
