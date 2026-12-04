"""Job-owned kind node, sibling fixtures and the read-only termination observer."""

import base64
import hashlib
import hmac
import ipaddress
import json
import os
import re
import secrets
import ssl
import subprocess
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from dur053_k3 import configure_calico, lock_addon_images
from j2_checker import build as build_checker
from j6_overlay import CHECKER, CONSUMERS, FIXTURE, ROLE, ROOT, STATE, encode, image_digest, sha
from j6_plan import (
    PLATFORM_MANIFESTS,
    REGISTRY,
    build_registration,
    built_images,
    git,
    has_git,
    require,
    stage_context,
)

LOCK = json.loads(FIXTURE.read_bytes())
TOPICS = ("durable-agent.tasks.v1", "durable-agent.events.v1")
KAFKA_CONFIG = {
    "retention.ms": "86400000",
    "retention.bytes": "-1",
    "cleanup.policy": "delete",
    "max.message.bytes": "1048576",
}
REGISTRY_DIR = "/etc/containerd/certs.d"
MANIFEST_ACCEPT = ", ".join(
    (
        *sorted(PLATFORM_MANIFESTS),
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
    )
)
RESOURCES = {"postgres": {"cpu": "1", "memory": "1Gi"}, "kafka": {"cpu": "1", "memory": "2Gi"}}


def command(*args, data=None, timeout=30, env=None, cwd=None):
    result = subprocess.run(
        args, input=data, capture_output=True, timeout=timeout, env=env, cwd=cwd
    )
    if result.returncode:
        raise ValueError(f"J6 command failed ({result.returncode}): {' '.join(args[:2])}")
    return result.stdout


def registry_fetch(name, kind, digest):
    """One manifest or blob exactly as the job-local registry serves it."""
    request = urllib.request.Request(
        f"http://127.0.0.1:5001/v2/{name}/{kind}/{digest}", headers={"Accept": MANIFEST_ACCEPT}
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read(), response.headers.get_content_type()


def platform_manifest(fetch, ref):
    """Require that a pushed reference addresses one linux/amd64 image manifest, not an index."""
    repo, digest = ref.split("@")
    name = repo.split("/", 1)[1]
    raw, media_type = fetch(name, "manifests", digest)
    require(
        "sha256:" + hashlib.sha256(raw).hexdigest() == digest,
        "J6 registry manifest differs from its digest reference",
    )
    manifest = json.loads(raw)
    require(
        media_type in PLATFORM_MANIFESTS
        and manifest.get("mediaType", media_type) == media_type
        and "manifests" not in manifest
        and isinstance(manifest.get("config"), dict)
        and bool(manifest.get("layers")),
        "J6 registry manifest is not a single-platform image manifest",
    )
    config_digest = manifest["config"]["digest"]
    config_raw, _ = fetch(name, "blobs", config_digest)
    require(
        "sha256:" + hashlib.sha256(config_raw).hexdigest() == config_digest,
        "J6 registry image config differs from its digest",
    )
    config = json.loads(config_raw)
    require(
        config.get("os") == "linux" and config.get("architecture") == "amd64",
        "J6 built image is not linux/amd64",
    )
    return {
        "media_type": media_type,
        "manifest_sha256": digest,
        "config_digest": config_digest,
        "layers": len(manifest["layers"]),
        "os": config["os"],
        "architecture": config["architecture"],
    }


def wait_for(fn, end, *, interval=0.2):
    while True:
        require(time.monotonic() < end, "J6 bounded wait expired")
        result = fn()
        if result:
            require(time.monotonic() <= end, "J6 bounded wait expired")
            return result
        remaining = end - time.monotonic()
        require(remaining > 0, "J6 bounded wait expired")
        time.sleep(min(interval, remaining))


def download(entry, path):
    with urllib.request.urlopen(entry["url"], timeout=60) as data:
        raw = data.read()
    require(sha(raw) == entry["sha256"], f"J6 tool digest mismatch: {path.name}")
    path.write_bytes(raw)
    path.chmod(0o755)


def tls_files(directory, ip):
    directory.mkdir(mode=0o700)
    command(
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        str(directory / "key.pem"),
        "-out",
        str(directory / "cert.pem"),
        "-days",
        "1",
        "-subj",
        "/CN=J6 fixture",
        "-addext",
        f"subjectAltName=IP:{ip}",
    )
    return directory


class Terminations:
    def __init__(self, cluster, gateway):
        self.cluster = cluster
        self.token = secrets.token_hex(32)
        self.tls = tls_files(cluster.scratch / "node-tls", gateway)
        self.known = {}
        self.lock = threading.Lock()
        source = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def do_GET(self):
                query = urlsplit(self.path)
                if query.path != "/termination" or not hmac.compare_digest(
                    self.headers.get("Authorization", ""), "Bearer " + source.token
                ):
                    self.send_error(403)
                    return
                values = parse_qs(query.query)
                uid = values.get("pod_uid", [""])[0]
                cid = values.get("container_id", [""])[0]
                result = source.read(uid, cid)
                if not result:
                    self.send_error(404)
                    return
                body = encode(result)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer((gateway, 0), Handler)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.tls / "cert.pem", self.tls / "key.pem")
        self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"https://{gateway}:{self.server.server_port}/termination"

    def follow(self, pods):
        with self.lock:
            self.known = {
                (p["metadata"]["uid"], p["status"]["containerStatuses"][0]["containerID"]): None
                for p in pods
            }

    def read(self, uid, cid):
        identity = (uid, cid)
        with self.lock:
            if identity not in self.known or not re.fullmatch(r"containerd://[a-f0-9]{64}", cid):
                return None
            if self.known[identity] is not None:
                return self.known[identity]
        try:
            status = json.loads(
                self.cluster.node_exec("crictl", "inspect", cid.split("//")[1], timeout=2)
            )["status"]
        except (ValueError, subprocess.TimeoutExpired, KeyError):
            return None
        if (
            status["id"] != cid.split("//")[1]
            or status["labels"]["io.kubernetes.pod.uid"] != uid
            or status["metadata"]["name"] != "consumer"
            or status["state"] != "CONTAINER_EXITED"
            or not int(status["finishedAt"])
        ):
            return None
        from j2_schedule import timestamp

        receipt = {
            "pod_uid": uid,
            "container_id": cid,
            "finished_at": timestamp(int(status["finishedAt"])),
            "exit_code": status["exitCode"],
        }
        with self.lock:
            if identity in self.known:
                self.known[identity] = receipt
        return receipt

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


class Cluster:
    def __init__(self, scratch, run):
        self.scratch = scratch
        self.name = f"j6-{run}"
        self.node = self.name + "-control-plane"
        self.context = "kind-" + self.name
        self.kubeconfig = scratch / "kubeconfig"
        self.postgres = self.name + "-postgres"
        self.pg_volume = self.name + "-pgdata"
        self.kafka = self.name + "-kafka"
        self.registry = self.name + "-registry"
        self.registry_started = False
        self.state = scratch / "state"
        self.tools = scratch / "bin"
        self.password = secrets.token_hex(24)
        self.db = "j6_arm"
        self.namespace = None
        self.node_reader = None
        self.forwarders = []
        self.bootstrap_started = False
        self.existing_kind_network = False
        self.images = {}

    def k(self, *args, data=None, timeout=30):
        return command(
            str(self.tools / "kubectl"),
            "--kubeconfig",
            str(self.kubeconfig),
            "--context",
            self.context,
            *args,
            data=data,
            timeout=timeout,
        )

    def ns(self, *args, **kwargs):
        return self.k("-n", self.namespace, *args, **kwargs)

    def node_exec(self, *args, **kwargs):
        return command("docker", "exec", self.node, *args, **kwargs)

    def cid(self, name):
        return json.loads(command("docker", "inspect", name))[0]

    def address(self, name):
        return self.cid(name)["NetworkSettings"]["Networks"]["kind"]["IPAddress"]

    def build(self, head, recipe):
        """Build both application images from the committed bytes of the exact head.

        The Docker context is staged from the same Git blobs that the registered
        input hash covers (raw files only for a tree without `.git`), so what is
        hashed is what is built. Both arms later use these identical digests
        (EQ1). Nothing is published outside the job: the registry container is
        removed at teardown.
        """
        require(recipe == build_registration(), "J6 build recipe or input hash drift")
        if has_git():
            require(
                git("rev-parse", "HEAD").decode().strip() == head,
                "J6 checkout is not the reviewed head",
            )
        context = self.scratch / "context"
        context.mkdir()
        staged = stage_context(context)
        require(
            sha(encode(staged)) == recipe["inputs_sha256"],
            "J6 staged build context differs from the registered input hash",
        )
        self.registry_started = True
        command(
            "docker",
            "run",
            "-d",
            "--name",
            self.registry,
            "-p",
            "127.0.0.1:5001:5000",
            LOCK["registry"],
            timeout=180,
        )
        images, targets, manifests = {}, {}, {}
        for role, target in recipe["targets"].items():
            tag = f"{REGISTRY}/j6-{role}:candidate"
            command(
                "docker",
                "build",
                "--provenance=false",
                f"--platform={recipe['platform']}",
                "--build-arg",
                f"{recipe['revision_arg']}={head}",
                "--target",
                target,
                "-t",
                tag,
                "-f",
                recipe["dockerfile"],
                ".",
                timeout=900,
                cwd=context,
            )
            command("docker", "push", tag, timeout=180)
            refs = json.loads(
                command("docker", "inspect", "--format", "{{json .RepoDigests}}", tag)
            )
            require(len(refs) == 1 and "@sha256:" in refs[0], "J6 built image digest missing")
            images[role] = refs[0]
            manifests[role] = platform_manifest(registry_fetch, refs[0])
            targets[role] = {"target": target, "tag": tag, "ref": refs[0]}
        built_images(images)
        return images, {
            "recipe": recipe,
            "head": head,
            "tree": git("rev-parse", "HEAD^{tree}").decode().strip() if has_git() else None,
            "source": "git-blobs-at-head" if has_git() else "exported-files",
            "inputs": staged,
            "inputs_sha256": recipe["inputs_sha256"],
            "images": images,
            "targets": targets,
            "registry_manifests": manifests,
            "docker": json.loads(command("docker", "version", "--format", "{{json .}}")),
        }

    def prepare_tools(self):
        self.state.mkdir()
        self.tools.mkdir()
        for name in ("kind", "kubectl"):
            download(LOCK["tools"][name], self.tools / name)
        os.environ["PATH"] = str(self.tools) + os.pathsep + os.environ["PATH"]
        os.environ["KUBECONFIG"] = str(self.kubeconfig)

    def create_node(self):
        """Create the pinned single-node kind cluster and verify the node image digest."""
        config = json.loads((ROOT / "deploy/k8s/kind-cluster.yaml").read_bytes())
        config["nodes"][0]["extraMounts"] = [{"hostPath": str(self.state), "containerPath": STATE}]
        cfg = self.scratch / "kind.json"
        cfg.write_bytes(encode(config))
        self.existing_kind_network = b"kind\n" in command(
            "docker", "network", "ls", "--format", "{{.Name}}"
        )
        self.bootstrap_started = True
        command(
            str(self.tools / "kind"),
            "create",
            "cluster",
            "--name",
            self.name,
            "--kubeconfig",
            str(self.kubeconfig),
            "--config",
            str(cfg),
            "--image",
            LOCK["node"],
            "--wait",
            "0s",
            timeout=300,
        )
        node = self.cid(self.node)
        require(
            any(
                ref.endswith("@" + image_digest(LOCK["node"]))
                for ref in json.loads(command("docker", "image", "inspect", node["Image"]))[0][
                    "RepoDigests"
                ]
            ),
            "J6 kind node digest drift",
        )
        return config, node

    def pull_images(self, images, head):
        """Pull the built references by digest into the node's `k8s.io` namespace."""
        built_images(images)
        # The job-local registry serves only the two built images, by digest.
        command("docker", "network", "connect", "kind", self.registry)
        local = f"http://{self.registry}:5000"
        hosts = REGISTRY_DIR + "/" + REGISTRY
        self.node_exec("mkdir", "-p", hosts)
        command(
            "docker",
            "exec",
            "-i",
            self.node,
            "sh",
            "-c",
            f"cat > {hosts}/hosts.toml",
            data=(
                f'server = "{local}"\n[host."{local}"]\n  capabilities = ["pull", "resolve"]\n'
            ).encode(),
        )
        for image in dict.fromkeys(images.values()):
            self.node_exec(
                "ctr",
                "-n",
                "k8s.io",
                "images",
                "pull",
                "--platform",
                "linux/amd64",
                "--hosts-dir",
                REGISTRY_DIR,
                image,
                timeout=180,
            )
        for role, image in images.items():
            digest = image_digest(image)
            content = json.loads(self.node_exec("ctr", "-n", "k8s.io", "content", "get", digest))
            require(
                "config" in content, "J6 reviewed application images must be platform manifests"
            )
            cfg_data = json.loads(
                self.node_exec("ctr", "-n", "k8s.io", "content", "get", content["config"]["digest"])
            )
            require(
                cfg_data["config"]["Labels"]["org.opencontainers.image.revision"] == head,
                "J6 image source revision differs from the exact head",
            )
            self.images[role] = {"image": image, "manifest": content, "config": cfg_data}

    def setup(self, images, head):
        import yaml

        built_images(images)
        self.prepare_tools()
        build_checker(self.scratch / "checker")
        checker = json.loads(CHECKER.read_bytes())
        require(
            sha((self.scratch / "checker").read_bytes()) == checker["sha256"],
            "J6 checker digest drift",
        )
        config, node = self.create_node()
        manifest = self.scratch / "calico.yaml"
        addon = LOCK["addons"]["calico"]
        download(addon, manifest)
        docs = [obj for obj in yaml.safe_load_all(manifest.read_bytes()) if obj]
        addons = lock_addon_images(docs, addon["images"])
        configure_calico(docs, config)
        for image in sorted(addons):
            self.node_exec(
                "ctr",
                "-n",
                "k8s.io",
                "images",
                "pull",
                "--platform",
                "linux/amd64",
                image,
                timeout=180,
            )
        self.pull_images(images, head)
        self.k("apply", "-f", "-", data=encode({"apiVersion": "v1", "kind": "List", "items": docs}))
        self.k(
            "rollout",
            "-n",
            "kube-system",
            "status",
            "daemonset/calico-node",
            "--timeout=240s",
            timeout=250,
        )
        self.k("wait", "node", "--all", "--for=condition=Ready", "--timeout=120s", timeout=130)
        for role in ("postgres", "kafka"):
            command("docker", "pull", LOCK[role], timeout=180)
        gateway = node["NetworkSettings"]["Networks"]["kind"]["Gateway"]
        self.node_reader = Terminations(self, gateway)
        command(
            "docker",
            "run",
            "-d",
            "--pull",
            "never",
            "--name",
            self.postgres,
            "--network",
            "kind",
            "--cpus",
            "1",
            "--memory",
            "1g",
            "--memory-swap",
            "1g",
            "--mount",
            f"type=volume,source={self.pg_volume},target=/var/lib/postgresql",
            "-e",
            "POSTGRES_USER=durable",
            "-e",
            "POSTGRES_DB=postgres",
            "-e",
            "POSTGRES_PASSWORD=" + self.password,
            LOCK["postgres"],
            "-c",
            "max_connections=100",
            "-c",
            "shared_preload_libraries=pg_stat_statements",
        )

        def ready():
            try:
                return self.sql("SELECT 1;").strip() == "1"
            except ValueError:
                return False

        wait_for(ready, time.monotonic() + 90)
        self.pg_baseline = self.cid(self.postgres)["State"]["StartedAt"]

    def sql(self, sql, database="postgres"):
        return (
            command(
                "docker",
                "exec",
                "-i",
                self.postgres,
                "psql",
                "-X",
                "-v",
                "ON_ERROR_STOP=1",
                "-At",
                "-U",
                "durable",
                "-d",
                database,
                data=sql.encode(),
                timeout=30,
            )
            .decode()
            .strip()
        )

    def database(self, inventory, witness_password):
        self.sql(
            f'DROP DATABASE IF EXISTS "{self.db}" WITH (FORCE);\n'
            f'CREATE DATABASE "{self.db}";\nDROP ROLE IF EXISTS j6_witness;'
        )
        for row in inventory:
            raw = (ROOT / row["path"]).read_bytes()
            require(sha(raw) == row["sha256"], "J6 migration input changed during reset")
            self.sql(raw.decode(), self.db)
        self.sql((ROOT / "deploy/j6/witness-reader.sql").read_text(encoding="utf-8"), self.db)
        self.sql(
            f"ALTER ROLE j6_witness LOGIN PASSWORD '{witness_password}' CONNECTION LIMIT 1;",
            self.db,
        )
        actual = self.sql("SELECT version FROM engine.schema_migrations ORDER BY version;", self.db)
        expected = "\n".join(str(row["version"]) for row in inventory)
        require(actual == expected, "J6 applied migration inventory mismatch")
        tables = (
            "workflow_executions",
            "workflow_definitions",
            "activity_attempts",
            "outbox",
            "outbox_publications",
            "j6_claim_witnesses",
            "transition_history",
            "event_inbox",
        )
        counts = self.sql(
            " UNION ALL ".join(f"SELECT count(*) FROM engine.{table}" for table in tables) + ";",
            self.db,
        )
        require(counts.splitlines() == ["0"] * len(tables), "J6 recreated database is not fresh")
        return {
            "versions": actual.splitlines(),
            "empty_tables": list(tables),
            "database_oid": self.sql(f"SELECT oid FROM pg_database WHERE datname='{self.db}';"),
        }

    def kafka_cli(self, tool, *args, timeout=30):
        return command(
            "docker",
            "exec",
            self.kafka,
            f"/opt/kafka/bin/kafka-{tool}.sh",
            "--bootstrap-server",
            "localhost:19092",
            *args,
            timeout=timeout,
        ).decode()

    def broker(self, execution, group_password):
        network = json.loads(command("docker", "network", "inspect", "kind"))[0]
        subnet = next(
            ipaddress.ip_network(s["Subnet"])
            for s in network["IPAM"]["Config"]
            if ":" not in s["Subnet"]
        )
        used = {item["IPv4Address"].split("/")[0] for item in network["Containers"].values()}
        address = next(
            str(ip)
            for ip in (subnet.broadcast_address - n for n in range(2, 32))
            if ip in subnet and str(ip) not in used
        )
        secure = tls_files(self.scratch / f"{execution}-broker", address)
        password = secrets.token_hex(16)
        command(
            "openssl",
            "pkcs12",
            "-export",
            "-in",
            str(secure / "cert.pem"),
            "-inkey",
            str(secure / "key.pem"),
            "-out",
            str(secure / "kafka.p12"),
            "-passout",
            "pass:" + password,
        )
        (secure / "kafka.p12").chmod(0o644)
        props = {
            "node.id": 1,
            "process.roles": "broker,controller",
            "controller.quorum.voters": "1@localhost:9093",
            "controller.listener.names": "CONTROLLER",
            "inter.broker.listener.name": "INTERNAL",
            "listener.security.protocol.map": (
                "CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,OBSERVER:SASL_SSL"
            ),
            "listeners": "CONTROLLER://:9093,INTERNAL://:19092,OBSERVER://:19093",
            "advertised.listeners": f"INTERNAL://{address}:19092,OBSERVER://{address}:19093",
            "listener.name.observer.sasl.enabled.mechanisms": "PLAIN",
            "listener.name.observer.plain.sasl.jaas.config": (
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                f'user_j6_witness="{group_password}";'
            ),
            "listener.name.observer.ssl.keystore.location": "/j6/kafka.p12",
            "listener.name.observer.ssl.keystore.type": "PKCS12",
            "listener.name.observer.ssl.keystore.password": password,
            "listener.name.observer.ssl.key.password": password,
            "authorizer.class.name": "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
            "super.users": "User:ANONYMOUS",
            "auto.create.topics.enable": "false",
            "offsets.topic.replication.factor": 1,
            "transaction.state.log.replication.factor": 1,
            "transaction.state.log.min.isr": 1,
            "log.dirs": "/tmp/j6-kafka",
        }
        (secure / "server.properties").write_text(
            "".join(f"{k}={v}\n" for k, v in props.items()), encoding="utf-8"
        )
        (secure / "key.pem").unlink()
        secure.chmod(0o755)
        command(
            "docker",
            "run",
            "-d",
            "--pull",
            "never",
            "--name",
            self.kafka,
            "--network",
            "kind",
            "--ip",
            address,
            "--cpus",
            "1",
            "--memory",
            "2g",
            "--memory-swap",
            "2g",
            "--tmpfs",
            "/tmp/j6-kafka:uid=1000,gid=1000",
            "-e",
            "KAFKA_HEAP_OPTS=-Xms512m -Xmx1g",
            "-v",
            f"{secure}:/j6:ro",
            "--entrypoint",
            "/bin/bash",
            LOCK["kafka"],
            "-ec",
            "id=$(/opt/kafka/bin/kafka-storage.sh random-uuid); "
            '/opt/kafka/bin/kafka-storage.sh format -t "$id" -c /j6/server.properties; '
            "exec /opt/kafka/bin/kafka-server-start.sh /j6/server.properties",
        )

        def healthy():
            try:
                self.kafka_cli("topics", "--list", timeout=15)
                return True
            except (ValueError, subprocess.TimeoutExpired):
                return False

        wait_for(healthy, time.monotonic() + 85, interval=1)
        for topic in TOPICS:
            args = [arg for k, v in KAFKA_CONFIG.items() for arg in ("--config", f"{k}={v}")]
            self.kafka_cli(
                "topics",
                "--create",
                "--topic",
                topic,
                "--partitions",
                "8",
                "--replication-factor",
                "1",
                *args,
            )
        principal = ("--add", "--allow-principal", "User:j6_witness")
        self.kafka_cli(
            "acls",
            *principal,
            "--operation",
            "Read",
            "--operation",
            "Describe",
            "--topic",
            TOPICS[0],
        )
        self.kafka_cli("acls", *principal, "--operation", "Describe", "--group", execution)
        return address, secure

    def secret(self, name, values):
        obj = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": name, "namespace": self.namespace},
            "immutable": True,
            "data": {key: base64.b64encode(value).decode() for key, value in values.items()},
        }
        self.ns("create", "-f", "-", data=encode(obj))

    def consumer_pods(self):
        return json.loads(self.ns("get", "pods", "-l", f"{ROLE}=consumer", "-o", "json"))["items"]

    def state_read(self, path):
        try:
            return path.read_bytes()
        except PermissionError:
            return self.node_exec("cat", f"{STATE}/{path.relative_to(self.state).as_posix()}")

    def scale(self, count):
        self.ns("scale", "deployment", *CONSUMERS, f"--replicas={count}", timeout=4)

    def delete_consumers(self, pods):
        self.ns(
            "delete",
            "pod",
            *(p["metadata"]["name"] for p in pods),
            "--grace-period=0",
            "--force",
            "--wait=false",
            "--ignore-not-found",
            timeout=4,
        )

    def sibling_evidence(self):
        roles, raw = {}, {}
        for role, name in (("postgres", self.postgres), ("kafka", self.kafka)):
            info = self.cid(name)
            image = info["Config"]["Image"]
            image_id = image_digest(image)
            repo = json.loads(command("docker", "image", "inspect", info["Image"]))[0][
                "RepoDigests"
            ]
            require(
                any(ref.endswith("@" + image_id) for ref in repo) and image == LOCK[role],
                f"J6 {role} image digest mismatch",
            )
            state = info["State"]
            require(
                state["Running"]
                and not state["OOMKilled"]
                and not info["RestartCount"]
                and (role != "postgres" or state["StartedAt"] == self.pg_baseline),
                f"J6 unexpected {role} restart or OOM",
            )
            limits = RESOURCES[role]
            host = info["HostConfig"]
            require(
                host["NanoCpus"] == int(limits["cpu"]) * 10**9
                and host["Memory"] == int(limits["memory"].removesuffix("Gi")) * 1024**3,
                f"J6 {role} resource drift",
            )
            roles[role] = [
                {
                    "pod_uid": info["Id"],
                    "image": image,
                    "image_id": image_id,
                    "ready": True,
                    "restart_count": 0,
                    "resources": {"requests": limits, "limits": limits},
                    "switches": {key: None for key in self.switches},
                    "logs": [],
                }
            ]
            raw[role] = {
                "id": info["Id"],
                "image": image,
                "repo_digests": repo,
                "state": state,
                "memory": host["Memory"],
                "nano_cpus": host["NanoCpus"],
            }
        return roles, raw

    def reset_namespace(self):
        self.close_forwarders()
        namespace = self.namespace
        if self.namespace:
            self.ns(
                "delete",
                "namespace",
                self.namespace,
                "--ignore-not-found",
                "--wait=true",
                "--timeout=150s",
                timeout=160,
            )
            require(
                not self.k("get", "namespace", self.namespace, "--ignore-not-found", "-o", "name"),
                "J6 namespace cleanup unverified",
            )
            self.namespace = None
        if (
            self.kafka.encode()
            in command("docker", "ps", "-a", "--format", "{{.Names}}").splitlines()
        ):
            command("docker", "rm", "-fv", self.kafka, timeout=45)
        return {
            "namespace": namespace,
            "namespace_absent": self.namespace is None,
            "broker_removed": True,
            "forwarders_closed": not self.forwarders,
        }

    def close_forwarders(self):
        for handle in self.forwarders:
            if handle.poll() is None:
                handle.terminate()
                handle.wait(timeout=5)
        self.forwarders.clear()

    def teardown(self):
        errors = []
        steps = [self.reset_namespace]
        if self.node_reader:
            steps.append(self.node_reader.close)
        if self.registry_started:
            steps.append(self.remove_registry)
        if self.bootstrap_started:
            steps.extend(
                [
                    lambda: (
                        command("docker", "rm", "-fv", self.postgres)
                        if self.postgres.encode()
                        in command("docker", "ps", "-a", "--format", "{{.Names}}").splitlines()
                        else None
                    ),
                    lambda: command(
                        str(self.tools / "kind"),
                        "delete",
                        "cluster",
                        "--name",
                        self.name,
                        "--kubeconfig",
                        str(self.kubeconfig),
                        timeout=120,
                    ),
                    self.remove_pg_volume,
                ]
            )
        for step in steps:
            try:
                step()
            except (ValueError, OSError, subprocess.SubprocessError) as err:
                errors.append(str(err))
        if self.bootstrap_started and not self.existing_kind_network:
            try:
                if (
                    b"kind"
                    in command("docker", "network", "ls", "--format", "{{.Name}}").splitlines()
                ):
                    command("docker", "network", "rm", "kind")
            except (ValueError, OSError, subprocess.SubprocessError) as err:
                errors.append(str(err))
        if self.bootstrap_started or self.registry_started:
            residual = [
                name
                for name in command("docker", "ps", "-a", "--format", "{{.Names}}")
                .decode()
                .splitlines()
                if name.startswith(self.name + "-")
            ]
        else:
            residual = []
        volumes = self.job_volumes() if self.bootstrap_started else []
        return {
            "verified": not (errors or residual or volumes or self.forwarders),
            "errors": errors,
            "containers": residual,
            "volumes": volumes,
            "listeners": len(self.forwarders),
            "namespace": self.namespace,
            "topics": [] if self.kafka not in residual else TOPICS,
        }

    def remove_registry(self):
        if (
            self.registry.encode()
            in command("docker", "ps", "-a", "--format", "{{.Names}}").splitlines()
        ):
            command("docker", "rm", "-fv", self.registry, timeout=45)

    def job_volumes(self):
        return [
            v
            for v in command("docker", "volume", "ls", "--format", "{{.Name}}")
            .decode()
            .splitlines()
            if v.startswith(self.name + "-")
        ]

    def remove_pg_volume(self):
        if self.pg_volume in self.job_volumes():
            command("docker", "volume", "rm", self.pg_volume, timeout=30)
