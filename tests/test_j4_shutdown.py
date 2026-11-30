"""Exercise J4's Python shutdown paths without a cluster."""

import http.client
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest
from workers.recorded_stub import ReceiptJournal
from workers.recorded_wire import ACTIVITY, CallIdentity

from deploy.j4.campaign import send_journal_probe
from deploy.j4.overlay import ROOT

STUB_ENTRY = """\
import os
import signal
import sys
import threading
import time
from pathlib import Path
from deploy.j4 import probes
from workers import recorded_stub

root = Path(sys.argv[1])
hold_request = sys.argv[2] == "in-flight"
probes.EVIDENCE = probes.CASE_ROOT = root
probes.DECOY_PORT = recorded_stub.STUB_PORT = 0
probes.inventory = lambda role: {"role": role}
probes.clock_sample = lambda: {"monotonic_ns": time.monotonic_ns(), "boot_id": "test-boot"}
recorded_stub.BOOT_ID = root / "boot-id"

class ObservedServer(recorded_stub.StubServer):
    def serve_forever(self):
        (root / "port.pending").write_text(str(self.server_port))
        (root / "port.pending").replace(root / "port")
        super().serve_forever()

    def shutdown(self):
        (root / "draining").touch()
        super().shutdown()

read_header = recorded_stub.StubHandler.header
def hold_header(self, name):
    if hold_request and name == "Content-Length":
        (root / "request-started").touch()
        until = time.monotonic() + 5
        while not (root / "release-request").exists():
            if time.monotonic() >= until:
                raise RuntimeError("test did not release request")
            time.sleep(0.005)
    return read_header(self, name)

close_journal = recorded_stub.ReceiptJournal.close
def observe_close(self):
    close_journal(self)
    (root / "journal-closed").touch()

recorded_stub.StubServer = ObservedServer
recorded_stub.StubHandler.header = hold_header
recorded_stub.ReceiptJournal.close = observe_close
if os.name == "nt":
    # Windows TerminateProcess does not deliver SIGTERM. Raise it in the
    # child after the parent sends the signal number over its test pipe.
    def deliver_signal():
        signal.raise_signal(int(sys.stdin.buffer.readline()))
    threading.Thread(target=deliver_signal, daemon=True).start()
sys.argv = ["deploy.j4.probes", "stub"]
probes.main()
"""


def wait_for_file(path: Path, child: subprocess.Popen, timeout: float = 4) -> None:
    until = time.monotonic() + timeout
    while not path.exists():
        assert child.poll() is None, child.stderr.read().decode(errors="replace")
        assert time.monotonic() < until, f"stub did not produce {path.name}"
        time.sleep(0.01)


@pytest.mark.parametrize(
    ("mode", "signum"),
    (("idle", signal.SIGTERM), ("in-flight", signal.SIGTERM), ("idle", signal.SIGINT)),
)
def test_stub_entry_drains_and_closes_the_journal(tmp_path, mode, signum):
    (tmp_path / "cells.json").write_text('{"test-cell":"C0"}', encoding="utf-8")
    (tmp_path / "boot-id").write_text("test-boot", encoding="utf-8")
    journal = tmp_path / "stub.jsonl"
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join((str(ROOT / "python"), str(ROOT))),
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    with subprocess.Popen(
        [sys.executable, "-c", STUB_ENTRY, str(tmp_path), mode],
        cwd=ROOT,
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    ) as child:
        try:
            wait_for_file(tmp_path / "port", child)
            port = int((tmp_path / "port").read_text())
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            call = CallIdentity("test-cell", "workflow", ACTIVITY, 0, 1, 1, "test-call")
            try:
                send_journal_probe(connection, call)
                if mode == "in-flight":
                    wait_for_file(tmp_path / "request-started", child)
                    assert journal.read_bytes() == b""
                else:
                    response = connection.getresponse()
                    assert response.status == 200
                    assert json.loads(response.read())["provider_call_id"] == call.call_id
                deadline = time.monotonic() + 2
                if os.name == "nt":
                    child.stdin.write(f"{int(signum)}\n".encode())
                    child.stdin.flush()
                else:
                    child.send_signal(signum)
                if mode == "in-flight":
                    wait_for_file(tmp_path / "draining", child, deadline - time.monotonic())
                    assert child.poll() is None
                    (tmp_path / "release-request").touch()
                    response = connection.getresponse()
                    assert response.status == 200
                    assert json.loads(response.read())["provider_call_id"] == call.call_id
                assert child.wait(timeout=max(0, deadline - time.monotonic())) == 0
            finally:
                connection.close()
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(3)
    assert (tmp_path / "journal-closed").exists()
    records = [json.loads(line) for line in journal.read_bytes().splitlines()]
    assert [record["event"] for record in records] == ["receipt", "response", "close"]
    assert records[0]["call_id"] == "test-call"
    assert records[1]["receipt_sequence"] == records[0]["sequence"]
    assert records[2]["disposition"] == "response_complete"
    ReceiptJournal(journal, "test-boot").close()
