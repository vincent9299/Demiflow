"""Run the installed management entry as a distinct local process over pipes."""

from dataclasses import replace
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts import remote_host, remote_session
from demiflow.execution.hosts.remote_session import (
    CHALLENGE_MEDIA_TYPE, HostRunIdentity, RemoteHostRef, open_host_session,
)
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.resources.process_unit import process_identity
from test_runtime_v3_artifact_accounting import store_fixture

WORKTREE = Path(__file__).resolve().parents[1]
RUN = HostRunIdentity("run-1", 2, "fence-2")
OTHER_BOOT = "00000000-0000-0000-0000-000000000001"
OTHER_DIGEST = "f" * 64
WAIT_S = 10


def deadline():
    return time.monotonic() + WAIT_S


def launch(*argv):
    return subprocess.Popen(
        [sys.executable, "-B", *argv], cwd=WORKTREE,
        env={**os.environ, "PYTHONPATH": str(WORKTREE)},
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        bufsize=0,
    )


@pytest.fixture
def deployed(tmp_path, monkeypatch):
    actual = remote_host.observe_host("trusted-deployment")
    host = RemoteHostRef(actual.deployment_id, actual.host_id, actual.runtime_revision,
                         "native-worker.example", "engine", "/tmp/known-hosts", "/tmp/identity")
    children = []
    with store_fixture(tmp_path) as (_, store, _):
        def start(_host, *, target=store.root, declaration=actual.deployment_id, entry=None):
            args = entry or ("-m", "demiflow.execution.hosts.remote_host")
            child = launch(*args, "--deployment-id", declaration,
                           "--artifact-root", str(target), "--store-id", store.store_id)
            children.append(child)
            return child

        monkeypatch.setattr(remote_session, "_start_transport", start)
        try:
            yield host, store, children, start
        finally:
            for child in children:
                remote_session._close_process(child)
            store.close()


def put_challenge(store, raw):
    return store.put(iter([raw]), max_bytes=len(raw), media_type=CHALLENGE_MEDIA_TYPE)


def test_handshake_and_actual_shared_read_run_on_independent_process(deployed):
    host, store, children, _ = deployed
    raw = b"local pipe artifact read challenge"
    ref = put_challenge(store, raw)
    with open_host_session(host, RUN, deadline=deadline()) as session:
        actual = session.observation
        assert actual.host_id == host.host_id
        assert actual.runtime_revision == host.runtime_revision
        assert actual.manager_pid == children[0].pid != os.getpid()
        assert actual.manager_start == int(process_identity(children[0].pid)["start"])
        proof = session.probe_artifact(ref, raw, deadline=deadline())
        assert (proof.host_id, proof.boot_id, proof.store_id, proof.digest, proof.size_bytes) == (
            host.host_id, actual.boot_id, store.store_id, hashlib.sha256(raw).hexdigest(), len(raw))
    assert children[0].poll() is not None


@pytest.mark.parametrize(("new_fields", "code"), [
    ({"deployment_id": "other-deployment"}, "FENCED"),
    ({"host_id": OTHER_DIGEST}, "FENCED"),
    ({"boot_id": OTHER_BOOT}, "FENCED"),
    ({"runtime_revision": OTHER_DIGEST}, "CODE_MISMATCH"),
])
def test_actual_peer_rejects_wrong_declared_identity(deployed, new_fields, code):
    host, _, children, _ = deployed
    with pytest.raises(DataflowError) as failure:
        open_host_session(replace(host, **new_fields), RUN, deadline=deadline())
    assert failure.value.code == code
    assert children[0].poll() is not None


def test_protocol_mismatch_is_not_a_supported_remote_host(deployed, monkeypatch):
    host, _, _, _ = deployed
    monkeypatch.setattr(remote_session, "WORKER_PROTOCOL_VERSION", {"major": 101, "minor": 0})
    with pytest.raises(DataflowError) as failure:
        open_host_session(host, RUN, deadline=deadline())
    assert failure.value.code == "CODE_MISMATCH"


def test_driver_rejects_wrong_observed_host_even_if_peer_accepted_its_hello(deployed, monkeypatch):
    host, _, _, start = deployed
    entry = ("-c", """
from dataclasses import replace
from demiflow.execution.hosts import remote_host
original = remote_host.observe_host
remote_host._check_identity = lambda *_: None
remote_host.observe_host = lambda value: replace(original(value), host_id="f" * 64)
raise SystemExit(remote_host.main())
""")
    monkeypatch.setattr(remote_session, "_start_transport", lambda host: start(host, entry=entry))
    with pytest.raises(DataflowError) as wrong:
        open_host_session(host, RUN, deadline=deadline())
    assert wrong.value.code == "FENCED"


def test_management_process_and_artifact_probe_run_with_optional_imports_blocked(deployed, monkeypatch):
    host, store, _, start = deployed
    raw = b"isolated read probe"
    ref = put_challenge(store, raw)
    entry = ("-c", """
import importlib.abc
import sys

class BlockOptionalExecutors(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.partition(".")[0] in {"ray", "datafusion"}:
            raise AssertionError("Optional runtime was imported by native host management")

sys.meta_path.insert(0, BlockOptionalExecutors())
from demiflow.execution.hosts import remote_host
raise SystemExit(remote_host.main())
""")
    monkeypatch.setattr(remote_session, "_start_transport", lambda host: start(host, entry=entry))
    with open_host_session(host, RUN, deadline=deadline()) as session:
        assert session.probe_artifact(ref, raw, deadline=deadline()).digest == ref.digest


def test_ssh_trust_arguments_are_fixed_and_input_cannot_become_a_flag(deployed):
    host, _, _, _ = deployed
    argv = remote_session._ssh_argv(host)
    assert argv[:4] == ("/usr/bin/ssh", "-F", "/dev/null", "-T")
    assert argv[-3:] == ("--", host.ssh_host, "demiflow-remote-host-v1")
    assert "-oStrictHostKeyChecking=yes" in argv
    assert "-oUserKnownHostsFile=/tmp/known-hosts" in argv
    assert "-oGlobalKnownHostsFile=/dev/null" in argv
    assert "-oClearAllForwardings=yes" in argv
    assert "-oIdentityAgent=none" in argv
    assert "-oControlPath=none" in argv
    for change in ({"ssh_host": "-oProxyCommand=example"}, {"ssh_host": "host;false"},
                   {"ssh_user": "a@other"}, {"known_hosts": "/tmp/%h"},
                   {"identity_file": "/tmp/x\nLocalCommand something"}, {"ssh_port": True}):
        with pytest.raises(DataflowError, match="fixed OpenSSH"):
            replace(host, **change)


def test_ssh_reachability_does_not_prove_store_and_digest(deployed, tmp_path, monkeypatch):
    host, store, _, start = deployed
    raw = b'my challenge bytes'
    ref = put_challenge(store, raw)
    separate = tmp_path / "independent-root"
    RunArtifactStore(root=separate, store_id=store.store_id, journal=None, bounds=remote_host._PROBE_BOUNDS)
    monkeypatch.setattr(remote_session, "_start_transport", lambda host: start(host, target=separate))
    with open_host_session(host, RUN, deadline=deadline()) as session:
        assert session.observation.host_id == host.host_id
        with pytest.raises(DataflowError) as absent:
            session.probe_artifact(ref, raw, deadline=deadline())
        assert absent.value.code == "CORRUPT_ARTIFACT"
        wrong_bytes = b"x" * len(raw)
        separate_path = separate / store.store_id / "objects" / ref.key
        separate_path.write_bytes(wrong_bytes)
        with pytest.raises(DataflowError) as corrupt:
            session.probe_artifact(ref, raw, deadline=deadline())
        assert corrupt.value.code == "CORRUPT_ARTIFACT"
        separate_path.write_bytes(raw)
        assert session.probe_artifact(ref, raw, deadline=deadline()).digest == ref.digest


def test_transport_disconnect_fences_original_channel_and_fresh_handshake_can_reconnect(deployed):
    host, store, children, _ = deployed
    raw = b"input for reconnect"
    ref = put_challenge(store, raw)
    with open_host_session(host, RUN, deadline=deadline()) as first:
        original = first.probe_artifact(ref, raw, deadline=deadline())
        children[0].kill()
        children[0].wait(timeout=WAIT_S)
        with pytest.raises(DataflowError) as disconnected:
            first.probe_artifact(ref, raw, deadline=deadline())
        assert disconnected.value.code == "UNKNOWN_EFFECT"
        with pytest.raises(DataflowError) as closed:
            first.probe_artifact(ref, raw, deadline=deadline())
        assert closed.value.code == "CANCELLED"
        with first.reconnect(deadline=deadline()) as second:
            assert second.observation.manager_pid != first.observation.manager_pid
            fresh = second.probe_artifact(ref, raw, deadline=deadline())
            assert fresh == original


def test_reconnect_fences_a_different_boot(deployed, monkeypatch):
    host, _, _, start = deployed
    with open_host_session(host, RUN, deadline=deadline()) as first:
        entry = ("-c", """
from dataclasses import replace
from demiflow.execution.hosts import remote_host
original = remote_host.observe_host
remote_host.observe_host = lambda value: replace(
    original(value), boot_id="00000000-0000-0000-0000-000000000001")
raise SystemExit(remote_host.main())
""")
        monkeypatch.setattr(remote_session, "_start_transport", lambda host: start(host, entry=entry))
        with pytest.raises(DataflowError) as wrong:
            first.reconnect(deadline=deadline())
        assert wrong.value.code == "FENCED"


@pytest.mark.parametrize(("wire", "code"), [
    (b"\x00\x00", "INTERNAL_PROTOCOL"),
    ((20).to_bytes(4, "big") + b"{}", "INTERNAL_PROTOCOL"),
    ((remote_session.MAX_FRAME_BYTES + 1).to_bytes(4, "big"), "BUDGET_EXCEEDED"),
    ((13).to_bytes(4, "big") + b'{"x":1,"x":2}', "INTERNAL_PROTOCOL"),
    ((1).to_bytes(4, "big") + b"\xff", "INTERNAL_PROTOCOL"),
])
def test_bad_frames_from_independent_process_fail_before_handshake(deployed, monkeypatch, wire, code):
    host, _, children, _ = deployed

    def start(_host):
        child = launch("-c", f"""
import sys
length = int.from_bytes(sys.stdin.buffer.read(4), "big")
sys.stdin.buffer.read(length)
sys.stdout.buffer.write({wire!r})
sys.stdout.buffer.flush()
""")
        children.append(child)
        return child

    monkeypatch.setattr(remote_session, "_start_transport", start)
    with pytest.raises(DataflowError) as bad:
        open_host_session(host, RUN, deadline=deadline())
    assert bad.value.code == code
    assert children[0].poll() is not None


def test_header_and_body_share_the_same_absolute_deadline(deployed, monkeypatch):
    host, _, children, _ = deployed

    def start(_host):
        child = launch("-c", """
import sys
import time
length = int.from_bytes(sys.stdin.buffer.read(4), "big")
sys.stdin.buffer.read(length)
time.sleep(.16)
sys.stdout.buffer.write((20).to_bytes(4, "big"))
sys.stdout.buffer.flush()
time.sleep(2)
""")
        children.append(child)
        return child

    monkeypatch.setattr(remote_session, "_start_transport", start)
    started = time.monotonic()
    with pytest.raises(DataflowError) as timeout:
        open_host_session(host, RUN, deadline=started + .28)
    assert timeout.value.code == "DEADLINE_EXCEEDED"
    assert time.monotonic() - started < .45
    assert children[0].poll() is not None
