"""Native resource RPC gates with real physical processes and the original ledger."""

from contextlib import suppress
from dataclasses import asdict, replace
import json
import os
from pathlib import Path
import signal
import sys
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts import remote_host, remote_session
from demiflow.execution.hosts.remote_session import HostRunIdentity, RemoteHostRef, open_host_session
from demiflow.execution.hosts.remote_resources import WORKER_ARGV
from demiflow.resources.capacity import LocalCapacityPool
from demiflow.resources.contracts import RESOURCE_PROTOCOL_VERSION, ResourceProfile, WorkerLaunchSpec, WorkerRequest
from demiflow.resources.process_unit import birth_start
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_remote_host_session import deadline, launch, put_challenge

SCOPE = "scope-a"
BOOT = "worker-boot-a"
OPERATION = "present-operation-a"


@pytest.fixture
def environment(tmp_path, monkeypatch):
    manager_children = []
    root = tmp_path / "resources"
    bindings = tmp_path / "bindings"
    bindings.mkdir()
    marker = tmp_path / "actual-spawns.jsonl"
    program = """
import json, os, sys, time
from demiflow.resources.process_unit import process_identity
with open(sys.argv[1], "a") as f:
    f.write(json.dumps(process_identity(os.getpid())) + "\\n")
time.sleep(20)
"""
    argv = (sys.executable, "-B", "-c", program, str(marker))
    actual = remote_host.observe_host("native-resource-test")
    host = RemoteHostRef(actual.deployment_id, actual.host_id, actual.runtime_revision,
                         "worker.example", "engine", "/tmp/public-hosts", "/tmp/unused-identity")
    monkeypatch.setenv("DEMIFLOW_RESOURCE_ROOT", str(root))
    mode = {"failure": None}

    with store_fixture(tmp_path) as (run, store, _):
        run_identity = HostRunIdentity(run.ref.run_id, run.attempt, run.fence)
        (bindings / (run_identity.run_id + ".json")).write_text(json.dumps({
            "run": asdict(run_identity), "relative_run": run.directory.name, "store_id": store.store_id,
        }))

        def start(_host):
            entry = f"""
import os
from demiflow.execution.hosts import remote_host
from demiflow.execution.hosts.remote_resources import RemoteResources
from demiflow.resources import process_unit
mode = {mode['failure']!r}
if mode == 'before-birth':
    original = process_unit._save
    def fail(path, record):
        if path.name == 'process.json':
            os._exit(92)
        original(path, record)
    process_unit._save = fail
elif mode == 'before-start-reply':
    original = remote_host._FramedPipes.send
    def fail(self, frame, deadline):
        if frame['kind'] == 'ensure_present_ok':
            os._exit(93)
        original(self, frame, deadline)
    remote_host._FramedPipes.send = fail
elif mode in ('exit-during-observation', 'inaccessible-namespace'):
    import signal
    from demiflow.execution.hosts import transport_identity
    from demiflow.resources.process_observation import process_birth_alive
    original_absent = RemoteResources._absent
    original_domain = transport_identity.transport_sharing_domain
    observing_retirement = False
    injected = False
    def absent(self, *args, **kwargs):
        global observing_retirement
        observing_retirement = True
        try:
            return original_absent(self, *args, **kwargs)
        finally:
            observing_retirement = False
    def domain(*, pid=None):
        global injected
        if observing_retirement and not injected:
            injected = True
            if mode == 'inaccessible-namespace':
                raise PermissionError('namespace temporarily inaccessible')
            birth = process_unit.process_identity(pid)
            os.kill(pid, signal.SIGKILL)
            until = __import__('time').monotonic() + 2
            while process_birth_alive(birth) and __import__('time').monotonic() < until:
                __import__('time').sleep(.001)
            assert not process_birth_alive(birth)
        return original_domain(pid=pid)
    RemoteResources._absent = absent
    transport_identity.transport_sharing_domain = domain
factory = lambda roots, run, observed: RemoteResources(roots, run, observed, argv={argv!r})
if mode == 'bootstrap-registration':
    import json
    from pathlib import Path
    from demiflow.execution.hosts.worker_bootstrap import recv_message
    def factory(roots, run, observed):
        resources = remote_host._default_resources(roots, run, observed)
        invoke = resources.invoke
        def capture(operation, body, **kwargs):
            result = invoke(operation, body, **kwargs)
            if operation == 'ensure_present' and result['phase'] == 'RUNNING':
                sock = resources.connector.driver_socks[result['allocation_id']]
                sock.settimeout(5)
                Path({str(marker)!r}).write_text(json.dumps(recv_message(sock)))
            return result
        resources.invoke = capture
        return resources
raise SystemExit(remote_host.main(resource_factory=factory))
"""
            child = launch("-c", entry, "--deployment-id", actual.deployment_id,
                           "--shared-root", str(tmp_path), "--run-bindings-root", str(bindings))
            manager_children.append(child)
            return child

        monkeypatch.setattr(remote_session, "_start_transport", start)
        try:
            yield host, run_identity, store, argv, marker, mode, manager_children, root
        finally:
            for child in manager_children:
                remote_session._close_process(child)
            if marker.exists():
                for line in marker.read_text().splitlines():
                    process = json.loads(line)
                    if "pid" in process and birth_start(process["pid"]) == process["start"]:
                        with suppress(ProcessLookupError):
                            os.kill(process["pid"], signal.SIGKILL)
            store.close()


def invocation(environment, allocation="alloc-a", *, wrong_grant=None, bootstrap=False,
               run_identity=None, scope=SCOPE):
    _, run, store, argv, *_ = environment
    expires = int(time.time() * 1000) + 45_000
    run = run_identity or run
    grant = {"grant_id": "grant-a", **asdict(run), "scope_id": scope, "allocation_id": allocation,
             "boot_id": BOOT, "controller_epoch": run.attempt, "expires_at_ms": expires}
    if wrong_grant is not None:
        grant.update(wrong_grant)
    raw = json.dumps(grant).encode()
    ref = store.put(iter([raw]), max_bytes=len(raw), media_type="application/json")
    launch = WorkerLaunchSpec({"physical": {"digest": "a" * 64,
        "location": f"store://{store.store_id}/" + "a" * 64}}, "demiflow-worker",
        WORKER_ARGV if bootstrap else argv,
        "bootstrap-ref", {}, RESOURCE_PROTOCOL_VERSION)
    request = WorkerRequest("worker-a", allocation, ResourceProfile({"cpu_millis": 1, "memory_bytes": 1 << 20}),
                            launch, 45_000).to_dict()
    return request, ref


def ensure(session, request, ref, digest, *, scope=SCOPE, **changes):
    return session.ensure_present(scope, request, deadline=deadline(), **{
        "spec_hash": digest, "worker_boot_id": BOOT, "grant_ref": ref, "operation_id": OPERATION, **changes,
    })


def retire(session, allocation, provider_uid=None, *, scope=SCOPE, **changes):
    return session.ensure_absent(scope, allocation, deadline=deadline(), **{
        "worker_boot_id": BOOT, "provider_uid": provider_uid, "operation_id": "retire-a", **changes,
    })


def ledger(environment):
    return LocalCapacityPool(environment[-1] / "capacity", capacity={"cpu_millis": 1, "memory_bytes": 1 << 20})


def marker_lines(marker):
    end = deadline()
    while time.monotonic() < end:
        if marker.exists():
            raw = marker.read_text().splitlines()
            if raw:
                return [json.loads(row) for row in raw]
        time.sleep(.01)
    raise AssertionError("Managed worker did not start")


def test_bound_run_and_original_local_resources_are_real_and_idempotent(environment):
    host, run, store, _, marker, _, children, _ = environment
    expected = b"shared fixture proof"
    ref = put_challenge(store, expected)
    request, grant_ref = invocation(environment)
    allocation = request["allocation_id"]
    with open_host_session(host, run, deadline=deadline()) as session:
        assert session.probe_artifact(ref, expected, deadline=deadline()).digest == ref.digest
        assert session.inspect(SCOPE, allocation, deadline=deadline())["observation"] == "STALE_UNKNOWN"
        assert retire(session, allocation, provider_uid="unobserved-unit")["cleanup"] == "UNCONFIRMED"
        normal = session.describe_and_normalize(SCOPE, request, deadline=deadline())
        assert normal["spec"] == request
        assert ledger(environment).record(allocation) is None
        started = ensure(session, request, grant_ref, normal["spec_hash"])
        assert (started["phase"], started["observation"], started["boot_id"]) == ("RUNNING", "FRESH", BOOT)
        physical = session.inspect(SCOPE, allocation, deadline=deadline())["physical_identity"]
        assert physical["pid"] != os.getpid() and physical["pid"] != children[0].pid
        assert marker_lines(marker) == [{key: physical[key] for key in ("pid", "start")}]
        assert ledger(environment).record(allocation)["identity"] == physical
        assert ensure(session, request, grant_ref, normal["spec_hash"])["provider_uid"] == started["provider_uid"]
        for change in ({"operation_id": "alien-operation"}, {"worker_boot_id": "alien-worker-boot"},
                       {"launch_context": {"bad": "different immutable carrier"}}):
            with pytest.raises(DataflowError) as failure:
                ensure(session, request, grant_ref, normal["spec_hash"], **change)
            assert failure.value.code == "FENCED"
        with pytest.raises(DataflowError) as wrong_pid:
            retire(session, allocation, provider_uid="other")
        assert wrong_pid.value.code == "FENCED"
        assert ledger(environment).record(allocation)["state"] == "BOUND"
        own = retire(session, allocation, provider_uid=started["provider_uid"])
        assert own["cleanup"] == "CONFIRMED" and own["evidence_ref"]
        assert ledger(environment).record(allocation)["state"] == "RELEASED"
        assert retire(session, allocation, provider_uid=started["provider_uid"])["evidence_ref"] == own["evidence_ref"]
        assert len(marker_lines(marker)) == 1


@pytest.mark.parametrize('fault', ['exit-during-observation', 'inaccessible-namespace'])
def test_transport_observation_race_keeps_original_retirement_authority(environment, fault):
    host, run, _, _, marker, mode, children, _ = environment
    mode['failure'] = fault
    request, ref = invocation(environment)
    allocation = request['allocation_id']
    with open_host_session(host, run, deadline=deadline()) as session:
        normal = session.describe_and_normalize(SCOPE, request, deadline=deadline())
        started = ensure(session, request, ref, normal['spec_hash'])
        birth, = marker_lines(marker)
        result = retire(session, allocation, provider_uid=started['provider_uid'])
        assert children[-1].poll() is None
        if fault == 'inaccessible-namespace':
            assert result['cleanup'] == 'UNCONFIRMED'
            assert ledger(environment).record(allocation)['state'] == 'BOUND'
            assert birth_start(birth['pid']) == birth['start']
            result = retire(session, allocation, provider_uid=started['provider_uid'])
        assert result['cleanup'] == 'CONFIRMED' and result['evidence_ref']
        assert ledger(environment).record(allocation)['state'] == 'RELEASED'
        from demiflow.resources.process_observation import process_birth_alive
        assert not process_birth_alive(birth)


def test_bad_deployment_fence_argv_and_grant_refuse_before_reservation(environment):
    host, run, _, _, _, _, _, _ = environment
    with pytest.raises(DataflowError) as bad_fence:
        open_host_session(host, replace(run, fence="other-fence"), deadline=deadline())
    assert bad_fence.value.code == "FENCED"
    request, grant_ref = invocation(environment, wrong_grant={"fence": "other-grant-fence"})
    with open_host_session(host, run, deadline=deadline()) as session:
        changed = {**request, "launch": {**request["launch"], "argv": ["/bin/false"]}}
        with pytest.raises(DataflowError) as arbitrary:
            session.describe_and_normalize(SCOPE, changed, deadline=deadline())
        assert arbitrary.value.code == "FENCED"
        normal = session.describe_and_normalize(SCOPE, request, deadline=deadline())
        with pytest.raises(DataflowError) as bad_grant:
            ensure(session, request, grant_ref, normal["spec_hash"])
        assert bad_grant.value.code == "FENCED"
        assert ledger(environment).record(request["allocation_id"]) is None


@pytest.mark.parametrize(("fault", "exit_code", "recorded"), [
    ("before-start-reply", 93, True),
    ("before-birth", 92, False),
])
def test_manager_exit_in_two_real_spawn_windows_preserves_original_identity_and_debt(
        environment, fault, exit_code, recorded):
    host, run, _, _, marker, mode, children, _ = environment
    request, ref = invocation(environment)
    allocation = request["allocation_id"]
    with open_host_session(host, run, deadline=deadline()) as preflight:
        digest = preflight.describe_and_normalize(SCOPE, request, deadline=deadline())["spec_hash"]
    mode["failure"] = fault
    with open_host_session(host, run, deadline=deadline()) as interrupted:
        with pytest.raises(DataflowError) as disconnected:
            ensure(interrupted, request, ref, digest)
        assert disconnected.value.code == "UNKNOWN_EFFECT"
        assert children[-1].wait(timeout=5) == exit_code
        spawned = marker_lines(marker)
        assert len(spawned) == 1
        assert ledger(environment).record(allocation)["state"] == ("BOUND" if recorded else "RESERVED")
        mode["failure"] = None
        with interrupted.reconnect(deadline=deadline()) as reattached:
            observation = reattached.inspect(SCOPE, allocation, deadline=deadline())
            assert observation["observation"] == ("FRESH" if recorded else "STALE_UNKNOWN")
            replayed = ensure(reattached, request, ref, digest)
            assert replayed["observation"] == observation["observation"]
            assert len(marker_lines(marker)) == 1
            outcome = retire(reattached, allocation, provider_uid=observation.get("provider_uid"))
            assert outcome["cleanup"] == ("CONFIRMED" if recorded else "UNCONFIRMED")
            assert ledger(environment).record(allocation)["state"] == ("RELEASED" if recorded else "RESERVED")
            new, new_ref = invocation(environment, allocation="alloc-other")
            new_digest = reattached.describe_and_normalize(SCOPE, new, deadline=deadline())["spec_hash"]
            with pytest.raises(DataflowError) as stale:
                ensure(reattached, new, new_ref, new_digest)
            assert stale.value.code == "FENCED"
            assert ledger(environment).record("alloc-other") is None


def test_capacity_pending_retirement_tombstone_blocks_late_start(environment):
    host, run, _, _, marker, _, _, _ = environment
    request, ref = invocation(environment)
    allocation = request["allocation_id"]
    request["profile"]["requests"]["memory_bytes"] = 1 << 60
    with open_host_session(host, run, deadline=deadline()) as session:
        digest = session.describe_and_normalize(SCOPE, request, deadline=deadline())["spec_hash"]
        assert ensure(session, request, ref, digest)["phase"] == "PENDING"
        assert session.inspect(SCOPE, allocation, deadline=deadline())["phase"] == "PENDING"
        assert ledger(environment).record(allocation) is None
        assert retire(session, allocation)["cleanup"] == "CONFIRMED"
        after = ensure(session, request, ref, digest)
        assert (after["phase"], after["observation"]) == ("TERMINATED", "FRESH")
        assert ledger(environment).record(allocation) is None
        assert not marker.exists()


def test_graceful_transport_eof_retires_actual_owned_process(environment):
    host, run, _, _, marker, _, children, _ = environment
    request, ref = invocation(environment)
    allocation = request["allocation_id"]
    with open_host_session(host, run, deadline=deadline()) as session:
        digest = session.describe_and_normalize(SCOPE, request, deadline=deadline())["spec_hash"]
        started = ensure(session, request, ref, digest)
        assert started["phase"] == "RUNNING"
        marker_lines(marker)
        children[-1].stdin.close()
        assert children[-1].wait(timeout=5) == 0
        assert ledger(environment).record(allocation)["state"] == "RELEASED"
    with session.reconnect(deadline=deadline()) as reattached:
        assert reattached.inspect(SCOPE, allocation, deadline=deadline())["phase"] == "TERMINATED"
        assert ensure(reattached, request, ref, digest)["provider_uid"] == started["provider_uid"]
        assert len(marker_lines(marker)) == 1


def test_fixed_remote_entry_reaches_original_worker_bootstrap_registration(environment):
    host, run, store, _, marker, mode, _, _ = environment
    mode["failure"] = "bootstrap-registration"
    request, grant_ref = invocation(environment, bootstrap=True)
    payload = b"assignment is consumed only after registration"
    assignment_ref = store.put(iter([payload]), max_bytes=len(payload),
                               media_type="application/x-demiflow-worker-assignment-v3")
    context = {"entrypoint": "dataflow_worker_v3", "bounds": asdict(remote_host._PROBE_BOUNDS),
               "limits": {"max_control_bytes": 16384}, "code_pin": "a" * 64,
               "assignment": {"ref": asdict(assignment_ref)}}
    with open_host_session(host, run, deadline=deadline()) as session:
        digest = session.describe_and_normalize(SCOPE, request, deadline=deadline())["spec_hash"]
        started = ensure(session, request, grant_ref, digest, launch_context=context)
        registered = json.loads(marker.read_text())
        assert (registered["kind"], registered["run_id"], registered["scope_id"],
                registered["allocation_id"], registered["boot_id"]) == (
                    "Register", run.run_id, SCOPE, request["allocation_id"], BOOT)
        original = session.inspect(SCOPE, request["allocation_id"], deadline=deadline())
        assert original["phase"] == "RUNNING" and original["provider_uid"] == started["provider_uid"]
        assert retire(session, request["allocation_id"], provider_uid=started["provider_uid"])["cleanup"] == "CONFIRMED"
        marker.unlink()


def publish_run_binding(environment, run):
    store = environment[2]
    binding = store.root.parents[1] / "bindings" / (run.run_id + ".json")
    temporary = binding.with_suffix(".tmp")
    temporary.write_text(json.dumps({"run": asdict(run), "relative_run": store.root.parent.name,
                                     "store_id": store.store_id}))
    temporary.replace(binding)


def controller_path(environment):
    return environment[-1] / "remote-units" / environment[1].run_id / "controller.json"


def second_attempt(environment):
    original = environment[1]
    return replace(original, attempt=original.attempt + 1, fence="next-controller-fence")


def start_attempt_worker(environment, session, allocation, *, scope=SCOPE, run_identity=None):
    request, ref = invocation(environment, allocation, scope=scope, run_identity=run_identity)
    digest = session.describe_and_normalize(scope, request, deadline=deadline())["spec_hash"]
    started = ensure(session, request, ref, digest, scope=scope)
    assert started["phase"] == "RUNNING", started
    return started["provider_uid"]


def test_next_attempt_fences_until_original_scopes_retire_with_same_host_boot(environment):
    host, original, _, _, _, _, children, _ = environment
    next_run = second_attempt(environment)
    with open_host_session(host, original, deadline=deadline()) as old:
        first_uid = start_attempt_worker(environment, old, "old-allocation-one")
        second_uid = start_attempt_worker(environment, old, "old-allocation-two", scope="scope-b")
        with pytest.raises(DataflowError) as live:
            old.finish_attempt(deadline=deadline())
        assert live.value.code == "UNKNOWN_EFFECT"
        children[-1].kill()
        children[-1].wait(timeout=5)

        publish_run_binding(environment, next_run)
        with pytest.raises(DataflowError) as premature:
            open_host_session(host, next_run, deadline=deadline())
        assert premature.value.code == "UNKNOWN_EFFECT"
        with old.reconnect(deadline=deadline()) as recovery:
            assert recovery.observation.boot_id == old.observation.boot_id
            with pytest.raises(DataflowError) as stale:
                start_attempt_worker(environment, recovery, "extra-old-allocation")
            assert stale.value.code == "FENCED"
            assert retire(recovery, "old-allocation-one", first_uid)["cleanup"] == "CONFIRMED"
            with pytest.raises(DataflowError) as other_live:
                recovery.finish_attempt(deadline=deadline())
            assert other_live.value.code == "UNKNOWN_EFFECT"
            assert retire(recovery, "old-allocation-two", second_uid, scope="scope-b")["cleanup"] == "CONFIRMED"
            finish = recovery.finish_attempt(deadline=deadline())
            assert finish["retired"] == 2
            assert recovery.finish_attempt(deadline=deadline()) == finish
        previous = json.loads(controller_path(environment).read_text())
        assert previous["phase"] == "CLOSED" and previous["closure"] == finish["closure"]

    with open_host_session(host, next_run, deadline=deadline()) as current:
        prior = json.loads(controller_path(environment).read_text())
        assert prior["previous_closure"] == finish["closure"]
        new_uid = start_attempt_worker(environment, current, "new-attempt-allocation", run_identity=next_run)
        assert new_uid not in (first_uid, second_uid)
        assert retire(current, "new-attempt-allocation", new_uid)["cleanup"] == "CONFIRMED"
    with pytest.raises(DataflowError) as old_once_more:
        open_host_session(host, original, deadline=deadline())
    assert old_once_more.value.code == "FENCED"


def test_next_attempt_closes_verified_empty_index_after_manager_dies_before_finish(environment):
    host, original, _, _, _, _, children, _ = environment
    with open_host_session(host, original, deadline=deadline()) as old:
        uid = start_attempt_worker(environment, old, "fully-retired-allocation")
        assert retire(old, "fully-retired-allocation", uid)["cleanup"] == "CONFIRMED"
        assert ledger(environment).record("fully-retired-allocation")["state"] == "RELEASED"
        retired = json.loads(controller_path(environment).read_text())
        assert retired["phase"] == "ACTIVE" and retired["units"] == []
        assert retired["issued"] == retired["retired"] == 1
        children[-1].kill()
        children[-1].wait(timeout=5)
    next_run = second_attempt(environment)
    publish_run_binding(environment, next_run)
    with open_host_session(host, next_run, deadline=deadline()) as current:
        active = json.loads(controller_path(environment).read_text())
        assert active["previous_closure"]
        new_uid = start_attempt_worker(environment, current, "recovered-new-worker", run_identity=next_run)
        assert retire(current, "recovered-new-worker", new_uid)["cleanup"] == "CONFIRMED"


def test_explicitly_empty_attempt_is_closed_and_can_be_followed_by_new_work(environment):
    host, original, *_ = environment
    with open_host_session(host, original, deadline=deadline()) as old:
        result = old.finish_attempt(deadline=deadline())
        assert result["retired"] == 0
        assert ledger(environment).snapshot()["active"] == []
        with pytest.raises(DataflowError) as late:
            start_attempt_worker(environment, old, "late-worker")
        assert late.value.code == "FENCED"
    next_run = second_attempt(environment)
    publish_run_binding(environment, next_run)
    with open_host_session(host, next_run, deadline=deadline()) as current:
        uid = start_attempt_worker(environment, current, "after-empty-attempt", run_identity=next_run)
        assert retire(current, "after-empty-attempt", uid)["cleanup"] == "CONFIRMED"


def test_unknown_birth_keeps_new_attempt_fenced_and_original_capacity_charged(environment):
    host, original, _, _, marker, mode, children, _ = environment
    mode["failure"] = "before-birth"
    with open_host_session(host, original, deadline=deadline()) as old:
        with pytest.raises(DataflowError) as lost:
            start_attempt_worker(environment, old, "unknown-birth")
        assert lost.value.code == "UNKNOWN_EFFECT"
        assert children[-1].wait(timeout=5) == 92
        assert len(marker_lines(marker)) == 1
        mode["failure"] = None
        next_run = second_attempt(environment)
        publish_run_binding(environment, next_run)
        with pytest.raises(DataflowError) as premature:
            open_host_session(host, next_run, deadline=deadline())
        assert premature.value.code == "UNKNOWN_EFFECT"
        with old.reconnect(deadline=deadline()) as recovery:
            assert recovery.inspect(SCOPE, "unknown-birth", deadline=deadline())["observation"] == "STALE_UNKNOWN"
            assert retire(recovery, "unknown-birth")["cleanup"] == "UNCONFIRMED"
            with pytest.raises(DataflowError) as not_closed:
                recovery.finish_attempt(deadline=deadline())
            assert not_closed.value.code == "UNKNOWN_EFFECT"
    assert ledger(environment).record("unknown-birth")["state"] == "RESERVED"


def test_new_attempt_cannot_replace_missing_original_controller_evidence(environment):
    host, original, *_ = environment
    with open_host_session(host, original, deadline=deadline()):
        pass
    controller_path(environment).unlink()
    next_run = second_attempt(environment)
    publish_run_binding(environment, next_run)
    with pytest.raises(DataflowError) as missing:
        open_host_session(host, next_run, deadline=deadline())
    assert missing.value.code == "UNKNOWN_EFFECT"
    assert not controller_path(environment).exists()


def test_legacy_controller_requires_original_binding_and_audits_real_retired_unit(environment):
    host, original, *_ = environment
    with open_host_session(host, original, deadline=deadline()) as old:
        uid = start_attempt_worker(environment, old, "legacy-audited-unit")
        assert retire(old, "legacy-audited-unit", uid)["cleanup"] == "CONFIRMED"
    controller = controller_path(environment)
    controller.write_text(json.dumps(json.loads(controller.read_text())["controller"]))
    next_run = second_attempt(environment)
    publish_run_binding(environment, next_run)
    with pytest.raises(DataflowError) as unverified:
        open_host_session(host, next_run, deadline=deadline())
    assert unverified.value.code == "FENCED"
    publish_run_binding(environment, original)
    with open_host_session(host, original, deadline=deadline()) as audited:
        finish = audited.finish_attempt(deadline=deadline())
        assert finish["retired"] == 1
    publish_run_binding(environment, next_run)
    with open_host_session(host, next_run, deadline=deadline()):
        assert json.loads(controller.read_text())["previous_closure"] == finish["closure"]


def test_never_delivered_present_is_confirmed_and_late_start_is_fenced(environment):
    host, run, _, _, marker, _, children, _ = environment
    allocation = "driver-only-allocation"
    request, ref = invocation(environment, allocation)
    with open_host_session(host, run, deadline=deadline()) as abandoned:
        digest = abandoned.describe_and_normalize(SCOPE, request, deadline=deadline())["spec_hash"]
        children[-1].kill()
        assert children[-1].wait(timeout=5) is not None
    with abandoned.reconnect(deadline=deadline()) as recovery:
        proof = retire(recovery, allocation)
        assert proof == {
            "allocation_id": allocation, "cleanup": "CONFIRMED",
            "evidence_ref": "never-spawned:" + allocation, "observed_at_ms": proof["observed_at_ms"],
        }
        assert type(proof["observed_at_ms"]) is int and proof["observed_at_ms"] > 0
        assert retire(recovery, allocation) == proof
        assert recovery.inspect(SCOPE, allocation, deadline=deadline())["phase"] == "TERMINATED"
        with pytest.raises(DataflowError) as late:
            ensure(recovery, request, ref, digest)
        assert late.value.code == "FENCED"
        assert recovery.finish_attempt(deadline=deadline())["retired"] == 0
    assert ledger(environment).record(allocation) is None
    assert not marker.exists()


@pytest.mark.parametrize("evidence", ["unit-directory", "different-scope-index", "local-reservation"])
def test_never_delivered_cleanup_requires_all_three_empty_authorities(environment, evidence):
    host, run, *_ = environment
    allocation = "not-proved-absent"
    with open_host_session(host, run, deadline=deadline()):
        pass
    controller = controller_path(environment)
    if evidence == "unit-directory":
        (controller.parent / SCOPE / allocation).mkdir(parents=True)
    elif evidence == "different-scope-index":
        record = json.loads(controller.read_text())
        record["units"] = [["original-other-scope", allocation]]
        record["issued"] = 1
        controller.write_text(json.dumps(record))
    else:
        ledger(environment).reserve(allocation, "a" * 64,
                                    {"cpu_millis": 1, "memory_bytes": 1 << 20}, deadline_ms=1000)
    with open_host_session(host, run, deadline=deadline()) as session:
        result = retire(session, allocation)
        assert result["cleanup"] == "UNCONFIRMED" and result["evidence_ref"] is None
        assert result["observed_at_ms"] > 0
    if evidence == "local-reservation":
        assert ledger(environment).record(allocation)["state"] == "RESERVED"
