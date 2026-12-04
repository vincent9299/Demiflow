"""K3 lifecycle and fencing on the sole current sealed Worker path.

The unit transport is the original driver service, not a local WorkerAuthority.
The final SDK gate runs real thread/process hosts under the same RunContext.
"""
import time
import uuid
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.journal.run_reader import read_runtime_owner
from demiflow.errors import ExecutionConflict
from demiflow.execution.contracts.envelope import WORKER_PROTOCOL_VERSION
from demiflow.execution.contracts.worker import validate_message
from demiflow.execution.contracts.errors import ProtocolError
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext, current_run
from demiflow.execution.hosts.worker_bootstrap import spawn_local_worker
from demiflow.execution.worker.runtime import WorkerRuntime
from test_runtime_v3_b import worker_env, _launch, _runtime_for


@pytest.fixture
def env(tmp_path):
    with worker_env(tmp_path) as original:
        item = original.make(load=False)
        launch = _launch(item, tmp_path)
        launch['capabilities'] = ['cpu-map', 'stream']
        run = original.execution._action.context
        pin = item.assignment.sealed.code_pin_ref.digest
        ids = {key: item.grant[key] for key in ('scope_id', 'allocation_id', 'boot_id', 'grant_id')}
        ids['worker_id'] = 'current-worker'
        result = SimpleNamespace(run=run, config=run.journal.recovery_identity(),
            grant=launch['grant'], mref={'manifest_id': pin, 'sha256': pin}, ids=ids,
            launch_spec=launch, item=item, original=original, runtimes=[])
        try:
            yield result
        finally:
            for runtime in result.runtimes:
                runtime.close()


def _runtime(env):
    runtime = _runtime_for(env.item, env.launch_spec)
    env.runtimes.append(runtime)
    return runtime


def _command(env, kind, payload, **over):
    envelope = {"protocol_version": WORKER_PROTOCOL_VERSION, "kind": kind,
                "scope_id": env.ids["scope_id"], "run_id": env.run.ref.run_id,
                "operation_id": uuid.uuid4().hex, "controller_epoch": env.run.attempt,
                "authority_ref": env.ids["grant_id"], "allocation_id": env.ids["allocation_id"],
                "boot_id": env.ids["boot_id"], "payload": payload}
    envelope.update(over)
    return envelope


def _handle(env, rt, kind, payload, **over):
    return rt.handle(_command(env, kind, payload, **over), now_ms=int(time.time() * 1000))


def _assignment(env, *, plan_revision=0, expected=0):
    return {"schema_version": "demiflow.worker_assignment.v1", "assignment_id": uuid.uuid4().hex,
            "operation_id": uuid.uuid4().hex, "scope_id": env.ids["scope_id"],
            "allocation_id": env.ids["allocation_id"], "boot_id": env.ids["boot_id"],
            "worker_id": env.ids["worker_id"], "controller_epoch": env.run.attempt,
            "grant_ref": env.ids["grant_id"], "plan_revision": plan_revision,
            "expected_plan_revision": expected, "artifact_manifest_ref": env.mref,
            "stages": [], "partitions": [], "channels": {"inputs": [], "outputs": []},
            "restore_point": None, "route_epoch": 0, "topology_revision": 0,
            "ready_deadline_ms": 60000}


def _verify(env, rt, caps=("cpu-map",), **over):
    return _handle(env, rt, "VerifyArtifactAndCapabilities",
                   {"artifact_manifest_ref": env.mref, "required_capabilities": list(caps)}, **over)
def _restore(env, rt, state_refs=()):
    return _handle(env, rt, "Restore", {"assignment_ref": uuid.uuid4().hex,
                                        "restore_point": None, "state_refs": list(state_refs)})


def _ready(env, rt):
    """Drive the legal K3 path to READY so Activate is a permitted transition."""
    _verify(env, rt)
    _restore(env, rt)


def _activate(env, rt, **over):
    payload = {"grant_ref": env.ids["grant_id"], "controller_epoch": env.run.attempt,
               "operation_id": uuid.uuid4().hex}
    return _handle(env, rt, "Activate", payload, **over)


# ---------------- LIF: lifecycle command executor ----------------

def test_register_envelope_is_valid_k3(env):
    rt = _runtime(env)
    envelope = rt.register()
    validate_message(envelope)
    assert envelope["kind"] == "Register" and rt.state == "REGISTERED"
    assert envelope["payload"]["boot_id"] == env.ids["boot_id"]


def test_verify_transitions_to_verified(env):
    rt = _runtime(env)
    receipt = _verify(env, rt)
    assert receipt == {"kind": "Verified", "state": "VERIFIED"}
    assert rt.state == "VERIFIED"


def test_verify_missing_capability_rejected(env):
    rt = _runtime(env)
    with pytest.raises(ProtocolError) as exc:
        _verify(env, rt, caps=("gpu",))
    assert exc.value.code == "CAPABILITY_REQUIRED_MISSING"
    assert rt.state == "REGISTERED"  # no partial transition


def test_verify_artifact_mismatch_rejected(env):
    rt = _runtime(env)
    # Both K3 manifest fields must name the original sealed code pin.
    bad = {"manifest_id": "9" * 64, "sha256": env.mref["sha256"]}
    with pytest.raises(DataflowError) as exc:
        _handle(env, rt, "VerifyArtifactAndCapabilities",
                {"artifact_manifest_ref": bad, "required_capabilities": ["cpu-map"]})
    assert exc.value.code == "CODE_MISMATCH"
    assert rt.state == "REGISTERED"


def test_physical_restore_uses_sealed_executor_without_old_state_files(env):
    rt = _runtime(env)
    _verify(env, rt)
    receipt = _restore(env, rt)
    assert receipt['state'] == 'READY' and receipt['state_checksums'] == []
    assert rt._v3_executor._state == 'restored'
    assert not rt._v3_executor._readers


@pytest.mark.parametrize('digest', ['0' * 64, 'a' * 64])
def test_restore_rejects_legacy_state_ref_without_opening_material(env, digest):
    rt = _runtime(env)
    _verify(env, rt)
    with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY'):
        _restore(env, rt, [{'state_id': 'old', 'path': '/never/open', 'bytes': 1, 'sha256': digest}])


def test_assign_plan_revision_cas(env):
    rt = _runtime(env)
    receipt = _handle(env, rt, "Assign", {"assignment": _assignment(env, plan_revision=1, expected=0)})
    assert receipt == {"kind": "Assigned", "plan_revision": 1}
    assert rt.plan_revision == 1
    with pytest.raises(ProtocolError) as exc:
        _handle(env, rt, "Assign", {"assignment": _assignment(env, plan_revision=2, expected=0)})
    assert exc.value.code == "ASSIGNMENT_PLAN_CONFLICT"
    assert rt.plan_revision == 1  # stale assignment never applied


def test_stale_boot_fenced(env):
    rt = _runtime(env)
    with pytest.raises(ProtocolError) as exc:
        _verify(env, rt, boot_id=uuid.uuid4().hex)
    assert exc.value.code == "BOOT_FENCED"


def test_stale_controller_epoch_fenced(env):
    rt = _runtime(env)
    with pytest.raises(ProtocolError) as exc:
        _verify(env, rt, controller_epoch=env.run.attempt - 1)
    assert exc.value.code == "FENCED"


def test_foreign_scope_fenced(env):
    rt = _runtime(env)
    with pytest.raises(ProtocolError) as exc:
        _verify(env, rt, scope_id=uuid.uuid4().hex)
    assert exc.value.code == "FENCED"


def test_idempotent_receipt_replayed_without_reexecute(env):
    rt = _runtime(env)
    envelope = _command(env, "VerifyArtifactAndCapabilities",
                        {"artifact_manifest_ref": env.mref, "required_capabilities": ["cpu-map"]})
    first = rt.handle(envelope, now_ms=int(time.time() * 1000))
    second = rt.handle(envelope, now_ms=int(time.time() * 1000))
    assert first == second == {"kind": "Verified", "state": "VERIFIED"}


def test_idempotency_conflict_on_payload_change(env):
    rt = _runtime(env)
    envelope = _command(env, "VerifyArtifactAndCapabilities",
                        {"artifact_manifest_ref": env.mref, "required_capabilities": ["cpu-map"]})
    rt.handle(envelope, now_ms=int(time.time() * 1000))
    changed = dict(envelope, payload={"artifact_manifest_ref": env.mref,
                                      "required_capabilities": ["stream"]})
    with pytest.raises(ProtocolError) as exc:
        rt.handle(changed, now_ms=int(time.time() * 1000))
    assert exc.value.code == "IDEMPOTENCY_CONFLICT"


def test_cancel_retires_from_any_state(env):
    rt = _runtime(env)
    receipt = _handle(env, rt, "Cancel", {"operation_id": uuid.uuid4().hex, "reason": "stop", "deadline_ms": 1000})
    assert receipt["state"] == "RETIRED" and rt.state == "RETIRED"


def test_business_input_gate_closed_before_activate(env):
    rt = _runtime(env)
    with pytest.raises(ProtocolError) as exc:
        rt.admit_business_input(now_ms=int(time.time() * 1000))
    assert exc.value.code == "FENCED"


# The old authority's duties remain with the original driver and work grant.

def test_activate_never_attaches_driver_authority_or_starts_business(env):
    rt = _runtime(env)
    _ready(env, rt)
    assert current_run() is env.run
    assert _activate(env, rt) == {'kind': 'Activated', 'state': 'ACTIVATED'}
    assert current_run() is env.run and not hasattr(rt, 'authority')
    assert not rt._v3_executor._readers and not rt._v3_executor._kernels
    assert rt.admit_business_input(now_ms=int(time.time() * 1000))
    rt.close()
    assert current_run() is env.run


def test_physical_grant_cannot_allocate_business_artifacts_or_budget(env):
    rt = _runtime(env)
    _ready(env, rt)
    _activate(env, rt)
    journal = rt._v3_executor._services.journal
    assert not hasattr(journal, '_connection')
    for forbidden in ('transition', 'begin_attempt', 'claim_execution', 'finish_execution'):
        assert not hasattr(journal, forbidden)
    with pytest.raises(DataflowError, match='FENCED'):
        journal.reserve('a' * 64, {'rows': 1})
    assert read_runtime_owner(env.run.journal) == (env.run.attempt, env.run.fence)


def test_driver_fence_replacement_rejects_original_worker_rpc(env):
    rt = _runtime(env)
    _ready(env, rt)
    journal = rt._v3_executor._services.journal
    journal.check_grant()
    env.run.journal.claim_execution(env.config, uuid.uuid4().hex)
    try:
        with pytest.raises((DataflowError, ExecutionConflict)):
            journal.check_grant()
    finally:
        env.run.journal.claim_execution(env.config, env.run.fence)


def test_expired_grant_rejected(env):
    rt = _runtime(env)
    _ready(env, rt)
    env.grant['expires_at_ms'] = int(time.time() * 1000) - 1
    with pytest.raises(ProtocolError) as exc:
        _activate(env, rt)
    assert exc.value.code == 'GRANT_REVOKED' and rt.state == 'READY'
    assert not rt._admit_open


def test_grant_ref_mismatch_rejected(env):
    rt = _runtime(env)
    _ready(env, rt)
    with pytest.raises(ProtocolError) as exc:
        _handle(env, rt, 'Activate', {'grant_ref': uuid.uuid4().hex,
            'controller_epoch': env.run.attempt, 'operation_id': uuid.uuid4().hex})
    assert exc.value.code == 'GRANT_REVOKED' and not rt._admit_open


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_current_hosts_run_sdk_actions_under_one_original_run(tmp_path, worker_mode):
    from demiflow.execution.pipeline.local_kernel import local_execution
    from demiflow.lance import LanceWriteSpec
    with RunContext.start(tmp_path / 'run') as run, local_execution(
            workers=1, worker_mode=worker_mode, partitions=1):
        assert data.range(3).select_columns(['id']).take_all(max_rows=3, max_bytes=4096) == [
            {'id': 0}, {'id': 1}, {'id': 2}]
        result = data.range(2).write(LanceWriteSpec(str(tmp_path / 'out.lance'), mode='create'), mode='create').run()
        assert result.run_ref == run.ref and result.committed_output_rows == 2
        assert current_run() is run
        assert read_runtime_owner(run.journal) == (run.attempt, run.fence)
    assert current_run() is None
    import lance
    assert lance.dataset(str(tmp_path / 'out.lance')).count_rows() == 2


@pytest.mark.parametrize('invalid', [{'execution': {}}, {}, {'directory': '/old-run', 'grant': {}}])
def test_retired_launch_never_enters_a_control_connector(tmp_path, invalid):
    from demiflow.execution.hosts.worker_bootstrap import LocalControlConnector, run_worker
    from demiflow.execution.hosts.thread import DataflowThreadConnector
    for action in (lambda: WorkerRuntime(invalid),
                   lambda: spawn_local_worker(invalid, log_path=tmp_path / 'worker.log'),
                   lambda: run_worker(invalid, None)):
        with pytest.raises(ProtocolError) as error:
            action()
        assert error.value.code == 'UNSUPPORTED_CAPABILITY'
    assert list(tmp_path.iterdir()) == []
    for connector in (LocalControlConnector(), DataflowThreadConnector()):
        with pytest.raises(ProtocolError, match='retired'):
            connector.stage('allocation', invalid)
        assert connector._staged == {}


def test_retired_ray_launch_never_enters_provider_staging():
    from importlib.metadata import PackageNotFoundError, distribution
    from pathlib import Path
    try:
        distribution('ray')
    except PackageNotFoundError:
        pytest.skip('Ray Core is not installed; the dedicated Ray environment verifies this optional carrier')
    import ray
    assert ray.__file__ is not None and Path(ray.__file__).is_file()
    assert ray.ObjectRef is ray._raylet.ObjectRef
    from demiflow.execution.hosts.ray_worker_host import RayControlConnector
    connector = RayControlConnector()
    with pytest.raises(ProtocolError, match='retired'):
        connector.stage('allocation', {'execution': {}})
    assert connector._staged == {} and connector._actors == {}
