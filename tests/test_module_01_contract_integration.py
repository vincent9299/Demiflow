"""M01 ports with frozen actual providers; assemble_m01.py records their bytes.

Only the unrelated M13 source-entry snapshot and the terminal fault in the
delivery tests are seams. No source lease, worker dispatch or full-run acceptance
is claimed by these focused tests.
"""
from contextvars import Context
from dataclasses import replace
import hashlib
import gc
import threading
import weakref
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.pipeline.run_context import RunContext
from test_module_01_run_context import private_resources
from test_module_01_contract_ports import source_entry_seam


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
@pytest.mark.parametrize('explicit', [False, True])
def test_C01_actual_public_delivery_retains_original_scope_and_retry(tmp_path, monkeypatch, kind, explicit):
    from demiflow.execution.executors import dataflow_api
    from demiflow.execution.pipeline.run_context import current_action, current_run
    import pyarrow as pa
    release, seen = threading.Event(), []
    class Delivery:
        reads = closes = 0
        def __iter__(self):
            return self
        def __next__(self):
            self.reads += 1
            return {'x': 1} if kind == 'iter_rows' else pa.table({'x': [1]})
        def close(self):
            self.closes += 1
            assert current_action() is request.action
            assert current_run() is request.action.context
            assert request.action.context._lease is not None
            if not release.is_set():
                raise OSError('original terminal retains delivery')
            request.action.complete({'done': True})
    delivery = Delivery()
    def execute(original):
        seen.append(original)
        return delivery
    monkeypatch.setattr(dataflow_api, 'run_dataset_action', execute)
    outer = RunContext.start(tmp_path / 'explicit') if explicit else None
    if outer is not None:
        outer.__enter__()
    iterator = getattr(data.range(3), kind)()
    try:
        next(iterator)
        request, = seen
        run = request.action.context
        assert iterator in run._cleanup_owners
        for _ in range(2):
            with pytest.raises(OSError, match='retains delivery'):
                iterator.close()
            assert request.action.record['result'] is None
            assert iterator in run._cleanup_owners
            with pytest.raises(StopIteration):
                next(iterator)
        assert delivery.reads == 1 and len(seen) == 1
    finally:
        release.set()
        iterator.close()
        if outer is not None:
            outer.__exit__(None, None, None)
        elif seen and hasattr(seen[0].action.context, '_drain_finalizer'):
            seen[0].action.context._drain_finalizer.join(5)
    assert delivery.closes >= 3
    assert run._lease is None and not run._cleanup_owners
    assert run.journal.execution_status()['status'] == 'succeeded'


def test_explicit_compile_actual_consumer_keeps_original_report(tmp_path):
    from demiflow.execution.pipeline import checked
    from demiflow.execution.pipeline.checked import _ExecutionObservations
    from demiflow.execution.compiler_support.dataflow_compile_inputs import compile_inputs
    from demiflow.execution.executors.dataflow_api import make_action_request
    owner = _ExecutionObservations(nodes=(), edges=(), actions=('original',), operators=(),
        source_root=tmp_path, limits={}, record=lambda *args: None,
        check_stop=lambda: None, report_digest='a' * 64)
    source = object()
    owner.active = 'original'
    owner.source_bindings[id(source)] = ('original', 'source', 0)
    token = checked._CURRENT.set(owner)
    try:
        with RunContext.start(tmp_path / 'run') as run:
            with run.action({'kind': 'run'}, action_id='original') as action:
                binding = action.compilation_context()
                dataset = data.range(2)
                request = make_action_request(dataset._executor, dataset._source,
                    dataset._plan, kind='run', arguments={})
                value = Context().run(lambda: compile_inputs(request, report_bindings=binding.report_bindings))
                assert value.report.source(source) == ('original', 'source', 0)
                assert Context().run(lambda: compile_inputs(request)).report is None
                action.complete({'done': True})
    finally:
        checked._CURRENT.reset(token)


def test_owner_ports_actual_driver_checker_and_self_release(tmp_path):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    with RunContext.start(tmp_path / 'run') as run:
        with run.action({'kind': 'run'}) as action:
            driver = object.__new__(DataflowExecution)
            driver._action, driver._cleanup_registered = action, False
            driver._bounds = run._run_control_bounds
            # Current driver cleanup requests original material GC. Its real
            # constructor has already established the physical store protocol.
            from demiflow.execution.storage.objects import RunArtifactStore
            from demiflow.execution.storage.staging import DriverArtifactPort
            store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id='original',
                journal=DriverArtifactPort(action, bounds=driver._bounds), bounds=driver._bounds)
            store.close()
            driver._control_physically_closed = False
            driver._control_observations_delivered = True
            driver._control_residency = None
            calls = []
            def retry():
                calls.append('close')
                driver._control_physically_closed = True
                driver._release_cleanup_obligation()
            driver.close = retry
            driver._retain_cleanup_obligation()
            with pytest.raises(DataflowError, match='live handles'):
                driver._release_cleanup_obligation()
            assert driver._cleanup_registered and len(run._cleanup_owners) == 1
            action.complete({'done': True})
        # Run's original drain invokes the exact bound callback, which releases
        # itself after the actual 03 checker. No second release is attempted.
    assert calls == ['close'] and not driver._cleanup_registered
    assert run._lease is None and not run._cleanup_owners


def test_D08_actual_prepare_preserves_holds_and_closed_run_rejects_rebind(tmp_path):
    from demiflow.execution.scheduler.driver_control import bind_run_control
    with RunContext.start(tmp_path / 'run') as run:
        budget = bind_run_control(run, capacity_bytes=2 << 20, raw_window_bytes=4096)
        optional = budget.acquire(('diagnostic',), 128, lane='optional')
        control = budget.acquire(('original',), 32)
        with pytest.raises(DataflowError, match='not actually retired'):
            bind_run_control(run, capacity_bytes=3 << 20, raw_window_bytes=4096)
        assert budget.capacity_bytes == 2 << 20 and not control.released
        control.release()
        assert bind_run_control(run, capacity_bytes=3 << 20, raw_window_bytes=4096) is budget
        assert not optional.released
    with pytest.raises(RecoveryContractError):
        bind_run_control(run, capacity_bytes=3 << 20, raw_window_bytes=4096)
    optional.release()
    assert optional.released


def test_D16_actual_gc_and_artifact_public_callers(tmp_path):
    from demiflow.execution.storage.gc import defer_run_gc
    from demiflow.execution.storage.artifact_proof import verify_artifact
    from demiflow.execution.storage.staging import DriverArtifactPort
    from demiflow.execution.storage.objects import RunArtifactStore
    path = tmp_path / 'confirmed'
    path.write_bytes(b'original')
    digest = hashlib.sha256(b'original').hexdigest()
    with RunContext.start(tmp_path / 'run') as run:
        with run.action({'kind': 'run'}) as action:
            port = DriverArtifactPort(action, bounds=run._run_control_bounds)
            store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id='original-store',
                                     journal=port, bounds=run._run_control_bounds)
            store.close()
            action.complete({'done': True})
        verify_artifact(run, path, 8, digest)
        verifier = run.artifact_proof_verifier()
        defer_run_gc(run, run._run_control_bounds)
        defer_run_gc(run, replace(run._run_control_bounds, timeout_ms=2000))
        assert run._material_gc_pending.timeout_ms == 2000
    assert run._material_gc_pending is None
    assert not run._material_gc_result.get('blocked')
    assert run.artifact_proof_verifier() is verifier
    verify_artifact(run, path, 8, digest)
    replacement = tmp_path / 'replacement'
    replacement.write_bytes(b'changed!')
    replacement.replace(path)
    with pytest.raises(RecoveryContractError, match='checksum'):
        verify_artifact(run, path, 8, digest)


def test_D16_sender_actual_journal_preserves_incomplete_recovery(tmp_path):
    from demiflow.execution.contracts.request_shares import RequestSenderBinding, QuotaLimit, RequestResourceDeclaration
    from demiflow.execution.pipeline.run_context import ExecutionConfig
    config = ExecutionConfig(request_resources={'target': RequestResourceDeclaration(
        'target', 'service', limit=QuotaLimit(1), origins=('https://native.example',))})
    with pytest.raises(RuntimeError, match='original interruption'):
        with RunContext.start(tmp_path / 'run', execution=config) as original:
            binding = RequestSenderBinding(run_id=original.ref.run_id, quota_epoch=original.attempt,
                fence=original.fence, action_id='original', sender_id='sender',
                holder=('allocation', 'boot'), policy_refs=())
            original.record_request_sender_admission(binding)
            raise RuntimeError('original interruption')
    # An unqualified historical sender has no complete physical exit proof.
    # The real 15 implementation must keep the original recovery gate closed.
    with pytest.raises(RecoveryContractError, match='senders or recovery gate'):
        with RunContext.resume(original.ref) as resumed:
            resumed.get_request_shares(bounds=resumed._run_control_bounds)
            assert resumed.journal.request_senders_exited(run_id=resumed.ref.run_id,
                prior_attempt=original.attempt, bounds=resumed._run_control_bounds) is False


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
@pytest.mark.parametrize('business_failure', [False, True])
@pytest.mark.parametrize('provider_confirms', [False, True])
def test_C01_3_implicit_failed_public_iterator_is_followed_after_user_drops_it(monkeypatch, kind, business_failure, provider_confirms):
    from demiflow.execution.executors import dataflow_api
    from demiflow.execution.pipeline.run_context import current_action
    import pyarrow as pa
    ready, closed, requests = threading.Event(), threading.Event(), []
    original_failure = ValueError('original business failure')
    class Delivery:
        reads = 0
        def __iter__(self):
            return self
        def __next__(self):
            self.reads += 1
            if business_failure:
                raise original_failure
            return {'x': 1} if kind == 'iter_rows' else pa.table({'x': [1]})
        def close(self):
            assert current_action() is requests[0].action
            assert requests[0].action.context._lease is not None
            if not ready.is_set():
                raise OSError('original delivery is pending')
            if not business_failure and provider_confirms:
                requests[0].action.complete({'done': True})
            closed.set()
    delivery = Delivery()
    monkeypatch.setattr(dataflow_api, 'run_dataset_action',
                        lambda request: (requests.append(request) or delivery))
    iterator = getattr(data.range(3), kind)()
    if business_failure:
        with pytest.raises(ValueError) as error:
            next(iterator)
        assert error.value is original_failure
    else:
        next(iterator)
    run = requests[0].action.context
    retained = weakref.ref(iterator)
    try:
        with pytest.raises(OSError, match='delivery is pending'):
            iterator.close()
        del iterator
        gc.collect()
        assert retained() is not None and run._lease is not None
        follower = run._drain_finalizer
        with pytest.raises(RecoveryContractError, match='outside its original'):
            requests[0].action.compilation_context()
        with pytest.raises(RecoveryContractError, match='draining'):
            with run.action({'kind': 'run'}):
                pytest.fail('Cleanup cannot start new work')
        ready.set()
        assert closed.wait(2), 'Original implicit run must follow its retained cleanup'
        run._drain_finalizer.join(5)
        assert run._drain_finalizer is follower
        assert not run._drain_finalizer.is_alive() and run._lease is None
        assert not run._cleanup_owners and delivery.reads == len(requests) == 1
        assert run.journal.execution_status()['status'] == ('succeeded' if provider_confirms and not business_failure else 'failed')
        if not provider_confirms or business_failure:
            assert requests[0].action.record['result'] is None
    finally:
        ready.set()
        original = retained()
        if original is not None:
            original.close()
        if hasattr(run, '_drain_finalizer'):
            run._drain_finalizer.join(5)
