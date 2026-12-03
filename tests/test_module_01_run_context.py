"""Run entry preserves admitted identities and actual resource ownership."""

from types import SimpleNamespace
import threading
import tempfile

import pytest

from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.resources.capacity import allocation_envelope
from demiflow.resources.contracts import ResourceError


@pytest.fixture(autouse=True)
def private_resources(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'capacity'))
    monkeypatch.delenv('DEMIFLOW_RESOURCE_ENVELOPE', raising=False)
    monkeypatch.setattr(tempfile, 'gettempdir', lambda: str(tmp_path))


def test_entry_keeps_the_parent_grant_snapshot_without_allocating(tmp_path):
    parent = dict(schema='demiflow.allocation_envelope.v2', allocation_id='parent',
                  spec_hash='a' * 64, cpu_millis=2000, memory_bytes=128 << 20,
                  resource_directory=str(tmp_path / 'capacity'), scratch_bytes=64 << 20,
                  control_reserved=dict(cpu_millis=1000, memory_bytes=16 << 20, scratch_bytes=0))
    context = RunContext.start(tmp_path / 'run')
    assert context.resource_envelope is None
    with allocation_envelope(parent):
        with context as run:
            parent['control_reserved']['memory_bytes'] = 1
            assert run.resource_envelope['control_reserved']['memory_bytes'] == 16 << 20
            with pytest.raises(TypeError):
                run.resource_envelope['scratch_bytes'] = 0
            with pytest.raises(TypeError):
                run.resource_envelope['control_reserved']['memory_bytes'] = 1
            assert not (tmp_path / 'capacity').exists()
    assert context.resource_envelope['allocation_id'] == 'parent'


def test_no_parent_grant_is_not_fabricated_from_run_limits(tmp_path):
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 128 << 20}) as run:
        assert run.resource_envelope is None
        assert not (tmp_path / 'capacity').exists()


def test_invalid_inherited_grant_fails_before_creating_an_attempt(tmp_path, monkeypatch):
    envelope = tmp_path / 'bad-envelope'
    envelope.write_text('{}')
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ENVELOPE', str(envelope))
    context = RunContext.start(tmp_path / 'run')
    with pytest.raises(ResourceError), context:
        pytest.fail('An invalid parent grant opened the run')
    assert context._lease is None
    assert not context.journal.path.exists()


def test_cancel_rejects_a_duck_typed_reference_without_touching_its_path(tmp_path):
    directory = tmp_path / 'never-created'
    with pytest.raises(TypeError, match='original platform RunRef'):
        RunContext.cancel(SimpleNamespace(directory=str(directory), run_id='untrusted'))
    assert not directory.exists()


def test_attach_requires_admission_even_without_an_execution_override(tmp_path):
    journal = RunJournal(tmp_path / 'unadmitted')
    with pytest.raises(RecoveryContractError, match='admitted host run'):
        RunContext.attach(journal)
    assert not journal.directory.exists()


def test_failed_owner_guard_preserves_durable_owner_and_releases_entry_lock(tmp_path, monkeypatch):
    from demiflow.execution.pipeline.run_context import _open_runtime_lease
    from demiflow.execution.storage import gc
    import os

    visited = []
    monkeypatch.setattr(gc, 'finish_run_gc', lambda journal, fence, *, bounds, deadline: visited.append('gc'))
    with pytest.raises(RecoveryContractError, match='cleanup remains unconfirmed'):
        with RunContext.start(tmp_path / 'run') as run:
            worker = threading.Thread(target=lambda: None)
            worker.start()
            worker.join(5)
            def unconfirmed():
                raise RecoveryContractError('cleanup remains unconfirmed')
            run.request_material_gc(run._run_control_bounds)
            run.quarantine_worker(worker, check_complete=unconfirmed)
    assert visited == [] and run._lease is None and not run.active
    # There is no live controller to retain the entry lock. The original
    # durable owner is still present for the next fenced recovery attempt.
    from demiflow.execution.journal.run_reader import read_maintenance_owner
    assert read_maintenance_owner(run.journal, run.fence)
    descriptor = _open_runtime_lease(run.directory)
    os.close(descriptor)
    assert run.journal.execution_status()['status'] != 'succeeded'


def test_deferred_exit_checks_incomplete_actions_before_final_confirmation(tmp_path):
    release = threading.Event()
    worker = threading.Thread(target=release.wait)
    worker.start()
    try:
        with pytest.raises(RecoveryContractError, match='isolated while draining') as failure:
            with RunContext.start(tmp_path / 'run') as run:
                with run.action({'kind': 'run'}):
                    pass  # No completion fact was produced.
                run.quarantine_worker(worker)
        assert run._lease is not None
    finally:
        release.set()
        worker.join(5)
        run._drain_finalizer.join(5)
    assert not run._drain_finalizer.is_alive() and run._lease is None
    assert run.journal.execution_status()['status'] == 'failed'
    assert any('unconfirmed actions' in note for note in failure.value.__notes__)


def test_failed_host_confirmation_never_starts_material_gc(tmp_path, monkeypatch):
    from demiflow.execution.storage import gc

    visited = []
    monkeypatch.setattr(gc, 'finish_run_gc', lambda journal, fence, *, bounds, deadline: visited.append('gc'))
    def failed_confirmation():
        raise RuntimeError('host exit unknown')
    with pytest.raises(RuntimeError, match='host exit unknown'):
        with RunContext.start(tmp_path / 'run') as run:
            run._finish_worker_hosts = failed_confirmation
    assert visited == [] and run._lease is None
    assert run.journal.execution_status()['status'] != 'succeeded'


@pytest.mark.parametrize('phase', ['collection', 'orphan_cleanup'])
def test_unknown_material_cleanup_retains_original_owner(tmp_path, monkeypatch, phase):
    from demiflow.execution.journal.run_reader import read_maintenance_owner
    from demiflow.execution.storage import gc

    def unknown(*args, **kwargs):
        raise RuntimeError('original material cleanup unknown')

    with pytest.raises(RuntimeError, match='original material cleanup unknown'):
        with RunContext.start(tmp_path / 'run') as run:
            if phase == 'collection':
                run.request_material_gc(run._run_control_bounds)
                monkeypatch.setattr(gc, 'finish_run_gc', unknown)
            else:
                monkeypatch.setattr(run.journal, 'clean_orphans', unknown)
    assert read_maintenance_owner(run.journal, run.fence)
    assert run.journal.execution_status()['status'] != 'succeeded'
    assert run._lease is None and not run.active


def test_optional_gc_deferral_does_not_release_an_original_pending_intent(tmp_path):
    import time
    from demiflow.execution.journal.run_reader import gc_object_page, read_maintenance_owner

    from demiflow.execution.storage.lease import exclusive_access, protocol_identity
    from demiflow.execution.storage.staging import DriverArtifactPort
    from demiflow.execution.storage.objects import RunArtifactStore
    def consumed(run):
        with run.journal._connection() as db:
            return db.execute("SELECT consumed FROM runtime_budgets WHERE name='artifact_staging_bytes'").fetchone()[0]

    with pytest.raises(RecoveryContractError, match='Run GC remains pending'):
        with RunContext.start(tmp_path / 'run') as run:
            with run.action({'kind': 'run'}) as action:
                port = DriverArtifactPort(action, bounds=run._run_control_bounds)
                store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id='original-store',
                                         journal=port, bounds=run._run_control_bounds)
                try:
                    ref = store.put(iter((b'pending original collection',)), max_bytes=64,
                                    media_type='application/octet-stream')
                    before = consumed(run)
                finally:
                    store.close()
                action.complete({'done': True})
            candidate, = gc_object_page(run.journal, after=('', ''))
            path = store._object_path(ref)
            stat = path.stat()
            with exclusive_access(store.root, protocol_identity(store.root)):
                run.journal.prepare_dataflow_gc(run.fence, store_id=ref.store_id,
                    digest=ref.digest, size=ref.size_bytes, charge_id=candidate['charge_id'],
                    inode=(stat.st_dev, stat.st_ino))
            assert run.journal.pending_dataflow_gc()
            run.request_material_gc(run._run_control_bounds)
            run.deadline = time.time() + 3
    assert run._material_gc_result['deferred'] is True
    assert run.journal.pending_dataflow_gc()
    assert read_maintenance_owner(run.journal, run.fence)
    assert path.read_bytes() == b'pending original collection'
    assert consumed(run) == before
    assert run.journal.execution_status()['status'] != 'succeeded'


def test_failed_wait_keeps_following_the_actual_live_owner(tmp_path, monkeypatch):
    release = threading.Event()
    waiting_failed = threading.Event()
    worker = threading.Thread(target=release.wait)
    worker.start()
    original_join = worker.join
    calls = []
    def interrupted_join(*args, **kwargs):
        calls.append(None)
        if len(calls) == 1:
            waiting_failed.set()
            raise RuntimeError('interrupted owner wait')
        return original_join(*args, **kwargs)
    monkeypatch.setattr(worker, 'join', interrupted_join)
    try:
        with pytest.raises(RecoveryContractError, match='isolated while draining') as failure:
            with RunContext.start(tmp_path / 'run') as run:
                run.quarantine_worker(worker)
        assert waiting_failed.wait(5)
        assert run._lease is not None and run._drain_finalizer.is_alive()
    finally:
        release.set()
        original_join(5)
        run._drain_finalizer.join(5)
    assert not run._drain_finalizer.is_alive() and run._lease is None
    assert any('interrupted owner wait' in note for note in failure.value.__notes__)


def test_finished_cleanup_thread_still_requires_its_original_result(tmp_path, monkeypatch):
    from demiflow.execution.storage import gc

    visited = []
    monkeypatch.setattr(gc, 'finish_run_gc', lambda journal, fence, *, bounds, deadline: visited.append('gc'))
    worker = threading.Thread(target=lambda: None)
    worker.start()
    worker.join(5)
    def failed_result():
        raise RuntimeError('original cleanup IO is unconfirmed')
    with pytest.raises(RuntimeError, match='original cleanup IO is unconfirmed'):
        with RunContext.start(tmp_path / 'run') as run:
            run.quarantine_worker(worker, check_complete=failed_result)
    assert visited == [] and run._lease is None
    assert run.journal.execution_status()['status'] != 'succeeded'


def test_successful_cleanup_result_does_not_replace_action_completion(tmp_path):
    worker = threading.Thread(target=lambda: None)
    worker.start()
    worker.join(5)
    with pytest.raises(RecoveryContractError, match='unconfirmed actions'):
        with RunContext.start(tmp_path / 'run') as run:
            with run.action({'kind': 'run'}):
                pass
            run.quarantine_worker(worker, check_complete=lambda: None)
    assert run.journal.execution_status()['status'] == 'failed'


def test_local_entry_defaults_belong_to_the_run_ceiling(monkeypatch):
    from demiflow.execution.checkpoint import history
    from demiflow.execution.pipeline.run_context import ExecutionConfig, current_run
    from demiflow.planning.dataflow_policy import execution_limits

    # This entry-only check never leases source credit; 13 authentication is
    # a separate provider contract, not part of configuration-default testing.
    monkeypatch.setattr(history, 'capture_run_source_recovery',
                        lambda run, *, bounds: object(), raising=False)
    with RunContext.start(execution=ExecutionConfig(worker_mode='thread')) as session:
        run = current_run()
        assert session.default_executor.execution_config == run.execution
        assert run.execution.batch_rows is None
        assert run.limits['batch_rows'] == execution_limits()['batch_rows']
    with pytest.raises(ValueError, match='batch_rows exceeds'):
        with RunContext.start(execution=ExecutionConfig(
                worker_mode='thread', batch_rows=execution_limits()['batch_rows'] + 1)):
            pytest.fail('Execution configuration enlarged the run ceiling')


def test_implicit_scope_borrows_the_selected_canonical_port_without_closing_it(tmp_path, monkeypatch):
    from demiflow.data.execution_contract import _use_executor
    from demiflow.execution.executors.local import LocalDatasetExecutor
    from demiflow.execution.pipeline.run_context import execution_scope

    executor = LocalDatasetExecutor(workers=1, resource_root=tmp_path)
    closed = []
    close = executor.close
    monkeypatch.setattr(executor, 'close', lambda: (closed.append(None), close()))
    try:
        with _use_executor(executor), execution_scope() as run:
            assert run.default_executor is executor
            assert run.execution == executor.execution_config
            assert executor.execution_binding == run.execution_binding
            with execution_scope() as nested:
                assert nested is run and len(run._executor_borrows) == 1
        assert executor.execution_binding is None and closed == []
    finally:
        close()


def test_deferred_exit_retains_the_borrow_until_the_live_owner_finishes(tmp_path):
    from demiflow.data.execution_contract import _use_executor
    from demiflow.execution.executors.local import LocalDatasetExecutor

    release = threading.Event()
    worker = threading.Thread(target=release.wait)
    executor = LocalDatasetExecutor(workers=1, resource_root=tmp_path)
    worker.start()
    try:
        with _use_executor(executor), pytest.raises(RecoveryContractError, match='isolated while draining'):
            with RunContext.start(tmp_path / 'run', execution=executor.execution_config) as run:
                run.quarantine_worker(worker)
        assert executor.execution_binding == run.execution_binding
    finally:
        release.set()
        worker.join(5)
        run._drain_finalizer.join(5)
        executor.close()
    assert executor.execution_binding is None


def test_request_state_is_lazy_shared_and_closed_against_new_borrowing(tmp_path):
    from dataclasses import replace
    from demiflow.execution.contracts.request_shares import (
        QuotaLimit, RequestPolicyDeclaration, RequestResourceDeclaration,
    )
    from demiflow.execution.pipeline.execution_config import ExecutionConfig

    config = ExecutionConfig(request_policies={'policy': RequestPolicyDeclaration()},
        request_resources={'target': RequestResourceDeclaration('target', 'service',
            limit=QuotaLimit(1), origins=('https://native.example',))})
    with RunContext.start(tmp_path / 'run', execution=config) as run:
        assert run._request_shares is None
        smaller = replace(run._run_control_bounds, max_nodes=1)
        state = run.get_request_shares(bounds=smaller)
        assert state is run.get_request_shares(bounds=run._run_control_bounds)
        assert not hasattr(run, 'request_shares')
    with pytest.raises(RecoveryContractError):
        run.get_request_shares(bounds=smaller)
