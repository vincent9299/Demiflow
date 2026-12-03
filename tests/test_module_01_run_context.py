"""Run entry preserves admitted identities and actual resource ownership."""

from types import SimpleNamespace
import threading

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
    monkeypatch.setattr(gc, 'finish_run_gc', lambda run: visited.append('gc'))
    with pytest.raises(RecoveryContractError, match='cleanup remains unconfirmed'):
        with RunContext.start(tmp_path / 'run') as run:
            run._published_gc_guard_failed = True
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
    monkeypatch.setattr(gc, 'finish_run_gc', lambda run: visited.append('gc'))
    def failed_confirmation():
        raise RuntimeError('host exit unknown')
    with pytest.raises(RuntimeError, match='host exit unknown'):
        with RunContext.start(tmp_path / 'run') as run:
            run._finish_worker_hosts = failed_confirmation
    assert visited == [] and run._lease is None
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
