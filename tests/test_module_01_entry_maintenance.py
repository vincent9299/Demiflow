"""M01 entry/maintenance ownership; source authentication is an explicit seam."""
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.journal.run_reader import read_maintenance_owner
from demiflow.execution.pipeline import run_context
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext, current_run
from test_module_01_run_context import private_resources


def test_handoff_reconciles_object_only_gc_after_exit_and_before_source_recovery(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from demiflow.errors import ExecutionConflict
    from demiflow.execution.storage import gc

    events = []
    deadline = time.monotonic() + 10
    journal = SimpleNamespace(directory=tmp_path, claim_execution=lambda *a, **kw: 2,
                              pending_dataflow_gc=lambda *, mode: mode is None)
    monkeypatch.setattr(run_context, '_recover_original_resources',
                        lambda *a, **kw: events.append('resources'))

    def reconcile(owner, fence, **options):
        assert owner is journal and fence == 'fence' and options == {'deadline': deadline}
        events.append('objects')
        return {'blocked': 'still owned'}

    monkeypatch.setattr(gc, 'recover_published_gc', reconcile)
    assert run_context._claim_and_recover(journal, {}, 'fence', recover_resources=False,
                                         preserve_jobs=False, deadline=deadline) == 2
    assert not events
    with pytest.raises(ExecutionConflict, match='still owned'):
        run_context._claim_and_recover(journal, {}, 'fence', recover_resources=True,
                                       preserve_jobs=True, deadline=deadline)
    assert events == ['resources', 'objects']


@pytest.fixture
def entry_without_source_proof(monkeypatch):
    # These cases never lease source credit. The separately owned 13 provider
    # remains pending; this is not a replacement authentication or flow test.
    from demiflow.execution.checkpoint import history
    monkeypatch.setattr(history, 'capture_run_source_recovery',
                        lambda run, *, bounds: object(), raising=False)


def test_failed_executor_binding_closes_the_original_owned_adapter(
        tmp_path, monkeypatch, entry_without_source_proof):
    from demiflow.execution.executors.local import LocalDatasetExecutor
    from demiflow.execution.pipeline.local_kernel import current_dataset_executor

    adapters, closed = [], []
    close = LocalDatasetExecutor.close
    failure = RuntimeError('original declaration binding failed')
    def fail_binding(executor, reference, *, execution_binding):
        adapters.append(executor)
        raise failure
    def record_close(executor):
        closed.append(executor)
        close(executor)
    monkeypatch.setattr(LocalDatasetExecutor, 'bind_declaration_scope', fail_binding)
    monkeypatch.setattr(LocalDatasetExecutor, 'close', record_close)
    context = RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=1))
    with pytest.raises(RuntimeError) as raised:
        context.__enter__()
    assert raised.value is failure and len(adapters) == 1 and closed == adapters
    assert current_run() is None and current_dataset_executor() is None
    assert not context.active and context._lease is None
    assert context._worker_host_scope is None


@pytest.mark.parametrize(('phase', 'recover_resources'),
                         [('recovery', True), ('orphan', True), ('publication', False)])
def test_failed_maintenance_retains_owner_even_without_physical_scopes(
        tmp_path, monkeypatch, entry_without_source_proof, phase, recover_resources):
    from demiflow.execution.hosts.run_state import RunResourceState

    with RunContext.start(tmp_path / 'run') as run:
        configuration = run.journal.recovery_identity()
    journal = RunJournal(run.directory, attempt=run.attempt,
                         _maintenance_deadline=time.monotonic() + 15)
    original = run_context._claim_and_recover
    owners = []
    failure = RuntimeError('original material cleanup is unconfirmed')
    def recover(journal, configuration, fence, **options):
        result = original(journal, configuration, fence, **options)
        owners.append(fence)
        if phase == 'recovery':
            raise failure
        return result
    with journal.connection_scope(), monkeypatch.context() as patch:
        patch.setattr(run_context, '_claim_and_recover', recover)
        with pytest.raises(RuntimeError) as raised:
            with run_context._maintenance_owner(journal, configuration,
                                                 recover_resources=recover_resources):
                assert phase in ('orphan', 'publication')
                raise failure
        assert raised.value is failure
        assert not RunResourceState(journal).unfinished_scopes(configuration['run_id'])
        assert read_maintenance_owner(journal, owners[0])
    # The retained durable owner must not keep the process entry lock forever.
    # A later original maintenance claim reconciles and releases its own fence.
    with journal.connection_scope():
        with run_context._maintenance_owner(journal, configuration,
                                             recover_resources=True) as recovered_fence:
            assert read_maintenance_owner(journal, recovered_fence)
        assert not read_maintenance_owner(journal, recovered_fence)


def test_named_local_host_allows_thread_mode_without_reinterpreting_its_reference(
        tmp_path, entry_without_source_proof):
    from demiflow.execution.hosts.pipeline_deployment import (
        PipelineWorkerDeployment, pipeline_worker_binding)

    host = PipelineWorkerDeployment('versioned-local', 'v1', 'local')
    config = ExecutionConfig(worker_host_ref=host.reference, worker_mode='thread', workers=1)
    assert ExecutionConfig.from_deployment_value(config.deployment_value()) == config
    with pipeline_worker_binding(host), RunContext.start(tmp_path / 'run', execution=config) as run:
        assert run.worker_host.control is host and run.execution.worker_mode == 'thread'


def test_thread_mode_rejects_an_actual_native_host_before_business_entry(tmp_path):
    import sys
    from demiflow.execution.hosts.native_deployment import (
        NativeWorkerDeployment, NativeWorkerHost, native_worker_deployments)
    from demiflow.execution.hosts.remote_session import RemoteHostRef

    reference = RemoteHostRef('remote-original', 'a' * 64, 'b' * 64,
                              'host.invalid', 'user', '/tmp/known-hosts', '/tmp/key')
    deployment = NativeWorkerDeployment('remote-original', tmp_path, tmp_path / 'bindings',
        (NativeWorkerHost(reference, sys.executable),))
    config = ExecutionConfig(worker_host_ref=deployment.reference, worker_mode='thread')
    context = RunContext.start(tmp_path / 'run', execution=config)
    with native_worker_deployments((deployment,)), pytest.raises(DataflowError, match='Thread mode'):
        with context:
            pytest.fail('An incompatible host reached business entry')
    assert not context.active and context._lease is None


def test_deployment_projection_enforces_its_own_transport_bound():
    small = ExecutionConfig(node_groups={'short': 1})
    assert ExecutionConfig.from_deployment_value(small.deployment_value()) == small
    # Valid run metadata may still exceed the narrower deployment transport.
    large = ExecutionConfig(node_groups={str(i).zfill(4) + 'x' * 124: 1 for i in range(512)})
    assert len(large.node_groups) == 512
    with pytest.raises(RecoveryContractError, match='bound|large|budget|size'):
        large.deployment_value()
