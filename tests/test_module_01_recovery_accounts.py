"""Second-round M01 integration, using the actual 07/08/13/14/15 owners."""
from dataclasses import replace
from pathlib import Path
import gc
import hashlib
import time
import weakref

import demiflow
import pytest

from demiflow.execution.pipeline import run_context
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.run_journal import RunJournal
from test_module_01_run_context import private_resources


@pytest.fixture(autouse=True)
def own_checkout():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


def test_fresh_entry_accounts_precede_real_recovery_and_share_later_store(tmp_path, monkeypatch):
    from demiflow.execution.hosts import execution_recovery
    from demiflow.execution.scheduler.driver_control import control_base_capacity
    from demiflow.execution.storage.objects import RunArtifactStore
    original = execution_recovery.recover_execution_resources
    context = RunContext.start(tmp_path / 'run', limits={'memory_bytes': 128 << 20})
    seen = []
    def observe(journal, configuration, fence, **options):
        assert not context.active and not context._execution_control_ready
        budget = context._driver_control_budget
        assert budget.capacity_bytes == control_base_capacity(context._run_control_bounds)
        assert options['max_bytes'] == budget.available()
        assert not (journal.directory / '.dataflow-store').exists()
        with pytest.raises(RecoveryContractError):
            context.bind_driver_control_budget(capacity_bytes=8 << 20, raw_window_bytes=0)
        seen.append((budget, options['control_memory'], options['file_slots']))
        return original(journal, configuration, fence, **options)
    monkeypatch.setattr(execution_recovery, 'recover_execution_resources', observe)
    with context as run:
        budget, memory, files = seen[0]
        assert run._driver_control_budget is budget and not any(budget.usage().values())
        assert not (run.directory / '.dataflow-store').exists()
        assert not (tmp_path / 'capacity').exists()
        store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id='later',
            journal=None, bounds=run._run_control_bounds)
        try:
            with files(3):
                assert store.open_file_slots == 3
            assert store.open_file_slots == 0
        finally:
            store.close()
    assert len(seen) == 1 and not run_context._RECOVERY_ACCOUNTS


def test_stopped_maintenance_uses_actual_recovery_without_material_store(tmp_path, monkeypatch):
    from demiflow.execution.hosts import execution_recovery
    with pytest.raises(RuntimeError, match='stopped'):
        with RunContext.start(tmp_path / 'run') as run:
            raise RuntimeError('stopped')
    journal = RunJournal(run.directory, attempt=run.attempt)
    state = journal.execution_status()
    original, calls = execution_recovery.recover_execution_resources, []
    deadline = time.monotonic() + 10
    def observe(native, configuration, fence, **options):
        assert options['deadline'] <= deadline
        assert native._maintenance_deadline == options['deadline']
        assert not (native.directory / '.dataflow-store').exists()
        calls.append(options)
        return original(native, configuration, fence, **options)
    monkeypatch.setattr(execution_recovery, 'recover_execution_resources', observe)
    result = run_context.clean_stopped_execution(journal, expected_attempt=state['attempt'],
        expected_revision=state['revision'], confirm_stopped=lambda proof: True, deadline=deadline)
    assert result['native_work'] and len(calls) == 1
    assert not run_context._RECOVERY_ACCOUNTS


def test_completion_peak_rebind_keeps_cleanup_account_and_actual_holds(tmp_path):
    from types import SimpleNamespace
    from demiflow.execution.action_driver.control_residency import bind_control_budget
    from demiflow.execution.contracts.control_layout import freeze_control_layout
    from demiflow.execution.hosts.configuration import control_carrier_requirements
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from demiflow.execution.scheduler.driver_control import bind_run_control, control_budget_layout
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig()) as run:
        budget = run._driver_control_budget
        policy, bounds = resolve_runtime_policy({}, run.limits, provider='local')
        carrier = control_carrier_requirements(run.execution, bounds=bounds)
        options = dict(capacity_bytes=32 << 20, raw_window_bytes=carrier['raw_window_bytes'],
            operation_bytes=carrier['operation_bytes'],
            completion_peak_bytes=12 << 20, control_retained_bytes=8 << 20)
        layout = freeze_control_layout(dict(schema='demiflow.control_budget_layout.v2',
            **options, **{key: value for key, value in control_budget_layout(**options).items()
                         if key not in options}), bounds=bounds)
        # An explicit passive projection exercises the actual 03 consumer and
        # 16 frozen layout. It does not claim 04 compiled this physical plan.
        physical = SimpleNamespace(policy=policy, bounds=bounds, control_layout=layout)
        reservation = SimpleNamespace(base=options['capacity_bytes'], operation_bytes=0)
        optional = budget.acquire(('diagnostic',), 128, lane='optional')
        assert bind_control_budget(run, physical=physical, actual_execution=run.execution,
            reservation=reservation) is budget
        assert budget.capacities['completion'] == control_budget_layout(**options)['completion_bytes'] == (12 << 20) + 2*(64<<10)
        assert budget.capacities['control'] >= 8 << 20 and not optional.released
        hold = budget.acquire(('completion',), 12 << 20, lane='completion')
        before = budget.available('completion')
        assert bind_run_control(run, **options) is budget
        assert budget.available('completion') == before and not hold.released
        with pytest.raises(DataflowError, match='not actually retired'):
            bind_run_control(run, **{**options, 'completion_peak_bytes': 13 << 20})
        assert not hold.released and run._driver_control_budget is budget
        hold.release()
        assert bind_run_control(run, **options) is budget
        optional.release()
    with pytest.raises(RecoveryContractError):
        bind_run_control(run, **options)


def test_real_inherited_ceiling_tightens_recovery_before_io(tmp_path, monkeypatch):
    from demiflow.resources.capacity import allocation_envelope
    from demiflow.execution.hosts import execution_recovery
    parent = dict(schema='demiflow.allocation_envelope.v2', allocation_id='parent',
        spec_hash='a' * 64, cpu_millis=1000, memory_bytes=128 << 20, scratch_bytes=0,
        resource_directory=str(tmp_path / 'capacity'),
        control_reserved=dict(cpu_millis=1000, memory_bytes=1, scratch_bytes=0))
    monkeypatch.setattr(execution_recovery, 'recover_execution_resources',
                        lambda *a, **k: pytest.fail('insufficient control reached probe I/O'))
    context = RunContext.start(tmp_path / 'run')
    with allocation_envelope(parent), pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
        context.__enter__()
    assert not context.active and not context._execution_control_ready
    assert not run_context._RECOVERY_ACCOUNTS
    assert not (context.directory / '.dataflow-store').exists()


@pytest.mark.parametrize('retry_entry', ['maintenance', 'resume'])
def test_unknown_hold_survives_failed_entry_gc_and_explicit_maintenance_retry(tmp_path, monkeypatch, retry_entry):
    """Inject only the unknown transport boundary; account/journal/claim are real."""
    from demiflow.execution.hosts import execution_recovery
    original, holds, calls = execution_recovery.recover_execution_resources, [], []
    def incomplete(journal, configuration, fence, **options):
        calls.append((journal, options['control_memory'].__self__, options['max_bytes']))
        result = original(journal, configuration, fence, **options)
        if not holds:
            holds.append(options['control_memory'](1024))
            raise TimeoutError('original observation remains unknown')
        assert calls[0][0] is journal and calls[0][1] is calls[-1][1]
        assert options['max_bytes'] == calls[0][2] - 1024
        holds[0].release()
        return result
    monkeypatch.setattr(execution_recovery, 'recover_execution_resources', incomplete)
    context = RunContext.start(tmp_path / 'run')
    with pytest.raises(TimeoutError):
        context.__enter__()
    account_ref = weakref.ref(context._recovery_account)
    reference = context.ref
    directory = context.directory
    del context
    gc.collect()
    assert account_ref() is not None and not holds[0].released
    if retry_entry == 'resume':
        with RunContext.resume(reference) as resumed:
            assert resumed._driver_control_budget is account_ref().budget
            resumed.assert_execution_control_ready()
            assert holds[0].released
    else:
        deadline = time.monotonic() + 10
        journal = RunJournal(directory, _maintenance_deadline=deadline)
        with run_context._stopped_maintenance(journal, None, None, deadline) as native:
            with run_context._maintenance_owner(native, native.recovery_identity(), recover_resources=True):
                pass
    assert holds[0].released and not run_context._RECOVERY_ACCOUNTS


def test_actual_m13_binary_recovery_reads_through_run_verifier_and_retries(tmp_path):
    from demiflow.execution.checkpoint import history
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    run = RunContext.start(tmp_path / 'run')
    path = run.directory / 'materializations/action/output/part.pkl'
    path.parent.mkdir(parents=True)
    raw = b'\x80\x04\xff\x00' * 32768
    path.write_bytes(raw)
    relative = path.relative_to(run.directory).as_posix()
    row = dict(path=relative, bytes=len(raw), reference_commit_id='commit', commit_id='commit')
    state = dict(states={}, private_refs={relative: ('commit', len(raw), hashlib.sha256(raw).hexdigest())},
        deadline=time.monotonic() + 10, live_image={'original': 'x' * 4096})
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    assert history._source_recovery_disposed(run, 'private_artifacts', row, state, bounds, ())
    path.write_bytes(b'x' * len(raw))
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
        history._source_recovery_disposed(run, 'private_artifacts', row, state, bounds, ())
    path.write_bytes(raw)
    assert history._source_recovery_disposed(run, 'private_artifacts', row, state, bounds, ())


def test_actual_verifier_preserves_retained_and_deadline_after_prior_success(tmp_path, monkeypatch):
    from demiflow.execution.storage.artifact_proof import verify_artifact
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    run = RunContext.start(tmp_path / 'run')
    path = tmp_path / 'confirmed'
    path.write_bytes(b'original')
    digest = hashlib.sha256(b'original').hexdigest()
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    verify_artifact(run, path, 8, digest)
    verifier = run.artifact_proof_verifier()
    # The exact same cache is consulted; bounded failures must occur before IO.
    monkeypatch.setattr('demiflow.execution.storage.artifact_proof.os.open',
                        lambda *a, **k: pytest.fail('budget/deadline checked after file open'))
    small = replace(bounds, max_control_bytes=16384, max_resident_bytes=16384)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        verifier.verify(path, 8, digest, bounds=small, retained=16383, deadline=time.monotonic()+5)
    with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
        verifier.verify(path, 8, digest, bounds=bounds, retained=0, deadline=time.monotonic()-1)
