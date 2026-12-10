"""M01-DI03/M03-X-explicit-compile-context and M07-D08-1, 2026-12-04.

Exercise the real M01 binding, 02 entry, 03 preparation and 07 account. The
08 recovery contract fixture is test-only; the 04 boundary probe deliberately
stops before physical admission. Neither proves complete Worker integration.
"""
from contextlib import nullcontext
from dataclasses import FrozenInstanceError
import os
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RunRef, RecoveryContractError
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline import run_context
from demiflow.execution.pipeline.run_context import RunContext, ExecutionConfig, current_run, execution_scope
from demiflow.execution.scheduler.driver_control import control_base_capacity, bind_run_control
from demiflow.resources.capacity import allocation_envelope
from test_module_01_run_context import private_resources
from test_module_01_frozen_contracts import recovery_contract


@pytest.mark.parametrize('entry', ['explicit-default', 'explicit-value', 'implicit'])
def test_default_freezes_once_and_reaches_original_declaration(entry, tmp_path, recovery_contract):
    supplied = ExecutionConfig() if entry == 'explicit-value' else None
    scope = execution_scope() if entry == 'implicit' else RunContext.start(tmp_path / 'run', execution=supplied)
    with scope as run:
        frozen = run.execution
        assert type(frozen) is ExecutionConfig
        if supplied is not None:
            assert frozen is supplied
        assert frozen.durable_value() == ExecutionConfig().durable_value()
        assert run.journal.recovery_identity()['execution'] == frozen.durable_value()
        assert run.default_executor.execution_config is frozen
        assert data.range(2)._executor.execution_config is frozen
        with execution_scope() as nested:
            assert nested is run and nested.execution is frozen
        with pytest.raises(FrozenInstanceError):
            frozen.partitions = 2
        with run.action({'kind': 'run'}) as action:
            assert action.context.execution is frozen
            action.complete({'done': True})
    assert not run.active and run.default_executor._local_kernel_closed


@pytest.mark.parametrize('explicit', [False, True])
def test_public_sdk_forwards_same_default_to_real_03_and_04_boundary(
        explicit, tmp_path, monkeypatch, recovery_contract):
    from demiflow.execution.action_driver import dataflow
    calls = []
    class AtPhysicalCompiler(Exception):
        pass
    def physical(graph, snapshots, splits, **options):
        run = current_run()
        assert type(run.execution) is ExecutionConfig
        assert options['execution'] is run.execution
        assert options['node_groups'] is run.execution.node_groups
        assert run.default_executor is None or run.default_executor.execution_config is run.execution
        assert run.journal.recovery_identity()['execution'] == run.execution.durable_value()
        assert snapshots and splits and graph.nodes
        calls.append(run)
        raise AtPhysicalCompiler('test boundary before physical admission')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', physical)
    with pytest.raises(AtPhysicalCompiler), (RunContext.start(tmp_path / 'run') if explicit else nullcontext()):
        data.range(2).take(20)
    assert len(calls) == 1 and not calls[0].active


@pytest.mark.parametrize('explicit', [False, True])
def test_resume_uses_saved_default_and_rejects_changed_computation(tmp_path, recovery_contract, explicit):
    class Interrupted(Exception):
        pass
    with pytest.raises(Interrupted), RunContext.start(tmp_path / 'run') as original:
        saved = original.journal.recovery_identity()
        with original.action({'kind': 'run'}) as action:
            action.complete({'done': True})
        raise Interrupted()
    with pytest.raises(RecoveryContractError, match='configuration changed'):
        with RunContext.resume(original.ref, execution=ExecutionConfig(partitions=2)):
            pytest.fail('changed settings reached the action gate')
    assert original.journal.recovery_identity() == saved
    with RunContext.resume(original.ref, execution=ExecutionConfig() if explicit else None) as resumed:
        assert resumed.execution.durable_value() == saved['execution']
        assert resumed.default_executor.execution_config is resumed.execution
        with resumed.action({'kind': 'run'}) as action:
            assert action.replaying and action.record['result'] == {'done': True}
        assert resumed.journal.recovery_identity() == saved


def parent(tmp_path, *, memory=128 << 20, control=8 << 20):
    return dict(schema='demiflow.allocation_envelope.v2', allocation_id='parent',
        spec_hash='a' * 64, cpu_millis=1000, memory_bytes=memory, scratch_bytes=0,
        resource_directory=str(tmp_path / 'capacity'),
        control_reserved=None if control is None else dict(cpu_millis=1000, memory_bytes=control, scratch_bytes=0))


@pytest.mark.parametrize('kind', ['parent-control', 'parent-resident', 'run-control', 'run-resident', 'execution-memory'])
def test_rebind_rejects_before_partitioner_and_keeps_every_original_hold(
        kind, tmp_path, monkeypatch, recovery_contract):
    from demiflow.execution.scheduler import driver_control
    limits, execution, envelope = {}, None, None
    if kind == 'parent-control':
        envelope = parent(tmp_path)
    elif kind == 'parent-resident':
        envelope = parent(tmp_path, memory=64 << 20, control=None)
    elif kind == 'run-control':
        limits = {'max_control_bytes': 8 << 20}
    elif kind == 'run-resident':
        limits = {'memory_bytes': 64 << 20}
    else:
        execution = ExecutionConfig(memory_bytes=64 << 20)
    with (allocation_envelope(envelope) if envelope is not None else nullcontext()):
        with RunContext.start(tmp_path / 'run', limits=limits, execution=execution) as run:
            budget = run._driver_control_budget
            optional = budget.acquire(('original-diagnostic',), 128, lane='optional')
            live = budget.acquire(('original-live',), 128)
            capacities, usage = dict(budget.capacities), dict(budget.usage())
            prepare = driver_control.prepare_control_budget
            def forbidden(*args, **kwargs):
                pytest.fail('an over-ceiling request reached account mutation')
            monkeypatch.setattr(driver_control, 'prepare_control_budget', forbidden)
            try:
                # Neither fresh ambient grants nor a mutable limits view may
                # enlarge the original binding captured at run admission.
                run.limits = {**run.limits, 'memory_bytes': 1 << 40, 'max_control_bytes': 1 << 40}
                with allocation_envelope(parent(tmp_path, memory=1 << 40, control=1 << 39)):
                    for capacity, operation in ((32 << 20, 0), (9 << 20, 1 << 20)):
                        # A genuine C+O extension is legal for run-only bounds;
                        # use an excess above their 8 MiB C in that case.
                        if kind != 'parent-control' and operation:
                            capacity += 1
                        with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
                            bind_run_control(run, capacity_bytes=capacity, raw_window_bytes=0,
                                             operation_bytes=operation)
                assert run._driver_control_budget is budget
                assert budget.capacities == capacities and budget.usage() == usage
                assert not optional.released and not live.released
            finally:
                live.release()
                monkeypatch.setattr(driver_control, 'prepare_control_budget', prepare)
            options = dict(capacity_bytes=8 << 20, raw_window_bytes=0)
            assert bind_run_control(run, **options) is budget
            assert not optional.released
            assert bind_run_control(run, **options) is budget
            optional.release()


def test_serial_operation_bytes_share_original_resident_and_parent_total(tmp_path, recovery_contract):
    # C is constrained by the original run; O is additional only within both
    # the resident ceiling and the parent's total control reservation.
    with allocation_envelope(parent(tmp_path, control=10 << 20)):
        with RunContext.start(tmp_path / 'run', limits={'max_control_bytes': 8 << 20}) as run:
            budget = run._driver_control_budget
            for operation in (1 << 20, 2 << 20):
                capacity = control_base_capacity(run._run_control_bounds, operation_bytes=operation)
                assert bind_run_control(run, capacity_bytes=capacity, raw_window_bytes=0,
                    operation_bytes=operation) is budget
            before = dict(budget.capacities)
            with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
                bind_run_control(run, capacity_bytes=(10 << 20) + 1, raw_window_bytes=0,
                                 operation_bytes=(2 << 20) + 1)
            with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
                bind_run_control(run, capacity_bytes=128 << 20, raw_window_bytes=0,
                                 operation_bytes=256 << 20)
            assert budget.capacities == before


def test_legacy_missing_execution_stays_absent_and_confirmed_result_is_readable(tmp_path, recovery_contract):
    from demiflow.planning.dataflow_policy import execution_limits
    directory = tmp_path / 'legacy'
    directory.mkdir()
    journal = RunJournal(directory)
    original = dict(format=1, stream_protocol='aligned-barrier-v2', run_id='legacy-run',
        entry_identity=None, limits=execution_limits(), platform_revision='historical',
        started_at=time.time(), limits_explicit=[])
    # Construct a genuine preconfiguration journal at birth, never edit an
    # existing seal or change a historical recovery identity after publication.
    journal.initialize(original, attempts=True)
    journal.transition({None}, 'prepared')
    descriptor = run_context._open_runtime_lease(directory)
    try:
        journal.claim_execution(original, 'legacy-fence')
    finally:
        os.close(descriptor)
    journal.transition({'prepared'}, 'failed')
    reference = RunRef(str(directory), original['run_id'])
    with RunContext.resume(reference) as run:
        assert run.execution is None
        with run.action({'kind': 'run'}) as action:
            action.complete({'done': True})
    before = journal.path.read_bytes()
    assert journal.recovery_identity() == original
    assert journal.execution_action('action-1')['result'] == {'done': True}
    assert journal.path.read_bytes() == before
    configuration = dict(original)
    fresh = RunContext(directory)
    assert fresh._bind_execution_configuration(configuration, existing=True) is None
    assert fresh.execution is None and configuration == original
    explicit_default = RunContext(directory, execution=ExecutionConfig())
    assert explicit_default._bind_execution_configuration(configuration, existing=True) is None
    assert explicit_default.execution is None and configuration == original
    with pytest.raises(RecoveryContractError, match='configuration changed'):
        changed = RunContext(directory, execution=ExecutionConfig(partitions=2))
        changed._bind_execution_configuration(configuration, existing=True)
    assert configuration == original
