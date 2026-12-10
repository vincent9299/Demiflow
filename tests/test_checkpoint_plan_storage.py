"""Sealed P, real SQLite transfers, actual storage and concurrent admission."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pytest

from demiflow import data
from demiflow.errors import ExecutionConflict
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.contracts.local_boundary import checkpoint_logical_unit_id
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.staging import DriverArtifactPort, StagingLease, staging_paths
from demiflow.execution.storage.gc import collect_published_orphans
from test_runtime_v3_real_seams import PreparationOnly
from contextlib import contextmanager
from test_checkpoint_capture_registration import _amounts


@contextmanager
def prepared(tmp_path, dataset, *, admit_plan=True, control_bytes=8 << 20, scratch_bytes=128 << 20,
             memory_bytes=None):
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.executors.dataflow_api import make_action_request, declare_action_v3
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.action_driver.services import make_driver_services, admitted_worker_host
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    with pytest.raises(PreparationOnly):
        with RunContext.start(tmp_path / 'run', limits={
                **({} if memory_bytes is None else {'memory_bytes': memory_bytes}),
                'max_scratch_bytes': scratch_bytes,
                'checkpoint_rows': 2,
                'max_state_bytes': 1024**2, 'max_control_bytes': control_bytes,
                'max_row_bytes': 4096, 'max_batch_bytes': 4096}) as run:
            declaration = declare_action_v3(dataset._source, dataset._plan, kind='take_all',
                arguments={'max_rows': 100, 'max_bytes': 1048576}, sink_declaration=None)
            with run.action(declaration):
                request = make_action_request(dataset._executor, dataset._source, dataset._plan,
                                              kind='take_all', arguments={'max_rows': 100, 'max_bytes': 1048576})
                policy, bounds = resolve_runtime_policy({'max_active_workers': 1}, run.limits, provider='local')
                services = make_driver_services(request.action, policy=policy, bounds=bounds,
                    deployment=admitted_worker_host(request).control)
                execution = DataflowExecution(request, services=services)
                try:
                    from contextlib import nullcontext
                    from unittest.mock import patch
                    # Exercise explicit pre-admission failures/races on an actual
                    # sealed plan, before the production driver grants its P.
                    admission = (nullcontext() if admit_plan else
                        patch.object(run.journal, 'reserve_checkpoint_plan', return_value=None))
                    with admission:
                        execution.prepare()
                    yield execution, services
                finally:
                    execution.close()
                raise PreparationOnly()


from runtime_business_rows import pure


def root_for(execution, suffix):
    physical, action = execution._physical, execution._action
    run = action.context
    units = [dict(stage_id=stage.stage_id, partition_id=pid,
        unit_id=checkpoint_logical_unit_id(plan_revision=physical.plan_revision,
                                         stage_id=stage.stage_id, partition_id=pid))
        for stage in physical.stages for pid in stage.partitions]
    return dict(schema='demiflow.checkpoint_storage.v1', run_id=run.ref.run_id,
        action_id=action.action_id, attempt=run.attempt, fence=run.fence,
        cut_id=identity(['plan-cut-test', suffix]), plan_id=physical.plan_id,
        physical_digest=physical.plan_id, plan_revision=physical.plan_revision,
        reserved_bytes=physical.checkpoint_storage_bytes, logical_units=sorted(units, key=lambda v: v['unit_id']))


@pytest.fixture(autouse=True)
def original_global_cut_protocol(monkeypatch):
    # This module tests original cut reservation/transfer histories. Imported
    # preparation helpers do not change the default independent protocol.
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)


@pytest.mark.parametrize('complete_budget', [False, True])
def test_actual_sdk_compilation_seals_positive_p_and_preserves_execution_progress(tmp_path, complete_budget):
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    ds = data.range(4).map(pure, concurrency=1, node_concurrency=1)
    if not complete_budget:
        with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
            with prepared(tmp_path, ds, control_bytes=4 << 20):
                pytest.fail('Original undersized control envelope was admitted')
        return
    with prepared(tmp_path, ds) as (execution, services):
        p = execution._physical
        assert p.schema == 'demiflow.physical_dataflow.v9'
        assert p.checkpoint_storage_bytes > 0
        assert p.residency.required_spill_bytes == p.checkpoint_storage_bytes
        assert any(n.kernel.configuration.get('control_declaration_id') for n in execution._graph.nodes)
        sealed = load_execution_plan(execution._action.context.directory, execution._action.action_id)
        assert sealed['physical'] == p
        with pytest.raises(DataflowError, match='writer bounds'):
            validate_physical_dataflow(execution._graph, replace(p,
                checkpoint_storage_bytes=p.checkpoint_storage_bytes + 1,
                residency=replace(p.residency, required_spill_bytes=p.residency.required_spill_bytes + 1)))


def test_original_small_spill_keeps_completion_without_an_unfunded_async_reserve(tmp_path):
    # The full publication format now exceeds 64 MiB with an 8 MiB control
    # envelope. Compilation must keep ordinary completion, not clip P.
    with prepared(tmp_path, data.range(4).map(pure, concurrency=1, node_concurrency=1),
                  scratch_bytes=64 << 20) as (execution, _):
        assert execution._physical.checkpoint_storage_bytes is None


def test_admitted_storage_lifecycle_authenticates_seal_without_repeating_execution_admission(tmp_path, monkeypatch):
    from demiflow.planning import dataflow_place
    with prepared(tmp_path, data.range(3), admit_plan=False) as (execution, _):
        action, physical = execution._action, execution._physical
        journal, fence = action.context.journal, action.context.fence
        validate, purposes = dataflow_place.validate_physical_dataflow, []
        def observed(*args, **kwargs):
            purposes.append(kwargs.get('purpose', 'execute'))
            return validate(*args, **kwargs)
        monkeypatch.setattr(dataflow_place, 'validate_physical_dataflow', observed)
        journal.reserve_checkpoint_plan(fence, action.action_id, physical_digest=physical.plan_id)
        assert purposes == ['execute']
        purposes.clear()
        assert journal.checkpoint_plan_capacity(action.action_id, physical_digest=physical.plan_id) > 0
        assert journal.ensure_checkpoint_plan_capacity(fence, action.action_id, physical_digest=physical.plan_id)
        root = root_for(execution, 'authenticated-bookkeeping')
        with pytest.raises(DataflowError, match='sealed P and plan'):
            journal.register_checkpoint_storage(fence, binding=dict(root, plan_id='f' * 64),
                                                bounds=physical.bounds)
        cut = journal.register_checkpoint_storage(fence, binding=root, bounds=physical.bounds)
        journal.close_checkpoint_storage(fence, cut_key=cut, bounds=physical.bounds)
        assert journal.retire_checkpoint_storage(fence, cut_key=cut, bounds=physical.bounds, contributions={})
        assert purposes and set(purposes) == {'confirmed_results'}


def test_two_actual_cuts_transfer_same_plan_and_refill_only_from_actual_free_space(tmp_path):
    with prepared(tmp_path, data.range(3), admit_plan=False) as (execution, services):
        action, physical, store = execution._action, execution._physical, execution._store
        run, bounds = action.context, physical.bounds
        journal, fence = run.journal, run.fence
        p = physical.checkpoint_storage_bytes
        before = journal.storage_admission_usage()
        root = root_for(execution, 'first')
        with pytest.raises(DataflowError, match='admitted before dispatch'):
            journal.register_checkpoint_storage(fence, binding=root, bounds=bounds)
        key = journal.reserve_checkpoint_plan(fence, action.action_id, physical_digest=physical.plan_id)
        assert journal.reserve_checkpoint_plan(fence, action.action_id, physical_digest=physical.plan_id) == key
        assert journal.storage_admission_usage() == before + p
        assert journal.storage_usage() == before
        cut = journal.register_checkpoint_storage(fence, binding=root, bounds=bounds)
        assert journal.checkpoint_plan_capacity(action.action_id, physical_digest=physical.plan_id) == 0
        view = store.with_journal(DriverArtifactPort(action, bounds=bounds).for_checkpoint(cut))
        ref = view.put(iter((b'original checkpoint bytes',)), max_bytes=256, media_type='application/octet-stream')
        assert journal.storage_admission_usage() == before + p
        assert journal.storage_usage() == before + ref.size_bytes
        assert view.put(iter((b'original checkpoint bytes',)), max_bytes=256, media_type='application/octet-stream') == ref
        journal.close_checkpoint_storage(fence, cut_key=cut, bounds=bounds)
        assert journal.storage_admission_usage() == before + p
        assert journal.checkpoint_plan_capacity(action.action_id, physical_digest=physical.plan_id) == p - ref.size_bytes
        assert journal.retire_checkpoint_storage(fence, cut_key=cut, bounds=bounds, contributions={})
        with pytest.raises(DataflowError, match='replenished'):
            journal.register_checkpoint_storage(fence, binding=root_for(execution, 'second'), bounds=bounds)
        # Occupy the original remaining storage. Plan refill must not promise
        # that a previous material object will be collected in the future.
        occupied = bounds.max_spill_bytes - journal.storage_admission_usage()
        def occupied_chunks():
            block = b'x' * 65536
            for offset in range(0, occupied, len(block)):
                yield block[:min(len(block), occupied - offset)]
        other = store.put(occupied_chunks(), max_bytes=occupied, media_type='application/octet-stream')
        store.retain(other, owner='other-original-owner')
        assert not journal.ensure_checkpoint_plan_capacity(fence, action.action_id, physical_digest=physical.plan_id)
        view.close()
        store.close()
        gc = collect_published_orphans(action, bounds=bounds)
        assert gc['blocked'] is None and gc['removed'] >= 1
        assert not store.inspect(ref)
        assert journal.ensure_checkpoint_plan_capacity(fence, action.action_id, physical_digest=physical.plan_id)
        assert journal.checkpoint_plan_capacity(action.action_id, physical_digest=physical.plan_id) == p
        second = journal.register_checkpoint_storage(fence, binding=root_for(execution, 'second'), bounds=bounds)
        assert journal.storage_admission_usage() == bounds.max_spill_bytes - gc['bytes'] + ref.size_bytes
        assert store.inspect(other)
        journal.close_checkpoint_storage(fence, cut_key=second, bounds=bounds)
        assert journal.retire_checkpoint_storage(fence, cut_key=second, bounds=bounds, contributions={})
        assert journal.checkpoint_plan_capacity(action.action_id, physical_digest=physical.plan_id) == p


def test_original_budget_race_does_not_oversubscribe_plan(tmp_path):
    with prepared(tmp_path, data.range(3), admit_plan=False) as (execution, services):
        action, physical = execution._action, execution._physical
        journal, fence = action.context.journal, action.context.fence
        p, bounds = physical.checkpoint_storage_bytes, physical.bounds
        remaining = bounds.max_spill_bytes - journal.storage_admission_usage()
        barrier = Barrier(2)
        def plan():
            barrier.wait(5)
            try:
                journal.reserve_checkpoint_plan(fence, action.action_id, physical_digest=physical.plan_id)
                return True
            except ExecutionBudgetExceeded:
                return False
        def ordinary():
            barrier.wait(5)
            try:
                journal.reserve_budgets(fence, 'competing-owner',
                    {'artifact_staging_bytes': (remaining - p + 1, bounds.max_spill_bytes)})
                return True
            except ExecutionBudgetExceeded:
                return False
        with ThreadPoolExecutor(2) as pool:
            a, b = pool.submit(plan), pool.submit(ordinary)
            assert sorted((a.result(10), b.result(10))) == [False, True]
        assert journal.storage_admission_usage() <= bounds.max_spill_bytes
        with pytest.raises(ExecutionConflict, match='owner'):
            journal.reserve_checkpoint_plan('wrong-fence', action.action_id, physical_digest=physical.plan_id)


def test_closed_plan_keeps_unknown_writer_charge_until_real_settlement(tmp_path):
    from demiflow.execution.contracts.dataflow import ArtifactCommand
    with prepared(tmp_path, data.range(3)) as (execution, services):
        action, p, store = execution._action, execution._physical, execution._store
        journal, fence = action.context.journal, action.context.fence
        journal.reserve_checkpoint_plan(fence, action.action_id, physical_digest=p.plan_id)
        cut = journal.register_checkpoint_storage(fence, binding=root_for(execution, 'unknown'), bounds=p.bounds)
        port = DriverArtifactPort(action, bounds=p.bounds).for_checkpoint(cut)
        command_id = identity('actual held plan writer')
        owner, pending = staging_paths(store.root, store.store_id, command_id)
        lease = StagingLease.create(owner)
        command = ArtifactCommand(command_id, 'begin_staging', None, store.store_id, 256)
        try:
            assert port.artifact(command).charged_bytes == 256
            before = journal.storage_admission_usage()
            journal.close_checkpoint_storage(fence, cut_key=cut, bounds=p.bounds)
            assert journal.checkpoint_plan_capacity(action.action_id, physical_digest=p.plan_id) == p.checkpoint_storage_bytes - 256
            assert journal.storage_admission_usage() == before
            assert not journal.retire_checkpoint_storage(fence, cut_key=cut, bounds=p.bounds, contributions={})
            assert not journal.ensure_checkpoint_plan_capacity(fence, action.action_id, physical_digest=p.plan_id)
            with pytest.raises(DataflowError, match='closed'):
                port.artifact(replace(command, operation_id=identity('late grow'), kind='grow_staging', owner=command_id, size_bytes=512))
            port.artifact(replace(command, operation_id=identity('actual release'), kind='release_staging', owner=command_id, size_bytes=0))
            assert journal.storage_admission_usage() == before
            assert journal.checkpoint_plan_capacity(action.action_id, physical_digest=p.plan_id) == p.checkpoint_storage_bytes
            assert journal.retire_checkpoint_storage(fence, cut_key=cut, bounds=p.bounds, contributions={})
        finally:
            pending.unlink(missing_ok=True)
            lease.remove()
            lease.close()


def test_unknown_target_and_cross_work_memory_have_no_passive_p(tmp_path):
    from demiflow.execution.checkpoint.coordinator import checkpoint_storage_bound
    from demiflow.execution.outputs.sinks import publication_storage_bound
    with prepared(tmp_path, data.range(3)) as (execution, services):
        graph, p = execution._graph, execution._physical
        terminal = next(n for n in graph.nodes if n.kind == 'terminal')
        unknown = replace(graph, nodes=tuple(replace(n, kernel=replace(n.kernel, kind='write_datasink', configuration={}))
                         if n is terminal else n for n in graph.nodes))
        assert publication_storage_bound(unknown, p.stages, bounds=p.bounds) is None
        assert checkpoint_storage_bound(unknown, p.stages, bounds=p.bounds, exchanges=p.exchanges) is None
        external = replace(p.exchanges[0], consumer_partitions=('another-work',),
                           distribution=replace(p.exchanges[0].distribution, partitions=('another-work',)))
        assert checkpoint_storage_bound(graph, p.stages, bounds=p.bounds, exchanges=(external,)) is None
