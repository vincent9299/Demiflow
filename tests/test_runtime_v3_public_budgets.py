"""Public resource settings must constrain real unified workers before launch."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import json
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_codec import (
    encode_wire, decode_wire, compute_physical_digest,
)
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.dataflow_policy import resolve_runtime_policy


# Current control transport owns three raw/read-ahead slots, seven independent
# reply workspaces, framing, and the existing optional-tail slot. This graph
# family additionally admits a finite 1-MiB metadata window; actual claims
# remain checked by the original ControlBudget. The compiler reserves 1/8 of
# total run memory for these owners. Original data/state windows stay explicit.
from demiflow.execution.contracts.control_memory import SMALL_REPLY_BYTES
from demiflow.execution.scheduler.driver_control import OPTIONAL_TAIL_BYTES
CONTROL_MINIMUM = 3 * (65536 + 4) + 7 * SMALL_REPLY_BYTES + 20 * 1024 + OPTIONAL_TAIL_BYTES
CONTROL_GRAPH_WINDOW = 1 << 20
EXECUTION_BYTES = ((8 * (CONTROL_MINIMUM + CONTROL_GRAPH_WINDOW) + (1 << 20) - 1) // (1 << 20)) * (1 << 20)


def _original_data_windows(memory, *, equal_run=False):
    from demiflow.planning.dataflow_policy import execution_limits
    limits = execution_limits({'memory_bytes': memory} if equal_run else {})
    _, original = resolve_runtime_policy({'memory_bytes': memory}, limits, provider='local')
    return {name: getattr(original, name) for name in ('max_row_bytes', 'max_batch_bytes', 'max_state_bytes')}


@pytest.mark.parametrize('memory', [128 << 10, 1 << 20])
def test_original_tiny_total_cannot_admit_control_before_business(tmp_path, monkeypatch, memory):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    def forbidden(*args, **kwargs):
        raise AssertionError('Original insufficient control budget started business')
    monkeypatch.setattr(DataflowExecution, '_launch_phase', forbidden)
    with pytest.raises(DataflowError, match='Original control reservation'):
        with RunContext.start(tmp_path / 'run'), _local_execution(workers=1, memory_bytes=memory):
            data.range(1).take_all(max_rows=1, max_bytes=4096)


def test_optional_worker_limit_keeps_historical_wire_and_identity():
    from test_runtime_v3_c import _physical
    from demiflow.execution.contracts.dataflow_codec import _identity_project, _canonical_sha
    physical = _physical()
    old_policy = {
        'provider': physical.policy.provider, 'durability': physical.policy.durability,
        'default_partitions': physical.policy.default_partitions,
        'max_replicas': physical.policy.max_replicas, 'fusion': physical.policy.fusion,
        'checkpoint_rows': physical.policy.checkpoint_rows,
        'checkpoint_interval_ms': physical.policy.checkpoint_interval_ms,
        'fairness_quantum_bytes': physical.policy.fairness_quantum_bytes,
        'control_timeout_ms': physical.policy.control_timeout_ms,
        'store_id': physical.policy.store_id, 'required_recovery': physical.policy.required_recovery,
    }
    raw = encode_wire(physical, type_name='PhysicalDataflow', bounds=physical.bounds)
    frame = json.loads(raw)
    assert frame['payload']['policy'] == old_policy
    decoded = decode_wire(raw, type_name='PhysicalDataflow', bounds=physical.bounds)
    assert decoded.policy.max_active_workers is None
    assert encode_wire(decoded, type_name='PhysicalDataflow', bounds=physical.bounds) == raw
    historical_projection = _identity_project(physical)
    historical_projection.pop('plan_id')
    for absent in ('jobs', 'value_edges', 'checkpoint_storage_bytes'):
        historical_projection.pop(absent, None)
    historical_projection['policy'] = old_policy
    assert compute_physical_digest(decoded) == _canonical_sha(['dataflow-physical-v3', historical_projection])
    bounded = replace(physical, policy=replace(physical.policy, max_active_workers=1))
    assert compute_physical_digest(bounded) != compute_physical_digest(physical)
    encoded = encode_wire(bounded, type_name='PhysicalDataflow', bounds=physical.bounds)
    assert decode_wire(encoded, type_name='PhysicalDataflow', bounds=physical.bounds).policy.max_active_workers == 1


def test_memory_option_tightens_defaults_without_erasing_explicit_limits():
    from demiflow.planning.dataflow_policy import execution_limits
    run = execution_limits({'memory_bytes': 512 * 1024})
    policy, limits = resolve_runtime_policy({'memory_bytes': 64 * 1024, 'max_active_workers': 1},
                                           run, provider='local')
    assert policy.max_active_workers == 1
    assert limits.max_resident_bytes == 64 * 1024
    assert limits.max_row_bytes == limits.max_batch_bytes == 16 * 1024
    assert limits.max_state_bytes == run['max_state_bytes']
    for memory in (512 * 1024, 1024 * 1024):
        _, inherited = resolve_runtime_policy({'memory_bytes': memory, 'max_active_workers': 8},
                                             run, provider='local')
        assert inherited.max_resident_bytes == run['memory_bytes']
        assert inherited.max_row_bytes == run['max_row_bytes']
        assert inherited.max_batch_bytes == run['max_batch_bytes']
    _, parallel = resolve_runtime_policy({'memory_bytes': 64 * 1024, 'max_active_workers': 8},
                                         run, provider='local')
    assert parallel == limits
    _, explicit = resolve_runtime_policy({'memory_bytes': 64 * 1024},
        execution_limits({'max_row_bytes': 48 * 1024, 'max_batch_bytes': 48 * 1024}), provider='local',
        explicit_limits=('max_row_bytes', 'max_batch_bytes'))
    assert explicit.max_row_bytes == explicit.max_batch_bytes == 48 * 1024


def _require_separate_stages(monkeypatch):
    # These tests exercise parking/resuming an unchanged sealed plan. Optional
    # pure-kernel fusion can remove the very phase boundary being tested.
    from demiflow.execution.executors import dataflow_api
    from demiflow.execution.scheduler import native_limits as action_limits
    original = action_limits.resolve_runtime_policy
    def resolve(*args, **kwargs):
        policy, bounds = original(*args, **kwargs)
        return replace(policy, fusion=False), bounds
    monkeypatch.setattr(action_limits, 'resolve_runtime_policy', resolve)


@pytest.mark.parametrize('workers', [1, 2])
def test_public_worker_budget_uses_actual_phases_and_native_allocation(tmp_path, monkeypatch, workers):
    from demiflow.execution.hosts.run_state import RunResourceState
    _require_separate_stages(monkeypatch)
    physicals, charges = [], []
    original_prepare = DataflowExecution.prepare
    original_charge = RunResourceState._charged
    def prepare(execution):
        result = original_prepare(execution)
        physicals.append(execution._physical)
        return result
    def charged(state, db, scope):
        result = original_charge(state, db, scope)
        charges.append(dict(result))
        assert result['workers'] <= workers
        return result
    monkeypatch.setattr(DataflowExecution, 'prepare', prepare)
    monkeypatch.setattr(RunResourceState, '_charged', charged)
    original_windows = _original_data_windows(128 << 10)
    with RunContext.start(tmp_path / 'run', limits=original_windows), _local_execution(workers=workers, memory_bytes=EXECUTION_BYTES):
        rows = data.from_items([{'n': n} for n in range(6)]).map(lambda row: {'n': row['n'] + 1}).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert rows == [{'n': n + 1} for n in range(6)]
    physical = physicals[0]
    assert physical.policy.max_active_workers == workers
    assert physical.bounds.max_resident_bytes == EXECUTION_BYTES
    assert {key: getattr(physical.bounds, key) for key in original_windows} == original_windows
    assert all(sum(len(s.partitions) for s in physical.stages if s.stage_id in group) <= workers
               for group in physical.residency.simultaneous_groups)
    assert any(edge.mode == 'durable_incremental' for edge in physical.exchanges)
    assert max(c['workers'] for c in charges) <= workers
    assert max(c['memory_bytes'] for c in charges) <= EXECUTION_BYTES


def test_source_splits_keep_identity_under_replica_ceiling():
    from test_runtime_v3_c import make, bounds, sha
    from demiflow.execution.contracts.dataflow import DataflowGraph
    from demiflow.planning.dataflow_place import partition_stages, _refine_source_partitions
    source_id = sha('source')
    node = replace(make('GraphNode'), occurrence_id=source_id, kind='source',
                   kernel=replace(make('KernelSpec'), state='none', effect='pure', inputs=()))
    graph = DataflowGraph(schema='demiflow.dataflow_graph.v3', action_id='action', dag_id='0' * 64,
                          nodes=(node,), edges=(), terminals=(), sources=(source_id,))
    policy = replace(make('RuntimePolicy'), default_partitions=8, max_replicas=8, max_active_workers=2)
    stages = partition_stages(graph, policy=policy, bounds=bounds())
    splits = tuple(replace(make('SourceSplit'), source_id=source_id, split_id=sha(f'split-{i}')) for i in range(8))
    snapshot = replace(make('SourceSnapshot'), source_id=source_id, finite=True, replay='seek')
    refined = _refine_source_partitions(graph, stages, splits, (snapshot,), policy, bounds())
    assert len(refined[0].partitions) == 8 and refined[0].replica_target == 2
    assert [s.split_id for s in splits] == [sha(f'split-{i}') for i in range(8)]


def _three_stage_dataset():
    return data.from_items([{'n': n} for n in range(8)]).map(lambda row: {'n': row['n'] + 1})


def test_concurrent_profile_must_fit_before_any_upstream_launch(tmp_path, monkeypatch):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    launches = []
    monkeypatch.setattr(DataflowExecution, '_prepare_launch', lambda *args, **kwargs: launches.append(args))
    with pytest.raises(DataflowError, match='resident budget'):
        # Explicit row/batch ceilings: whatever the concurrency, one call needs
        # its input, its output and one waiting row (3 x 32 KiB), more than
        # this run holds after its control reserve.
        with RunContext.start(tmp_path/'run', limits={
                'max_row_bytes': 32 * 1024, 'max_batch_bytes': 32 * 1024}), \
                _local_execution(workers=1, memory_bytes=96 * 1024):
            data.from_items([{'n': 1}]).map(lambda row: row, concurrency=4).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert launches == []


def test_real_source_split_coverage_with_fewer_active_workers(tmp_path, monkeypatch):
    from demiflow.execution.executors import dataflow_api
    from demiflow.execution.scheduler import native_limits as action_limits
    original = action_limits.resolve_runtime_policy
    seen, executions = [], []
    def policy(*args, **kwargs):
        policy, bounds = original(*args, **kwargs)
        return replace(policy, default_partitions=8, max_replicas=8), bounds
    prepare = DataflowExecution.prepare
    def capture(execution):
        result = prepare(execution)
        seen.append(execution._physical)
        executions.append(execution)
        return result
    monkeypatch.setattr(action_limits, 'resolve_runtime_policy', policy)
    monkeypatch.setattr(DataflowExecution, 'prepare', capture)
    with RunContext.start(tmp_path/'run'), _local_execution(workers=2):
        rows = _three_stage_dataset().take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert sorted(row['n'] for row in rows) == list(range(1, 9))
    assert len(seen[0].splits) == len({s.split_id for s in seen[0].splits}) == 8
    source_ids = {s.source_id for s in seen[0].splits}
    source_stages = [s for s in seen[0].stages if set(s.occurrences) & source_ids]
    assert source_stages[0].replica_target <= 2
    assert 1 <= len(source_stages[0].partitions) <= len(seen[0].splits)
    assert seen[0].policy.max_active_workers == 2
    completed = executions[0]._restore_image
    assert completed is not None and completed.cut.final
    assert {cursor.split_id for cursor in completed.source_vector} == {split.split_id for split in seen[0].splits}
    assert all(cursor.end_of_input for cursor in completed.source_vector)


def test_resume_tightens_live_worker_envelope_without_rewriting_sealed_plan(tmp_path, monkeypatch):
    class Interrupted(Exception):
        pass
    _require_separate_stages(monkeypatch)
    # Construct inside each execution context so its actual public worker
    # budget is bound to that attempt, including the tighter resume.
    pipeline = _three_stage_dataset
    seen = []
    def stop(execution, image, **phase):
        assert not image.cut.final
        seen.append(execution._physical)
        raise Interrupted()
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path/'run') as run, _local_execution(workers=2):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_retire_phase', stop)
                pipeline().take_all(max_rows=1_000_000, max_bytes=1024**3)
    frozen = seen[0]
    assert frozen.policy.max_active_workers == 2
    from demiflow.execution.scheduler.placement import DataflowScheduler
    original_place = DataflowScheduler.place_hosts
    def place(scheduler, pending):
        assert scheduler._physical.plan_id == frozen.plan_id
        assert scheduler._physical.policy.max_active_workers == 2
        assert scheduler._policy.max_active_workers == 1
        hosts = original_place(scheduler, pending)
        assert len(hosts) <= 1
        return hosts
    from demiflow.execution.hosts.run_state import RunResourceState
    original_charge = RunResourceState._charged
    resumed_charges = []
    def charged(state, db, scope):
        result = original_charge(state, db, scope)
        resumed_charges.append(dict(result))
        assert result['workers'] <= 1
        return result
    with RunContext.resume(ref), _local_execution(workers=1) as session:
        with monkeypatch.context() as patch:
            patch.setattr(DataflowScheduler, 'place_hosts', place)
            patch.setattr(RunResourceState, '_charged', charged)
            assert pipeline().take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'n': n} for n in range(1, 9)]

        assert resumed_charges and max(charge['workers'] for charge in resumed_charges) == 1
        assert session.stats['rows_output'] == 8


@pytest.mark.parametrize('workers', (1, 8))
def test_public_worker_count_keeps_one_legal_wide_row(tmp_path, workers):
    # 48 KiB of content fits the 1-MiB executor codec, even when up to eight
    # workers are allowed. Only the final physical layout has to be resident.
    value = 'x' * (48 * 1024)
    with RunContext.start(tmp_path / 'run', limits=_original_data_windows(1 << 20)), _local_execution(
            workers=workers, memory_bytes=EXECUTION_BYTES):
        rows = data.from_items([{'value': value}]).map(lambda row: row).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert rows == [{'value': value}]


def test_equal_small_run_and_executor_keep_the_run_row_contract(tmp_path):
    from demiflow.planning.dataflow_policy import execution_limits
    memory = 1024**2
    inherited = execution_limits({'memory_bytes': memory})
    with RunContext.start(tmp_path / 'equal', limits={**_original_data_windows(memory, equal_run=True),
            'memory_bytes': EXECUTION_BYTES}), _local_execution(workers=2, memory_bytes=EXECUTION_BYTES):
        assert data.from_items([{'i': 1}]).map(lambda r: {'i': r['i'] + 1}).take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'i': 2}]
        assert data.range(1).take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'id': 0}]
    _, bounds = resolve_runtime_policy({'memory_bytes': memory, 'max_active_workers': 2},
                                        inherited, provider='local')
    assert bounds.max_row_bytes == inherited['max_row_bytes'] == memory



def test_small_worker_fuses_a_long_map_chain_without_discounting_unreserved_rows(tmp_path):
    def increment(row):
        return {'i': row['i'] + 1}

    memory = 1024**2
    with RunContext.start(tmp_path / 'run', limits={**_original_data_windows(memory, equal_run=True),
            'memory_bytes': EXECUTION_BYTES}), _local_execution(
            workers=2, worker_mode='thread', memory_bytes=EXECUTION_BYTES):
        ds = data.from_items([{'i': 1}])
        for _ in range(16):
            ds = ds.map(increment)
        assert ds.take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'i': 17}]
