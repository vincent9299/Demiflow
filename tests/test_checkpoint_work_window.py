"""One sealed SDK graph drives both passive limits and Worker admission."""
from contextlib import contextmanager
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.worker.checkpoint_budget import checkpoint_work_windows


def identity_row(row):
    return row


@contextmanager
def prepared(tmp_path, dataset, *, limits=None, options=None):
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.executors.dataflow_api import make_action_request, declare_action_v3
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.action_driver.services import make_driver_services, admitted_worker_host
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from test_runtime_v3_real_seams import PreparationOnly
    with pytest.raises(PreparationOnly):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 2,
                'max_scratch_bytes': 64 * 1024**2, 'max_state_bytes': 1024**2,
                'max_control_bytes': 1024**2, 'max_row_bytes': 4096, 'max_batch_bytes': 4096,
                **(limits or {})}) as run:
            declaration = declare_action_v3(dataset._source, dataset._plan, kind='take_all',
                arguments={'max_rows': 100, 'max_bytes': 1048576}, sink_declaration=None)
            with run.action(declaration):
                request = make_action_request(dataset._executor, dataset._source, dataset._plan,
                    kind='take_all', arguments={'max_rows': 100, 'max_bytes': 1048576})
                policy, bounds = resolve_runtime_policy({'fusion': False, 'max_active_workers': 8, **(options or {})},
                    run.limits, provider='local')
                services = make_driver_services(request.action, policy=policy, bounds=bounds,
                        deployment=admitted_worker_host(request).control)
                execution = DataflowExecution(request, services=services)
                try:
                    execution.prepare()
                    yield execution
                finally:
                    execution.close()
                raise PreparationOnly()


def query(execution, **changes):
    p = execution._physical
    args = dict(exchanges=p.exchanges, sources=p.sources, splits=p.splits, policy=p.policy, bounds=p.bounds)
    args.update(changes)
    return checkpoint_work_windows(execution._graph, p.stages, **args)


@pytest.mark.parametrize('controlled', [False, True])
def test_real_unfused_scalar_plan_has_independent_business_and_ingress(tmp_path, controlled):
    options = dict(concurrency=1, node_concurrency=1) if controlled else {}
    with prepared(tmp_path, data.range(16).map(identity_row, **options)) as execution:
        p = execution._physical
        assert len(p.stages) > 1
        assert p.checkpoint_storage_bytes is not None and p.checkpoint_storage_bytes > 0
        windows = query(execution)
        assert windows is not None and set(windows) == {stage.stage_id for stage in p.stages}
        assert all(window.admission_units == 4 for window in windows.values())
        terminals = {n.occurrence_id for n in execution._graph.nodes if n.kind == 'terminal'}
        for stage in p.stages:
            window = windows[stage.stage_id]
            assert set(window.entries)
            for entry in window.entries.values():
                assert entry.input_rows == 1
                for output in entry.outputs:
                    assert output.rows == output.deliveries == 1
                    assert output.payload_bytes == p.bounds.max_row_bytes
            if set(stage.occurrences) & terminals:
                assert all(not entry.outputs for entry in window.entries.values())
            for ingress in window.ingress.values():
                assert ingress.rows == 8  # Old ACK + current upstream window; never reset by ACK.
                assert ingress.body_bytes > ingress.payload_bytes
                assert ingress.descriptor_limit == ingress.rows
        # A resource grant is not a source of a larger hard window.
        altered = tuple(replace(stage, resident_bytes=stage.resident_bytes * 2,
            work_buffer_bytes=stage.resident_bytes * 2 - stage.instance_resident_bytes) for stage in p.stages)
        assert checkpoint_work_windows(execution._graph, altered, exchanges=p.exchanges,
            sources=p.sources, splits=p.splits, policy=p.policy, bounds=p.bounds) == windows


def test_sealed_multiworker_proof_rejects_missing_memory_or_global_state(tmp_path):
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.worker.checkpoint_budget import work_snapshot_bounds
    from demiflow.execution.checkpoint.coordinator import checkpoint_storage_bound
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with prepared(tmp_path, data.range(16).map(identity_row)) as execution:
        graph, p = execution._graph, execution._physical
        args = dict(exchanges=p.exchanges, sources=p.sources, splits=p.splits, policy=p.policy, bounds=p.bounds)
        proof = work_snapshot_bounds(graph, p.stages, **args)
        assert proof and sum(value.state_bytes for value in proof.values()) <= p.bounds.max_state_bytes
        assert p.checkpoint_storage_bytes == checkpoint_storage_bound(graph, p.stages, **args)
        stage = p.stages[1]
        omitted = replace(stage, resident_bytes=stage.instance_resident_bytes + 1, work_buffer_bytes=1,
            profile=replace(stage.profile, requests={**stage.profile.requests,
                'memory_bytes': stage.instance_resident_bytes + 1}))
        with pytest.raises(DataflowError, match='capture/save memory'):
            validate_physical_dataflow(graph, replace(p, stages=tuple(
                omitted if value.stage_id == stage.stage_id else value for value in p.stages)))
        # An unknown stateful image has the full original state ceiling. Its
        # frontier and other works cannot be silently clipped into that sum.
        target = next(node for node in graph.nodes if node.kind == 'transform')
        changed = replace(target, kernel=replace(target.kernel,
            configuration={**thaw_json(target.kernel.configuration), 'callable_scope': 'worker'}))
        unknown = replace(graph, nodes=tuple(changed if node == target else node for node in graph.nodes))
        assert checkpoint_storage_bound(unknown, p.stages, **args) is None
        # P is not available for a natural completion's ordinary first put.
        with pytest.raises(DataflowError, match='writer bounds'):
            validate_physical_dataflow(graph, replace(p,
                bounds=replace(p.bounds, max_spill_bytes=p.residency.required_spill_bytes)))


def test_unknown_whole_generator_is_not_admitted_as_one_scalar_row(tmp_path):
    def expand(row):
        yield row
        yield row
    with prepared(tmp_path, data.range(4).flat_map(expand)) as execution:
        assert query(execution) is None


def test_generator_window_reserves_complete_output_before_first_yield(tmp_path):
    def expand(row):
        yield row
    with prepared(tmp_path, data.range(4).flat_map(expand),
                  limits={'max_output_rows': 32, 'max_row_bytes': 512}) as execution:
        p = execution._physical
        assert p.checkpoint_storage_bytes
        windows = query(execution)
        node = next(node for node in execution._graph.nodes if node.kernel.kind == 'FlatMapOp')
        stage = next(stage for stage in p.stages if node.occurrence_id in stage.occurrences)
        window = windows[stage.stage_id]
        assert window.admission_units == 2  # 64 physical deliveries / all 32 yields.
        bound, = window.entries.values()
        output, = bound.outputs
        assert output.rows == output.deliveries == 32
        assert output.payload_bytes == node.kernel.output_bound_bytes
        # An indivisible callback larger than the real outbox has no local
        # proof. Neither its first result nor a live grant makes it fit.
        assert query(execution, bounds=replace(p.bounds, max_output_rows=65)) is None


def test_terminal_deliveries_use_same_whole_entry_vector(tmp_path):
    with prepared(tmp_path, data.range(4).map(identity_row)) as execution:
        terminal = next(node for node in execution._graph.nodes if node.kind == 'terminal')
        stage = next(stage for stage in execution._physical.stages if terminal.occurrence_id in stage.occurrences)
        bound, = query(execution)[stage.stage_id].entries.values()
        assert not bound.outputs and bound.terminal_rows == 1
        assert bound.terminal_payload_bytes == execution._physical.bounds.max_row_bytes


def test_real_partition_writers_divide_window_and_sum_global_snapshot_bytes(tmp_path):
    from demiflow.execution.worker.checkpoint_budget import work_snapshot_bounds
    from demiflow.execution.checkpoint.coordinator import checkpoint_storage_bound
    from demiflow.execution.exchange.streams import exchange_stream_producers
    with prepared(tmp_path, data.range(32).select_columns(['id']), options={'default_partitions': 2}) as execution:
        graph, p = execution._graph, execution._physical
        assert sum(len(stage.partitions) > 1 for stage in p.stages) >= 2
        assert p.checkpoint_storage_bytes
        windows = query(execution)
        owners = {occ: stage for stage in p.stages for occ in stage.occurrences}
        edges = {edge.edge_id: edge for edge in graph.edges}
        for stage in p.stages:
            assert windows[stage.stage_id].admission_units * len(stage.partitions) <= 2 * p.policy.checkpoint_rows
            for edge_id, ingress in windows[stage.stage_id].ingress.items():
                producer = owners[edges[edge_id].producer]
                spec = next(value for value in p.exchanges if value.edge_id == edge_id)
                assert ingress.rows == 2 * windows[producer.stage_id].admission_units * max(
                    len(exchange_stream_producers(spec, partition)) for partition in stage.partitions)
        args = dict(exchanges=p.exchanges, sources=p.sources, splits=p.splits, policy=p.policy, bounds=p.bounds)
        proof = work_snapshot_bounds(graph, p.stages, **args)
        total = sum(proof[stage.stage_id].state_bytes * len(stage.partitions) for stage in p.stages)
        assert total <= p.bounds.max_state_bytes
        assert total > sum(value.state_bytes for value in proof.values())
        assert checkpoint_storage_bound(graph, p.stages, **{**args,
            'bounds': replace(p.bounds, max_state_bytes=total - 1)}) is None
        # A smaller trigger still divides the stage window among its two
        # logical owners; no per-worker minimum expands that total.
        smaller = query(execution, policy=replace(p.policy, checkpoint_rows=1))
        assert smaller is not None
        assert all(smaller[stage.stage_id].admission_units * len(stage.partitions) <= 2
                   for stage in p.stages)


def test_capture_cohort_uses_actual_partition_members_not_memory_or_worker_grants(tmp_path):
    from demiflow.execution.worker.checkpoint_budget import checkpoint_capture_cohort
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with prepared(tmp_path, data.range(32).select_columns(['id']),
                  options={'default_partitions': 2, 'durability': 'durable'},
                  limits={'max_row_bytes': 512}) as execution:
        graph, physical = execution._graph, execution._physical
        assert physical.checkpoint_storage_bytes
        members = tuple(sorted(p for stage in physical.stages for p in stage.partitions))
        assert checkpoint_capture_cohort(graph, physical, members) == members
        assert checkpoint_capture_cohort(graph, physical, members[:-1]) == members[:-1]
        assert checkpoint_capture_cohort(graph, physical, reversed(members)) == members
        with pytest.raises(DataflowError, match='duplicate'):
            checkpoint_capture_cohort(graph, physical, (*members, members[0]))
        assert checkpoint_capture_cohort(graph, physical, ()) == ()
        with pytest.raises(DataflowError, match='unsealed'):
            checkpoint_capture_cohort(graph, physical, (*members, 'foreign-partition'))
        # A resource declaration cannot add an absent receiver. Membership
        # grants neither its material nor gap coverage.
        larger = replace(physical, bounds=replace(physical.bounds,
                         max_resident_bytes=physical.bounds.max_resident_bytes * 4))
        assert checkpoint_capture_cohort(graph, larger, members[:-1]) == members[:-1]
        assert members[-1] not in checkpoint_capture_cohort(graph, larger, members[:-1])
