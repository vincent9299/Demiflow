"""Original owner queries compose exact local unit windows before admission."""
from dataclasses import replace

from demiflow import data
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.compiler_support.capabilities import (
    operator_checkpoint_unit_limits, operator_checkpoint_stage_memory,
    operator_checkpoint_verification_memory,
)
from _operator_ledger_fixture import prepared
import pytest


def test_compile_proofs_reuse_only_unchanged_layout_facts(tmp_path, monkeypatch):
    from demiflow.execution.worker import operator_plan
    from demiflow.execution.sources import chunk_metadata
    with prepared(tmp_path, data.range(3).select_columns(['id'])) as (execution, _):
        physical, graph = execution._physical, execution._graph
        def query(rows, revision, bounds=physical.bounds):
            return operator_checkpoint_unit_limits(graph, stages=physical.stages,
                exchanges=physical.exchanges, sources=physical.sources, splits=physical.splits,
                policy=physical.policy, bounds=bounds, output_rows=rows, progress_revision=revision)
        changed_bounds = replace(physical.bounds, max_control_bytes=physical.bounds.max_control_bytes + 128)
        cases = [(1, 4, physical.bounds), (3, 4, physical.bounds),
                 (3, 2, physical.bounds), (3, 2, changed_bounds)]
        expected = [query(*case) for case in cases]
        assert all(value is not None for value in expected)
        counts = dict(wire=0, source=0, demand=0)
        def counted(key, callback):
            def invoke(*args, **kwargs):
                counts[key] += 1
                return callback(*args, **kwargs)
            return invoke
        monkeypatch.setattr(operator_plan, 'encode_wire', counted('wire', operator_plan.encode_wire))
        monkeypatch.setattr(operator_plan, '_demand_limits', counted('demand', operator_plan._demand_limits))
        monkeypatch.setattr(chunk_metadata, 'source_chunk_metadata_bounds',
            counted('source', chunk_metadata.source_chunk_metadata_bounds))
        with operator_plan.compilation_budget_proofs():
            assert query(*cases[0]) == expected[0]
            first = dict(counts)
            assert min(first.values()) > 0
            assert query(*cases[1]) == expected[1] and counts == first
            assert query(*cases[2]) == expected[2]
            assert counts['wire'] > first['wire'] and counts['source'] == first['source']
            assert counts['demand'] > first['demand']
            third = dict(counts)
            assert query(*cases[3]) == expected[3]
            assert all(counts[key] > third[key] for key in counts)
        before = dict(counts)
        assert query(*cases[3]) == expected[3]
        assert all(counts[key] > before[key] for key in counts)


def test_concurrent_row_proof_reserves_pending_calls_without_admitting_shared_owners(tmp_path):
    from demiflow.execution.kernels.operator_image_budget import operator_image_memory
    with prepared(tmp_path, data.range(3).map(lambda row: row, concurrency=3, node_concurrency=3)) as (execution, _):
        spec = next(node.kernel for node in execution._graph.nodes if node.kind == 'transform')
        def query(spec=spec):
            return operator_image_memory(spec, occurrence_id='row', partition_id='p0',
                bounds=execution._bounds, record_bytes=4096, record_memory_bytes=8192)
        proved = query()
        assert proved is not None and proved.pending_inputs == 4
        assert proved.image_bytes < 8192
        for change in ({'callable_scope': 'worker'},
                       {'shared_actor': {'owner': 'row', 'members': ['row', 'other'], 'state_owner': 'other'}},
                       {'task_batch_rows': 4}):
            assert query(replace(spec, configuration={**thaw_json(spec.configuration), **change})) is None


def test_owner_limits_include_terminal_forest_fused_handoff_and_original_input_tokens(tmp_path):
    with prepared(tmp_path, data.range(3).select_columns(['id'])) as (execution, _):
        graph, physical = execution._graph, execution._physical
        def query(graph=graph, policy=physical.policy):
            return operator_checkpoint_unit_limits(graph, stages=physical.stages,
                exchanges=physical.exchanges, sources=physical.sources, splits=physical.splits,
                policy=policy, bounds=physical.bounds, output_rows=4)
        limits = query()
        assert set(limits) == {node.occurrence_id for node in graph.nodes}
        assert limits == query(policy=replace(physical.policy, checkpoint_rows=99999, checkpoint_interval_ms=1))
        terminal = next(node for node in graph.nodes if node.kind == 'terminal')
        source = next(node for node in graph.nodes if node.kind == 'source')
        kernel = next(node for node in graph.nodes if node.kind == 'transform')
        assert limits[terminal.occurrence_id]['image_bytes'] == 0
        assert limits[terminal.occurrence_id]['capture_bytes'] > physical.bounds.max_state_bytes
        assert limits[terminal.occurrence_id]['output_bytes'] == 4096
        assert limits[source.occurrence_id]['handoff_bytes'] > 4 * physical.bounds.max_row_bytes
        assert limits[source.occurrence_id]['source_window_bytes'] > 0
        assert 0 < limits[kernel.occurrence_id]['image_bytes'] < 8192
        stage = operator_checkpoint_stage_memory(list(limits.values()))
        driver = operator_checkpoint_verification_memory(limits, bounds=physical.bounds)
        assert sum(stage.values()) + driver < physical.bounds.max_resident_bytes
        # This is a passive declaration, not a newly granted SDK plan.
        assert physical.operator_checkpoint is None
        opaque = replace(kernel, kernel=replace(kernel.kernel,
            configuration={**thaw_json(kernel.kernel.configuration), 'callable_scope': 'worker'}))
        assert query(graph=replace(graph, nodes=tuple(opaque if node == kernel else node for node in graph.nodes))) is None


def test_worker_state_proof_counts_all_original_instance_copies(tmp_path):
    from operator_checkpoint_state_fixture import WorkerTotal
    from demiflow.execution.kernels.operator_image_budget import operator_image_memory
    with prepared(tmp_path, data.range(3).map(WorkerTotal, callable_scope='worker',
            concurrency=2, node_concurrency=2)) as (execution, _):
        spec = next(node.kernel for node in execution._graph.nodes if node.kind == 'transform')
        def query(bounds):
            return operator_image_memory(spec, occurrence_id='row', partition_id='p0',
                bounds=bounds, record_bytes=4096, record_memory_bytes=8192)
        proved = query(execution._bounds)
        assert proved is not None and proved.pending_inputs == 3
        assert proved.image_bytes == execution._bounds.max_state_bytes
        assert proved.workspace_bytes >= 2 * 64 * proved.image_bytes
        assert query(replace(execution._bounds, max_resident_bytes=proved.workspace_bytes - 1)) is None


def test_independent_compilation_admits_real_worker_driver_and_storage_proofs(tmp_path):
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest, encode_wire, decode_wire
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    with prepared(tmp_path, data.range(3).select_columns(['id'])) as (execution, _):
        original, graph = execution._physical, execution._graph
        def compile(policy=original.policy):
            return compile_operator_checkpoint_dataflow(graph, original.sources, original.splits,
                execution=execution._action.context.execution, policy=policy,
                hosts=execution._services.hosts, bounds=original.bounds, constants_ref=original.constants_ref)
        plan = compile()
        assert plan.operator_checkpoint and plan.control_layout and plan.physical_compositions
        assert plan.schema == 'demiflow.physical_dataflow.v9'
        assert plan.operator_checkpoint == compile(replace(original.policy,
            checkpoint_rows=999999, checkpoint_interval_ms=1)).operator_checkpoint
        assert plan.residency.required_spill_bytes == plan.checkpoint_storage_bytes > 0
        assert plan.control_layout['operation_bytes'] >= plan.operator_checkpoint['driver_workspace_bytes'] > 0
        assert plan.plan_id == compute_physical_digest(plan)
        validate_physical_dataflow(graph, plan)
        from demiflow.execution.contracts.operator_checkpoint_spec import PAYLOAD_SCHEMA
        assert plan.operator_checkpoint['schema'] == PAYLOAD_SCHEMA
        assert all(0 < value['limits']['row_payload_bytes'] < plan.bounds.max_row_bytes
                   for value in plan.operator_checkpoint['units'].values())
        assert all(value['restore_bytes'] > 0 for value in plan.operator_checkpoint['stages'].values())
        assert decode_wire(encode_wire(plan, type_name='PhysicalDataflow', bounds=plan.bounds),
            type_name='PhysicalDataflow', bounds=plan.bounds) == plan
        with pytest.raises(DataflowError, match='storage or verification'):
            validate_physical_dataflow(graph, replace(plan, checkpoint_storage_bytes=plan.checkpoint_storage_bytes + 1))
        reduced = thaw_json(plan.operator_checkpoint)
        member = next(iter(reduced['units'].values()))
        member['limits']['restore_metadata_bytes'] -= 1
        reduced['stages'][member['stage_id']]['restore_bytes'] -= 1
        with pytest.raises(DataflowError, match='original owner proofs'):
            validate_physical_dataflow(graph, replace(plan, operator_checkpoint=reduced))
        changed_payload = thaw_json(plan.operator_checkpoint)
        for unit in changed_payload['units'].values():
            unit['limits']['row_payload_bytes'] -= 1
        with pytest.raises(DataflowError, match='original owner proofs'):
            validate_physical_dataflow(graph, replace(plan, operator_checkpoint=changed_payload))
        with pytest.raises(DataflowError, match='driver workspace'):
            validate_physical_dataflow(graph, replace(plan, schema='demiflow.physical_dataflow.v8', control_layout=None))
        # Compilation is passive; the already prepared old action stays old.
        assert execution._physical is original and original.operator_checkpoint is None


def test_infeasible_unfused_join_does_not_repeat_the_same_layout(monkeypatch):
    from demiflow.execution.contracts.dataflow import SourceSnapshot
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.planning import dataflow_finite_fusion, dataflow_place
    from test_module_04_layouts import compiled, dataset

    ds = dataset()
    graph, policy, bounds, _ = compiled(ds.join(ds, on='k'), default_partitions=2)
    snapshots = tuple(SourceSnapshot(source, 'items', {}, True, 'seek', None) for source in graph.sources)
    attempted = []

    def refuse(graph, stages, **kwargs):
        attempted.append(stages)
        raise DataflowError('RESOURCE_INFEASIBLE', 'test refusal')

    monkeypatch.setattr(dataflow_finite_fusion, 'fuse_finite_suffix', lambda graph, stages, **kw: stages)
    monkeypatch.setattr(dataflow_place, 'plan_exchanges', refuse)
    with pytest.raises(DataflowError, match='test refusal'):
        dataflow_place._compile_physical(graph, snapshots, (), policy=policy, bounds=bounds,
            hosts=(), constants_ref=None, _operator_checkpoints=True)
    assert len(attempted) == 1
