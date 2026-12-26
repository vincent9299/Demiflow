"""Closed source/adapter facts reduce reservation without changing row limits."""
from dataclasses import replace
import json

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.contracts.operator_checkpoint_spec import EXPANSION_SCHEMA, PAYLOAD_SCHEMA
from demiflow.execution.worker.checkpoint_budget import checkpoint_closed_payload_bound
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability
from test_runtime_v3_d import make_record
from test_checkpoint_plan_storage import prepared


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_default_budget_runs_closed_source_projection_without_smaller_runtime_limits(
        tmp_path, monkeypatch, operator_store_capability, mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(
            workers=1, partitions=1, worker_mode=mode)) as run:
        original = dict(run.limits)
        assert original['memory_bytes'] == 256 << 20
        assert data.range(2).select_columns(['id']).take_all(
            max_rows=4, max_bytes=original['memory_bytes']) == [{'id': 0}, {'id': 1}]
        plan = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        assert dict(run.limits) == original
        assert plan.bounds.max_row_bytes == original['max_row_bytes'] == 16 << 20
        assert plan.operator_checkpoint['schema'] == PAYLOAD_SCHEMA
        assert all(0 < unit['limits']['row_payload_bytes'] < 128
                   for unit in plan.operator_checkpoint['units'].values())


def test_unknown_source_or_transform_does_not_inherit_closed_payload_proof(tmp_path):
    with prepared(tmp_path, data.range(3).select_columns(['id'])) as (execution, _):
        graph, physical = execution._graph, execution._physical
        assert checkpoint_closed_payload_bound(graph, sources=physical.sources, bounds=physical.bounds) == 42
        changed = tuple(replace(node, kernel=replace(node.kernel, kind='MapOp', configuration={}))
                        if node.kernel.kind == 'SelectColumnsOp' else node for node in graph.nodes)
        assert checkpoint_closed_payload_bound(replace(graph, nodes=changed),
            sources=physical.sources, bounds=physical.bounds) is None
        assert checkpoint_closed_payload_bound(graph,
            sources=tuple(replace(source, kind='file') for source in physical.sources), bounds=physical.bounds) is None


def test_original_v4_plan_revalidates_with_its_original_arithmetic(tmp_path, monkeypatch):
    from demiflow.execution.compiler_support import capabilities
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    with prepared(tmp_path, data.range(3).select_columns(['id'])) as (execution, _):
        graph, old = execution._graph, execution._physical
        query = capabilities.operator_checkpoint_unit_limits
        def legacy(*args, **kwargs):
            kwargs['payload_proof'] = False
            return query(*args, **kwargs)
        with monkeypatch.context() as patches:
            patches.setattr(capabilities, 'operator_checkpoint_unit_limits', legacy)
            original = compile_operator_checkpoint_dataflow(graph, old.sources, old.splits,
                execution=execution._action.context.execution, policy=old.policy, hosts=execution._services.hosts,
                bounds=old.bounds, constants_ref=old.constants_ref)
        assert original.operator_checkpoint['schema'] == EXPANSION_SCHEMA
        assert all('row_payload_bytes' not in unit['limits'] for unit in original.operator_checkpoint['units'].values())
        validate_physical_dataflow(graph, original)


def test_scalar_forest_bound_covers_real_capture_and_metadata_without_native_alias_discounts(tmp_path):
    from demiflow.execution.storage.segments import RecordBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks, scalar_forest_capture_bound
    from demiflow.execution.contracts.record_codec import encode_frame
    with prepared(tmp_path, data.range(3)) as (execution, _):
        bounds = execution._bounds
        blocks = RecordBlocks(execution._store, bounds, 'p', check_stop=lambda: None, partitioned=False)
        blocks.retain_columns(['雪'*30, '\n"\\'])
        capture = None
        try:
            for index in range(17):
                record = make_record(index, {'雪'*30: index, '\n"\\': 'value'}, bounds)
                blocks.append(record, encode_frame(record, bounds))
                if index % 3 == 0:
                    blocks.flush()
            columns = list(blocks.columns or ())
            raw = json.dumps(columns, ensure_ascii=False, separators=(',', ':')).encode()
            bound = scalar_forest_capture_bound(bounds=bounds, partitions=1,
                columns_bytes=len(raw), columns_nodes=len(columns)+1)
            capture = capture_record_blocks(blocks, bounds=bounds)
            assert not capture.native
            assert capture.retained_bytes <= bound
            assert capture._resident_values()[1] <= bound
        finally:
            if capture is not None:
                capture.close()
            blocks.close()


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_default_budget_cold_restore_uses_the_original_closed_forest_proof(
        tmp_path, monkeypatch, operator_store_capability, mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    original = dataflow.DataflowExecution._pump_once
    selected = []
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        if any(head['inputs'] and head['completion'] is None for head in heads):
            selected.extend(heads)
            raise RuntimeError('interrupt closed forest')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    config = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    def pipeline():
        # Exceed the largest original 64-row coalescing window. A tiny
        # finished action need not produce a non-final consumer checkpoint.
        return data.range(257).select_columns(['id'])
    with pytest.raises(RuntimeError, match='interrupt closed forest'):
        with RunContext.start(tmp_path/'run', execution=config,
                limits={'checkpoint_unconfirmed_rows': 4}) as run:
            reference = run.ref
            pipeline().take_all(max_rows=300, max_bytes=1 << 20)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(15)
        assert not finalizer.is_alive()
    assert selected and run._lease is None
    def forbidden(*args, **kwargs):
        raise AssertionError('Cold restore must use the original independent plan')
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=config):
        assert pipeline().take_all(max_rows=300, max_bytes=1 << 20) == [
            {'id': index} for index in range(257)]


@pytest.mark.parametrize('name', ['x', 'other_name', '键"\\'])
def test_rename_growth_covers_every_intermediate_key_and_original_proof(tmp_path, name):
    from demiflow.execution.contracts.record_codec import row_bytes
    ds = data.range(9).rename_columns({'id': name}).rename_columns({name: 'z'})
    with prepared(tmp_path, ds) as (execution, _):
        graph, p = execution._graph, execution._physical
        size = checkpoint_closed_payload_bound(graph, sources=p.sources, bounds=p.bounds)
        assert size == max(row_bytes({key: 8}, max_bytes=p.bounds.max_row_bytes) for key in ('id', name, 'z'))
        assert checkpoint_closed_payload_bound(graph, sources=p.sources, bounds=p.bounds, allow_rename=False) is None
        assert checkpoint_closed_payload_bound(graph, sources=p.sources,
            bounds=replace(p.bounds, max_row_bytes=size - 1)) is None
