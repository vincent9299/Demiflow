"""Compile the actual controlled SDK graph; keep its saver beside live work."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.checkpoint_budget import capture_memory_bound
from demiflow.planning.dataflow_place import validate_physical_dataflow
from test_checkpoint_plan_storage import prepared, pure


def test_controlled_serial_drained_image_has_a_proved_bound_and_additional_worker_grant(tmp_path):
    from demiflow.execution.kernels.operator import kernel_image_bound
    with prepared(tmp_path, data.range(8).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        graph, physical = execution._graph, execution._physical
        stage = physical.stages[0]
        kernel = next(n.kernel for n in graph.nodes if n.kind == 'transform')
        assert kernel_image_bound(kernel, bounds=physical.bounds) == 8192
        assert kernel_image_bound(kernel, bounds=physical.bounds) < physical.bounds.max_state_bytes
        extra = capture_memory_bound(graph, stage, bounds=physical.bounds, splits=physical.splits)
        original = sum((stage.kernel_memory_bytes or {}).get(n.occurrence_id,
            n.kernel.profile.requests['memory_bytes']) for n in graph.nodes)
        assert original < physical.bounds.max_state_bytes  # The original failing 397312-byte business window.
        assert stage.profile.requests['memory_bytes'] >= original + extra.additional_bytes
        assert stage.resident_bytes + physical.residency.control_reserved_bytes <= physical.bounds.max_resident_bytes
        # Sealing an extra P alone cannot authorize the old insufficient RAM.
        omitted = replace(stage, resident_bytes=original,
            work_buffer_bytes=original - stage.instance_resident_bytes,
            profile=replace(stage.profile, requests={**stage.profile.requests, 'memory_bytes': original}))
        with pytest.raises(DataflowError, match='capture/save memory'):
            validate_physical_dataflow(graph, replace(physical, stages=(omitted,)))
        partitions = stage.partitions + ('other',)
        from demiflow.execution.contracts.dataflow import Distribution
        multiple = replace(stage, partitions=partitions, output_distributions={occ:
            Distribution('demiflow.distribution.v1', 'unknown', partitions)
            for occ in stage.occurrences})
        assert capture_memory_bound(graph, multiple, bounds=physical.bounds, splits=physical.splits) is None


def test_fused_checkpoint_counts_frontier_beside_the_full_original_image_limit(tmp_path):
    from demiflow.execution.checkpoint.coordinator import checkpoint_storage_bound
    from demiflow.execution.contracts.dataflow import thaw_json
    with prepared(tmp_path, data.range(8).map(pure)) as (execution, _):
        graph, physical = execution._graph, execution._physical
        target = next(node for node in graph.nodes if node.kind == 'transform')
        opaque = replace(target, kernel=replace(target.kernel,
            configuration={**thaw_json(target.kernel.configuration), 'callable_scope': 'worker'}))
        changed = replace(graph, nodes=tuple(opaque if node == target else node for node in graph.nodes))
        assert checkpoint_storage_bound(changed, physical.stages, bounds=physical.bounds,
            exchanges=physical.exchanges, splits=physical.splits, policy=physical.policy) is None


def test_controlled_serial_sdk_keeps_business_running_during_actual_save(tmp_path, monkeypatch):
    from demiflow.execution.worker import snapshot
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from test_checkpoint_automatic_capture import test_automatic_capture_continues_inside_original_window_while_actual_save_blocks
    captured, claims, budgets = [], [], {}
    original_capture, original_claim = snapshot.capture_snapshot, FrameWorkspace.claim
    def capture(runner, *args, **kwargs):
        bound = capture_memory_bound(runner.e._graph, runner.services.assignment.stages[0],
            bounds=runner.bounds, splits=runner.e._physical.splits)
        assert bound is not None
        budgets[id(runner.e._frame_workspace)] = bound
        handle = original_capture(runner, *args, **kwargs)
        assert handle.retained_bytes <= bound.capture_bytes
        captured.append(handle.retained_bytes)
        return handle
    def claim(workspace, owner, *args, **kwargs):
        result = original_claim(workspace, owner, *args, **kwargs)
        if owner == 'save':
            bound = budgets[id(workspace)]
            assert workspace._save_peak <= bound.save_bytes
            claims.append(workspace._save_peak)
        return result
    monkeypatch.setattr(snapshot, 'capture_snapshot', capture)
    monkeypatch.setattr(FrameWorkspace, 'claim', claim)
    # The real controlled c1 Dataset now goes through automatic 03/13 capture,
    # actual blocked persistence and original ACK, including rolling prefixes.
    test_automatic_capture_continues_inside_original_window_while_actual_save_blocks(tmp_path, monkeypatch)
    assert captured and claims and max(claims) > 0
