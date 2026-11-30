"""Compile the actual controlled SDK graph; keep its saver beside live work."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.checkpoint_budget import capture_memory_bound
from demiflow.planning.dataflow_place import validate_physical_dataflow
from test_checkpoint_plan_storage import prepared, pure


def test_controlled_serial_general_image_has_a_real_additional_worker_grant(tmp_path):
    from demiflow.execution.kernels.operator import kernel_image_bound
    with prepared(tmp_path, data.range(8).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        graph, physical = execution._graph, execution._physical
        stage = physical.stages[0]
        kernel = next(n.kernel for n in graph.nodes if n.kind == 'transform')
        assert kernel_image_bound(kernel, bounds=physical.bounds) == physical.bounds.max_state_bytes
        extra = capture_memory_bound(graph, stage, bounds=physical.bounds, splits=physical.splits)
        original = sum((stage.kernel_memory_bytes or {}).get(n.occurrence_id,
            n.kernel.profile.requests['memory_bytes']) for n in graph.nodes)
        assert original < physical.bounds.max_state_bytes  # The original failing 397312-byte business window.
        assert stage.profile.requests['memory_bytes'] >= original + extra.additional_bytes
        assert stage.resident_bytes + physical.residency.control_reserved_bytes <= physical.bounds.max_resident_bytes
        # Sealing an extra P alone cannot authorize the old insufficient RAM.
        omitted = replace(stage, resident_bytes=original,
            profile=replace(stage.profile, requests={**stage.profile.requests, 'memory_bytes': original}))
        with pytest.raises(DataflowError, match='capture/save memory'):
            validate_physical_dataflow(graph, replace(physical, stages=(omitted,)))
        assert capture_memory_bound(graph, replace(stage, partitions=stage.partitions + ('other',)),
            bounds=physical.bounds, splits=physical.splits) is None


def test_controlled_serial_sdk_keeps_business_running_during_actual_save(tmp_path, monkeypatch):
    from demiflow.data.dataset import Dataset
    from demiflow.execution.worker import snapshot
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from test_worker_checkpoint_capture import test_public_dataset_continues_while_original_capture_store_is_blocked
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
    original = Dataset.map
    def controlled(self, *args, **kwargs):
        return original(self, *args, **dict(kwargs, concurrency=1, node_concurrency=1))
    monkeypatch.setattr(Dataset, 'map', controlled)
    # Capture the controlled instance before callback admission, then block
    # actual saving while its original callbacks advance. Mid-call capture
    # needs 03's semantic-safe-point coordination and is tested by that owner.
    # The separate existing nonzero-tail fixture covers terminal prefix saving.
    test_public_dataset_continues_while_original_capture_store_is_blocked(tmp_path, monkeypatch, False)
    assert captured and claims and max(claims) > 0
