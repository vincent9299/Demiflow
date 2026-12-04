"""The real source proof and Worker use one complete durable F0."""
from types import SimpleNamespace as NS
from dataclasses import replace
import pytest

from demiflow.data.sources import RangeSource
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.checkpoint_budget import source_frame_storage_bound, checkpoint_row_format_bound
from demiflow.execution.sources.chunk_metadata import source_chunk_metadata_bounds
from demiflow.execution.sources.chunk_reader import _row_reservation
from test_module_05_native_followthrough import fixture
from test_runtime_v3_s import source_policy


def test_original_durable_source_metadata_has_same_complete_frame():
    snapshot, split, services = fixture(RangeSource(8))
    bounds = replace(services.bounds, max_row_bytes=128)
    metadata = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
    frame = source_frame_storage_bound(source_record_metadata_bytes=metadata[1], bounds=bounds)
    policy = NS(handoff_mode='durable_incremental', source_record_metadata_bytes=metadata[1])
    assert frame == _row_reservation(policy, bounds, metadata)
    assert frame > 1452  # Original incorrect closed-scalar fallback.
    graph = NS(nodes=(NS(kind='source', occurrence_id=snapshot.source_id,
                        kernel=NS(kind='range', configuration={})),))
    args = dict(exchanges=(), sources=(snapshot,), splits=(split,), policy=source_policy(), bounds=bounds)
    proof = checkpoint_row_format_bound(graph, source_record_metadata_bytes=metadata[1], **args)
    assert proof is not None and proof[0] >= frame
    assert checkpoint_row_format_bound(graph, source_record_metadata_bytes=metadata[1]-1, **args) is None
    assert checkpoint_row_format_bound(graph, **dict(args, sources=())) is None
    assert _row_reservation(NS(handoff_mode='memory_incremental'), bounds, metadata) == bounds.max_row_bytes


@pytest.mark.parametrize('metadata', [None, True, -1, 2**63])
def test_source_frame_never_invents_missing_metadata(metadata):
    _, _, services = fixture(RangeSource(1))
    with pytest.raises((DataflowError, TypeError)):
        source_frame_storage_bound(source_record_metadata_bytes=metadata, bounds=services.bounds)
