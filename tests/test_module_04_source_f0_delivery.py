"""Compile durable input shares with the same original 05/09 complete F0."""
from dataclasses import replace
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.compiler_support.capabilities import source_frame_storage_bound
from demiflow.execution.sources.chunk_reader import validate_chunk_source_open
from demiflow.planning.dataflow_chunks import _prove_policies, _validate_source_input_proof
from test_module_04_multidomain_delivery import original_domains, query


@pytest.fixture(scope='module')
def original():
    return original_domains((8,), opaque_tail=False)


def test_real_durable_domains_admit_the_original_source_frame(original):
    graph, whole, before, hosts, domains, _ = original
    selected = {key: replace(chunk, handoff_mode='durable_incremental',
        max_input_bytes=before.bounds.max_resident_bytes,
        max_chunk_spill_bytes=before.bounds.max_spill_bytes,
        max_chunk_resident_bytes=before.bounds.max_resident_bytes,
        max_chunk_metadata_bytes=before.bounds.max_control_bytes)
        for key, chunk in before.chunk_policies.items()}
    value = _prove_policies(graph, whole.stages, whole.sources, whole.splits,
        whole.exchanges, whole.residency, selected, policy=whole.policy, bounds=whole.bounds,
        hosts=hosts, source_domains=domains, whole_capture=whole.checkpoint_storage_bytes is not None)
    assert value is not None
    policies, _, _, _, _ = value
    for chunk in policies.values():
        frame = source_frame_storage_bound(source_record_metadata_bytes=chunk.source_record_metadata_bytes,
                                          bounds=before.bounds)
        assert chunk.max_input_bytes == chunk.max_rows * frame
        assert frame > before.bounds.max_row_bytes
        for split in before.splits:
            if split.split_id not in chunk.source_split_ids:
                continue
            source = next(source for source in before.sources if source.source_id == split.source_id)
            validate_chunk_source_open(source, split, chunk, bounds=before.bounds,
                next_chunk_ordinal=0, consumed_through=-1, put_peer=None)
            with pytest.raises(DataflowError, match='complete source frame'):
                validate_chunk_source_open(source, split, replace(chunk, max_input_bytes=frame - 1),
                    bounds=before.bounds, next_chunk_ordinal=0, consumed_through=-1, put_peer=None)
    assert before.bounds == whole.bounds
    assert before.splits == whole.splits


def test_source_metadata_is_not_a_small_fallback(original):
    graph, _, physical, _, _, _ = original
    _, overhead, _ = query(graph, physical)
    policies = {key: replace(chunk, source_record_metadata_bytes=1)
                for key, chunk in physical.chunk_policies.items()}
    with pytest.raises(DataflowError, match='source metadata'):
        _validate_source_input_proof(policies, overhead, snapshots=physical.sources,
                                    splits=physical.splits, bounds=physical.bounds)
