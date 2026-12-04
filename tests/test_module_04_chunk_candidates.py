"""Each complete search candidate compares real owner-proved chunk layouts."""
import time
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.planning import dataflow_chunks, dataflow_place
from test_module_04_runtime_fixtures import prepared
from test_chunk_physical_candidate import LIMITS


def test_copresent_whole_candidate_is_compared_and_parallel_chunk_runs(tmp_path, monkeypatch):
    examined = []
    original = dataflow_chunks._compile_chunk_candidate

    def record(graph, whole, **kwargs):
        candidate = original(graph, whole, **kwargs)
        examined.append((whole, candidate))
        return candidate

    monkeypatch.setattr(dataflow_chunks, '_compile_chunk_candidate', record)
    with prepared(tmp_path, data.range(8).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'default_partitions': 1, 'max_active_workers': 8, 'worker_mode': 'thread'}) as ex:
        whole, candidate = examined[-1]
        assert len(whole.residency.simultaneous_groups) == 1
        assert not whole.chunk_policies and candidate.chunk_policies
        assert ex._physical.chunk_policies == candidate.chunk_policies
        assert [s.partitions for s in whole.stages] == [s.partitions for s in candidate.stages]
        dataflow_place.validate_physical_dataflow(ex._graph, ex._physical)
        ex.start()
        values = []
        deadline = time.monotonic() + 15
        while len(values) < 8 and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            records = ex._terminal.read(max_records=1, deadline_ms=1)
            if records:
                values.append(dict(records[0].inline)['id'])
                ex._terminal.mark_consumed(1)
                records = ()
        assert values == list(range(8))


def test_source_fusion_keeps_a_complete_unfused_candidate_and_whole_tie(tmp_path, monkeypatch):
    examined = []
    original = dataflow_place._compile_whole_physical

    def record(*args, **kwargs):
        examined.append(kwargs.get('_preserve_chunk_sources', False))
        return original(*args, **kwargs)

    monkeypatch.setattr(dataflow_place, '_compile_whole_physical', record)
    with prepared(tmp_path, data.range(8).select_columns(['id']), limits=LIMITS,
            options={'fusion': True, 'default_partitions': 1, 'max_active_workers': 1,
                     'worker_mode': 'thread'}) as ex:
        assert False in examined and True in examined
        assert not ex._physical.chunk_policies
        assert len(ex._physical.stages) == 1
        dataflow_place.validate_physical_dataflow(ex._graph, ex._physical)


def test_unknown_callback_keeps_whole_and_original_owner_proof(tmp_path):
    with prepared(tmp_path, data.range(8).map(lambda row: row), limits=LIMITS,
                  options={'default_partitions': 1}) as ex:
        assert not ex._physical.chunk_policies
        assert ex._physical.checkpoint_storage_bytes > 0
        dataflow_place.validate_physical_dataflow(ex._graph, ex._physical)


def test_source_splits_keep_whole_when_capture_budget_cannot_prove_chunk(tmp_path):
    with prepared(tmp_path, data.range(8).select_columns(['id']), limits=LIMITS,
                  options={'default_partitions': 2}) as ex:
        assert len(ex._physical.splits) == 2
        source = next(stage for stage in ex._physical.stages if ex._graph.sources[0] in stage.occurrences)
        assert len(source.partitions) == 2
        assert not ex._physical.chunk_policies
        dataflow_place.validate_physical_dataflow(ex._graph, ex._physical)


@pytest.mark.parametrize('partitions', [4, 8])
def test_multi_split_chunk_keeps_original_partitions_and_one_reader(tmp_path, partitions):
    # Actual 09/13 capture bounds need room for every original split's control
    # identity. Larger declared limits are inputs to those proofs, not mocked
    # capabilities, grants or runtime observations.
    with prepared(tmp_path, data.range(16).select_columns(['id']),
            limits={**LIMITS, 'max_state_bytes': 16 * 1024**2, 'max_control_bytes': 16 * 1024**2},
            options={'default_partitions': partitions, 'max_active_workers': 4}) as ex:
        physical = ex._physical
        chunk, = physical.chunk_policies.values()
        source = next(stage for stage in physical.stages if ex._graph.sources[0] in stage.occurrences)
        middle = next(stage for stage in physical.stages
                      if not set(stage.occurrences).intersection((*ex._graph.sources, *ex._graph.terminals)))
        assert len(source.partitions) == len(middle.partitions) == len(physical.splits) == partitions
        assert chunk.source_split_ids == tuple(split.split_id for split in physical.splits)
        assert source.replica_target == source.replica_max == 1
        assert middle.replica_target == middle.replica_max == chunk.max_pending_chunks == 2
        assert physical.checkpoint_storage_bytes > 0
        dataflow_place.validate_physical_dataflow(ex._graph, physical)

        from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        changed = replace(physical, stages=tuple(replace(stage, replica_max=2)
                          if stage is source else stage for stage in physical.stages))
        changed = replace(changed, plan_id=compute_physical_digest(changed))
        with pytest.raises(DataflowError, match='single reader|active worker ceiling'):
            dataflow_place.validate_physical_dataflow(ex._graph, changed)
        with pytest.raises(DataflowError, match='single reader'):
            dataflow_chunks.validate_chunk_candidate(ex._graph, changed)


def test_multiple_splits_do_not_force_chunk_when_whole_is_equally_capable(tmp_path):
    with prepared(tmp_path, data.range(16).select_columns(['id']),
            limits={**LIMITS, 'max_state_bytes': 16 * 1024**2, 'max_control_bytes': 16 * 1024**2},
            options={'default_partitions': 2, 'max_active_workers': 8}) as ex:
        whole = ex._physical
        assert not whole.chunk_policies
        candidate = dataflow_chunks._compile_chunk_candidate(ex._graph, whole,
            hosts=ex._services.hosts, source_domains=ex._source_access_domains)
        assert candidate.chunk_policies
        assert [s.partitions for s in whole.stages] == [s.partitions for s in candidate.stages]
        assert not dataflow_chunks.prefer_chunk_candidate(ex._graph, whole, candidate)
