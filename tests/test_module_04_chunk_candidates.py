"""Each complete search candidate compares real owner-proved chunk layouts."""
import time

from demiflow import data
from demiflow.planning import dataflow_chunks, dataflow_place
from test_checkpoint_work_window import prepared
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


def test_source_splits_need_actual_domain_launch_support(tmp_path):
    with prepared(tmp_path, data.range(8).select_columns(['id']), limits=LIMITS,
                  options={'default_partitions': 2}) as ex:
        assert len(ex._physical.splits) == 2
        source = next(stage for stage in ex._physical.stages if ex._graph.sources[0] in stage.occurrences)
        assert len(source.partitions) == 2
        assert not ex._physical.chunk_policies
        dataflow_place.validate_physical_dataflow(ex._graph, ex._physical)
