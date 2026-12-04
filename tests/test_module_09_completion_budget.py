"""Complete passive member proof and original generation admission."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.completion_bounds import work_completion_format_bound
from demiflow.execution.worker.completion_budget import (
    work_completion_member_limits, admit_work_completion, validate_completion_members,
)
from test_module_09_chunk_input_proof import prepared, identity_row


def work_for(g, p, stage):
    part = stage.partitions[0]
    return PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id(g.action_id, p.plan_revision, stage.stage_id, part), stage.stage_id, part,
        tuple(split.split_id for occ in stage.occurrences for index, split in
            enumerate(s for s in p.splits if s.source_id == occ) if index % len(stage.partitions) == 0), ())


def test_same_complete_graph_proves_all_stage_members_and_refuses_unknown_before_io(tmp_path, monkeypatch):
    with prepared(tmp_path, data.range(8).map(identity_row), limits={
        'memory_bytes': 1024**3, 'max_scratch_bytes': 512*1024**2, 'max_row_bytes': 128},
        options={'max_active_workers': 3, 'default_partitions': 1}) as ex:
        g, p = ex._graph, ex._physical
        for stage in p.stages:
            work = work_for(g, p, stage)
            limits, proof = admit_work_completion(g, p, stage=stage, work=work, memory_bytes=p.bounds.max_resident_bytes)
            assert set(limits) == {'sources','operator_states','channels','buffers','effects','sinks',
                                   'boundary_ref','source_window_usage','work_satisfactions'}
            assert limits['sources'].count == len(work.source_split_ids)
            assert limits['boundary_ref'].count == 1
            assert limits['effects'].count == 0
            assert limits['source_window_usage'].count == (2 if work.source_split_ids else 0)
            assert proof == work_completion_format_bound(limits, schema='demiflow.work_completion.v5')
            assert proof.peak_bytes > proof.decoded_resident_bytes > proof.encoded_bytes
            with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
                admit_work_completion(g, p, stage=stage, work=work, memory_bytes=proof.peak_bytes-1)
            with pytest.raises(DataflowError, match='original whole stage'):
                work_completion_member_limits(g, p, stage=stage, work=replace(work, stage_id='foreign'))
        stage = next(s for s in p.stages if g.sources[0] in s.occurrences)
        work = work_for(g, p, stage)
        with pytest.raises(DataflowError, match='source membership'):
            work_completion_member_limits(g, p, stage=stage, work=replace(work, source_split_ids=()))
        monkeypatch.setattr('demiflow.execution.sources.chunk_metadata.source_chunk_metadata_bounds', lambda *a, **k: None)
        assert work_completion_member_limits(g, p, stage=stage, work=work) is None
        with pytest.raises(DataflowError, match='no complete original member proof'):
            admit_work_completion(g, p, stage=stage, work=work, memory_bytes=p.bounds.max_resident_bytes)


def test_actual_member_guard_rejects_effect_or_channel_growth_before_snapshot():
    from demiflow.execution.contracts.completion_bounds import CompletionMemberLimit as Limit
    limits = {name: Limit(0,0,0) for name in ('sources','operator_states','channels','buffers','effects','work_satisfactions')}
    runner = NS(_work_binding=(NS(source_split_ids=()),1), _source_readers={},
        e=NS(_kernels={}, _input_specs=(), _output_specs=(), _effect_refs=()))
    validate_completion_members(runner, limits)
    runner.e._effect_refs = (object(),)
    with pytest.raises(DataflowError, match='pre-business member proof'):
        validate_completion_members(runner, limits)
    runner.e._effect_refs = ()
    runner.e._input_specs = (object(),)
    with pytest.raises(DataflowError, match='pre-business member proof'):
        validate_completion_members(runner, limits)


def test_source_cursor_does_not_replace_the_original_stop_boundary_proof():
    from demiflow.data.sources import RangeSource
    from test_module_05_native_followthrough import fixture
    from demiflow.execution.worker.checkpoint_budget import WorkSnapshotBound, CheckpointMemory
    from demiflow.execution.worker.completion_budget import _member_limits
    source, split, services = fixture(RangeSource(3))
    terminal = 'e' * 64
    graph = NS(nodes=(NS(occurrence_id=source.source_id,kind='source',kernel=NS(kind='range')),
                      NS(occurrence_id=terminal,kind='terminal',kernel=NS(kind='take'))),
               value_edges=(),edges=(),sources=(source.source_id,))
    stage = NS(stage_id='stage',occurrences=(source.source_id,terminal),partitions=('p',))
    # Explicit passive boundary-format fixture. The actual source proof comes
    # from 05; neither object confers execution or a runtime memory grant.
    boundary = WorkSnapshotBound(2048,2048,0,0,CheckpointMemory(4096,4096),4096)
    limits = _member_limits(graph,stages=(stage,),exchanges=(),sources=(source,),splits=(split,),
        bounds=services.bounds,stage=stage,partition='p',snapshot=boundary)
    assert limits['sources'].count == limits['work_satisfactions'].count == 1
    assert work_completion_format_bound(limits, schema='demiflow.work_completion.v5') is not None
    # A missing boundary cannot be repaired using the unrelated SourceSnapshot.
    assert _member_limits(graph,stages=(stage,),exchanges=(),sources=(source,),splits=(split,),
        bounds=services.bounds,stage=stage,partition='p',snapshot=None) is None


def test_stop_proof_follows_directed_demand_and_keeps_global_take():
    """Passive shape fixtures: unrelated work cannot inflate or authorize demand."""
    from demiflow.execution.worker.completion_budget import _satisfaction_member_limit
    from test_module_16_source_completion import bounds
    def proof(*, extra=(), terminal='take_all', selected='source'):
        kinds = dict(source='range', limit='LimitOp', end=terminal, **dict(extra))
        nodes = tuple(NS(occurrence_id=k, kind='source' if k == 'source' else 'terminal'
                         if k == 'end' else 'operator', kernel=NS(kind=v)) for k, v in kinds.items())
        stages = tuple(NS(stage_id=k, occurrences=(k,), partitions=(k,)) for k in kinds)
        edges = tuple(NS(edge_id=a+'-'+b, producer=a, consumer=b, input_port='main')
                      for a,b in (('source','limit'),('limit','end')))
        exchanges = tuple(NS(edge_id=e.edge_id, mode='memory_incremental', routing='forward',
            producer_partitions=(e.producer,), consumer_partitions=(e.consumer,)) for e in edges)
        snapshots = {k:NS(local_bytes=1024,local_memory=4096,
            satisfaction_frontier_bytes=512,satisfaction_frontier_nodes=32) for k in kinds}
        return _satisfaction_member_limit(NS(nodes=nodes,edges=edges), stages=stages,
            exchanges=exchanges,sources=(),splits=(),bounds=bounds(),
            stage=next(s for s in stages if s.stage_id==selected),policy=None,_snapshots=snapshots)
    original=proof()
    assert original.count==1
    assert proof(extra=(('unrelated','LimitOp'),))==original
    assert proof(selected='end').count==0  # No upstream Limit can stop its consumer.
    assert proof(selected='limit').count==1  # Original local Limit authorization.
    assert proof(terminal='take',selected='end').count==1
    assert proof(terminal='take',selected='limit').count==2  # Local Limit plus global take.
