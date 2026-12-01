"""13 supplies sealed ordinal membership, including genuinely empty terminals."""
from types import SimpleNamespace as NS

import pytest
from demiflow import data
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, compute_chunk_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from test_chunk_contract import chunk, policy
from test_checkpoint_automatic_capture import LIMITS


def projection(physical, works):
    owner = DataflowCheckpointCoordinator.__new__(DataflowCheckpointCoordinator)
    owner._last_image, owner._physical = None, physical
    request = NS(work_specs={work.work_id: work for work in works})
    contributions = tuple(NS(work_id=work.work_id, chunk=work.chunk) for work in reversed(works))
    return owner._publication_work(request, contributions)


def test_whole_output_uses_original_stage_and_partition_ordinals():
    stages = (NS(stage_id='z-stage', partitions=('z-part', 'a-part'), occurrences=('f' * 64,)),
              NS(stage_id='a-stage', partitions=('c-part',), occurrences=('a' * 64,)))
    works = [PartitionWork('demiflow.partition_work.v1', compute_whole_work_id('action', 0, stage.stage_id, pid),
             stage.stage_id, pid, (), ()) for stage in stages for pid in stage.partitions]
    assert list(projection(NS(stages=stages, chunk_policies={}), works)) == [work.work_id for work in works]


def test_chunk_output_uses_sealed_domain_then_source_range_order():
    stages = (NS(stage_id='z-stage', partitions=('p',), occurrences=('f' * 64,)),
              NS(stage_id='a-stage', partitions=('p',), occurrences=('a' * 64,)))
    policies = {'a' * 64: policy(occurrences=('a' * 64,)),
                'f' * 64: policy(domain_id='f' * 64, occurrences=('f' * 64,))}
    works = []
    for stage, domain in zip(stages, ('f' * 64, 'a' * 64)):
        for ordinal in range(2):
            value = chunk(ordinal, domain_id=domain)
            works.append(PartitionWork('demiflow.partition_work.v1', compute_chunk_work_id(
                'action', 0, stage.stage_id, 'p', domain, 0, ordinal), stage.stage_id, 'p', (),
                (value.input_ref,), value))
    assert list(projection(NS(stages=stages, chunk_policies=policies), works)) == [work.work_id for work in works]


def test_real_empty_terminal_cannot_disappear_from_preparation_membership(tmp_path, monkeypatch):
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    def omit(runner, *args, **kwargs):
        return {}
    monkeypatch.setattr(WorkerGraphRunner, '_terminal_manifests', omit)
    with pytest.raises(DataflowError, match='sealed terminal'):
        with RunContext.start(tmp_path / 'run', limits=LIMITS), data.local_execution(
                workers=1, partitions=1, worker_mode='thread'):
            data.range(0).take_all(max_rows=1, max_bytes=4096)
