"""13 supplies sealed ordinal membership, including genuinely empty terminals."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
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


def test_parked_whole_identity_requires_exact_prior_acked_contribution():
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import CutContribution
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    stage = NS(stage_id='stage', partitions=('partition',), occurrences=('a' * 64,))
    work_id = compute_whole_work_id('action', 0, stage.stage_id, 'partition')
    value = CutContribution('b' * 64, compute_participant_id(stage.stage_id, 'partition'),
        'boot', (), {}, {}, (), (), {}, False, schema='demiflow.dataflow_cut_contribution.v4',
        work_id=work_id, allocation_id='allocation', assignment_epoch=1)
    owner = DataflowCheckpointCoordinator.__new__(DataflowCheckpointCoordinator)
    owner._action = NS(action_id='action')
    owner._physical = NS(stages=(stage,), plan_revision=0, chunk_policies={})
    owner._last_image = NS(cut=NS(work_specs={}), contributions=(value,))
    result = owner._publication_work(NS(work_specs={}), (value,))
    assert (result[work_id].stage_id, result[work_id].partition_id) == ('stage', 'partition')
    assert result[work_id].input_refs == ()  # Identity evidence grants no runnable input assignment.
    with pytest.raises(DataflowError, match='no authenticated original work'):
        owner._publication_work(NS(work_specs={}), (replace(value, boot_id='other-boot'),))
    owner._physical = NS(stages=(stage,), plan_revision=1, chunk_policies={})
    with pytest.raises(DataflowError, match='original sealed work'):
        owner._publication_work(NS(work_specs={}), (value,))


def test_real_empty_terminal_cannot_disappear_from_preparation_membership(tmp_path, monkeypatch):
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    def omit(runner, *args, **kwargs):
        return {}
    monkeypatch.setattr(WorkerGraphRunner, '_terminal_manifests', omit)
    with pytest.raises(DataflowError, match='sealed terminal'):
        with RunContext.start(tmp_path / 'run', limits=LIMITS), _local_execution(
                workers=1, partitions=1, worker_mode='thread'):
            data.range(0).take_all(max_rows=1, max_bytes=4096)


def test_completely_empty_commit_does_not_begin_an_intent():
    from demiflow.execution.checkpoint.commit import CommitCoordinator
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError, SourcePosition
    run = NS(check_stop=lambda: None, journal=NS())
    with pytest.raises(RecoveryContractError, match='real output or state'):
        CommitCoordinator(NS(context=run)).commit(1, outputs={}, states={},
            position=SourcePosition('source', 0))


@pytest.mark.parametrize('recorded,prepared,receipts,available', [
    (['missing'], {'missing': {}}, {}, {'terminal': object()}),
    (['terminal'], {}, {}, {'terminal': object()}),
    ([], {}, {'terminal': {}}, {'terminal': object()}),
])
def test_phase_sink_selection_rejects_missing_or_foreign_original_members(recorded, prepared, receipts, available):
    fact = {'intent': {'sinks': recorded}, 'prepared': {'sinks': prepared}, 'receipts': receipts}
    with pytest.raises(DataflowError, match='original intent'):
        DataflowCheckpointCoordinator._prepared_sinks(fact, available)


def test_checkpoint_only_prepared_state_recovers_without_inventing_output(tmp_path, monkeypatch):
    from demiflow.execution.checkpoint import commit
    from test_checkpoint_finite_sdk import separated, pipeline
    from test_whole_work_sdk_recovery import InterruptedAfterAcknowledgement
    separated(monkeypatch)
    journal, saved = None, []
    def interrupt(name, commit_id):
        if name == 'after_prepared':
            fact = journal.execution_commit(commit_id)
            if fact['intent']['sinks'] == []:
                assert fact['prepared']['sinks'] == {} and fact['prepared']['state']
                assert fact['status'] == 'prepared' and fact['receipts'] == {}
                saved.append(fact)
                raise InterruptedAfterAcknowledgement()
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=LIMITS) as run, _local_execution(
                workers=1, partitions=1, worker_mode='thread'):
            ref, journal = run.ref, run.journal
            with monkeypatch.context() as patch:
                patch.setattr(commit, 'fault_point', interrupt)
                pipeline().take_all(max_rows=16, max_bytes=65536)
    assert len(saved) == 1
    with RunContext.resume(ref) as run, _local_execution(workers=1, partitions=1, worker_mode='thread'):
        assert pipeline().take_all(max_rows=16, max_bytes=65536) == [{'id': i} for i in range(16)]
        recovered = run.journal.execution_commit(saved[0]['commit_id'])
        assert recovered['status'] == 'acked'
        assert recovered['prepared'] == saved[0]['prepared']
        assert recovered['intent']['sinks'] == [] and recovered['receipts'] == {}
