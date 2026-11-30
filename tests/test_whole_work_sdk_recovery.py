"""Real SDK recovery must reuse completed work without opening its kernels."""
import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
from demiflow.execution.pipeline.run_context import RunContext


class InterruptedAfterAcknowledgement(Exception):
    pass


def test_partial_completed_work_is_inherited_without_dispatch_on_resume(tmp_path, monkeypatch):
    from test_runtime_v3_public_budgets import _require_separate_stages
    from demiflow.execution.contracts.dataflow_codec import decode_wire
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    _require_separate_stages(monkeypatch)
    accept = DataflowExecution._accept_work_completion
    finish = DataflowExecution._finish_publication
    dispatch = DataflowExecution._dispatch_work
    drained = WorkerGraphRunner._whole_drained
    acknowledged = []
    dispatched = set()
    restored = set()

    def cut_after_completion(execution, event):
        accept(execution, event)
        execution.request_checkpoint()

    def crash_after_partial_ack(execution, image):
        members = sum(len(stage.partitions) for stage in execution._physical.stages)
        if not acknowledged and 0 < len(image.completed_work) < members:
            assert not image.cut.final
            acknowledged.append(image)
            raise InterruptedAfterAcknowledgement()
        return finish(execution, image)

    def pipeline():
        return data.range(32)

    def delay_terminal_completion(runner):
        # Delay the completion capture, not its computation or real cut. This
        # retains the original live terminal owner while its producers finish.
        return False if runner._terminal_spec is not None else drained(runner)

    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_interval_ms': 60000}) as run, \
                data.local_execution(partitions=2, workers=8, worker_mode='thread'):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_accept_work_completion', cut_after_completion)
                patch.setattr(DataflowExecution, '_finish_publication', crash_after_partial_ack)
                patch.setattr(WorkerGraphRunner, '_whole_drained', delay_terminal_completion)
                pipeline().take_all(max_rows=100, max_bytes=1024**2)
    assert acknowledged

    resume_work = {item.work_id: item for item in acknowledged[0].contributions
                   if item.work_id in acknowledged[0].resume_work_ids}
    assert resume_work

    def dispatch_unfinished(execution, lease, stage, work):
        assert work.work_id not in acknowledged[0].completed_work
        dispatch(execution, lease, stage, work)
        dispatched.add(work.work_id)
        if work.work_id in resume_work:
            ref = execution._work_restore_refs[work.work_id]
            assert ref.media_type == 'application/x-demiflow-cut-contribution-v4'
            raw = b''.join(execution._store.read(ref, max_bytes=execution._bounds.max_control_bytes))
            restored_snapshot = decode_wire(raw, type_name='CutContribution', bounds=execution._bounds)
            assert restored_snapshot == resume_work[work.work_id]
            restored.add(work.work_id)

    with RunContext.resume(ref) as run, data.local_execution(partitions=2, workers=8, worker_mode='thread'):
        before = run.journal.execution_commits('action-1')
        with monkeypatch.context() as patch:
            patch.setattr(DataflowExecution, '_dispatch_work', dispatch_unfinished)
            rows = pipeline().take_all(max_rows=100, max_bytes=1024**2)
        assert sorted(row['id'] for row in rows) == list(range(32))
        assert dispatched and restored == set(resume_work)
        assert run.journal.execution_commits('action-1')[:len(before)] == before


def test_all_finished_nonfinal_ack_resumes_by_publishing_without_workers(tmp_path, monkeypatch):
    begin = DataflowCheckpointCoordinator.begin
    finish = DataflowExecution._finish_publication
    observed = []

    def leave_nonfinal(coordinator, *, final, **kwargs):
        # The real workers may finish after a non-final candidate was opened.
        # Freeze that candidate as non-final; keep every original contribution.
        return begin(coordinator, final=False, **kwargs)

    def crash_after_ack(execution, image):
        members = sum(len(stage.partitions) for stage in execution._physical.stages)
        if not observed and len(image.completed_work) == members:
            assert not image.cut.final
            observed.append(image)
            raise InterruptedAfterAcknowledgement()
        return finish(execution, image)

    def pipeline():
        return data.range(8)

    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run') as run, data.local_execution():
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowCheckpointCoordinator, 'begin', leave_nonfinal)
                patch.setattr(DataflowExecution, '_finish_publication', crash_after_ack)
                pipeline().take_all(max_rows=100, max_bytes=1024**2)
    assert observed

    def no_launch(*args, **kwargs):
        pytest.fail('A completed whole work must not construct or start a new Worker')

    with RunContext.resume(ref) as run, data.local_execution():
        before = run.journal.execution_commits('action-1')
        with monkeypatch.context() as patch:
            patch.setattr(DataflowExecution, '_prepare_launch', no_launch)
            assert pipeline().take_all(max_rows=100, max_bytes=1024**2) == [{'id': i} for i in range(8)]
        after = run.journal.execution_commits('action-1')
        assert after[:len(before)] == before
        assert len(after) == len(before) + 1
        from demiflow.execution.storage.state_artifacts import StateArtifacts
        carrier = StateArtifacts(run).read(after[-1]['prepared']['state']['dataflow-cut-v3'])
        recovered = carrier['image']['payload']
        assert recovered['cut']['final'] is True
        assert recovered['cut']['participants'] == []
        assert recovered['cut']['work_specs'] == {}
        assert set(recovered['completed_work']) == set(observed[0].completed_work)


def test_post_publication_pause_only_targets_live_work():
    """A late terminal stop cannot address an already released empty Worker."""
    from types import SimpleNamespace
    execution = DataflowExecution.__new__(DataflowExecution)
    sent = []
    execution._phase_work_assignments = {'finished': ('old', 'boot-old', 1),
                                        'active': ('live', 'boot-live', 1)}
    execution._pending_completions = {'finished': {'released': True}}
    execution._endpoints = {
        key: SimpleNamespace(send_business=lambda command, key=key: sent.append((key, command)))
        for key in ('old', 'live')}
    execution._idle = set()
    execution._pause_active_workers()
    assert execution._idle == {'old'}
    assert sent == [('live', {'kind': 'pause'})]


def test_one_worker_recovers_after_acknowledged_producer_stop_without_restarting_it(tmp_path, monkeypatch):
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    from test_runtime_v3_public_budgets import _require_separate_stages

    _require_separate_stages(monkeypatch)
    retire, dispatch = DataflowExecution._retire_phase, DataflowExecution._dispatch_work
    original = {}
    activated = []

    def pipeline():
        return data.range(1000).limit(2).map(lambda row: row).take_all(max_rows=16, max_bytes=65536)

    def interrupt_after_stopped_wave(execution, image):
        for _, partition in execution._exchange._output_stops:
            stage = next(item for item in execution._physical.stages if partition in item.partitions)
            work_id = compute_whole_work_id(execution._action.action_id, execution._physical.plan_revision,
                                            stage.stage_id, partition)
            if work_id in image.completed_work:
                assert execution._action.context.journal.execution_commit(image.commit_id)['status'] == 'acked'
                original.update(work=work_id, ref=image.completed_work[work_id], commit_id=image.commit_id)
                raise InterruptedAfterAcknowledgement()
        return retire(execution, image)

    def dispatch_unfinished(execution, lease, stage, work):
        assert work.work_id != original['work']
        activated.append(work.work_id)
        return dispatch(execution, lease, stage, work)

    limits = {'timeout_s': 65, 'checkpoint_rows': 4, 'checkpoint_unconfirmed_rows': 4,
              'checkpoint_interval_ms': 60000}
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=limits) as run, \
                data.local_execution(workers=1, worker_mode='thread'):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_retire_phase', interrupt_after_stopped_wave)
                pipeline()

    with RunContext.resume(ref) as run, data.local_execution(workers=1, worker_mode='thread'):
        before = run.journal.execution_commits('action-1')
        assert before[-1]['commit_id'] == original['commit_id']
        monkeypatch.setattr(DataflowExecution, '_dispatch_work', dispatch_unfinished)
        assert pipeline() == [{'id': 0}, {'id': 1}]
        facts = run.journal.execution_commits('action-1')
        assert activated and facts[:len(before)] == before and facts[-1]['status'] == 'acked'
        saved = StateArtifacts(run).read(facts[-1]['prepared']['state']['dataflow-cut-v3'])['image']['payload']
        assert saved['cut']['final'] and saved['completed_work'][original['work']]['digest'] == original['ref'].digest
