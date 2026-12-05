"""Real SDK recovery must reuse completed work without opening its kernels."""
from demiflow.execution import ExecutionConfig
import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
from demiflow.execution.pipeline.run_context import RunContext


class InterruptedAfterAcknowledgement(Exception):
    pass


def test_partial_completed_work_is_inherited_without_dispatch_on_resume(tmp_path, monkeypatch):
    from test_checkpoint_finite_sdk import separated as _require_separate_stages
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
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_interval_ms': 60000},
                execution=ExecutionConfig(partitions=2, workers=8, worker_mode='thread')) as run:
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

    def dispatch_unfinished(execution, lease, stage, work, **options):
        assert work.work_id not in acknowledged[0].completed_work
        dispatch(execution, lease, stage, work, **options)
        dispatched.add(work.work_id)
        if work.work_id in resume_work:
            ref = execution._work_restore_refs[work.work_id]
            assert ref.media_type == 'application/x-demiflow-cut-contribution-v4'
            raw = b''.join(execution._store.read(ref, max_bytes=execution._bounds.max_control_bytes))
            restored_snapshot = decode_wire(raw, type_name='CutContribution', bounds=execution._bounds)
            assert restored_snapshot == resume_work[work.work_id]
            restored.add(work.work_id)

    with RunContext.resume(ref, execution=ExecutionConfig(partitions=2, workers=8, worker_mode='thread')) as run:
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
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig()) as run:
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowCheckpointCoordinator, 'begin', leave_nonfinal)
                patch.setattr(DataflowExecution, '_finish_publication', crash_after_ack)
                pipeline().take_all(max_rows=100, max_bytes=1024**2)
    assert observed

    def no_launch(*args, **kwargs):
        pytest.fail('A completed whole work must not construct or start a new Worker')

    with RunContext.resume(ref, execution=ExecutionConfig()) as run:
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
    """Idle shells receive no controls; the live source uses its real 07 grant."""
    from types import SimpleNamespace
    from dataclasses import replace
    from test_module_07_source_window import state
    from test_runtime_v3_action_driver_m03 import EndpointDouble, _source_window_driver
    authority = state(rows=8, size=1024, max_row_bytes=128)
    execution, live, binding, commands = _source_window_driver(authority, 'action')
    allocation, boot, work_id, epoch = binding[1:]
    from demiflow.execution.action_driver.control_residency import DriverControlResidency
    from demiflow.execution.scheduler.control_budget import ControlBudget
    execution._control_residency = DriverControlResidency(execution,
        ControlBudget(capacity_bytes=1024**2, completion_bytes=8192))
    live.request_work_frontier = lambda **command: commands.append(dict(kind='request_work_frontier', **command))
    execution._policy = SimpleNamespace(checkpoint_rows=8)
    del execution._current_work_endpoints
    execution._endpoints.update({key: EndpointDouble(_allocation_id=key, _boot_id='boot-' + key,
        _work_binding=None, send_business=lambda command: pytest.fail('Idle shell received a control'))
        for key in ('old', 'spare')})
    execution._phase_work_assignments = {work_id: (allocation, boot, epoch)}
    execution._pending_completions = {}
    execution._idle, execution._done = set(), {'old'}
    execution._action.context.limits = {'checkpoint_timeout_s': 10, 'cancel_grace_s': 1}
    execution._scheduler = SimpleNamespace(leases={allocation: SimpleNamespace(allocation_id=allocation, boot_id=boot)}, cancel_ready=lambda: None)
    execution._services.journal_service = SimpleNamespace(stop_model_admission=lambda reason: None)
    execution._graph = SimpleNamespace()
    execution._phase_capture_cohort = ()
    execution._works = {work_id: SimpleNamespace(work_id=work_id, source_split_ids=('split',))}
    execution._checkpoint_deadline = None
    execution._limit = execution._terminal_seen = 1
    execution._terminal_stop_sources = {}
    execution._terminal = execution._fit = execution._terminal_satisfaction = None
    execution._whole_pending = {}
    execution._exchange = SimpleNamespace(redeliver_parked=lambda endpoints: ())
    execution._by_partition = {}
    assert not execution._phase_drained(execution._current_work_endpoints())
    execution._done.add(allocation)
    assert not execution._phase_drained(execution._current_work_endpoints())
    execution._done.remove(allocation)
    execution._resume_workers()
    grant = execution._source_windows[binding]['grant']
    assert (grant.rows, grant.bytes) == (8, 1024)
    execution.request_checkpoint()
    assert execution._checkpoint_requested
    execution.satisfy_terminal()
    assert execution._terminal_stop_sources == {allocation:
        (boot, 1, 'fence', 0, work_id, epoch, frozenset({'split'}))}
    assert [command['kind'] for command in commands] == ['resume', 'pause', 'request_work_frontier']


def test_tail_work_requires_startup_and_real_cut_membership_even_with_a_spare_shell(monkeypatch):
    import time
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    from demiflow.execution.contracts.dataflow_errors import DataflowError

    execution = DataflowExecution.__new__(DataflowExecution)
    work = SimpleNamespace(stage_id='stage', partition_id='tail')
    from test_runtime_v3_action_driver_m03 import EndpointDouble
    idle = EndpointDouble(_allocation_id='idle', _work_binding=None)
    cuts = []
    live = EndpointDouble(_allocation_id='live', _boot_id='live-boot', _work_binding=('tail-work', 5))
    execution._endpoints = {'idle': idle, 'live': live}
    execution._phase_work_assignments = {'tail-work': ('live', 'live-boot', 4)}
    execution._started_works = {'tail-work'}
    deadline = time.monotonic() + 1
    with pytest.raises(DataflowError, match='original reservation'):
        execution._await_work_starts(('tail-work',), deadline=deadline)
    live._work_binding = ('tail-work', 4)
    execution._await_work_starts(('tail-work',), deadline=deadline)

    execution._pending_completions = {}
    execution._chunk_domains = {}
    execution._works = {'tail-work': work}
    execution._awaiting_release_image = execution._durable_residency = execution._publication_future = None
    execution._awaiting_capture_image = execution._capture_round = None
    execution._storage_pause_round = None
    execution._cut = execution._restore_image = None
    execution._done, execution._idle, execution._contributions = set(), {'live'}, {}
    execution._check_checkpoint_deadline = execution._start_checkpoint_deadline = lambda: None
    execution._state, execution._checkpoint_requested, execution._stopping = 'running', True, False
    execution._checkpoint_deferred = set()  # Idle shells are not capture participants.
    execution._phase_index, execution._phases, execution._completed_stages = 0, (('stage',),), set()
    execution._physical = SimpleNamespace(stages=(SimpleNamespace(partitions=('tail',)),),
        checkpoint_storage_bytes=None, bounds=SimpleNamespace(max_partitions=1))
    execution._graph = SimpleNamespace()
    execution._phase_capture_cohort = ()
    execution._exchange = SimpleNamespace(can_cut=lambda: True)
    execution._checkpoint = SimpleNamespace(sources_exhausted=lambda: False, inputs_complete=lambda: False,
        begin=lambda **membership: SimpleNamespace(**membership))
    # This component observes the original capture boundary; real capture,
    # durable material and ACKs are covered by the SDK tests in this file.
    class CaptureBoundary:
        def __init__(self, driver, works, owners, **kwargs):
            cuts.append((works, owners, kwargs))
            self.cut = SimpleNamespace(participants=(), final=kwargs['final'])
        def advance(self):
            pass
    monkeypatch.setattr('demiflow.execution.action_driver.checkpoint_capture.CaptureRound', CaptureBoundary)
    execution._whole_pending = {}
    execution._ensure_checkpoint_capacity = lambda: True
    execution._finite_phase_metadata = lambda *args, **kwargs: None
    execution._publish_ready_capture = lambda: None
    live._work_binding = None  # A shell without this Work cannot stand for its cut evidence.
    execution._advance_cut()
    assert execution._cut is None and not cuts
    live._work_binding = ('tail-work', 4)
    execution._advance_cut()
    assert len(cuts) == 1
    assert cuts[0][0] == {'tail-work': work}
    assert cuts[0][1] == {'tail-work': ('live', 'live-boot', 4)}
    assert not execution._cut.final and not execution._checkpoint_deferred


def test_one_worker_recovers_after_acknowledged_producer_stop_without_restarting_it(tmp_path, monkeypatch):
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    from test_checkpoint_finite_sdk import separated as _require_separate_stages

    _require_separate_stages(monkeypatch)
    retire, dispatch = DataflowExecution._retire_phase, DataflowExecution._dispatch_work
    original = {}
    activated = []

    def pipeline():
        return data.range(1000).limit(2).map(lambda row: row).take_all(max_rows=16, max_bytes=1024**2)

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

    def dispatch_unfinished(execution, lease, stage, work, **options):
        assert work.work_id != original['work']
        activated.append(work.work_id)
        return dispatch(execution, lease, stage, work, **options)

    limits = {'timeout_s': 65, 'checkpoint_rows': 4, 'checkpoint_unconfirmed_rows': 4,
              'checkpoint_interval_ms': 60000}
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=limits,
                execution=ExecutionConfig(workers=1, worker_mode='thread')) as run:
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_retire_phase', interrupt_after_stopped_wave)
                pipeline()

    with RunContext.resume(ref, execution=ExecutionConfig(workers=1, worker_mode='thread')) as run:
        before = run.journal.execution_commits('action-1')
        assert before[-1]['commit_id'] == original['commit_id']
        monkeypatch.setattr(DataflowExecution, '_dispatch_work', dispatch_unfinished)
        assert pipeline() == [{'id': 0}, {'id': 1}]
        facts = run.journal.execution_commits('action-1')
        assert activated and facts[:len(before)] == before and facts[-1]['status'] == 'acked'
        saved = StateArtifacts(run).read(facts[-1]['prepared']['state']['dataflow-cut-v3'])['image']['payload']
        assert saved['cut']['final'] and saved['completed_work'][original['work']]['digest'] == original['ref'].digest
