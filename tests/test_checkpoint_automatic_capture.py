"""The public Dataset drives capture/save/ACK without a manually registered cut."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import time
import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.state_artifacts import StateArtifacts


LIMITS = {'timeout_s': 20, 'checkpoint_timeout_s': 5,
    'checkpoint_rows': 2, 'checkpoint_unconfirmed_rows': 6,
    'checkpoint_interval_ms': 60000, 'max_scratch_bytes': 64 * 1024**2,
    'max_state_bytes': 1024**2, 'max_control_bytes': 4 * 1024**2,
    'max_row_bytes': 4096, 'max_batch_bytes': 4096}


def pipeline(count=16):
    return data.range(count).map(slow_identity, concurrency=1, node_concurrency=1)


def slow_identity(row):
    time.sleep(.02)
    return row


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_public_dataset_automatically_commits_local_boundary_before_final_completion(tmp_path, monkeypatch, worker_mode):
    observations, published = [], []
    from demiflow.execution.worker import snapshot
    capture, waits = snapshot.capture_snapshot, set()
    def capture_observed(*args, **kwargs):
        try:
            return capture(*args, **kwargs)
        except Exception as error:
            waits.add(str(error))
            raise
    monkeypatch.setattr(snapshot, 'capture_snapshot', capture_observed)
    original = DataflowExecution._handle_event
    def observe(execution, event):
        result = original(execution, event)
        if event.kind.startswith('checkpoint_'):
            observations.append(event.kind)
        return result
    monkeypatch.setattr(DataflowExecution, '_handle_event', observe)
    finish = DataflowExecution._finish_publication
    def finish_observed(execution, image):
        published.append(image)
        return finish(execution, image)
    monkeypatch.setattr(DataflowExecution, '_finish_publication', finish_observed)
    with RunContext.start(tmp_path / 'run', limits=LIMITS) as run, _local_execution(
            workers=1, partitions=1, worker_mode=worker_mode):
        try:
            result = pipeline().take_all(max_rows=16, max_bytes=65536)
        except BaseException as error:
            error.add_note('Observed capture waits: ' + repr(waits))
            error.add_note('Observed checkpoint events: ' + repr(observations))
            raise
        assert result == [{'id': i} for i in range(16)]
        facts = run.journal.execution_commits('action-1')
        local = [image for image in published if any(c.local_boundary_ref is not None for c in image.contributions)]
        assert len(local) >= 2 and not local[0].cut.final
        assert any(c.sources[0].next_sequence > 0 for c in local[0].contributions)
        assert published[-1].cut.final
        assert [fact['commit_id'] for fact in facts if fact['status'] == 'acked'] == [image.commit_id for image in published]
        final = StateArtifacts(run).read(facts[-1]['prepared']['state']['dataflow-cut-v3'])['image']['payload']
        assert final['cut']['final']
    assert observations.count('checkpoint_captured') == observations.count('checkpoint_saved')
    assert observations.count('checkpoint_saved') == observations.count('checkpoint_released')


def test_natural_completion_wins_delayed_original_capture_without_synthetic_save(tmp_path, monkeypatch):
    from demiflow.execution.hosts.endpoints import _EndpointBase
    request, handle = _EndpointBase.request_capture, DataflowExecution._handle_event
    deferred, observed, events = {}, [], []
    def delayed(endpoint, command):
        assert endpoint._allocation_id not in deferred
        deferred[endpoint._allocation_id] = (endpoint, command)
    def delivered_after_completion(execution, event):
        events.append(event.kind)
        if event.kind == 'work_finished' and event.allocation_id in deferred:
            endpoint, command = deferred.pop(event.allocation_id)
            request(endpoint, command)
        result = handle(execution, event)
        if event.kind == 'terminal' and not deferred and not observed:
            execution.request_checkpoint()
        if event.kind.startswith('checkpoint_'):
            observed.append(event.kind)
        return result
    monkeypatch.setattr(_EndpointBase, 'request_capture', delayed)
    monkeypatch.setattr(DataflowExecution, '_handle_event', delivered_after_completion)
    with RunContext.start(tmp_path / 'run', limits={**LIMITS, 'checkpoint_rows': 6}) as run, _local_execution(
            workers=1, partitions=1, worker_mode='thread'):
        try:
            assert pipeline(4).take_all(max_rows=4, max_bytes=65536) == [{'id': i} for i in range(4)]
        except BaseException as error:
            error.add_note('Original events: ' + repr(events))
            error.add_note('Deferred capture: ' + repr(list(deferred)))
            raise
        assert all(fact['status'] == 'acked' for fact in run.journal.execution_commits('action-1'))
    assert observed == ['checkpoint_completed']
    assert not deferred


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_public_dataset_cold_resume_from_actual_nonzero_local_boundary(tmp_path, monkeypatch, worker_mode):
    from test_whole_work_sdk_recovery import InterruptedAfterAcknowledgement
    finish = DataflowExecution._finish_publication
    acknowledged = []
    def interrupt_after_ack(execution, image):
        if any(value.local_boundary_ref is not None for value in image.contributions):
            assert not image.cut.final
            acknowledged.append(image)
            raise InterruptedAfterAcknowledgement()
        return finish(execution, image)
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=LIMITS) as run, _local_execution(
                workers=1, partitions=1, worker_mode=worker_mode):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_finish_publication', interrupt_after_ack)
                pipeline().take_all(max_rows=16, max_bytes=65536)
    assert len(acknowledged) == 1
    assert any(0 < value.sources[0].next_sequence < 16 for value in acknowledged[0].contributions)
    with RunContext.resume(ref) as run, _local_execution(workers=1, partitions=1, worker_mode=worker_mode):
        before = run.journal.execution_commits('action-1')
        assert pipeline().take_all(max_rows=16, max_bytes=65536) == [{'id': i} for i in range(16)]
        assert run.journal.execution_commits('action-1')[:len(before)] == before


def test_automatic_capture_continues_inside_original_window_while_actual_save_blocks(tmp_path, monkeypatch):
    from threading import Event
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import CheckpointArtifactPort
    entered, unblock, returned = Event(), Event(), Event()
    rows_while_saving = []
    put, handle = RunArtifactStore.put, DataflowExecution._handle_event
    def slow_original_store(store, chunks, **kwargs):
        if isinstance(store._journal, CheckpointArtifactPort) and not entered.is_set():
            entered.set()
            assert unblock.wait(3), 'business did not progress inside its already admitted six-row window'
            result = put(store, chunks, **kwargs)
            returned.set()
            return result
        return put(store, chunks, **kwargs)
    def observe(execution, event):
        result = handle(execution, event)
        if event.kind == 'terminal' and entered.is_set() and not returned.is_set():
            rows_while_saving.append(event.payload['block']['row_count'])
            if sum(rows_while_saving) >= 2:
                unblock.set()
        return result
    monkeypatch.setattr(RunArtifactStore, 'put', slow_original_store)
    monkeypatch.setattr(DataflowExecution, '_handle_event', observe)
    try:
        with RunContext.start(tmp_path / 'run', limits=LIMITS), _local_execution(
                workers=1, partitions=1, worker_mode='thread'):
            assert pipeline().take_all(max_rows=16, max_bytes=65536) == [{'id': i} for i in range(16)]
        assert entered.is_set() and returned.is_set() and sum(rows_while_saving) >= 2
    finally:
        unblock.set()
