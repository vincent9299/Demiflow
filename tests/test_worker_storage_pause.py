"""09 uses the original service/business loops and real 14 lease transitions."""
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import threading
import time
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.lease import exclusive_access
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_runtime_v3_artifact_accounting import store_fixture


def wait_for(predicate):
    deadline = time.monotonic() + 3
    while not predicate():
        if time.monotonic() > deadline:
            pytest.fail('original service did not observe the actual transition')
        threading.Event().wait(.005)


def command(work=None, epoch=None):
    return dict(kind='checkpoint_storage_pause', pause_id=identity('pause'), work_id=work,
                assignment_epoch=epoch, expected_revision=1, confirmed_commit_id=identity('ACK'), deadline_ms=3000)


def executor(store):
    assignment = NS(run_id='run', attempt=1, fence='fence', action_id='action', plan_id=identity('plan'),
                    plan_revision=1, lease=NS(allocation_id='allocation', boot_id='boot'), stages=())
    events = []
    services = NS(bounds=store._bounds, store=store, assignment=assignment)
    worker = DataflowWorkerExecutor(services=services, mailbox=NS(send=events.append))
    worker.assignment, worker._state = assignment, 'loaded'
    return worker, events


@contextmanager
def service(worker):
    thread = threading.Thread(target=worker._serve_work, name='original-worker-service')
    worker._work_start_thread = thread
    thread.start()
    try:
        yield
    finally:
        with worker._work_condition:
            worker._service_stop = True
            worker._work_condition.notify_all()
        thread.join(3)
        assert not thread.is_alive()


def test_original_service_waits_for_actual_writer_and_resumes_original_lease(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        worker, events = executor(store)
        for kind in ('idle', 'progress', 'operator_checkpoint'):
            with pytest.raises(DataflowError, match='original work binding'):
                worker._event(kind, payload={})
        with pytest.raises(DataflowError, match='original work binding'):
            worker._event('checkpoint_storage_quiesced', payload={}, work_binding=(None, 1))
        entered, finish = threading.Event(), threading.Event()
        threads = []
        actual_pause = store.pause_checkpoint_storage
        def pause(value):
            threads.append(threading.current_thread().name)
            return actual_pause(value)
        monkeypatch.setattr(store, 'pause_checkpoint_storage', pause)
        def chunks():
            entered.set()
            assert finish.wait(3)
            yield b'original writer'
        with ThreadPoolExecutor(1) as pool, service(worker):
            writing = pool.submit(store.put, chunks(), max_bytes=64, media_type='application/octet-stream')
            assert entered.wait(2)
            worker.receive(command())
            wait_for(lambda: store._io_gate.pause_id is not None)
            assert not events and store._writer_lease is not None
            finish.set()
            ref = writing.result(2)
            wait_for(lambda: any(event.kind == 'checkpoint_storage_quiesced' for event in events))
            paused = events[-1]
            assert paused.work_id is None and paused.payload['lease_identity'] == store._lease_identity
            assert set(threads) == {'original-worker-service'}
            with exclusive_access(store.root, store._lease_identity):
                with pytest.raises(DataflowError, match='storage is paused'):
                    next(store.read(ref, max_bytes=64))
            worker.receive(dict(command(), kind='checkpoint_storage_resume'))
            wait_for(lambda: any(event.kind == 'checkpoint_storage_resumed' for event in events))
            assert store._writer_lease is not None and b''.join(store.read(ref, max_bytes=64)) == b'original writer'
            before = len(events)
            worker.receive(dict(command(), kind='checkpoint_storage_resume'))
            assert len(events) == before + 1 and events[-1] is events[-2]


def test_exited_business_consumes_each_pause_cleanup_before_the_next_pause(monkeypatch):
    from demiflow.execution.worker.business_thread import WorkBusinessThread
    owner = WorkBusinessThread(lambda: None, failed=lambda error: pytest.fail(str(error)), wake=lambda: None)
    runner = object.__new__(WorkerGraphRunner)
    runner._business_owner = owner
    runner._storage_pause_id = None
    runner._storage_pause_ready = False
    runner._storage_run_exited = True
    runner._condition = threading.Condition()
    runner._step_lock = threading.Lock()
    runner._active_finishes = {}
    runner.e = NS(_kernels={})
    calls = []
    monkeypatch.setattr(runner, 'wake', lambda: None)
    monkeypatch.setattr(runner, '_suspend_storage_readers', lambda: calls.append(threading.get_ident()))
    owner.start()
    try:
        owner.wait_done(deadline=time.monotonic() + 3)
        for pause in ('first', 'second'):
            runner.request_storage_pause(pause)
            wait_for(runner.prepare_storage_pause)
            assert owner._job is None
            runner.resume_storage(pause)
        assert calls == [owner.thread.ident, owner.thread.ident]
    finally:
        owner.drain_cleanup(deadline=time.monotonic() + 3)
        owner.close(deadline=time.monotonic() + 3)


@pytest.mark.parametrize('gate_started', [False, True])
def test_early_resume_observes_real_gate_and_keeps_last_released_work(tmp_path, monkeypatch, gate_started):
    with store_fixture(tmp_path) as (_, store, _):
        worker, events = executor(store)
        work = PartitionWork('demiflow.partition_work.v1', identity('old work'), 'stage', 'partition', (), ())
        worker._last_released_work = work
        worker._last_released = ((work.work_id, 4, None), None)
        pause = command(work.work_id, 4)
        methods = []
        original_pause, original_resume = store.pause_checkpoint_storage, store.resume_checkpoint_storage
        def pausing(value):
            methods.append('pause')
            return original_pause(value)
        def resuming(value):
            methods.append('resume')
            return original_resume(value)
        monkeypatch.setattr(store, 'pause_checkpoint_storage', pausing)
        monkeypatch.setattr(store, 'resume_checkpoint_storage', resuming)
        # Deliberately deliver both commands before the original service runs.
        worker.receive(pause)
        native = store.native_owner_lease() if gate_started else None
        if gate_started:
            worker._pump_storage_pause()
            assert not events and store._writer_lease is not None
        worker.receive(dict(pause, kind='checkpoint_storage_resume'))
        with service(worker):
            wait_for(lambda: bool(events))
            assert [event.kind for event in events] == ['checkpoint_storage_resumed'], events
            assert (events[0].work_id, events[0].assignment_epoch) == (work.work_id, 4)
            assert methods == ['pause', 'resume']
            assert worker._work_binding is None  # Cleanup never restored old business.
            assert store._writer_lease is not None
            with pytest.raises(DataflowError, match='reopen'):
                worker.receive(pause)
        if native is not None:
            native.close()


def test_literal_read_really_closes_and_continues_from_original_unconsumed_cursor(tmp_path, source_openings):
    from demiflow.data.sources import ItemsSource
    from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits, open_source_reader
    from demiflow.execution.sources.literal_source import literal_reference
    from test_runtime_v3_literal_source import example, services_for, _policy
    with store_fixture(tmp_path) as (_, store, _):
        bounds = replace(store._bounds, max_state_bytes=4096, max_row_bytes=8192, max_batch_bytes=16384)
        source = ItemsSource(example())
        snapshot = snapshot_source(source, action=NS(action_id='storage-pause-literal'), store=store,
            bounds=bounds, policy=_policy(store))
        reader = open_source_reader(snapshot, plan_source_splits(snapshot, source, target_partitions=1,
            bounds=bounds, required_domain='literal-domain')[0],
            cursor=None, services=services_for(store, bounds, snapshot, literal_reference(source, bounds)), register_opening=source_openings.append)
        try:
            first = reader.next_record().record
            assert first.inline['i'] == 0 and store._io_gate.active > 0
            before = (dict(reader._offset), reader._next_sequence, reader._pending_record)
            reader.suspend_storage()
            assert store._io_gate.active == 0
            assert before == (dict(reader._offset), reader._next_sequence, reader._pending_record)
            store.pause_checkpoint_storage(identity('literal pause'))
            with exclusive_access(store.root, store._lease_identity):
                pass
            store.resume_checkpoint_storage(identity('literal pause'))
            assert reader.next_record().record.inline['i'] == 1
            assert reader._next_sequence == 2
        finally:
            source_openings[-1].close()


def test_saved_gap_read_pause_keeps_processed_ranges_and_never_repeats_callback(tmp_path):
    from test_worker_checkpoint_replay import _case
    from test_module_09_input_quantum import bind_original_handoff
    with store_fixture(tmp_path) as (_, store, _):
        runner, replay, *_ = _case(store)
        bind_original_handoff(runner)
        seen = []
        def push(occurrence, port, record):
            seen.append(record.inline['value'])
            yield from ()
        runner._push_steps = push
        try:
            replay.step(runner)
            before = replay.remaining()
            assert seen == ['second'] and store._io_gate.active > 0
            replay.suspend_storage()
            assert store._io_gate.active == 0 and replay.remaining() == before
            store.pause_checkpoint_storage(identity('gap pause'))
            store.resume_checkpoint_storage(identity('gap pause'))
            while replay.pending:
                replay.step(runner)
            assert seen == ['second', 'third']
        finally:
            replay.close()


def test_pause_keeps_control_live_while_original_callback_finishes_its_real_write(tmp_path):
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls, invoke_callback
    from test_runtime_v3_x import make_record
    with store_fixture(tmp_path) as (_, store, _):
        worker, events = executor(store)
        started, release, business_stop = threading.Event(), threading.Event(), threading.Event()
        calls = ConcurrentCalls(1, check_stop=lambda: None)
        class Kernel:
            _batch_ordinal = 0
            _batch = ()
            @property
            def pending_calls(self):
                return calls.pending
            @property
            def physical_calls_pending(self):
                return bool(calls.jobs)
            def poll(self, *, allow_batch):
                assert not allow_batch  # Drain admitted work, never a new timed batch.
                return calls.poll(wait_for=False)
        worker._kernels = {('operator', 'partition'): Kernel()}
        runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
        runner.e, runner.bounds = worker, store._bounds
        from demiflow.execution.worker.frame_workspace import FrameWorkspace
        worker._frame_workspace = FrameWorkspace(store._bounds.max_resident_bytes, lambda _: None)
        runner.services = NS(check_stop=lambda: None)
        runner._business_owner = None
        runner._work_binding = worker._work_binding
        runner._finished = runner._closed_inputs = set()
        runner._inputs_sealed = False
        runner._source_readers = {}
        runner._condition, runner._step_lock = threading.Condition(), threading.Lock()
        runner._storage_pause_id = None
        runner._storage_pause_ready = runner._storage_pause_candidate = runner._storage_run_exited = False
        runner._sealed_cut, runner._paused, runner._idle_sent = None, False, False
        runner._active_finishes, runner._read_batch, runner._checkpoint_replay = {}, None, None
        from collections import deque
        runner._queue, runner._cut_controls = deque(), deque()
        runner._finite_input = NS(close=lambda: None)
        runner._wake_generation = 0
        runner._enter_node, runner._leave_node = lambda occurrence: None, lambda previous: None
        output = []
        def emit(occurrence, record):
            output.append(record.inline['value'])
            yield from ()
        runner._output_steps = emit
        runner._frame_call = lambda function, *args, **kwargs: function(*args, **kwargs)
        worker._runner = runner
        def callback(_):
            started.set()
            assert release.wait(3)
            # This was admitted before pause. Rejecting this real final write
            # would fail the callback instead of draining its original work.
            store.put(iter((b'callback result',)), max_bytes=32, media_type='application/octet-stream')
            return make_record({'value': 'done'})
        def compute(slot):
            yield invoke_callback(callback, None)
        assert not list(calls.submit(compute, scope=lambda slot: identity('call'), input=make_record({'x': 0})))
        assert started.wait(2)
        def business():
            while not business_stop.is_set():
                if runner._storage_pause_id is not None:
                    runner.step(max_records=1, deadline_ms=20)
                business_stop.wait(.005)
        thread = threading.Thread(target=business, name='original-worker-business')
        thread.start()
        try:
            with service(worker):
                worker.receive(command())
                wait_for(lambda: runner._storage_pause_id is not None)
                assert not runner.prepare_storage_pause() and store._io_gate.pause_id is None
                worker.receive(command())  # Control remains available while callback is blocked.
                assert not events
                release.set()
                wait_for(lambda: any(event.kind == 'checkpoint_storage_quiesced' for event in events))
                assert output == ['done'] and not calls.pending
                worker.receive(dict(command(), kind='checkpoint_storage_resume'))
                wait_for(lambda: worker._storage_pause is None)
        finally:
            release.set()
            business_stop.set()
            thread.join(3)
            assert not thread.is_alive()
            calls.close(timeout=2)


def test_finite_stream_pause_keeps_actual_frame_position_and_no_duplicate_output(tmp_path):
    from test_runtime_v3_finite_borrow import fixture, make_seal
    from test_runtime_v3_finite_input_progress import reader
    from test_module_09_input_quantum import bind_original_handoff
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store, routing='rebalance')
        seal, _, expected = make_seal(services, spec)
        drain, runner, rows = reader(services, spec)
        bind_original_handoff(runner)
        from functools import partial
        runner._peer.bind_native_accounting(partial(runner.e._frame_workspace.account_native,
            bounds=runner.bounds), bounds=runner.bounds)
        def push(occurrence, port, record):
            rows.append(dict(record.inline))
            yield from ()
        runner._push_steps = push
        try:
            drain.adopt(spec.edge_id, seal)
            drain.step(max_records=1, deadline_ms=1000)
            cursor = drain.snapshot()
            assert store._io_gate.active > 0
            drain.close()
            assert store._io_gate.active == 0 and drain.snapshot() == cursor
            store.pause_checkpoint_storage(identity('finite pause'))
            store.resume_checkpoint_storage(identity('finite pause'))
            for _ in range(100):
                if not drain.step(max_records=1, deadline_ms=1000):
                    break
            assert rows == expected
        finally:
            drain.close()
            runner._peer.close()


@pytest.fixture
def source_openings():
    owners = []
    yield owners
    for owner in reversed(owners):
        owner.close()
