"""Physical exit waits for the original cleanup pump and retains failed owners."""
import threading
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.mailbox import ControlMailbox
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def executor():
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    closed = []
    store = NS(close=lambda: closed.append('store'))
    services = NS(bounds=bounds, store=store, assignment=None, diagnostics=None)
    mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    result = DataflowWorkerExecutor(services=services, mailbox=mailbox)
    result._source_run = None
    result._timeout_ms = 200
    result._state = 'loaded'
    result._work_start_thread = threading.Thread(target=result._serve_work, daemon=True)
    result._work_start_thread.start()
    return result, closed


class Peer:
    def __init__(self, worker, *, fail_first=False):
        self.worker, self.fail_first = worker, fail_first
        self.ready = threading.Event()
        self.released = threading.Event()
        self.closes = 0
        self.release_thread = None

    def set_local_receiver(self, receiver):
        assert receiver is None

    def set_local_enqueue(self, receiver):
        assert receiver is None

    def drain_releases(self, *, limit):
        if self.ready.is_set() and threading.current_thread() is self.worker._work_start_thread:
            self.release_thread = threading.current_thread()
            self.released.set()
        return 0

    def close(self, *, deadline_ms, cancelled):
        self.closes += 1
        assert self.worker._work_start_thread.is_alive() and not self.worker._service_stop
        if self.fail_first and self.closes == 1:
            raise DataflowError('UNKNOWN_EFFECT', 'original borrowed view remains')
        self.ready.set()
        self.worker._wake_transport()
        assert self.released.wait(1), 'the original cleanup thread stopped before late release'


def test_peer_release_is_pumped_before_the_original_service_thread_stops():
    worker, closed = executor()
    peer = worker._peer = Peer(worker)
    try:
        worker.close()
        assert worker._closed and closed == ['store']
        assert peer.release_thread is worker._work_start_thread
        assert not worker._work_start_thread.is_alive()
    finally:
        if not worker._closed:
            worker._peer = None
            worker.close()


def test_failed_peer_close_keeps_original_pump_store_and_owner_for_retry():
    worker, closed = executor()
    peer = worker._peer = Peer(worker, fail_first=True)
    try:
        with pytest.raises(BaseExceptionGroup, match='worker cleanup failed'):
            worker.close()
        assert not worker._closed and not worker._service_stop and closed == []
        assert worker._work_start_thread.is_alive() and worker._peer is peer
        peer.ready.set()
        worker._wake_transport()
        assert peer.released.wait(1)
        worker.close()
        assert worker._closed and closed == ['store'] and peer.closes == 2
    finally:
        if not worker._closed:
            worker._peer = None
            worker.close()


@pytest.mark.parametrize('fail_cleanup', [False, True])
def test_load_failure_closes_actual_acquired_peer_outside_control_lock(monkeypatch, fail_cleanup):
    from demiflow.execution.seal import plan
    worker, closed = executor()
    worker._state = 'constructed'
    from test_runtime_v3_c import make
    stage = make('StageSpec', stage_id='stage', occurrences=())
    assignment = NS(action_id='action', plan_id='plan', plan_revision=0, sealed=NS(constants_ref=make('ArtifactRef')), stages=(stage,),
        capture_cohort=(), request_bindings=None, inputs=(), outputs=(), source_splits=(),
        bounds=worker._services.bounds, physical_binding={'effective_resources':
            {'memory_bytes': worker._services.bounds.max_resident_bytes}})
    worker._services.programs = {}
    worker._services.request_bindings = None
    worker._services.with_source_snapshots = lambda snapshots: worker._services
    physical = NS(plan_id='plan', plan_revision=0, stages=(stage,), sources=(), chunk_policies={},
                  exchanges=(), splits=())
    graph = make('DataflowGraph', nodes=(), edges=(), jobs=())
    monkeypatch.setattr(plan, 'load_sealed_dataflow', lambda *a, **k: (graph, physical, {'programs': {}}))
    # Public06/08/16 contract doubles isolate the original cleanup scenario.
    #09's composition query/subtraction and the acquired-peer failure are real.
    from demiflow.execution.hosts import configuration
    from demiflow.execution.contracts import physical_composition
    monkeypatch.setattr(plan, 'program_loading_bound', lambda *a, **k: {'loading_bytes': 4096}, raising=False)
    monkeypatch.setattr(configuration, 'instance_control_requirements', lambda *a, **k: {'control_bytes': 8192})
    grant = object()
    worker._services.journal = NS(_grant=lambda: grant)
    def validate(value, *, physical, grant, control_bytes, loading_bytes, bounds):
        assert value is assignment and grant is worker._services.journal._grant()
        return dict(resident_groups=(), fixed_bytes=control_bytes+loading_bytes,
                    work_window_bytes={'stage': bounds.max_resident_bytes//2})
    monkeypatch.setattr(physical_composition, 'validate_physical_assignment', validate)
    monkeypatch.setattr(worker, '_validate_assignment', lambda value: None)
    monkeypatch.setattr(worker, '_prepare_factories', lambda *a: None)
    monkeypatch.setattr(worker, '_prepare_execution_slots', lambda *a: None)
    primary = RuntimeError('transport setup failed after acquisition')
    peer = Peer(worker, fail_first=fail_cleanup)
    paths = []
    def prepare(value):
        worker._peer = peer
        paths.append(worker._cache)
        raise primary
    monkeypatch.setattr(worker, '_prepare_transport', prepare)
    try:
        with pytest.raises(RuntimeError) as error:
            worker.load(assignment)
        assert error.value is primary and worker._peer is peer
        if fail_cleanup:
            assert 'load cleanup remains pending' in primary.__notes__[0]
            assert worker._state == 'cleanup_failed' and paths[0].exists()
            assert not worker._closed and closed == []
            worker.close()
        assert worker._closed and closed == ['store'] and not paths[0].exists()
        assert not worker._work_start_thread.is_alive()
        assert peer.release_thread is worker._work_start_thread
    finally:
        if not worker._closed:
            worker.close()


def test_failed_kernel_detach_is_not_bypassed_by_pool_close():
    worker, closed = executor()
    pool_calls, kernel_calls = [], []
    def close_kernel():
        kernel_calls.append('close')
        if len(kernel_calls) == 1:
            raise DataflowError('UNKNOWN_EFFECT', 'adapter still owns its transport')
    kernel = NS(close=close_kernel)
    worker._kernels = {'original': kernel}
    worker._instance_pool = NS(close=lambda **kw: pool_calls.append('close'))
    try:
        with pytest.raises(BaseExceptionGroup, match='worker cleanup failed'):
            worker.close()
        assert worker._kernels == {'original': kernel}
        assert pool_calls == [] and closed == [] and worker._work_start_thread.is_alive()
        worker.close()
        assert kernel_calls == ['close', 'close'] and pool_calls == ['close']
        assert worker._closed and not worker._work_start_thread.is_alive()
    finally:
        if not worker._closed:
            worker.close()


def test_incomplete_startup_retains_original_resources_until_operation_exits():
    worker, closed = executor()
    worker._work_service_operation_lock.acquire()
    try:
        with pytest.raises(DataflowError, match='startup or release'):
            worker.close()
        assert not worker._closed and closed == [] and worker._work_start_thread.is_alive()
    finally:
        worker._work_service_operation_lock.release()
        worker.close()
    assert worker._closed and closed == ['store']


def test_real_save_exit_is_required_before_capture_roots_or_store_close():
    worker, closed = executor()
    exited, retired = threading.Event(), []
    class Saver:
        busy = False
        def take_completed(self):
            return None
        def stop(self, *, deadline):
            if not exited.is_set():
                raise DataflowError('DEADLINE_EXCEEDED', 'real save still running')
        def discard_stopped_completion(self):
            assert exited.is_set() and not worker._work_start_thread.is_alive()
            retired.append('result')
    handle = NS(close_roots=lambda: retired.append('roots'),
                services=NS(store=NS(close=lambda: retired.append('capture-store'))),
                command=NS(capture_id='capture'))
    worker._checkpoint_saver, worker._checkpoint_handle = Saver(), handle
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    worker._frame_workspace = FrameWorkspace(4 << 20, lambda _: None)
    worker._frame_workspace.release_capture = lambda _: retired.append('window')
    try:
        with pytest.raises(DataflowError, match='real save still running'):
            worker.close()
        assert retired == closed == [] and worker._checkpoint_handle is handle
        assert worker._work_start_thread.is_alive() and not worker._checkpoint_cleanup
        exited.set()
        worker.close()
        assert retired == ['roots', 'capture-store', 'window', 'result']
        assert worker._closed and closed == ['store']
    finally:
        exited.set()
        if not worker._closed:
            worker.close()
