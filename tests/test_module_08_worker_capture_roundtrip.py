"""08 original endpoint against actual 09 saver / 11 gap / 16 codecs.

The explicit in-process transport and memory store are IO fixtures; no installed,
saved or released event is fabricated. Requires the corresponding source overlay.
"""
from collections import deque
from types import SimpleNamespace as NS
import threading
import time

import pytest

pytest.importorskip('demiflow.execution.contracts.checkpoint_gap_control')
worker_cases = pytest.importorskip('test_module_09_gap_handoff')
from demiflow.execution.hosts.thread import ThreadHostEndpoint
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.frame_workspace import FrameWorkspace


@pytest.mark.parametrize('late', [False, True])
@pytest.mark.parametrize('deferred', [False, True])
def test_original_endpoint_waits_for_real_material_installation_and_retains_release(late, deferred):
    f = worker_cases.fixture()
    closed = []
    f.store.allocation_scope_id = None
    f.store.with_journal = lambda journal: f.store
    f.store.scoped = lambda *args, **kwargs: f.store
    f.store.close = lambda: closed.append(True)
    services = NS(bounds=f.bounds, assignment=f.assignment, store=f.store,
                  journal=object(), work=f.work, assignment_epoch=2)
    notices = deque()
    executor = DataflowWorkerExecutor(services=services, mailbox=NS(send=notices.append))
    executor.assignment = f.assignment
    executor._physical, executor._graph = NS(operator_checkpoint=None), NS()
    executor._frame_workspace = FrameWorkspace(f.bounds.max_resident_bytes, lambda why: None)
    runner = NS(e=executor, services=services, bounds=f.bounds, _work_binding=(f.work, 2),
        _condition=threading.RLock(), _step_lock=threading.Lock(), _inputs_sealed=True,
        _frame_call=worker_cases.frame_call, wake=lambda: None,
        _checkpoint_ingress={} if late else {'original': dict(payload=f.value, borrowed=None, processing=False)})
    executor._runner, executor._work_binding = runner, runner._work_binding

    endpoint = ThreadHostEndpoint.__new__(ThreadHostEndpoint)
    endpoint._services = NS(bounds=f.bounds)
    endpoint._assignment, endpoint._lease = f.assignment, f.assignment.lease
    endpoint._allocation_id, endpoint._boot_id = f.assignment.lease.allocation_id, f.assignment.lease.boot_id
    endpoint._scope_id = executor._identity()['scope_id']
    endpoint._activated = endpoint._work_started = True
    endpoint._closed_flag = endpoint._cleanup_completed = False
    endpoint._work_binding = (f.work.work_id, 2)
    endpoint._work_dispatch = (f.work, 2, None)
    endpoint._last_released_work = endpoint._last_checkpoint_release = endpoint._last_completed_capture = None
    endpoint._last_checkpoint_bundle_release = frozenset()
    endpoint._checkpoint_captures = {}; endpoint._checkpoint_capture_sizes = {}
    endpoint._checkpoint_capture_releases = {}; endpoint._capture_confirmations = {}
    endpoint._control_residency = endpoint._pending_work_send = None
    endpoint._events = deque()
    endpoint.send_business = executor.receive
    endpoint.flush_business = endpoint.deliver_pending_journal_replies = lambda: None
    pulls = []
    def pull(allocation_id, *, limit, admission):
        assert allocation_id == endpoint._allocation_id and admission is None
        pulls.append(True)
        if deferred and len(pulls) == 1:
            return ()  # Original business safe point has not run yet.
        executor._pump_checkpoint()
        return tuple(notices.popleft() for _ in range(min(limit, len(notices))))
    endpoint._connector = NS(pull=pull)
    try:
        if deferred:
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            with pytest.raises(DataflowError, match='awaits control progress'):
                endpoint.request_capture(f.wire)
            pending = endpoint._capture_confirmations[f.command.capture_id]
            assert not pending['installed'] and executor._checkpoint_handle is None
            with pytest.raises(DataflowError, match='Input waits'):
                endpoint._activity_command(dict(f.value, kind='data'))
            # Only the selected original delivery needs that material saver.
            # ACK/EOI and unrelated deliveries keep the original owner moving.
            assert endpoint._activity_command(dict(f.value, kind='edge_eoi'))['kind']=='edge_eoi'
            assert endpoint._activity_command(dict(f.value, kind='data', delivery_id='e'*64))['kind']=='data'
            deadline = pending['deadline']
        endpoint.request_capture(f.wire)
        key = f.command.capture_id
        if deferred:
            assert endpoint._capture_confirmations[key] is pending
            assert pending['deadline'] == deadline

        assert endpoint._capture_confirmations[key]['installed']
        state = executor._material_captures.pending[key]
        assert state.handle is not None and executor._checkpoint_handle is None
        if late:
            assert not state.saved
            executor._capture_delivery_gap(f.value, None)
        # Logical work release does not retire the original physical capture.
        endpoint._work_binding = executor._work_binding = None
        services.work = services.assignment_epoch = None
        seen = []
        deadline = time.monotonic() + 3
        while not any(event.kind == 'checkpoint_gap_saved' for event in seen) and time.monotonic() < deadline:
            seen.extend(endpoint.poll(max_events=16, deadline_ms=1000))
            executor._checkpoint_dirty.wait(.01)
            executor._checkpoint_dirty.clear()
        saved = next(event for event in seen if event.kind == 'checkpoint_gap_saved')
        fragment = worker_cases.control.decode_checkpoint_gap_saved(saved, bounds=f.bounds)['gap']
        assert fragment['coverage'] == f.command.gap_binding['start_range']
        assert sum(m['frame_end']-m['frame_start'] for m in fragment['recovery']['materials']) == 2
        assert key in endpoint._checkpoint_captures
        endpoint.request_capture(f.wire)  # Exact retry after work end keeps the same installed route.
        executor._checkpoint_saver.stop(deadline=time.monotonic()+2)
        executor.receive(dict(kind='receipt', cut_id=f.command.cut_id, capture_id=key,
            work_id=f.work.work_id, assignment_epoch=2, commit_id='9'*64, next_prefix=dict(inputs=[], outputs=[], output_positions=[])))
        executor._material_captures.release()
        released = next(event for event in endpoint.poll(max_events=16, deadline_ms=1000)
                        if event.kind == 'checkpoint_released')
        endpoint.acknowledge_checkpoint_release(released)
        assert not endpoint._checkpoint_captures and not endpoint._capture_confirmations
        assert closed == [True]
        assert not executor._material_captures.pending
        assert executor._frame_workspace.query() < f.bounds.max_resident_bytes
        executor._material_captures.advance_cut(f.command.cut_id)
        assert key in executor._material_captures.released
        executor._material_captures.advance_cut('e'*64)
        assert executor._frame_workspace.query() == f.bounds.max_resident_bytes
    finally:
        if executor._checkpoint_saver is not None:
            executor._checkpoint_saver.stop(deadline=time.monotonic()+2)


def test_original_endpoint_adoption_waits_for_actual_saver_after_work_release():
    f = worker_cases.fixture()
    h = worker_cases.business(f)  # Explicit fixture for the already frozen business safe point.
    h.command.role, h.command.work_id = 'business', f.work.work_id
    h.gap_handoff, h.work_binding = h.handoff, (f.work, 2)
    command = worker_cases.adoption(f, h)
    notices = deque()
    executor = DataflowWorkerExecutor(services=NS(bounds=f.bounds, assignment=f.assignment, store=f.store),
        mailbox=NS(send=notices.append))
    executor.assignment = f.assignment
    executor._checkpoint_handle = h
    executor._work_binding = None
    endpoint = ThreadHostEndpoint.__new__(ThreadHostEndpoint)
    endpoint._services = NS(bounds=f.bounds)
    endpoint._assignment = f.assignment
    endpoint._allocation_id, endpoint._boot_id = f.assignment.lease.allocation_id, f.assignment.lease.boot_id
    endpoint._scope_id = executor._identity()['scope_id']
    endpoint._work_binding = None
    endpoint._events, endpoint._control_residency = deque(), None
    endpoint._checkpoint_captures = {h.command.capture_id: h.command}
    endpoint._checkpoint_capture_sizes = {h.command.capture_id: 4096}
    state = dict(installed=True, deadline=time.monotonic()+3, adoptions={})
    endpoint._capture_confirmations = {h.command.capture_id: state}
    endpoint.send_business = executor.receive
    endpoint.flush_business = endpoint.deliver_pending_journal_replies = lambda: None
    pulls = []
    def pull(allocation_id, *, limit, admission):
        pulls.append(True)
        assert not state['adoptions'][f.command.capture_id]['confirmed']
        assert not notices
        h.handoff.apply()
        executor._emit_gap_adoptions(h)
        assert h.handoff.is_applied(worker_cases.gap_control.decode_checkpoint_gap_adopt(command, bounds=f.bounds))
        return tuple(notices.popleft() for _ in range(min(limit, len(notices))))
    endpoint._connector = NS(pull=pull)
    try:
        event = endpoint.adopt_checkpoint_gap(command, deadline_ms=1000)
        assert event is state['adoptions'][f.command.capture_id]['event']
        assert event.kind == 'checkpoint_gap_adopted'
        assert state['adoptions'][f.command.capture_id]['confirmed'] and len(pulls) == 1
        assert endpoint.adopt_checkpoint_gap(command, deadline_ms=1000) is event
        assert len(pulls) == 1
        h.handoff.close_sets([worker_cases.closed_set(f, command)])
        h.handoff.require_complete()
    finally:
        h.gaps[0].close()
