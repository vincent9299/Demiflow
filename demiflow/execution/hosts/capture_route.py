"""Bounded original capture confirmations, independent of current work."""
import time

from ..contracts.dataflow_errors import DataflowError


def pump(endpoint, *, deadline):
    """Continue the original owner channel without consuming driver events."""
    from .endpoints import _startup_remaining, LocalHostEndpoint
    _startup_remaining(deadline)
    endpoint.deliver_pending_journal_replies()
    room = endpoint._services.bounds.max_pending_events - len(endpoint._events)
    if room <= 0:
        raise DataflowError('CAPACITY_PENDING', 'Capture confirmation retains original queued events', retryable=True)
    if isinstance(endpoint, LocalHostEndpoint):
        frames = endpoint._read_control(max_messages=room, deadline=deadline)
        if frames is None:
            raise DataflowError('UNKNOWN_EFFECT', 'Original capture connection closed before confirmation')
        for frame in frames:
            if endpoint._capture_stop_reply(frame):
                continue
            if frame.get('type') == 'worker_event':
                endpoint._early_event(endpoint._event_from_control_frame(frame))
            elif frame.get('kind') in ('Register', 'Ready', 'Heartbeat') and endpoint._model is not None:
                endpoint._model.handle(frame, now_ms=int(time.time() * 1000))
                endpoint._finish_control_frame(frame)
            else:
                raise DataflowError('FENCED', 'Capture wait received an unrelated response')
        if not frames:
            endpoint._wait_for_process_control(min(.01, max(0, deadline-time.monotonic())))
    elif hasattr(endpoint, '_pull_ready'):
        for event in endpoint._pull_ready(limit=room, wait_s=.01, deadline=deadline):
            endpoint._early_event(event)
    else:
        events = endpoint._connector.pull(endpoint._allocation_id, limit=room,
            admission=None if endpoint._control_residency is None else endpoint._control_residency.admit_event)
        for event in events:
            endpoint._early_event(event)
        if not events:
            time.sleep(min(.01, max(0, deadline-time.monotonic())))


def await_installed(endpoint, capture_id):
    state = endpoint._capture_confirmations[capture_id]
    while not state['installed']:
        pump(endpoint, deadline=state['deadline'])


def observe(endpoint, event):
    if event.kind not in ('checkpoint_capture_installed', 'checkpoint_gap_adopted'):
        return False
    from ..contracts.checkpoint_gap_control import decode_checkpoint_capture_installed, decode_checkpoint_gap_adopted
    capture = endpoint._checkpoint_captures.get(event.payload['capture_id'])
    if capture is None:
        raise DataflowError('FENCED', 'Confirmation has no original retained capture')
    state = endpoint._capture_confirmations[capture.capture_id]
    if event.kind == 'checkpoint_capture_installed':
        decode_checkpoint_capture_installed(event, command=capture, bounds=endpoint._services.bounds)
        state['installed'] = True
    else:
        adoption = state['adoptions'].get(event.payload['material_capture_id'])
        if adoption is None:
            raise DataflowError('FENCED', 'Gap confirmation has no original pending adoption')
        decode_checkpoint_gap_adopted(event, command=adoption['command'], bounds=endpoint._services.bounds)
        adoption['confirmed'] = True
    return True


def adopt(endpoint, command, *, deadline_ms):
    from .endpoints import _startup_deadline
    from ..contracts.checkpoint_gap_control import decode_checkpoint_gap_adopt
    from ..contracts.dataflow import thaw_json
    from ..contracts.recovery_contract import document
    deadline = _startup_deadline(deadline_ms)
    value = decode_checkpoint_gap_adopt(command, bounds=endpoint._services.bounds)
    capture = endpoint._checkpoint_captures.get(value['capture_id'])
    if (capture is None or capture.role != 'business'
            or (capture.cut_id, capture.work_id, capture.assignment_epoch) !=
               (value['cut_id'], value['work_id'], value['assignment_epoch'])):
        raise DataflowError('FENCED', 'Gap adoption differs from its original business capture')
    state = endpoint._capture_confirmations[capture.capture_id]
    if not state['installed']:
        raise DataflowError('CAPACITY_PENDING', 'Original business capture installation is unconfirmed', retryable=True)
    key = value['material_capture_id']
    adoption = state['adoptions'].get(key)
    if adoption is None:
        size = 1024 + len(document(thaw_json(value), endpoint._services.bounds.max_control_bytes)) * 8
        if (len(state['adoptions']) >= endpoint._services.bounds.max_pending_events
                or sum(endpoint._checkpoint_capture_sizes.values()) + size > endpoint._services.bounds.max_control_bytes):
            raise DataflowError('CAPACITY_PENDING', 'Original capture adoption window is full', retryable=True)
        state['adoptions'][key] = adoption = dict(command=value, confirmed=False,
            deadline=min(deadline, state['deadline']))
        endpoint._checkpoint_capture_sizes[capture.capture_id] += size
    elif adoption['command'] != value:
        raise DataflowError('FENCED', 'Gap retry changed its original reliable fragment')
    if adoption['confirmed']:
        return
    from .endpoints import _startup_remaining
    _startup_remaining(adoption['deadline'])
    endpoint.send_business(thaw_json(value))
    endpoint.flush_business()
    while not adoption['confirmed']:
        pump(endpoint, deadline=min(deadline, adoption['deadline']))
