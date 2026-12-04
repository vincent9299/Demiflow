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
    # Capturing may need ACKs in the driver's original event queue. Never
    # block that control loop here; retain the command/deadline and retry
    # after it has processed those events. Completion is an alternate actual
    # outcome, not evidence that a new capture was installed.
    if not state['installed'] and not state.get('completed'):
        pump(endpoint, deadline=state['deadline'])
    if not state['installed'] and not state.get('completed'):
        raise DataflowError('CAPACITY_PENDING', 'Original capture installation awaits control progress', retryable=True)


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
        # Retain the authenticated object, including its original work identity.
        # A retry must replay this receipt, never fabricate an equivalent event.
        # The Worker may emit a fresh transport operation for the same exact
        # authenticated ACK after a lost reply. Keep our first original event.
        # decode_checkpoint_gap_adopted already checks all command facts.
        adoption.setdefault('event', event)
        adoption['confirmed'] = True
    return True


def adopt(endpoint, command, *, deadline_ms):
    from .endpoints import _startup_deadline
    from ..contracts.checkpoint_gap_control import decode_checkpoint_gap_adopt
    from ..contracts.dataflow import thaw_json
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
        from ..contracts.control_memory import owned_control_memory
        from ..contracts.checkpoint_gap_control import checkpoint_gap_adopted
        # Pre-admit both original command and later receipt before sending.
        # The raw ingress hold can then retire while the actual ACK is replayed.
        size = (65536 + 4 * owned_control_memory(value, maximum=endpoint._services.bounds.max_control_bytes)
                + 4 * owned_control_memory(checkpoint_gap_adopted(value, bounds=endpoint._services.bounds),
                                          maximum=endpoint._services.bounds.max_control_bytes))
        if (len(state['adoptions']) >= endpoint._services.bounds.max_pending_events
                or sum(endpoint._checkpoint_capture_sizes.values()) + size > endpoint._services.bounds.max_control_bytes):
            raise DataflowError('CAPACITY_PENDING', 'Original capture adoption window is full', retryable=True)
        account = getattr(endpoint, '_control_residency', None)
        hold = None if account is None else account.acquire(size, lane='control')
        if account is not None and hold is None:
            raise DataflowError('CAPACITY_PENDING', 'Gap adoption awaits original control credit', retryable=True)
        state['adoptions'][key] = adoption = dict(command=value, confirmed=False,
            deadline=min(deadline, state['deadline']), hold=hold)
        endpoint._checkpoint_capture_sizes[capture.capture_id] += size
    elif adoption['command'] != value:
        raise DataflowError('FENCED', 'Gap retry changed its original reliable fragment')
    if adoption['confirmed']:
        return adoption['event']
    from .endpoints import _startup_remaining
    _startup_remaining(adoption['deadline'])
    endpoint.send_business(thaw_json(value))
    endpoint.flush_business()
    if not adoption['confirmed']:
        pump(endpoint, deadline=min(deadline, adoption['deadline']))
    if not adoption['confirmed']:
        raise DataflowError('CAPACITY_PENDING', 'Original adoption awaits driver event consumption', retryable=True)
    return adoption['event']


def retire(endpoint, capture_id):
    """Retire retained receipts only after authenticated capture/physical exit."""
    state = endpoint._capture_confirmations.pop(capture_id, None)
    if state is not None:
        for adoption in state['adoptions'].values():
            hold = adoption.get('hold')
            if hold is not None:
                hold.release()
