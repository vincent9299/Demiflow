"""One retained renewal on the original physical worker connection."""
import time
import uuid
from dataclasses import replace

from ..contracts.dataflow_errors import DataflowError


def renew(endpoint, renewed, *, deadline_ms):
    from .endpoints import _startup_deadline
    from ..contracts.lease_control import encode_lease_renewal, decode_lease_renewed
    deadline = _startup_deadline(deadline_ms)
    original = endpoint._lease
    pending = getattr(endpoint, '_lease_renewal', None)
    if not endpoint._activated or endpoint._cleanup_completed or endpoint._closed_flag:
        raise DataflowError('FENCED', 'Retired worker cannot confirm lease authority')
    if renewed == original and pending is not None and pending.get('confirmed'):
        return
    if (type(renewed) is not type(original)
            or renewed.expires_at_ms <= original.expires_at_ms
            or replace(renewed, expires_at_ms=original.expires_at_ms) != original):
        raise DataflowError('FENCED', 'Renewal changed or retired its original physical lease')
    if pending is not None and not pending.get('confirmed'):
        if pending['renewed'] != renewed:
            raise DataflowError('FENCED', 'Unconfirmed renewal retains its original target and operation')
    else:
        if pending is not None and pending['result'] is not None:
            result, pending['result'] = pending['result'], None
            endpoint._finish_control_frame(result)
            del result
        assignment = endpoint._assignment
        command = encode_lease_renewal(operation_id=uuid.uuid4().hex,
            run_id=assignment.run_id, attempt=assignment.attempt, fence=assignment.fence,
            allocation_id=original.allocation_id, boot_id=original.boot_id,
            previous_expires_at_ms=original.expires_at_ms, expires_at_ms=renewed.expires_at_ms,
            bounds=endpoint._services.bounds)
        endpoint._lease_renewal = pending = dict(command=command, renewed=renewed,
            result=None, future=None, confirmed=False)
    result = endpoint._renewal_roundtrip(pending, deadline=deadline)
    if 'error' in result:
        from ..contracts.dataflow_failures import restore_failure
        raise restore_failure(result['error'])
    decode_lease_renewed(result['receipt'], command=pending['command'], bounds=endpoint._services.bounds)
    # Only actual application authorizes local dispatch under the target expiry.
    endpoint._lease = renewed
    pending['confirmed'] = True


def capture_reply(endpoint, message):
    pending = getattr(endpoint, '_lease_renewal', None)
    if pending is None or message.get('response_to') != pending['command']['operation_id']:
        return False
    if set(message) not in ({'response_to', 'receipt'}, {'response_to', 'error'}):
        raise DataflowError('INVALID_CONTRACT', 'Renewal response has unexpected fields')
    from ..contracts.lease_control import decode_lease_renewed
    if 'error' not in message:
        decode_lease_renewed(message['receipt'], command=pending['command'], bounds=endpoint._services.bounds)
    if pending['result'] is not None and pending['result'] != message:
        raise DataflowError('FENCED', 'Renewal returned conflicting original responses')
    if pending['result'] is None:
        pending['result'] = message  # Keep the original decoded hold while retained.
    elif pending['result'] is not message:
        endpoint._finish_control_frame(message)
    return True


def socket_roundtrip(endpoint, pending, *, deadline):
    from .endpoints import _startup_remaining
    command = pending['command']
    if pending['result'] is None:
        # A finite retry sends exactly the same operation/old/target tuple.
        # The 09 owner only acknowledges its original applied value.
        endpoint.flush_business()
        endpoint._write_process_control({'type': 'lease_control', 'command': command}, deadline=deadline)
    while pending['result'] is None:
        _startup_remaining(deadline)
        endpoint.deliver_pending_journal_replies()
        frames = endpoint._read_control(max_messages=endpoint._services.bounds.max_pending_events, deadline=deadline)
        if frames is None:
            raise DataflowError('UNKNOWN_EFFECT', 'Original worker disconnected during renewal')
        for frame in frames:
            if capture_reply(endpoint, frame) or endpoint._capture_stop_reply(frame):
                continue
            if frame.get('type') == 'worker_event':
                endpoint._early_event(endpoint._event_from_control_frame(frame))
            elif frame.get('kind') in ('Register', 'Ready', 'Heartbeat') and endpoint._model is not None:
                endpoint._model.handle(frame, now_ms=int(time.time() * 1000))
                endpoint._finish_control_frame(frame)
            else:
                raise DataflowError('FENCED', 'Renewal received an unrelated control response')
        if pending['result'] is None and endpoint._events:
            raise DataflowError('CAPACITY_PENDING', 'Renewal awaits original driver event consumption', retryable=True)
        if not frames:
            endpoint._wait_for_process_control(max(0, deadline-time.monotonic()))
    return pending['result']


def application_reply(runtime, command, *, bounds):
    """Return only 09's actual application, through the original error envelope."""
    from ..contracts.lease_control import decode_lease_renewal, decode_lease_renewed
    from ..contracts.dataflow_failures import failure_payload
    from ..contracts.recovery_contract import document
    from ..contracts.dataflow import thaw_json
    command = decode_lease_renewal(command, bounds=bounds)
    try:
        result = runtime.receive(thaw_json(command))
        result = thaw_json(decode_lease_renewed(result, command=command, bounds=bounds))
        reply = dict(response_to=command['operation_id'], receipt=result)
    except Exception as error:
        reply = dict(response_to=command['operation_id'], error=failure_payload(error))
    from ..contracts.control_memory import SMALL_REPLY_BYTES
    document(reply, maximum=min(bounds.max_control_bytes, SMALL_REPLY_BYTES))
    return reply


def future_roundtrip(endpoint, pending, *, deadline, ray_backend=False):
    """Retain one original future and its receive reservation across timeout."""
    import json
    from ..contracts.control_memory import SMALL_REPLY_BYTES
    from .endpoints import _startup_remaining
    maximum = min(endpoint._services.bounds.max_control_bytes, SMALL_REPLY_BYTES)
    if pending['result'] is not None:
        return pending['result']
    if pending['future'] is None:
        _startup_remaining(deadline)
        if 'admission' not in pending:
            admission = (None if endpoint._control_residency is None else
                         endpoint._control_residency.frame_admission(object()))
            if admission is not None and not admission.reserve_pull(maximum):
                raise DataflowError('CAPACITY_PENDING', 'Original renewal response has no receive credit', retryable=True)
            pending['admission'] = admission
        if ray_backend:
            pending['future'] = endpoint._connector._actor(endpoint._allocation_id).renew_control.remote(pending['command'])
        else:
            pending['future'] = endpoint._connector.units[endpoint._allocation_id].submit('renew_control', pending['command'])
    future = pending['future']
    while True:
        _startup_remaining(deadline)
        endpoint.deliver_pending_journal_replies()
        if ray_backend:
            import ray
            ready, _ = ray.wait([future], timeout=min(.01, max(0, deadline-time.monotonic())))
            done = bool(ready)
        else:
            done = future.done()
        if done:
            raw = ray.get(future) if ray_backend else future.result()
            if type(raw) is not bytes or len(raw) > maximum:
                raise DataflowError('INVALID_CONTRACT', 'Original renewal response exceeded its byte bound')
            admission = pending['admission']
            if admission is not None:
                admission.drained(len(raw))
                result = admission.decode_frame(raw, json.loads)
            else:
                result = json.loads(raw)
            pending['future'] = None
            if ray_backend:
                del ready
            del future, raw
            if admission is not None:
                admission.drained(0)
            capture_reply(endpoint, result)
            return pending['result']
        room = endpoint._services.bounds.max_pending_events - len(endpoint._events)
        if room <= 0:
            raise DataflowError('CAPACITY_PENDING', 'Renewal retains original queued events', retryable=True)
        if ray_backend:
            events = endpoint._pull_ready(limit=room, wait_s=.01, deadline=deadline)
        else:
            events = endpoint._connector.pull(endpoint._allocation_id, limit=room,
                admission=None if endpoint._control_residency is None else endpoint._control_residency.admit_event)
            if not events:
                time.sleep(min(.01, max(0, deadline-time.monotonic())))
        for event in events:
            endpoint._early_event(event)
        if endpoint._events:
            raise DataflowError('CAPACITY_PENDING', 'Renewal awaits original driver event consumption', retryable=True)


def retire(endpoint, *, deadline):
    """Settle only the original renewal receive after proven physical cleanup."""
    pending = getattr(endpoint, '_lease_renewal', None)
    if pending is None:
        return
    future = pending['future']
    if future is not None:
        from .endpoints import _startup_remaining
        ray_backend = hasattr(endpoint, '_pull_ready')
        if ray_backend:
            import ray
        while True:
            _startup_remaining(deadline)
            if ray_backend:
                ready, unfinished = ray.wait([future], timeout=min(.01, max(0, deadline-time.monotonic())))
                done = bool(ready)
                del ready, unfinished
            else:
                done = future.done()
            if done:
                # K3 and the physical allocation are already retired. Discard
                # this exact completed response (including a terminal RPC error)
                # without applying a new lease or issuing a replacement request.
                pending['future'] = None
                del future
                break
            if not ray_backend:
                time.sleep(min(.01, max(0, deadline-time.monotonic())))
    if pending['result'] is not None:
        result, pending['result'] = pending['result'], None
        endpoint._finish_control_frame(result)
        del result
    admission = pending.get('admission')
    if admission is not None:
        admission.drained(0)
    endpoint._lease_renewal = None
