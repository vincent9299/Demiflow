"""Real mailbox/service threads, original SQLite and independently saved files."""
from contextlib import contextmanager
from dataclasses import replace
import json
import threading
import time
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.checkpoint.operator_control import OperatorCheckpointControl
from demiflow.execution.contracts.operator_checkpoint_control import decode_operator_checkpoint_request
from demiflow.execution.contracts.control_memory import journal_request_memory
from demiflow.execution.contracts.dataflow import ControlReply, WorkerEvent, thaw_json
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire, worker_rpc_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import MANIFEST_MEDIA, encode_operator_manifest
from demiflow.execution.contracts.operator_checkpoint_control import CONTROL_SCHEMA
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
from demiflow.execution.worker.mailbox import ControlMailbox
from demiflow.execution.worker.operator_checkpoint_channel import OperatorCheckpointChannel
from demiflow.execution.worker.operator_checkpoints import OperatorCheckpointSlot, OperatorCheckpoints
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.execution.worker.snapshot import CheckpointSaver
from test_checkpoint_plan_storage import pure
from _operator_ledger_fixture import prepared
from test_operator_checkpoint_journal import participants, saved_value, output, persist, cursor
from test_operator_checkpoint_contract import manifest as sample_manifest
from test_runtime_v3_x import make_bounds


def sample_candidate():
    return sample_manifest()['candidate']


def make_event(candidate, *, payload, operation_id=None):
    unit, origin = candidate['unit'], candidate['origin']
    operation_id = operation_id or worker_rpc_id(run_id=unit['run_id'], action_id=unit['action_id'],
        attempt=origin['attempt'], fence=origin['fence'], allocation_id=origin['allocation_id'],
        boot_id=origin['boot_id'], work_id=origin['work_id'], assignment_epoch=origin['assignment_epoch'],
        kind='operator_checkpoint', payload=payload)
    return WorkerEvent(schema='demiflow.dataflow_event.v4', kind='operator_checkpoint',
        operation_id=operation_id, run_id=unit['run_id'], plan_revision=unit['plan_revision'], **origin,
        scope_id='original-scope',
        controller_epoch=origin['attempt'], payload_ref=None, payload=payload)


def dispatch(control, payload, workspace):
    decoded = decode_operator_checkpoint_request(payload, bounds=control.bounds)
    return control.dispatch(decoded, workspace=workspace)


def request(candidate, *, sequence=1, phase='confirm', **extra):
    value = dict(schema=CONTROL_SCHEMA, phase=phase, sequence=sequence, candidate=candidate, **extra)
    value['operation_id'] = identity(value)
    return make_event(candidate, payload=value)


def test_registration_reuses_decoded_work_and_keeps_original_fences(tmp_path, monkeypatch):
    from demiflow.execution.contracts import dataflow_codec
    from demiflow.execution.contracts.operator_checkpoint_control import decode_operator_checkpoint_reply
    with prepared(tmp_path, data.range(1)) as (execution, _):
        ledger, members = participants(execution)
        candidate, work = members['source']
        event = request(candidate, phase='register',
            work_wire=encode_wire(work, type_name='PartitionWork', bounds=execution._bounds).decode())
        control = OperatorCheckpointControl(execution._action, ledger=ledger, store=execution._store,
            workspace_bytes=1 << 20, deadline=None)
        @contextmanager
        def workspace(size):
            yield size
        original, decoded = dataflow_codec.decode_wire, []
        def decode(*args, **kwargs):
            result = original(*args, **kwargs)
            if kwargs.get('type_name') == 'PartitionWork':
                decoded.append(result)
            return result
        monkeypatch.setattr(dataflow_codec, 'decode_wire', decode)
        with pytest.raises(DataflowError, match="decoded journal request"):
            control.dispatch(event.payload, workspace=workspace)
        reply = dispatch(control, event.payload, workspace)
        assert decoded == [work]
        assert decode_operator_checkpoint_reply(reply, event.payload, bounds=execution._bounds)['status'] == 'registered'
        wrong = replace(work, partition_id='foreign')
        forged = thaw_json(event.payload)
        forged['work_wire'] = encode_wire(wrong, type_name='PartitionWork', bounds=execution._bounds).decode()
        with pytest.raises(DataflowError, match='original work'):
            dispatch(control, forged, workspace)
        forged = thaw_json(event.payload)
        forged['candidate']['origin']['assignment_epoch'] += 1
        with pytest.raises(DataflowError, match='FENCED'):
            dispatch(control, forged, workspace)
        forged = thaw_json(event.payload)
        forged['candidate']['expected_version'] = forged['candidate']['version']
        with pytest.raises(DataflowError, match='predecessor'):
            dispatch(control, forged, workspace)
        control.bounds = replace(execution._bounds, max_control_bytes=128)
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            dispatch(control, event.payload, workspace)


def test_compact_receipt_still_authenticates_exact_request_and_phase():
    from demiflow.execution.contracts.operator_checkpoint_control import (
        decode_operator_checkpoint_reply, operator_checkpoint_receipt, operator_checkpoint_reply,
    )
    bounds, event = make_bounds(), request(sample_candidate())
    reply = operator_checkpoint_reply(event.payload, 'waiting', bounds=bounds)
    assert decode_operator_checkpoint_reply(reply, event.payload, bounds=bounds)['status'] == 'waiting'
    for field in ('operation_id', 'candidate_id'):
        with pytest.raises(DataflowError, match='FENCED'):
            decode_operator_checkpoint_reply(dict(reply, **{field: 'f' * 64}), event.payload, bounds=bounds)
    for phase, status in [('confirm', 'registered'), ('register', 'confirmed'), ('foreign', 'waiting')]:
        with pytest.raises(DataflowError, match='another phase'):
            operator_checkpoint_receipt(operation_id=reply['operation_id'], candidate_id=reply['candidate_id'],
                phase=phase, status=status)
    for field in ('operation_id', 'candidate_id'):
        values = {key: reply[key] for key in ('operation_id', 'candidate_id')}
        values[field] = 'invalid'
        with pytest.raises(DataflowError):
            operator_checkpoint_receipt(**values, phase='confirm', status='waiting')


def test_original_verification_workspace_refuses_oversize_before_recording_saved_head(tmp_path, monkeypatch):
    from dataclasses import asdict
    from demiflow.execution.contracts.operator_checkpoint import operator_unit_id
    with prepared(tmp_path, data.range(1)) as (execution, _):
        ledger = OperatorCheckpointJournal(execution._action.context.journal,
            execution._action.context.fence, execution._action.action_id)
        ledger.activate()
        _, members = participants(execution)
        candidate, work = members['source']
        ledger.register(candidate, work=work)
        value = saved_value(candidate, cursor=cursor(candidate, 0))
        raw = encode_operator_manifest(value, bounds=execution._bounds)
        reference = execution._store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
        event = request(candidate, phase='saved', manifest_ref=asdict(reference))
        held = []
        @contextmanager
        def workspace(size):
            held.append(size)
            try:
                yield size
            finally:
                held.pop()
        small = OperatorCheckpointControl(execution._action, ledger=ledger, store=execution._store,
            workspace_bytes=1024, deadline=None)
        with pytest.raises(DataflowError, match='workspace|resident budget'):
            dispatch(small, event.payload, workspace)
        assert not held and ledger.head(operator_unit_id(candidate['unit'], bounds=execution._bounds)) is None
        ledger.require_current_candidate(candidate)
        adequate = OperatorCheckpointControl(execution._action, ledger=ledger, store=execution._store,
            workspace_bytes=1 << 20, deadline=None)
        assert dispatch(adequate, event.payload, workspace)['status'] == 'confirmed'
        assert dispatch(adequate, request(candidate, sequence=2).payload, workspace)['status'] == 'confirmed'
        assert not held and thaw_json(ledger.head(operator_unit_id(candidate['unit'], bounds=execution._bounds))) == value
        from demiflow.execution.checkpoint import operator_control
        def forbidden(*args, **kwargs):
            raise AssertionError('Repeated save attempted to read or pin retired material')
        monkeypatch.setattr(operator_control, 'validate_saved_operator_manifest', forbidden)
        assert dispatch(adequate, event.payload, workspace)['status'] == 'confirmed'
        changed = request(candidate, phase='saved', manifest_ref=asdict(replace(reference, digest='f' * 64)))
        with pytest.raises(DataflowError, match='retired or unknown'):
            dispatch(adequate, changed.payload, workspace)
        following = dict(candidate, version=2, expected_version=1)
        ledger.register(following, work=work)
        cid, _, _ = persist(execution, ledger, saved_value(following, cursor=cursor(following, 0)))
        assert ledger.confirm(cid)
        ledger.finish(cid)
        with pytest.raises(DataflowError, match='retired or unknown'):
            dispatch(adequate, event.payload, workspace)


def test_control_wire_is_closed_versioned_and_bound_to_original_work():
    bounds = make_bounds()
    candidate = sample_candidate()
    event = request(candidate)
    raw = encode_wire(event, type_name='WorkerEvent', bounds=bounds)
    frame = json.loads(raw)
    assert frame['schema'] == 'demiflow.runtime_wire.v15'
    assert decode_wire(raw, type_name='WorkerEvent', bounds=bounds) == event
    demand = journal_request_memory(event, maximum=bounds.max_resident_bytes)
    assert not demand.completion and demand.retained_bytes > 0
    frame['schema'] = 'demiflow.runtime_wire.v14'
    with pytest.raises(DataflowError, match='unsupported wire schema'):
        decode_wire(json.dumps(frame).encode(), type_name='WorkerEvent', bounds=bounds)
    for changed in [dict(boot_id='foreign'), dict(work_id='f'*64), dict(assignment_epoch=2),
                    dict(plan_revision=3), dict(schema='demiflow.dataflow_event.v3', work_id=None, assignment_epoch=None)]:
        with pytest.raises(DataflowError, match='FENCED|INVALID_CONTRACT'):
            replace(event, **changed)
    for extra in [dict(cut_id='cut'), dict(work_wire=''), dict(manifest_ref={})]:
        with pytest.raises(DataflowError, match='unexpected fields'):
            replace(event, payload={**thaw_json(event.payload), **extra})


@pytest.mark.parametrize('phase', ['register', 'captured', 'saved', 'confirm'])
@pytest.mark.parametrize('canonical_work_wire', [False, True])
def test_closed_control_bound_covers_maximum_legal_fields(phase, canonical_work_wire):
    from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork
    from demiflow.execution.contracts.control_memory import control_frame_memory
    from demiflow.execution.contracts.operator_checkpoint_control import operator_checkpoint_control_bound
    bounds, maximum = make_bounds(), 2**63 - 1
    candidate = sample_candidate()
    for key in ('run_id', 'action_id', 'occurrence_id', 'partition_id', 'scope_id'):
        candidate['unit'][key] = 'u' * 128
    candidate['unit'].update(plan_revision=maximum, scope_kind='source')
    for key in ('fence', 'allocation_id', 'boot_id'):
        candidate['origin'][key] = 'o' * 128
    candidate['origin'].update(attempt=maximum, assignment_epoch=maximum)
    candidate.update(version=maximum, expected_version=maximum-1)
    work_size, extra = 1, {}
    if phase == 'register':
        references = tuple(ArtifactRef(digest='f' * 64, size_bytes=maximum, store_id='s' * 128,
            key=key * 1024, media_type=MANIFEST_MEDIA) for key in ('"', '\x00', '\U0010ffff'))
        work = PartitionWork('demiflow.partition_work.v1', candidate['origin']['work_id'],
            's' * 128, candidate['unit']['partition_id'],
            tuple(str(i).zfill(128) for i in range(32)), references)
        raw = encode_wire(work, type_name='PartitionWork', bounds=bounds)
        work_size, extra = len(raw), dict(work_wire=raw.decode())
    elif phase == 'captured':
        extra = dict(source_done=True, source_window_usage=[
            dict(grant=dict(grant_id=str(maximum-i), rows=maximum, bytes=maximum),
                 consumed_rows=maximum, consumed_bytes=maximum) for i in range(2)])
    elif phase == 'saved':
        extra = dict(manifest_ref=dict(digest='f'*64, size_bytes=maximum,
            store_id='s'*128, key='\x00'*1024, media_type=MANIFEST_MEDIA))
    event = request(candidate, sequence=maximum, phase=phase, **extra)
    event = replace(event, scope_id='s'*128, payload=thaw_json(event.payload))
    raw = encode_wire(event, type_name='WorkerEvent', bounds=bounds)
    assert decode_wire(raw, type_name='WorkerEvent', bounds=bounds) == event
    def nodes(value):
        return 1 + sum(nodes(v) for v in (value.values() if isinstance(value, dict)
                       else value if isinstance(value, list) else ()))
    proof = operator_checkpoint_control_bound(work_wire_bytes=work_size,
        canonical_work_wire=canonical_work_wire)
    assert nodes(json.loads(raw)) <= 64
    assert len(raw) <= proof.encoded_bytes
    assert control_frame_memory(raw) <= proof.decode_peak_bytes
    demand = journal_request_memory(event, maximum=bounds.max_resident_bytes, shared_failures=True)
    assert demand.retained_bytes + demand.workspace_bytes <= proof.peak_bytes


def test_async_request_has_one_bounded_owner_until_actual_reply():
    bounds = replace(make_bounds(), max_pending_events=3)
    mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    first = request(sample_candidate())
    second = request(sample_candidate(), sequence=2)
    third = request(sample_candidate(), sequence=3)
    assert mailbox.begin_request(first) and mailbox.begin_request(first)
    assert mailbox.begin_request(second)
    start = time.monotonic()
    assert not mailbox.begin_request(third)
    assert time.monotonic() - start < .5
    assert len(mailbox.drain(max_events=2)) == 2
    assert not mailbox.begin_request(third)  # Draining a wire is not a reply.
    assert mailbox.take_reply(first.operation_id) is None
    with pytest.raises(DataflowError, match='original request owner'):
        mailbox.begin_request(replace(second, operation_id=first.operation_id, payload=thaw_json(second.payload)))
    with pytest.raises(DataflowError, match='asynchronous owner'):
        mailbox.request(first, deadline_ms=20)
    reply = ControlReply(operation_id=first.operation_id, status='ok', payload={'receipt': 'original'},
                         payload_ref=None, error_code=None)
    mailbox.deliver(reply)
    assert mailbox.take_reply(first.operation_id) == reply
    assert mailbox.begin_request(third)
    mailbox.cancel_pending()
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        mailbox.take_reply(second.operation_id)
    mailbox.close()


@pytest.mark.parametrize('with_payload', [False, True])
def test_checkpoint_reply_preserves_the_original_failure_diagnostic(with_payload):
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.dataflow_failures import failure_payload
    bounds, candidate = make_bounds(), sample_candidate()
    mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    work = PartitionWork('demiflow.partition_work.v1', candidate['origin']['work_id'],
        'stage', candidate['unit']['partition_id'], (candidate['unit']['occurrence_id'],), ())
    channel = OperatorCheckpointChannel(mailbox=mailbox, bounds=bounds, work=work,
        make_event=lambda **kwargs: make_event(candidate, **kwargs), deadline=None)
    channel.bind(SimpleNamespace(bounds=bounds, deadline=None, wake=lambda: None, registered=pytest.fail))
    try:
        channel.register(candidate)
        event, = mailbox.drain(max_events=1)
        error = DataflowError('BUDGET_EXCEEDED', 'kernel image requires 56329 bytes, available 53248')
        mailbox.deliver(ControlReply(operation_id=event.operation_id, status='error',
            payload=failure_payload(error) if with_payload else None,
            payload_ref=None, error_code=error.code))
        with pytest.raises(DataflowError, match='56329 bytes' if with_payload else 'not acknowledged') as caught:
            channel.poll()
        assert caught.value.code == error.code
        assert all(value.phase == 'failed' and value.reply_consumed for value in channel.pending.values())
    finally:
        channel.retire_waiters()
        mailbox.close()


def test_async_reply_and_cancellation_wake_original_pump_without_an_outbox_event():
    bounds, woke = make_bounds(), threading.Event()
    wake = woke.set
    mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    first, second = request(sample_candidate()), request(sample_candidate(), sequence=2)
    try:
        assert mailbox.begin_request(first, wake=wake)
        mailbox.drain(max_events=1)
        assert not woke.is_set()
        reply = ControlReply(operation_id=first.operation_id, status='ok', payload={'receipt': 'original'},
                             payload_ref=None, error_code=None)
        mailbox.deliver(reply)
        assert woke.wait(.1) and mailbox.take_reply(first.operation_id) == reply
        woke.clear()
        mailbox.deliver(reply)
        assert not woke.is_set()  # No new work or fabricated duplicate receipt.
        assert mailbox.begin_request(second, wake=wake)
        mailbox.cancel_pending()
        assert woke.wait(.1)
        with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
            mailbox.take_reply(second.operation_id)
    finally:
        mailbox.close()


def test_real_service_verifies_after_save_exit_and_waits_without_occupying_saver(tmp_path, monkeypatch):
    with prepared(tmp_path, data.range(3).map(pure, concurrency=1, node_concurrency=1)) as (execution, services):
        ledger = OperatorCheckpointJournal(execution._action.context.journal,
            execution._action.context.fence, execution._action.action_id)
        ledger.activate()
        deadline = time.monotonic() + 20
        service = services.journal_service
        # This component test supplies a finite verification workspace from
        # the SAME real account. The stable sealed plan has no operator O
        # declaration yet; this is deliberately not SDK activation evidence.
        # Production still requires driver_operation_workspace and refuses a
        # missing sealed operation lane. Compiler proof is tested separately
        # when the new runtime protocol is selected.
        operation_lock = threading.Lock()
        @contextmanager
        def verification_workspace(size):
            assert threading.current_thread() in service._workers
            with operation_lock:
                hold = service._control_budget.acquire(('component-verification',), size)
                assert hold is not None
                try:
                    yield size
                finally:
                    hold.release()
        monkeypatch.setattr(service, 'driver_operation_workspace', verification_workspace)
        control = OperatorCheckpointControl(execution._action, ledger=ledger, store=execution._store,
            workspace_bytes=1 << 20, deadline=deadline)
        service.bind_operator_checkpoints(control)
        _, members = participants(execution)
        a, _ = members['source']; b, work = members['transform']
        emitted, port, _, _ = output(execution, a, [0, 1])
        incoming = dict(stream=emitted['stream'], input_port=port, represented=[[0, 2]],
                        completed=[[0, 1]], pending=[[1, 2]])
        wake = threading.Event()
        mailbox = ControlMailbox(bounds=execution._bounds, check_stop=lambda: None, on_outbox=wake.set)
        channel = OperatorCheckpointChannel(mailbox=mailbox, bounds=execution._bounds, work=work,
            make_event=lambda **kw: make_event(b, **kw), deadline=deadline)
        workspace = FrameWorkspace(65536, lambda *args: wake.set())
        units = OperatorCheckpoints(saver=CheckpointSaver(wake.set), workspace=workspace,
            bounds=execution._bounds, deadline=deadline, register=channel.register, saved=channel.saved, wake=wake.set)
        channel.bind(units)
        saved, closed = [], []
        def save(handle, **kwargs):
            raw = encode_operator_manifest(handle.value, bounds=execution._bounds)
            ref = execution._store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
            saved.append(ref)
            return ref
        local = OperatorCheckpointSlot(b['unit'], bounds=execution._bounds, origin=b['origin'],
            capture=lambda candidate: SimpleNamespace(value=saved_value(thaw_json(candidate), inputs=[incoming])),
            persist=save, close_capture=lambda handle: closed.append(handle), safe=lambda: True, capture_bytes=1024)
        units.add(local)
        verification_started, release_verification = threading.Event(), threading.Event()
        original_saved = control._saved
        def slow_verification(*args, **kwargs):
            assert closed and not units.saver.busy
            verification_started.set()
            assert release_verification.wait(5)
            return original_saved(*args, **kwargs)
        monkeypatch.setattr(control, '_saved', slow_verification)
        def pump():
            for event in mailbox.drain(max_events=4):
                raw = encode_wire(event, type_name='WorkerEvent', bounds=execution._bounds)
                received = decode_wire(raw, type_name='WorkerEvent', bounds=execution._bounds)
                assert service._control_ingress.admit_event(received)
                assert service.submit(received)
            for done in service.poll_replies(max_replies=4):
                reply = decode_wire(encode_wire(done.reply, type_name='ControlReply', bounds=execution._bounds),
                                    type_name='ControlReply', bounds=execution._bounds)
                mailbox.deliver(reply)
                service.acknowledge_reply(done)
            channel.poll(); units.poll(); units.schedule()
        def until(predicate):
            while not predicate():
                assert time.monotonic() < deadline
                pump()
                wake.wait(.005); wake.clear()
        @contextmanager
        def busy_unit():
            entered, leave = threading.Event(), threading.Event()
            def hold():
                with local.lock:
                    entered.set()
                    assert leave.wait(5)
            owner = threading.Thread(target=hold)
            owner.start()
            assert entered.wait(1)
            began = time.monotonic()
            try:
                yield
                assert time.monotonic() - began < 2  # No wait on a slow business owner.
            finally:
                leave.set()
                owner.join(2)
                assert not owner.is_alive()
        try:
            with local.mutation():
                pass
            assert not units.schedule()  # Enqueue admission before the callback owns its lock.
            with busy_unit():
                until(lambda: any(r.receipt is not None for r in channel.pending.values()))
                assert local.current.state == 'registering'
                assert channel.next_wakeup() < deadline
            until(verification_started.is_set)
            assert not units.saver.busy and workspace.query() == workspace.limit
            # 13 may perform real disk verification while this same unit keeps
            # computing. Neither the local lock nor a saver thread is held.
            with local.mutation():
                pass
            release_verification.set()
            until(lambda: any(r.phase == 'waiting' and r.delay > .05 for r in channel.pending.values()))
            waiting = [r.retry_at for r in channel.pending.values() if r.phase == 'waiting']
            assert channel.next_wakeup() == min(deadline, *waiting)
            assert ledger.head(local.unit_id) is None and not units.saver.busy
            assert len(saved) == 1  # A pending dependency never resaves bytes.
            aid, _, _ = persist(execution, ledger, saved_value(a, outputs=[emitted], cursor=cursor(a, 2)))
            assert ledger.confirm(aid)
            ledger.finish(aid)
            # Do not start the dirty successor during this specific assertion.
            monkeypatch.setattr(units, 'schedule', lambda: False)
            with busy_unit():
                until(lambda: any(r.receipt is not None and r.receipt['status'] == 'confirmed'
                                  for r in channel.pending.values()))
                assert local.version == 0 and local.current is not None
            until(lambda: local.version == 1)
            assert local.dirty and local.current is None and not channel.pending
            assert channel.next_wakeup() is None
            assert ledger.head(local.unit_id)['inputs'][0]['pending'] == ((1, 2),)
            assert not ledger.journal.execution_commits(ledger.action_id)
            assert len(saved) == 1 and not mailbox._pending
        finally:
            release_verification.set()
            units.stop(deadline=deadline)
            mailbox.close()
