"""Chunk controls authenticate original epochs without enabling chunk execution."""
from dataclasses import asdict, replace
import json
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, WorkerEvent, WORK_CHUNK_MEDIA, WORK_COMPLETION_MEDIA, thaw_json
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire, decode_wire_document
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.chunk_control import decode_chunk_event, decode_source_chunk_command
from demiflow.execution.contracts.transport import validate_transport_business_command
from demiflow.execution.worker.source_chunks import receive_source_chunk, source_chunk_ready
from test_chunk_contract import chunk, done, work
from test_chunk_source_reader import memory_source
from test_runtime_v3_x import make_bounds


def wire(value, bounds=None):
    return json.loads(encode_wire(value, type_name=type(value).__name__, bounds=bounds or make_bounds()))


def event(kind='chunk_ready', *, value=None, ref=None):
    value = chunk() if value is None else value
    complete = done()
    payload = None if ref is not None else {
        'chunk_wire' if kind == 'chunk_ready' else 'completion_wire': wire(value)}
    return WorkerEvent('demiflow.dataflow_event.v5', kind, 'd'*64,
        complete.run_id, complete.attempt, complete.fence, complete.allocation_id,
        complete.boot_id, complete.plan_revision, 'scope', 1, ref, payload,
        complete.work_id, complete.assignment_epoch)


def accepted(work_id, value, *, epoch=1, receipt=None):
    return dict(schema='demiflow.source_chunk_accepted.v1', kind='source_chunk_accepted',
                work_id=work_id, assignment_epoch=epoch,
                chunk_ref=asdict(value) if type(value) is ArtifactRef else None,
                chunk_wire=None if type(value) is ArtifactRef else wire(value),
                transfer_operation_id=receipt)


def consumed(work_id, value, *, epoch=1):
    return dict(schema='demiflow.source_chunk_consumed.v1', kind='source_chunk_consumed',
                work_id=work_id, assignment_epoch=epoch, domain_id=value.domain_id,
                split_ordinal=value.split_ordinal, through_chunk_ordinal=value.chunk_ordinal)


@pytest.mark.parametrize('kind,value', [('chunk_ready', chunk()), ('work_finished', done())])
def test_inline_chunk_events_require_v5_inside_v6(kind, value):
    item = event(kind, value=value)
    frame = wire(item)
    assert frame['schema'] == 'demiflow.runtime_wire.v6'
    assert decode_wire_document(frame, type_name='WorkerEvent', bounds=make_bounds()) == item
    assert decode_chunk_event(item, bounds=make_bounds()) == value
    for version in (3, 4, 5):
        with pytest.raises(DataflowError, match='wire schema'):
            decode_wire_document(dict(frame, schema=f'demiflow.runtime_wire.v{version}'),
                                 type_name='WorkerEvent', bounds=make_bounds())
    with pytest.raises(DataflowError):
        replace(item, schema='demiflow.dataflow_event.v4')
    with pytest.raises(DataflowError):
        replace(item, kind='progress')
    field = 'chunk_wire' if kind == 'chunk_ready' else 'completion_wire'
    for mutation in (dict(frame['payload']['payload'][field], schema='demiflow.runtime_wire.v5'),
                     dict(frame['payload']['payload'][field], extra=True),
                     dict(frame['payload']['payload'][field], payload=[])):
        with pytest.raises(DataflowError):
            replace(item, payload={field: mutation})
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        decode_wire(json.dumps(frame).encode(), type_name='WorkerEvent',
                    bounds=make_bounds(max_control_bytes=128))


def test_completion_epoch_and_original_release_identity_are_closed():
    item = event('work_finished', value=done())
    for changes in (dict(assignment_epoch=4), dict(boot_id='other'), dict(work_id='e'*64)):
        with pytest.raises(DataflowError, match='identity'):
            replace(item, payload=thaw_json(item.payload), **changes)
    released = replace(item, kind='work_released', payload={
        'completion_ref': None, 'completion_digest': 'a'*64})
    assert decode_wire_document(wire(released), type_name='WorkerEvent', bounds=make_bounds()) == released
    with pytest.raises(DataflowError):
        replace(released, payload={'completion_ref': None, 'completion_digest': None})
    with pytest.raises(DataflowError):
        event('work_finished', value=replace(done(), chunk=None))


@pytest.mark.parametrize('kind,media', [('chunk_ready', WORK_CHUNK_MEDIA), ('work_finished', WORK_COMPLETION_MEDIA)])
def test_durable_events_keep_original_reference_and_old_events_unchanged(kind, media):
    ref = ArtifactRef('c'*64, 17, 'store', 'c'*64, media)
    item = event(kind, ref=ref)
    assert decode_chunk_event(decode_wire_document(wire(item), type_name='WorkerEvent',
        bounds=make_bounds()), bounds=make_bounds()) == ref
    with pytest.raises(DataflowError):
        replace(item, payload_ref=replace(ref, media_type='application/json'))
    if kind == 'work_finished':
        old = replace(item, schema='demiflow.dataflow_event.v4')
        frame = wire(old)
        assert frame['schema'] == 'demiflow.runtime_wire.v5'
        assert decode_wire_document(frame, type_name='WorkerEvent', bounds=make_bounds()) == old
        with pytest.raises(DataflowError, match='wire schema'):
            decode_wire_document(dict(frame, schema='demiflow.runtime_wire.v6'),
                                 type_name='WorkerEvent', bounds=make_bounds())


def test_source_controls_require_original_mode_receipt_and_closed_int63_positions():
    value = chunk()
    item = accepted(work().work_id, value)
    validate_transport_business_command(item, bounds=make_bounds())
    assert decode_source_chunk_command(item, bounds=make_bounds(), handoff_mode='memory_incremental') == value
    with pytest.raises(DataflowError):
        decode_source_chunk_command(dict(item, transfer_operation_id='a'*64),
            bounds=make_bounds(), handoff_mode='memory_incremental')
    ref = ArtifactRef('c'*64, 17, 'store', 'c'*64, WORK_CHUNK_MEDIA)
    item = accepted(work().work_id, ref, receipt='b'*64)
    assert decode_source_chunk_command(item, bounds=make_bounds(), handoff_mode='durable_incremental') == ref
    with pytest.raises(DataflowError):
        decode_source_chunk_command(dict(item, transfer_operation_id=None),
            bounds=make_bounds(), handoff_mode='durable_incremental')
    position = consumed(work().work_id, value)
    validate_transport_business_command(position, bounds=make_bounds())
    for changes in (dict(assignment_epoch=True), dict(through_chunk_ordinal=-1),
                    dict(split_ordinal=2**63), dict(schema='old'), dict(extra=True)):
        with pytest.raises(DataflowError):
            validate_transport_business_command(dict(position, **changes), bounds=make_bounds())


def test_memory_source_controls_use_same_reader_and_never_release_peer_on_acceptance():
    with memory_source(7) as (reader, peer):
        from demiflow.execution.worker.transport import WorkerTransport
        class Owner:
            def _chunk_input_admitted(self, delivery):
                pass
        original_work = SimpleNamespace(work_id='e'*64, partition_id='source', chunk=None)
        sent = []
        runner, executor = Owner(), Owner()
        executor._readers = {'original': reader}
        runner._source_readers = executor._readers
        executor._instance_services = reader.services
        executor._transport = WorkerTransport(executor, peer)
        runner.e = executor
        runner._work_binding = original_work, 1
        runner.bounds = reader.services.bounds
        runner._frame_call = lambda fn, *a, **kw: fn(*a, **kw)
        runner._send = lambda *a, **kw: sent.append((a, kw))
        first = reader.next_chunk(max_records=20, deadline_ms=10)[1]
        second = reader.next_chunk(max_records=20, deadline_ms=10)[1]
        source_chunk_ready(runner, reader, first)
        assert sent[0][0][0] == 'chunk_ready'
        assert sent[0][0][1]['chunk_wire'] == wire(first)
        a = accepted(original_work.work_id, first)
        receive_source_chunk(runner, a)
        receive_source_chunk(runner, a)
        assert reader.consumed_through == -1 and len(peer._buffers) == 2
        assert reader.next_chunk(max_records=20, deadline_ms=10)[0] == 'pending'
        with pytest.raises(DataflowError, match='epoch'):
            receive_source_chunk(runner, dict(a, assignment_epoch=2))
        with pytest.raises(DataflowError):
            receive_source_chunk(runner, dict(a, transfer_operation_id='b'*64))
        # A real producer release precedes the coordinator's original consumed
        # proof. The command itself never invokes peer.release.
        peer.release(first.input_ref.peer['key'])
        receive_source_chunk(runner, consumed(original_work.work_id, first))
        receive_source_chunk(runner, consumed(original_work.work_id, first))
        third = reader.next_chunk(max_records=20, deadline_ms=10)[1]
        assert third.chunk_ordinal == 2 and reader.consumed_through == 0
        assert len(runner._source_chunk_receipts) == 1
        with pytest.raises(DataflowError, match='accepted original'):
            receive_source_chunk(runner, consumed(original_work.work_id, second))
