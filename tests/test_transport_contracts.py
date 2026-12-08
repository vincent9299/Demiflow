"""D11 native bytes, owner lifetimes and strict transport descriptions."""
from dataclasses import replace
import gc
import weakref

import numpy as np
import pyarrow as pa
import pytest

from demiflow.execution.contracts.dataflow import (
    ArtifactRef, BufferBlock, BufferRowRef, Record, TransferBlock, TransportEndpoint,
    clone_record, describe_buffer_block, restore_buffer_block, thaw_json, thaw_record_value,
)
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire, validate_dataflow_record
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.buffer_layout import layout_bytes, validate_buffer_layout
from demiflow.execution.contracts.transport import endpoint_document
from demiflow.planning.dataflow_policy import resolve_runtime_policy


@pytest.fixture
def bounds():
    return resolve_runtime_policy({}, {}, provider='local')[1]


def endpoint(*, controller=False):
    return TransportEndpoint(None if controller else 'allocation', 'action-reader' if controller else None,
        'boot', 'host', 'process-start', 'local-domain',
        ('local_ref', 'local_channel', 'shm', 'tcp'), ('records', 'record_frames', 'buffer_views'))


def record(value, *, material_refs=()):
    return Record('a' * 64, {'source': 's', 'position': 0}, None, value, 512, 0,
                  material_refs=material_refs)


class Owner:
    def __init__(self, *values):
        self.values = values


@pytest.mark.parametrize('fields', [None, (), (('array', 'renamed'),),
                                  (('original', 'label'), ('array', 'data'))])
def test_borrow_preserves_frozen_layout_but_recomputes_actual_owner_charge(bounds, fields):
    from demiflow.execution.contracts.buffer_layout import (
        borrow_record, buffer_block_holding_facts, _shared_backing_owner)
    from demiflow.execution.contracts.record_codec import encode_frame, _typed_shape

    source = record({'array': np.arange(8), 'original': 'unchanged'})
    source = replace(source, encoded_bytes=_typed_shape(source.inline, bounds.max_row_bytes, need='encoded')[0])
    block = describe_buffer_block((source,), bounds=bounds)
    shared = BufferBlock(block.layout, block.buffers,
        _shared_backing_owner(block.owner, backing_bytes=block.resident_bytes, buffers=block.buffers),
        block.resident_bytes)
    value = BufferRowRef(shared, 0)
    if fields is not None:
        value = value.project(fields)
    original = clone_record(source, inline=value,
                            encoded_bytes=_typed_shape(value, bounds.max_row_bytes, need='encoded')[0])
    assert buffer_block_holding_facts(shared).body_charge == 0
    first, second = Owner(shared), Owner(shared)
    copies = [borrow_record(original, owner=owner) for owner in (first, second)]
    for row, owner in zip(copies, (first, second)):
        rebound = row.inline.block
        assert rebound.layout is shared.layout and rebound.buffers is shared.buffers
        assert rebound.owner is owner and rebound is not shared
        facts = buffer_block_holding_facts(rebound)
        assert facts.body_charge == facts.backing_bytes == shared.resident_bytes
        assert facts.parent_spans == shared._retained_spans and facts.layout_bytes == shared._layout_resident_bytes
        assert row.inline.row_index == value.row_index and row.inline.field_map == value.field_map
        assert encode_frame(row, bounds) == encode_frame(original, bounds)
        with pytest.raises(TypeError):
            rebound.layout['values'][0]['kind'] = 'changed'
    assert len({row.inline.block._holding_identity for row in (*copies, original)}) == 3
    with pytest.raises(DataflowError, match='backing owner'):
        borrow_record(original, owner=None)


def test_borrow_refuses_an_original_view_released_after_construction(bounds):
    from demiflow.execution.contracts.buffer_layout import borrow_record
    source = record({'array': np.arange(8)})
    block = describe_buffer_block((source,), bounds=bounds)
    original = clone_record(source, inline=BufferRowRef(block, 0))
    block.buffers[0].release()
    with pytest.raises(ValueError, match='released memoryview'):
        borrow_record(original, owner=Owner(block))


def test_buffer_block_facts_belong_to_frozen_snapshot_before_parent_observation(bounds, monkeypatch):
    from demiflow.execution.contracts import buffer_layout as layouts
    block = describe_buffer_block((record({'array': np.arange(8)}),), bounds=bounds)
    mutable = thaw_json(block.layout)
    original_index = mutable['records'][0]['value_index']
    observe = layouts._retained_buffer_spans
    def mutate_after_observation(buffers):
        result = observe(buffers)
        mutable['records'][0]['value_index'] = len(mutable['values'])
        return result
    monkeypatch.setattr(layouts, '_retained_buffer_spans', mutate_after_observation)
    frozen = BufferBlock(mutable, block.buffers, block.owner, block.resident_bytes)
    assert frozen.layout['records'][0]['value_index'] == original_index
    assert validate_buffer_layout(frozen.layout, frozen.buffers, allow_unbound=True) is None
    assert frozen._layout_resident_bytes == 3 * len(layout_bytes(frozen.layout))


@pytest.mark.parametrize('changed_field', ['row', 'offset'])
def test_buffer_block_rejects_invalid_snapshot_changed_during_detachment(bounds, monkeypatch, changed_field):
    from demiflow.execution.contracts import dataflow
    block = describe_buffer_block((record({'array': np.arange(8)}),), bounds=bounds)
    mutable = thaw_json(block.layout)
    detach = dataflow.thaw_json
    def mutate_before_detachment(value):
        if value is mutable:
            if changed_field == 'row':
                mutable['records'][0]['value_index'] = len(mutable['values'])
            else:
                node = next(node for node in mutable['values'] if node['kind'] == 'ndarray')
                node['offset'] = 2**63 - 1
        return detach(value)
    monkeypatch.setattr(dataflow, 'thaw_json', mutate_before_detachment)
    with pytest.raises(DataflowError, match='native row|backing buffer'):
        BufferBlock(mutable, block.buffers, block.owner, block.resident_bytes)


def peer(block, *, format='buffer_views'):
    layout = thaw_json(block.layout) if block is not None else None
    body = sum(view.nbytes for view in block.buffers) if block is not None else 64
    return dict(schema='demiflow.peer.v2', producer=endpoint_document(endpoint()),
        key='1' * 32, format=format, bytes=body + (len(layout_bytes(layout)) if layout else 0),
        body_bytes=body, sha256='2' * 64, layout=layout, offers=['shm', 'tcp'],
        tcp={'host': '127.0.0.1', 'port': 12345, 'token': 'token'},
        local={'path': '/tmp/demiflow-test.sock', 'token': 'token'}, max_batch_records=32)


@pytest.mark.parametrize('controller', [False, True])
def test_endpoints_roundtrip_preserves_distinct_controller_identity(bounds, controller):
    item = endpoint(controller=controller)
    restored = decode_wire(encode_wire(item, type_name='TransportEndpoint', bounds=bounds),
                           type_name='TransportEndpoint', bounds=bounds)
    assert restored == item
    assert restored.identity == ('controller' if controller else 'worker',
        'action-reader' if controller else 'allocation', 'boot', 'process-start')


@pytest.mark.parametrize('mutation', [
    {'controller_id': 'also-controller'}, {'allocation_id': None}, {'carriers': ('unknown',)},
    {'carriers': ('tcp', 'tcp')}, {'sharing_domain': None}, {'process_key': ''},
])
def test_endpoint_validate_only_rejects_the_same_bad_capability_as_construction(bounds, mutation):
    payload = endpoint_document(endpoint())
    payload.update({key: list(value) if type(value) is tuple else value for key, value in mutation.items()})
    with pytest.raises(DataflowError):
        validate_dataflow_record(payload, type_name='TransportEndpoint', bounds=bounds)


def test_native_array_crosses_layout_without_copy_and_child_view_owns_lifetime(bounds):
    source = record({'array': np.arange(12, dtype=np.int32), 'label': 'original'})
    block = describe_buffer_block((source,), bounds=bounds)
    assert block is not None
    owner = Owner(block.buffers)
    alive = weakref.ref(owner)
    rows = restore_buffer_block(block.layout, block.buffers, owner=owner, bounds=bounds)
    array = rows[0].inline['array']
    assert np.shares_memory(array, source.inline['array'])
    assert not array.flags.writeable
    child = array[1:4]
    del rows, array, owner
    gc.collect()
    assert alive() is not None
    np.testing.assert_array_equal(child, [1, 2, 3])
    del child
    gc.collect()
    assert alive() is None


def test_local_record_borrow_tracks_extracted_non_native_dtype_array(bounds):
    from demiflow.execution.contracts.buffer_layout import borrow_record
    source = record({'time': np.array([1, 2, 3], dtype='datetime64[ns]')})
    owner = Owner(source)
    alive = weakref.ref(owner)
    borrowed = borrow_record(source, owner=owner)
    array = borrowed.inline['time'][1:]
    assert np.shares_memory(array, source.inline['time']) and not array.flags.writeable
    del owner, borrowed
    gc.collect()
    assert alive() is not None
    del array
    gc.collect()
    assert alive() is None


def test_native_measurement_does_not_materialize_binary_or_array_fields(bounds, monkeypatch):
    from demiflow.execution.contracts.record_codec import _typed_shape
    source = record({'array': np.arange(8, dtype=np.float32), 'binary': b'x' * 4096, 'name': 'hello'})
    expected = _typed_shape(source.inline, bounds.max_row_bytes)[0]
    block = describe_buffer_block((source,), bounds=bounds)
    row = BufferRowRef(block, 0)
    monkeypatch.setattr(BufferRowRef, '__getitem__', lambda *args: pytest.fail('measurement copied a row field'))
    actual, native, _ = _typed_shape(row, bounds.max_row_bytes)
    assert actual == expected and native >= block.resident_bytes


def test_description_shares_original_nodes_without_aliasing_distinct_blocks(bounds, monkeypatch):
    from demiflow.execution.contracts.record_codec import _typed_shape, encode_frame
    originals = tuple(record({'array': np.arange(8) + offset, 'omitted': np.arange(64)})
                      for offset in (0, 100))
    owner = Owner(originals)
    parents = tuple(describe_buffer_block((row,), bounds=bounds) for row in originals)
    native = tuple(restore_buffer_block(parent.layout, parent.buffers, owner=owner, bounds=bounds)[0]
                   for parent in parents)
    members = []
    for index in range(8):
        original = native[index % 2]
        projected = original.inline.project((('array', 'payload'),))
        members.append(clone_record(original, inline=projected, sequence=index,
            source_position={'offset': index}, encoded_bytes=_typed_shape(projected, bounds.max_row_bytes)[0]))
    expected = tuple(encode_frame(row, bounds) for row in members)
    with monkeypatch.context() as patch:
        patch.setattr(BufferRowRef, '__getitem__', lambda *args: pytest.fail('description hydrated a value'))
        described = describe_buffer_block(tuple(members), bounds=bounds)
    # The two blocks have the same owner and node indices but different data.
    # Repeated references to each original node need one wire description.
    assert sum(node['kind'] == 'ndarray' for node in described.layout['values']) == 2
    assert described.resident_bytes >= sum(parent.resident_bytes for parent in parents)
    restored = restore_buffer_block(described.layout, described.buffers, owner=described.owner, bounds=bounds)
    assert tuple(encode_frame(row, bounds) for row in restored) == expected
    for index, row in enumerate(restored):
        np.testing.assert_array_equal(row.inline['payload'], np.arange(8) + (100 if index % 2 else 0))


def test_native_routing_has_no_document_encoding_and_failed_target_keeps_ordinal(bounds, monkeypatch):
    from test_runtime_v3_c import make
    from demiflow.execution.contracts.record_codec import _typed_shape
    from demiflow.execution.contracts import record_codec
    from demiflow.execution.exchange.dataflow_channels import _route_record_document
    from demiflow.execution.exchange.dataflow_state import RoutingCounters
    source = record({'array': np.arange(8), 'target': 'p1'})
    source = clone_record(source, encoded_bytes=_typed_shape(source.inline, bounds.max_row_bytes)[0])
    block = describe_buffer_block((source,), bounds=bounds)
    native = clone_record(source, inline=BufferRowRef(block, 0))
    spec = make('ExchangeSpec', producer_partitions=('p0',), consumer_partitions=('p1',),
                routing='target', keys=('target',), mode='memory_incremental', credit_rows=4,
                credit_bytes=bounds.max_batch_bytes, storage_bytes=0)
    counters = RoutingCounters(values={spec.channel_id: 0}, route_epoch=spec.route_epoch)
    monkeypatch.setattr(record_codec, 'encode_document', lambda *args, **kwargs: pytest.fail('encoded a native route'))
    routed, raw = _route_record_document(native, spec=spec, state=counters, bounds=bounds,
                                         producer_partition='p0', encode=False)
    assert raw is None and routed[0].record is native and counters.values()[spec.channel_id] == 1
    bad = clone_record(native, inline={'missing': 1})
    bad = clone_record(bad, encoded_bytes=_typed_shape(bad.inline, bounds.max_row_bytes)[0])
    with pytest.raises(DataflowError, match='missing the target'):
        _route_record_document(bad, spec=spec, state=counters, bounds=bounds, encode=False)
    assert counters.values()[spec.channel_id] == 1


def test_edge_eoi_wire_requires_target_and_original_tail(bounds):
    from test_runtime_v3_c import make
    payload = dict(scope='edge', edge_id='a' * 64, producer_partition='p0', target_partition='p1',
                   route_epoch=2, last_route_sequence=4)
    event = make('WorkerEvent', schema='demiflow.dataflow_event.v4', kind='eoi',
                 work_id='b' * 64, assignment_epoch=1, payload=payload)
    restored = decode_wire(encode_wire(event, type_name='WorkerEvent', bounds=bounds),
                           type_name='WorkerEvent', bounds=bounds)
    assert restored.payload['target_partition'] == 'p1'
    malformed = dict(payload)
    del malformed['target_partition']
    with pytest.raises(DataflowError, match='unexpected fields'):
        replace(event, payload=malformed)


def test_same_body_clone_preserves_array_identity_and_private_hold_never_enters_wire(bounds):
    source = record({'array': np.arange(3)})
    hold = Owner()
    copied = clone_record(source, sequence=7, _transport_hold=hold)
    assert copied.inline is source.inline
    assert copied.inline['array'] is source.inline['array']
    assert copied._transport_hold is hold
    # Ordinary scalar Record wire remains unchanged; private state is omitted.
    ordinary = clone_record(record({'answer': 4}), _transport_hold=hold)
    raw = encode_wire(ordinary, type_name='Record', bounds=bounds)
    assert b'transport_hold' not in raw
    assert decode_wire(raw, type_name='Record', bounds=bounds)._transport_hold is None
    external = np.arange(3)
    replacement = clone_record(source, inline={'array': external})
    external[:] = 9
    np.testing.assert_array_equal(replacement.inline['array'], [0, 1, 2])


def test_material_refs_survive_native_transport_and_public_value_detaches(bounds):
    material = ArtifactRef('b' * 64, 3, 'run', 'b' * 64, 'application/octet-stream')
    source = record({'array': np.arange(3)}, material_refs=(material,))
    block = describe_buffer_block((source,), bounds=bounds)
    restored = restore_buffer_block(block.layout, block.buffers, owner=Owner(block), bounds=bounds)[0]
    assert restored.material_refs == (material,)
    public = thaw_record_value(restored.inline)
    assert public['array'].flags.writeable
    assert not np.shares_memory(public['array'], restored.inline['array'])
    with pytest.raises(DataflowError, match='versioned record document'):
        encode_wire(restored, type_name='Record', bounds=bounds)


def test_project_composes_names_without_reading_dropped_bytes_and_keeps_parent_charge(bounds, monkeypatch):
    source = record({'large': b'x' * 2048, 'array': np.arange(5)})
    block = describe_buffer_block((source,), bounds=bounds)
    row = BufferRowRef(block, 0)
    projected = row.project((('array', 'renamed'),)).project((('renamed', 'final'),))
    assert projected.field_map == (('final', 'array'),)
    monkeypatch.setattr(BufferRowRef, '__getitem__', lambda *args: pytest.fail('projection read body'))
    assert row.project((('large', 'large'), ('array', 'array'))) is row
    assert projected.project((('final', 'final'),)) is projected
    reordered = row.project((('array', 'array'), ('large', 'large')))
    assert reordered is not row and list(reordered) == ['array', 'large']
    empty = row.project(())
    assert empty.project(()) is empty
    with pytest.raises(DataflowError, match='unique'):
        row.project((('array', 'same'), ('large', 'same')))
    with pytest.raises(KeyError):
        row.project((('missing', 'missing'),))
    narrowed = describe_buffer_block((clone_record(source, inline=projected),), bounds=bounds)
    assert narrowed.resident_bytes == block.resident_bytes
    assert len(narrowed.buffers) == 1
    assert list(row.project(())) == []


def test_layout_transfer_roundtrip_and_validate_only_check_same_closed_bytes(bounds):
    block = describe_buffer_block((record({'array': np.arange(4)}),), bounds=bounds)
    item = TransferBlock('demiflow.transfer_block.v1', 'f' * 64, 1, 512, None, peer(block))
    raw = encode_wire(item, type_name='TransferBlock', bounds=bounds)
    restored = decode_wire(raw, type_name='TransferBlock', bounds=bounds)
    assert restored == item
    assert b'owner' not in raw
    payload = dict(schema=item.schema, block_id=item.block_id, row_count=1, encoded_bytes=512,
                   artifact=None, peer=thaw_json(item.peer))
    payload['peer']['body_bytes'] += 1
    with pytest.raises(DataflowError, match='byte sizes'):
        validate_dataflow_record(payload, type_name='TransferBlock', bounds=bounds)


def test_recovery_codec_rejects_attempt_peer_descriptions(bounds):
    from test_runtime_v3_c import make
    block = describe_buffer_block((record({'array': np.arange(2)}),), bounds=bounds)
    image = make('RecoveryImage', source_vector=(make('SourceCursor', offset={'peer': peer(block)}),))
    with pytest.raises(DataflowError, match='recovery image'):
        encode_wire(image, type_name='RecoveryImage', bounds=bounds)


def test_assignment_v5_transports_threshold_explicitly_without_claiming_chunk_support(bounds):
    from test_runtime_v3_c import make
    assignment = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v5',
                      exchange_shared_min_bytes=2048)
    raw = encode_wire(assignment, type_name='WorkerAssignment', bounds=bounds)
    assert b'demiflow.runtime_wire.v5' in raw and b'"chunk_policies":null' in raw
    assert decode_wire(raw, type_name='WorkerAssignment', bounds=bounds).exchange_shared_min_bytes == 2048
    with pytest.raises(DataflowError, match='explicit assignment v5'):
        make('WorkerAssignment', exchange_shared_min_bytes=2048)
    with pytest.raises(DataflowError, match='explicit assignment v9'):
        replace(assignment, chunk_policies={'domain': {}})
    with pytest.raises(DataflowError, match='integer'):
        replace(assignment, exchange_shared_min_bytes=True)
    import json
    payload = json.loads(raw)['payload']
    payload['exchange_shared_min_bytes'] = 2**63
    with pytest.raises(DataflowError, match='integer'):
        validate_dataflow_record(payload, type_name='WorkerAssignment', bounds=bounds)


def test_transport_binding_cannot_turn_self_install_into_reader_or_work_authority():
    from demiflow.execution.contracts.transport import decode_transport_binding
    command = dict(kind='bind_transport', operation_id='a' * 64, producer=endpoint_document(endpoint()),
                   receiver=None, shared_allowed=False, routes=[])
    assert decode_transport_binding(command)[2:] == (None, False, ())
    with pytest.raises(DataflowError, match='initialization'):
        decode_transport_binding(dict(command, shared_allowed=True))
    route = dict(edge_id='b' * 64, route_epoch=1, target_partition='p0', producer_work_id='c' * 64,
                 producer_assignment_epoch=1, receiver_work_id='d' * 64, receiver_assignment_epoch=2)
    command.update(receiver=endpoint_document(endpoint(controller=True)), routes=[route])
    with pytest.raises(DataflowError, match='controller reader'):
        decode_transport_binding(command)


def test_block_route_holes_and_consumed_prefix_are_not_contiguous_route_ordinals(bounds):
    from demiflow.execution.contracts.transport import validate_transfer_payload, transfer_document, validate_transport_ack
    material = ArtifactRef('b' * 64, 32, 'run', 'b' * 64, 'application/octet-stream')
    block = TransferBlock('demiflow.transfer_block.v1', 'c' * 64, 2, 32, material, None)
    payload = dict(delivery_id='d' * 64, producer_partition='p', target_partition='q', edge_id='e' * 64,
                   route_epoch=3, block=transfer_document(block, bounds=bounds), first_route_sequence=0, last_route_sequence=2)
    assert validate_transfer_payload(payload).row_count == 2
    with pytest.raises(DataflowError, match='contiguous'):
        validate_transfer_payload(dict(payload, edge_id=None, target_partition=None, route_epoch=0), terminal=True)
    ack = dict(phase='consumer', delivery_id='d' * 64, producer_partition='p', consumed_rows=1,
               admitted=False, released=False)
    validate_transport_ack(ack)
    with pytest.raises(DataflowError, match='requires admission'):
        validate_transport_ack(dict(ack, released=True))
    with pytest.raises(DataflowError, match='unexpected fields'):
        validate_transport_ack(dict(ack, current_work='fake'))


@pytest.mark.parametrize('kind', ['prepare_transport_probe', 'check_transport_probe',
                                  'finish_transport_probe', 'retire_transport_peer'])
def test_probe_commands_only_describe_the_original_instance_operation(kind):
    from demiflow.execution.contracts.transport import decode_transport_instance_command
    producer, reader = endpoint_document(endpoint()), endpoint_document(endpoint(controller=True))
    descriptor = dict(schema='demiflow.transport_probe.v1', operation_id='b' * 64,
        producer=producer, reader=reader, key='c' * 32, bytes=32, sha256='d' * 64,
        local={'path': '/tmp/bounded-probe.sock', 'token': 'token'})
    params = {'prepare_transport_probe': dict(reader=reader, deadline_ms=50),
              'check_transport_probe': dict(producer=producer, descriptor=descriptor, deadline_ms=50),
              'finish_transport_probe': dict(probe_operation_id='b' * 64, deadline_ms=50),
              'retire_transport_peer': dict(peer=reader)}
    command = dict(kind=kind, operation_id='a' * 64, **params[kind])
    operation, method, kwargs = decode_transport_instance_command(command)
    assert operation == 'a' * 64 and method in {'prepare_shared_probe', 'check_shared_probe', 'finish_shared_probe', 'retire_peer'}
    assert kwargs
    with pytest.raises(DataflowError, match='unexpected fields'):
        decode_transport_instance_command(dict(command, grant_shared=True))


def test_original_worker_event_wire_checks_release_shape_and_keeps_old_work(bounds):
    from test_runtime_v3_c import make
    payload = dict(phase='producer_released', delivery_id='b' * 64, producer_partition='p0')
    event = make('WorkerEvent', schema='demiflow.dataflow_event.v4', kind='ack',
                 work_id='c' * 64, assignment_epoch=1, payload=payload)
    raw = encode_wire(event, type_name='WorkerEvent', bounds=bounds)
    restored = decode_wire(raw, type_name='WorkerEvent', bounds=bounds)
    assert restored.work_id == 'c' * 64 and restored.assignment_epoch == 1
    with pytest.raises(DataflowError, match='original work'):
        make('WorkerEvent', kind='ack', payload=payload)
    with pytest.raises(DataflowError, match='unexpected fields'):
        replace(event, payload=dict(payload, refunded_bytes=32))


def test_instance_control_has_no_none_work_escape_hatch_and_terminal_uses_zero(bounds):
    from demiflow.execution.contracts.transport import validate_transport_business_command, validate_transfer_payload, transfer_document
    command = dict(kind='bind_transport', operation_id='a' * 64, producer=endpoint_document(endpoint()),
                   receiver=None, shared_allowed=False, routes=[])
    validate_transport_business_command(command, bounds=bounds)
    with pytest.raises(DataflowError, match='unexpected fields'):
        validate_transport_business_command(dict(command, work_id=None, assignment_epoch=None), bounds=bounds)
    block = TransferBlock('demiflow.transfer_block.v1', 'b' * 64, 1, 4,
                          ArtifactRef('c' * 64, 4, 'run', 'c' * 64, 'application/octet-stream'), None)
    payload = dict(delivery_id='d' * 64, producer_partition='p0', target_partition=None, edge_id=None,
                   route_epoch=0, block=transfer_document(block, bounds=bounds), first_route_sequence=0, last_route_sequence=0)
    validate_transfer_payload(payload, terminal=True)
    with pytest.raises(DataflowError, match='no-edge route epoch'):
        validate_transfer_payload(dict(payload, route_epoch=1), terminal=True)


@pytest.mark.parametrize('mutation', ['cycle', 'offset', 'stride', 'dtype', 'unknown', 'row', 'material'])
def test_native_layout_rejects_unsafe_trees_and_ranges_before_views(bounds, mutation):
    block = describe_buffer_block((record({'array': np.arange(5)}),), bounds=bounds)
    layout = thaw_json(block.layout)
    node = next(item for item in layout['values'] if item['kind'] == 'ndarray')
    if mutation == 'cycle': layout['values'][-1]['fields'][0][1] = len(layout['values']) - 1
    if mutation == 'offset': node['offset'] = 2**63 - 1
    if mutation == 'stride': node['strides'][0] = -1
    if mutation == 'dtype': node['dtype'] = '|O'
    if mutation == 'unknown': node['callback'] = 'eval'
    if mutation == 'row': layout['records'][0]['value_index'] = 0
    if mutation == 'material': del layout['records'][0]['material_refs']
    with pytest.raises(DataflowError):
        restore_buffer_block(layout, block.buffers, owner=Owner(block), bounds=bounds)


def test_plain_rows_and_unsupported_numpy_fall_back_without_mutating_records(bounds):
    plain = record({'answer': 4})
    assert describe_buffer_block((plain,), bounds=bounds) is None
    temporal = record({'array': np.array([1], dtype='datetime64[ns]')})
    assert describe_buffer_block((temporal,), bounds=bounds) is None
    assert plain.inline['answer'] == 4


def test_unbound_source_native_layout_cannot_be_published(bounds):
    body = memoryview(b'original')
    layout = dict(schema='demiflow.buffer_layout.v1', records=[{'value_index': 1}],
        values=[dict(kind='bytes', buffer_index=0, offset=0, length=8),
                dict(kind='mapping', fields=[['value', 0]])], buffers=[dict(length=8, alignment=1)])
    block = BufferBlock(layout, (body,), Owner(body), 8)
    assert BufferRowRef(block, 0)['value'] == b'original'
    with pytest.raises(DataflowError, match='native record'):
        TransferBlock('demiflow.transfer_block.v1', 'd' * 64, 1, 30, None, peer(block))
    bound = describe_buffer_block((record(BufferRowRef(block, 0)),), bounds=bounds)
    validate_buffer_layout(bound.layout, bound.buffers, bounds=bounds)


def test_receiver_budget_rejects_native_size_without_decoding_body(bounds):
    block = describe_buffer_block((record({'array': np.arange(100)}),), bounds=bounds)
    with pytest.raises(DataflowError, match='resident bound'):
        restore_buffer_block(block.layout, block.buffers, owner=Owner(block),
                             bounds=replace(bounds, max_resident_bytes=32))


def test_small_slice_charges_complete_parent_and_cyclic_layout_is_rejected(bounds):
    body = memoryview(b'x' * 4096)[1:9]
    layout = dict(schema='demiflow.buffer_layout.v1', records=[{'value_index': 1}],
        values=[dict(kind='bytes', buffer_index=0, offset=0, length=8),
                dict(kind='mapping', fields=[['value', 0]])], buffers=[dict(length=8, alignment=1)])
    with pytest.raises(DataflowError, match='retained buffers'):
        BufferBlock(layout, (body,), Owner(body), 8)
    block = BufferBlock(layout, (body,), Owner(body), 4096)
    assert block.resident_bytes == 4096
    layout['values'].append(layout)
    with pytest.raises(DataflowError, match='structural budget'):
        validate_buffer_layout(layout, bounds=bounds, allow_unbound=True)


def test_arrow_native_views_preserve_offsets_nulls_and_owner(bounds):
    from demiflow.execution.contracts.record_schema import encode
    array = pa.array([1, None, 3, 4], type=pa.int64()).slice(1, 2)
    bodies = tuple(memoryview(buffer) for buffer in array.buffers())
    # Arrow's buffers are logically immutable; make the transport view readonly.
    bodies = tuple(view.toreadonly() for view in bodies)
    metadata = thaw_json(describe_buffer_block((record({'dummy': b'x'}),), bounds=bounds).layout['records'][0])
    metadata['value_index'] = 2
    layout = dict(schema='demiflow.buffer_layout.v1', records=[metadata], values=[
        dict(kind='arrow_array', type_schema=encode(pa.schema([('value', pa.int64())]), bounds=bounds),
             length=2, offset=1, null_count=1, buffer_indices=[0, 1], children=[]),
        dict(kind='arrow_element', array_index=0, row_index=1),
        dict(kind='mapping', fields=[['number', 1]])],
        buffers=[dict(length=view.nbytes, alignment=1) for view in bodies])
    owner = Owner(array)
    rows = restore_buffer_block(layout, bodies, owner=owner, bounds=bounds)
    assert rows[0].inline['number'] == 3
    from demiflow.execution.contracts.buffer_layout import _value
    native = _value(rows[0].inline.block, 0)
    assert native.to_pylist() == [None, 3]
    assert native.buffers()[1].address == array.buffers()[1].address
    invalid = thaw_json(layout)
    invalid['values'][0]['null_count'] = 0
    with pytest.raises(DataflowError, match='null count differs'):
        restore_buffer_block(invalid, bodies, owner=owner, bounds=bounds)
    alive = weakref.ref(owner)
    del rows, owner
    gc.collect()
    assert alive() is not None
    del native
    gc.collect()
    assert alive() is None


@pytest.mark.parametrize('damage', ['encoding', 'field', 'type'])
def test_native_arrow_type_keeps_its_frozen_admission(bounds, damage):
    from demiflow.execution.contracts.record_schema import encode
    from demiflow.execution.contracts.buffer_layout import BufferBlock, BufferRowRef
    array = pa.array([1, 2, 3], type=pa.int64())
    body = memoryview(array.buffers()[1]).toreadonly()
    layout = dict(schema='demiflow.buffer_layout.v1', records=[{'value_index': 2}], values=[
        dict(kind='arrow_array', type_schema=encode(pa.schema([('value', pa.int64())]), bounds=bounds),
             length=3, offset=0, null_count=0, buffer_indices=[None, 0], children=[]),
        dict(kind='arrow_element', array_index=0, row_index=1),
        dict(kind='mapping', fields=[['number', 1]])],
        buffers=[dict(length=body.nbytes, alignment=1)])
    owner = Owner(array)
    block = BufferBlock(layout, (body,), owner, body.nbytes)
    invalid = ('not a schema' if damage == 'encoding' else
               encode(pa.schema([('other', pa.int64())] if damage == 'field' else
                                [('value', pa.dictionary(pa.int8(), pa.string()))]), bounds=bounds))
    layout['values'][0]['type_schema'] = invalid
    # Caller changes cannot reinterpret an already admitted native value.
    assert BufferRowRef(block, 0)['number'] == 2
    # A new owner must still perform the complete original type admission.
    with pytest.raises(DataflowError):
        BufferBlock(layout, (body,), owner, body.nbytes)


def test_record_frame_stream_uses_original_codec_and_preserves_materials(bounds):
    from demiflow.execution.contracts.record_codec import encode_frame, iter_record_frames, _typed_shape
    material = ArtifactRef('a' * 64, 3, 'store', 'a' * 64, 'application/octet-stream')
    value = {'text': 'line\nquote"', 'bytes': b'ab'}
    row = replace(record(value, material_refs=(material,)), encoded_bytes=_typed_shape(value, bounds.max_row_bytes)[0])
    raw = encode_frame(row, bounds)
    out = tuple(iter_record_frames((raw[:17], raw[17:] + raw), bounds,
                                  max_bytes=2 * len(raw), max_rows=2))
    assert len(out) == 2 and out[0].material_refs == (material,)
    assert out[1].inline['text'] == value['text']
    with pytest.raises(DataflowError, match='incomplete trailing'):
        tuple(iter_record_frames((raw[:-1],), bounds, max_bytes=len(raw), max_rows=1))
    with pytest.raises(DataflowError, match='row ceiling'):
        tuple(iter_record_frames((raw + raw,), bounds, max_bytes=2 * len(raw), max_rows=1))


def test_assignment_v7_cohort_is_bounded_canonical_and_absent_from_old_wire(bounds):
    from dataclasses import replace
    from test_runtime_v3_c import make
    assignment = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v7', bounds=bounds,
                      capture_cohort=('partition-a', 'partition-b'))
    raw = encode_wire(assignment, type_name='WorkerAssignment', bounds=bounds)
    assert decode_wire(raw, type_name='WorkerAssignment', bounds=bounds).capture_cohort == assignment.capture_cohort
    with pytest.raises(DataflowError, match='canonical'):
        replace(assignment, capture_cohort=('partition-b', 'partition-a'))
    with pytest.raises(DataflowError, match='canonical'):
        replace(assignment, capture_cohort=('partition-a', 'partition-a'))
    with pytest.raises(DataflowError, match='v7'):
        replace(assignment, schema='demiflow.dataflow_assignment.v6')
    with pytest.raises(DataflowError, match='bounded'):
        replace(assignment, bounds=replace(assignment.bounds, max_partitions=1))
    old = replace(assignment, schema='demiflow.dataflow_assignment.v5', capture_cohort=())
    old_raw = encode_wire(old, type_name='WorkerAssignment', bounds=bounds)
    assert b'capture_cohort' not in old_raw
    assert decode_wire(old_raw, type_name='WorkerAssignment', bounds=bounds).capture_cohort == ()


def test_transport_binding_v3_carries_closed_actual_capacity_facts():
    from demiflow.execution.contracts.transport import decode_transport_binding
    command = dict(kind='bind_transport', schema='demiflow.transport_binding.v3',
        operation_id='a' * 64, producer=endpoint_document(endpoint()),
        receiver=None, shared_allowed=False, routes=[], control_limits={
            'control_bytes': 694267, 'ingress_bytes': 468490,
            'raw_window_bytes': 65540, 'carrier': 'socket'})
    assert decode_transport_binding(command)[2:] == (None, False, ())
    for changed in ({'ingress_bytes': True}, {'raw_window_bytes': -1},
                    {'carrier': 'fake'}, {'carrier': 'thread'}, {'grant': 1}):
        with pytest.raises(DataflowError):
            decode_transport_binding(dict(command, control_limits={**command['control_limits'], **changed}))
    # This is a factual ceiling, never a producer/reader grant.
    with pytest.raises(DataflowError, match='initialization'):
        decode_transport_binding(dict(command, shared_allowed=True))


def test_transfer_fit_uses_current_bound_capacity_without_granting_room(bounds):
    from demiflow.execution.worker.control_delivery import transfer_event_fits
    from demiflow.execution.contracts.transport import transfer_document
    from test_runtime_v3_c import make
    ref = ArtifactRef('b' * 64, 32, 'run', 'b' * 64, 'application/octet-stream')
    block = TransferBlock('demiflow.transfer_block.v1', 'c' * 64, 1, 32, ref, None)
    payload = dict(delivery_id='d' * 64, producer_partition='p', target_partition='q',
        edge_id='e' * 64, route_epoch=0, first_route_sequence=0, last_route_sequence=0,
        block=transfer_document(block, bounds=bounds))
    event = make('WorkerEvent', schema='demiflow.dataflow_event.v4', kind='data',
        work_id='f' * 64, assignment_epoch=1, payload=payload)
    limits = dict(control_bytes=694267, ingress_bytes=468490, raw_window_bytes=65540, carrier='socket')
    assert transfer_event_fits(event, bounds=bounds, limits=limits)
    assert not transfer_event_fits(event, bounds=bounds, limits=dict(limits, ingress_bytes=1))
    assert not transfer_event_fits(event, bounds=bounds, limits=dict(limits, control_bytes=1))
    assert limits == dict(control_bytes=694267, ingress_bytes=468490, raw_window_bytes=65540, carrier='socket')
