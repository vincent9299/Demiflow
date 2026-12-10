"""C0 values preserve original source positions without enabling chunk execution."""
import json
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import (
    ArtifactRef, SourceCursor, WorkChunk, ChunkPolicy, ChunkFrontier, PartitionWork,
    ReadyWork, ScheduleChoice, WORK_COMPLETION_MEDIA,
)
from demiflow.execution.contracts.dataflow_codec import (
    encode_wire, decode_wire, decode_wire_document, compute_chunk_domain_id,
    compute_chunk_work_id, compute_chunk_allocation_scope_id, compute_participant_id,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from test_runtime_v3_x import make_bounds
from test_work_completion_contract import completion


def chunk(ordinal=0, **changes):
    start = SourceCursor('b' * 64, {'index': ordinal * 2}, ordinal * 2, False, None, ())
    values = dict(schema='demiflow.work_chunk.v1', domain_id='a' * 64,
                  split_ordinal=0, chunk_ordinal=ordinal,
                  input_ref=ArtifactRef('c' * 64, 20, 'run', 'c' * 64, 'application/octet-stream'),
                  start_cursor=start, end_cursor=replace(start, offset={'index': ordinal * 2 + 2},
                                                        next_sequence=ordinal * 2 + 2),
                  row_count=2, encoded_bytes=20, last_in_split=False)
    return WorkChunk(**dict(values, **changes))


def work(value=None):
    value = chunk() if value is None else value
    return PartitionWork('demiflow.partition_work.v1', compute_chunk_work_id(
        'action-1', 0, 'stage-1', 'partition-1', value.domain_id,
        value.split_ordinal, value.chunk_ordinal), 'stage-1', 'partition-1',
        (value.start_cursor.split_id,), (value.input_ref,), value)


def done(value=None, **changes):
    w = work(value)
    return completion(**dict(dict(work_id=w.work_id, chunk=w.chunk,
        participant_id=compute_participant_id(w.stage_id, w.partition_id, work_id=w.work_id),
        completion_reason='chunk_exhausted', channels={'output': dict(kind='chunk_output',
        root_ref=w.chunk.input_ref, rows=1, encoded_bytes=10, domain_id=w.chunk.domain_id,
        split_ordinal=w.chunk.split_ordinal, chunk_ordinal=w.chunk.chunk_ordinal)}), **changes))


def frontier(**changes):
    values = dict(schema='demiflow.chunk_frontier.v1', domain_id='a' * 64,
        next_split_ordinal=0, next_chunk_ordinal=0, source_cursors=(chunk().end_cursor,),
        ready_work=(), completed={}, finished=False, building_chunks=(),
        head_output_rows=0, released_position=(0, 0), retained_deliveries={})
    return ChunkFrontier(**dict(values, **changes))


def policy(**changes):
    values = dict(schema='demiflow.chunk-policy.v1', domain_id='a' * 64,
        occurrences=('d' * 64,), source_split_ids=('b' * 64,), max_rows=2,
        max_input_bytes=1024, max_pending_chunks=4, handoff_mode='memory_incremental',
        max_chunk_resident_bytes=4096, max_chunk_spill_bytes=0,
        max_chunk_metadata_bytes=2048, source_cursor_metadata_bytes=1024,
        source_record_metadata_bytes=1024)
    return ChunkPolicy(**dict(values, **changes))


@pytest.mark.parametrize('value', [chunk(), work(), done(), policy(),
    frontier(ready_work=(work(),)),
    frontier(completed={done().work_id: done()}),
    frontier(finished=True, retained_deliveries={done().work_id: done()}),
    ReadyWork(work=work(), resident_bytes=4096),
    ScheduleChoice(ReadyWork(work=work(), resident_bytes=4096), 0, None)])
def test_chunk_typed_graph_round_trip_is_only_v6(value):
    name = type(value).__name__
    raw = encode_wire(value, type_name=name, bounds=make_bounds())
    document = json.loads(raw)
    assert document['schema'] == 'demiflow.runtime_wire.v6'
    assert decode_wire(raw, type_name=name, bounds=make_bounds()) == value
    assert decode_wire_document(document, type_name=name, bounds=make_bounds()) == value
    for version in (3, 4, 5):
        document['schema'] = f'demiflow.runtime_wire.v{version}'
        with pytest.raises(DataflowError, match='wire schema'):
            decode_wire_document(document, type_name=name, bounds=make_bounds())


@pytest.mark.parametrize('changes', [dict(row_count=True), dict(chunk_ordinal=2**63),
    dict(row_count=1), dict(last_in_split=True), dict(input_ref=None),
    dict(end_cursor=SourceCursor('d' * 64, {'index': 2}, 2, False, None, ()))])
def test_chunk_cannot_invent_source_range_or_material(changes):
    with pytest.raises(DataflowError):
        chunk(**changes)


def test_empty_real_eof_and_building_are_distinct():
    start = chunk().start_cursor
    empty = chunk(row_count=0, encoded_bytes=0,
                  end_cursor=replace(start, end_of_input=True), last_in_split=True)
    assert empty.row_count == 0
    with pytest.raises(DataflowError, match='nonfinal nonempty'):
        frontier(building_chunks=(empty,))
    assert frontier(building_chunks=(chunk(),)).building_chunks == (chunk(),)


def test_frontier_detaches_containers_and_preserves_finished_retained():
    completed = {done().work_id: done()}
    value = frontier(completed=completed)
    completed.clear()
    assert len(value.completed) == 1
    with pytest.raises(TypeError):
        value.completed['x'] = done()
    with pytest.raises(DataflowError, match='duplicate|repeats'):
        frontier(ready_work=(work(),), completed={done().work_id: done()})
    with pytest.raises(DataflowError, match='unfinished'):
        frontier(finished=True, completed={done().work_id: done()})
    assert frontier(finished=True, retained_deliveries={done().work_id: done()}).finished
    with pytest.raises(DataflowError, match='logical head'):
        frontier(released_position=(1, 0))


def test_nested_completion_is_typed_and_rejects_unknown_fields_and_identity():
    value = frontier(completed={done().work_id: done()})
    document = json.loads(encode_wire(value, type_name='ChunkFrontier', bounds=make_bounds()))
    nested = document['payload']['completed'][done().work_id]
    assert nested['type'] == 'WorkCompletion'
    nested['payload']['attempt'] = 2**63
    with pytest.raises(DataflowError):
        decode_wire_document(document, type_name='ChunkFrontier', bounds=make_bounds())
    document = json.loads(encode_wire(value, type_name='ChunkFrontier', bounds=make_bounds()))
    document['payload']['completed'][done().work_id]['grant'] = True
    with pytest.raises(DataflowError, match='tagged DTO'):
        decode_wire_document(document, type_name='ChunkFrontier', bounds=make_bounds())
    with pytest.raises(DataflowError, match='identity'):
        done(work_id='f' * 64)
    assert done(completion_reason='terminal_satisfied').completion_reason == 'terminal_satisfied'
    with pytest.raises(DataflowError):
        done(completion_reason='source_exhausted')


def test_policy_and_identity_do_not_infer_storage_or_attempt_authority():
    assert policy().max_chunk_spill_bytes == 0
    for changes in (dict(max_rows=0), dict(max_rows=True), dict(ordered=1),
                    dict(max_chunk_spill_bytes=1), dict(occurrences=('d' * 64,) * 2)):
        with pytest.raises(DataflowError):
            policy(**changes)
    domain = compute_chunk_domain_id('action-1', 0, ('d' * 64, 'e' * 64), ('b' * 64,))
    assert domain != compute_chunk_domain_id('action-1', 0, ('e' * 64, 'd' * 64), ('b' * 64,))
    assert compute_chunk_allocation_scope_id('run', 'action-1', domain, 0, 0) != (
        compute_chunk_allocation_scope_id('run', 'action-1', domain, 0, 1))
    # No initialized services, locks, storage or worker exist: admission must
    # reject the typed value before touching any of them.
    executor = object.__new__(DataflowWorkerExecutor)
    with pytest.raises(DataflowError, match='Chunk work lacks its original loaded physical assignment'):
        executor.start_work(work(), assignment_epoch=1)


def test_runtime_peer_chunk_is_typed_but_never_recovery_material():
    from test_transport_contracts import peer
    from demiflow.execution.contracts.transport import TransferBlock, reject_runtime_transport
    transport = TransferBlock('demiflow.transfer_block.v1', 'e' * 64, 2, 64,
                              None, peer(None, format='record_frames'))
    value = chunk(input_ref=transport, encoded_bytes=64)
    item = work(value)
    raw = encode_wire(item, type_name='PartitionWork', bounds=make_bounds())
    assert decode_wire(raw, type_name='PartitionWork', bounds=make_bounds()) == item
    with pytest.raises(DataflowError, match='peer|transport'):
        reject_runtime_transport(json.loads(raw))
    with pytest.raises(DataflowError, match='rows/bytes'):
        chunk(input_ref=transport, encoded_bytes=63)
    # The runtime completed value may carry an actual peer. It is not a
    # persistence projection; 13 must acquire reliable material/evidence first.
    output = done(value, channels={'output': dict(kind='chunk_output', root_ref=transport,
        rows=2, encoded_bytes=64, domain_id=value.domain_id, split_ordinal=0, chunk_ordinal=0)})
    raw = encode_wire(frontier(retained_deliveries={output.work_id: output}),
                      type_name='ChunkFrontier', bounds=make_bounds())
    with pytest.raises(DataflowError):
        reject_runtime_transport(json.loads(raw))


def test_wire_budget_applies_to_full_nested_chunk_evidence():
    value = frontier(retained_deliveries={done().work_id: done()})
    raw = encode_wire(value, type_name='ChunkFrontier', bounds=make_bounds())
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        decode_wire(raw, type_name='ChunkFrontier', bounds=make_bounds(max_control_bytes=len(raw)-1))
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        encode_wire(value, type_name='ChunkFrontier', bounds=make_bounds(max_depth=3))
