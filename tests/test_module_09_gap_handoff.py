"""Original 09 capture lifecycle with actual 11 gap and 16 control codecs."""
from dataclasses import asdict, replace
from types import SimpleNamespace as NS
import threading
import time

import pytest

from demiflow.execution.contracts.dataflow import Record, TransferBlock, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.record_codec import encode_frame, RECORD_FRAMES_MEDIA_TYPE
from demiflow.execution.contracts.transport import transfer_document
from demiflow.execution.contracts import checkpoint_control as control, checkpoint_gap_control as gap_control
from demiflow.execution.exchange.gap_capture import GapCapture
from demiflow.execution.worker.gap_handoff import GapHandoff, input_boundary
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.execution.worker.snapshot import capture_snapshot, persist_snapshot
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds
from test_d14_gap_capture import FakeStore, frame_call


def fixture(*, version=2):
    from demiflow.execution.contracts import local_boundary as boundary
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    bounds = make_bounds()
    store = FakeStore()
    work = make('PartitionWork')
    lease = make('WorkerLease', stage_id=work.stage_id, partition_ids=(work.partition_id,))
    spec = make('ExchangeSpec', edge_id='e'*64, producer_partitions=('upstream',),
                consumer_partitions=(work.partition_id,), route_epoch=1)
    assignment = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v8', bounds=bounds, lease=lease, attempt=1,
        stages=(make('StageSpec', stage_id=work.stage_id, partitions=(work.partition_id,),
            resident_bytes=bounds.max_resident_bytes),), inputs=(spec,))
    from demiflow.execution.contracts.record_codec import _typed_shape
    rows = tuple(Record(identity(['original-row', i]), {'index': i}, None, {'x': i},
        _typed_shape({'x': i}, bounds.max_row_bytes)[0], i, None) for i in range(4))
    raw = b''.join(encode_frame(record, bounds) for record in rows)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
    block = TransferBlock('demiflow.transfer_block.v1', '1'*64, 4,
        sum(row.encoded_bytes for row in rows), ref, None)
    stream = dict(kind='edge', edge_id=spec.edge_id, producer_partition='upstream',
        target_partition=work.partition_id, route_epoch=1)
    value = dict(delivery_id='f'*64, **{k: v for k, v in stream.items() if k != 'kind'},
        first_route_sequence=0, last_route_sequence=3, block=transfer_document(block, bounds=bounds))
    descriptor = dict(delivery_id='f'*64, block_id=block.block_id, first_route_sequence=0,
        last_route_sequence=3, row_count=4, rows=[[1, 3]])
    selected = dict(kind='edge', through_route=0, blocks=[descriptor])
    gap = dict(**{k: v for k, v in stream.items() if k != 'kind'},
        downstream_boundary='d'*64, start_range=selected)
    coords = dict(plan_revision=assignment.plan_revision, stage_id=work.stage_id, partition_id=work.partition_id)
    root = boundary.checkpoint_storage_key(assignment.action_id, 'a'*64)
    capture_id = boundary.checkpoint_gap_capture_key(root, **coords,
        **{k: v for k, v in gap.items() if k != 'start_range'}, work_id=work.work_id,
        allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=2,
        start_range=selected if version==2 else None)
    binding = dict(schema=f'demiflow.checkpoint_capture.v{version}', cut_key=root, cut_id='a'*64,
        unit_id=boundary.checkpoint_logical_unit_id(**coords), plan_revision=assignment.plan_revision,
        role='material_only', request_digest='c'*64, completed=[], gap=gap,
        works=[dict(work_id=work.work_id, work_digest=wire_digest(work, 'PartitionWork', bounds),
            allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=2, allocation_scope_id=None)])
    wire = control.checkpoint_capture_command(None, capture_id=capture_id, role='material_only',
        work_id=work.work_id, assignment_epoch=2, deadline_ms=10000,
        gap_binding=None, native_binding=binding, bounds=bounds)
    command = control.decode_checkpoint_capture_command(wire, bounds=bounds)
    return NS(bounds=bounds, store=store, work=work, assignment=assignment, rows=rows,
        stream=stream, value=value, selected=selected, command=command, wire=wire)


class Handle:
    pass


def business(f):
    empty = dict(kind='edge', through_route=0, blocks=[])
    gap = GapCapture(cut_id=f.command.cut_id, capture_id='b'*64, work_id=f.work.work_id,
        assignment_epoch=2, stream=f.stream, downstream_boundary='d'*64,
        processed=empty, pending=empty, bounds=f.bounds)
    h = Handle()
    h.command = NS(cut_id=f.command.cut_id, capture_id='b'*64, assignment_epoch=2)
    h.work, h.services, h.boundary_digest, h.gaps = f.work, NS(bounds=f.bounds), 'd'*64, (gap,)
    h.inputs = (dict(stream=f.stream, coverage=empty),)
    h.pending_inputs = ()
    h.charges = []
    h.admit_gap_metadata = lambda key, size: h.charges.append((key, size))
    h.handoff = GapHandoff(h, require_sets=True)
    return h


def saved_fragment(f):
    gap = GapCapture(cut_id=f.command.cut_id, capture_id=f.command.capture_id, work_id=f.work.work_id,
        assignment_epoch=2, stream=f.stream, downstream_boundary='d'*64, selected=f.selected, bounds=f.bounds)
    gap.adopt(f.value, None)
    gap.persist(store=f.store, owner=f.command.capture_id, frame_call=frame_call)
    result = gap.snapshot()
    gap.close()
    return result


def adoption(f, h):
    return gap_control.checkpoint_gap_adopt(cut_id=h.command.cut_id, capture_id=h.command.capture_id,
        work_id=h.work.work_id, assignment_epoch=2, boundary_digest=h.boundary_digest,
        material_capture_id=f.command.capture_id, binding_digest=identity(thaw_json(f.command.native_binding)),
        gap=saved_fragment(f), bounds=f.bounds)


def closed_set(f, command, *, members=None):
    return dict(schema='demiflow.checkpoint_saver_set.v1', stream=f.stream, boundary_digest='d'*64,
        members=members if members is not None else [dict(capture_id=command['material_capture_id'],
            binding_digest=command['binding_digest'], gap_digest=command['gap_digest'])], closed=True)


@pytest.mark.parametrize('set_first', [False, True])
def test_adoption_ack_requires_actual_saver_and_exact_closed_membership(set_first):
    f = fixture()
    h = business(f)
    command = adoption(f, h)
    if set_first:
        assert h.handoff.close_sets([closed_set(f, command)])
    assert h.handoff.accept(command)
    assert not h.handoff.take_notices()
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        h.handoff.require_complete()
    h.handoff.apply()
    notices = h.handoff.take_notices()
    assert len(notices) == 1 and notices[0] == gap_control.checkpoint_gap_adopted(command, bounds=f.bounds)
    if not set_first:
        with pytest.raises(DataflowError, match='not closed'):
            h.handoff.require_complete()
        h.handoff.close_sets([closed_set(f, command)])
    h.handoff.require_complete()
    assert not h.handoff.accept(command)
    assert h.handoff.take_notices() == notices
    with pytest.raises(DataflowError, match='cannot change'):
        h.handoff.close_sets([closed_set(f, command, members=[])])
    bad = dict(command, binding_digest='0'*64)
    with pytest.raises(DataflowError, match='changed its fragment'):
        h.handoff.accept(bad)
    with pytest.raises(DataflowError, match='outside the closed'):
        h.handoff.accept(dict(command, material_capture_id='0'*64))
    # Input projection is the same fixed safe point, independent of late fragments.
    frozen = input_boundary(h)
    assert thaw_json(frozen)['streams'][0]['processed']['blocks'] == []
    assert len(h.charges) > 0
    h.gaps[0].close()


def test_original_saver_can_wake_control_while_control_reads_adoption_notices():
    f = fixture()
    h = business(f)
    command = adoption(f, h)
    h.handoff.accept(command)
    executor = DataflowWorkerExecutor(
        services=NS(bounds=f.bounds, assignment=f.assignment, store=f.store),
        mailbox=NS(send=lambda value: None))
    entered, errors = threading.Event(), []
    original = h.gaps[0].adopt_saved_fragment

    def adopt(fragment, *, gap_binding):
        entered.set()
        # Borrowed-body release wakes this original control owner. Bound the
        # regression itself so the old inverted lock order fails, not hangs.
        assert executor._control_lock.acquire(timeout=2)
        try:
            executor._wake_transport()
            return original(fragment, gap_binding=gap_binding)
        finally:
            executor._control_lock.release()

    def save():
        try:
            h.handoff.apply()
        except BaseException as exc:
            errors.append(exc)

    h.gaps[0].adopt_saved_fragment = adopt
    saver = threading.Thread(target=save)
    try:
        with executor._work_condition:
            saver.start()
            assert entered.wait(2)
            assert not h.handoff.take_notices()  # No ACK before adoption.
        saver.join(3)
        assert not saver.is_alive() and not errors
        assert executor._transport_dirty.is_set()
        assert h.handoff.take_notices() == (
            gap_control.checkpoint_gap_adopted(command, bounds=f.bounds),)
    finally:
        saver.join(3)
        h.gaps[0].close()


def test_capture_control_capacity_failure_preserves_old_inbox():
    f = fixture()
    h = business(f)
    command = adoption(f, h)
    h.admit_gap_metadata = lambda *a: (_ for _ in ()).throw(DataflowError('CAPACITY_PENDING', 'original P full'))
    with pytest.raises(DataflowError, match='original P full'):
        h.handoff.accept(command)
    h.handoff.apply()
    assert not h.handoff.take_notices()
    h.admit_gap_metadata = lambda *a: None
    assert h.handoff.accept(command)
    h.gaps[0].close()


def test_two_real_fragments_on_same_stream_keep_original_ids_through_failed_adoption():
    f=fixture();h=business(f)
    first=adoption(f,h)
    second_source=NS(**vars(f))
    second_source.selected=thaw_json(f.selected)
    second_source.selected['blocks'][0]['rows']=[[3,4]]
    second_source.command=range_command(f, second_source.selected)
    second=adoption(second_source,h)
    assert first['material_capture_id']!=second['material_capture_id']
    assert first['gap']['stream']==second['gap']['stream']
    members=[h.handoff._member(value) for value in (first,second)]
    h.handoff.close_sets([closed_set(f,first,members=sorted(members,key=lambda x:x['capture_id']))])
    h.handoff.accept(first);h.handoff.accept(second)
    original=h.gaps[0].adopt_saved_fragment;attempts=[]
    def adopt(fragment,*,gap_binding):
        attempts.append(fragment)
        if len(attempts)==2:
            raise OSError('original saver still owns second fragment')
        return original(fragment,gap_binding=gap_binding)
    h.gaps[0].adopt_saved_fragment=adopt
    with pytest.raises(OSError,match='original saver'):h.handoff.apply()
    assert [v['material_capture_id'] for v in h.handoff.take_notices()]==[first['material_capture_id']]
    with pytest.raises(DataflowError,match='adoption is pending'):h.handoff.require_complete()
    h.handoff.apply();h.handoff.require_complete()
    assert len(attempts)==3 and attempts[1] is attempts[2]
    assert [v['material_capture_id'] for v in h.handoff.take_notices()]==[second['material_capture_id']]
    assert not h.handoff.accept(second)
    assert h.handoff.take_notices()[0]['material_capture_id']==second['material_capture_id']
    h.gaps[0].close()


@pytest.mark.parametrize('late', [False, True])
def test_material_capture_saves_selected_rows_without_business_callbacks_and_retries_after_work_end(late):
    f = fixture()
    scopes, closed = [], []
    # The in-memory store is an explicit IO fixture. Selection, codec, gap
    # persistence, snapshot and physical workspace are production implementations.
    f.store.allocation_scope_id = None
    f.store.with_journal = lambda journal: f.store
    def scoped(scope, **kwargs):
        scopes.append((scope, kwargs))
        return f.store
    f.store.scoped = scoped
    f.store.close = lambda: closed.append(True)
    services = NS(bounds=f.bounds, assignment=f.assignment, store=f.store, journal=object(),
        work=f.work, assignment_epoch=2)
    notices = []
    executor = DataflowWorkerExecutor(services=services, mailbox=NS(send=notices.append))
    executor.assignment = f.assignment
    executor._physical, executor._graph = NS(operator_checkpoint=None), NS()
    executor._frame_workspace = FrameWorkspace(f.bounds.max_resident_bytes, lambda why: None)
    runner = NS(e=executor, services=services, bounds=f.bounds, _work_binding=(f.work, 2),
        _condition=threading.RLock(), _frame_call=frame_call,
        _step_lock=threading.Lock(), _inputs_sealed=True, wake=lambda: None,
        _checkpoint_ingress={} if late else {'original': dict(payload=f.value, borrowed=None, processing=False)})
    executor._runner, executor._work_binding = runner, runner._work_binding
    entered, proceed = threading.Event(), threading.Event()
    original_read = f.store.read
    def delayed_read(*args, **kwargs):
        entered.set()
        assert proceed.wait(3)
        yield from original_read(*args, **kwargs)
    f.store.read = delayed_read
    executor._request_checkpoint_capture(f.wire)
    assert not notices and executor._checkpoint_handle is None
    executor._pump_checkpoint()
    state = executor._material_captures.pending[f.command.capture_id]
    handle = state.handle
    assert handle.command.cut is None and not handle.images and not handle.source_captures
    assert scopes[0][1]['checkpoint_capture_id'] == f.command.capture_id
    assert gap_control.decode_checkpoint_capture_installed(notices[-1],
        command=f.command, bounds=f.bounds)['capture_id'] == f.command.capture_id
    if late:
        until = time.monotonic() + 2
        while not state.waiting and time.monotonic() < until:
            executor._checkpoint_dirty.wait(.01)
            executor._checkpoint_dirty.clear()
            executor._pump_checkpoint()
        assert state.waiting == 'gap' and not state.saved
        assert not entered.is_set()
        executor._capture_delivery_gap(f.value, None)
        executor._pump_checkpoint()
    assert entered.wait(1)
    services.work, services.assignment_epoch = None, None
    executor._work_binding = None  # Original handle remains bound after logical release.
    proceed.set()
    until = time.monotonic() + 3
    while not state.saved and time.monotonic() < until:
        executor._checkpoint_dirty.wait(.01)
        executor._checkpoint_dirty.clear()
        executor._pump_checkpoint()
    executor._checkpoint_saver.stop(deadline=time.monotonic()+2)
    assert state.saved
    saved = handle.saved['gap']
    assert saved['coverage'] == f.command.gap_binding['start_range']
    assert persist_snapshot(handle) is saved
    assert sum(m['frame_end']-m['frame_start'] for m in saved['recovery']['materials']) == 2
    executor._request_checkpoint_capture(f.wire)
    assert notices[-1].kind == 'checkpoint_gap_saved'
    assert control.decode_checkpoint_gap_saved(notices[-1], bounds=f.bounds)['gap'] == saved
    receipt = dict(kind='receipt', cut_id=f.command.cut_id, capture_id=f.command.capture_id,
        work_id=f.work.work_id, assignment_epoch=2, commit_id='9'*64, next_prefix=None)
    assert executor._material_captures.receipt(receipt)
    old_close = f.store.close
    def fail_close():
        raise OSError('original store close pending')
    f.store.close = fail_close
    with pytest.raises(OSError, match='close pending'):
        executor._material_captures.release()
    assert state.handle is handle
    assert executor._frame_workspace.query() < f.bounds.max_resident_bytes
    assert not any(n.kind == 'checkpoint_released' for n in notices)
    f.store.close = old_close
    executor._material_captures.release()
    assert notices[-1].kind == 'checkpoint_released'
    assert notices[-1].work_id == f.work.work_id and notices[-1].assignment_epoch == 2
    assert not executor._material_captures.pending and len(closed) == 1
    executor._material_captures.receipt(receipt)
    assert notices[-1].kind == 'checkpoint_released'
    assert executor._frame_workspace.query() < f.bounds.max_resident_bytes
    with pytest.raises(DataflowError, match='Retired capture'):
        executor._request_checkpoint_capture(f.wire)
    assert len(scopes) == 1
    executor._material_captures.close()
    assert executor._frame_workspace.query() == f.bounds.max_resident_bytes


def test_captured_event_uses_same_frozen_input_ranges_without_new_business_reads():
    f = fixture()
    h = business(f)
    h.command.cut = NS(cut_id=h.command.cut_id)
    h.work_binding = h.work, 2
    h.source_window_usage = ()
    h.output_frontier = lambda: dict(work_id=h.work.work_id, outputs=[])
    notices = []
    executor = DataflowWorkerExecutor(services=NS(bounds=f.bounds, assignment=f.assignment, store=f.store),
        mailbox=NS(send=notices.append))
    executor.assignment = f.assignment
    executor._emit_checkpoint_captured(h)
    assert notices[0].schema == 'demiflow.dataflow_event.v8'
    result = control.decode_checkpoint_captured(notices[0], bounds=f.bounds)
    assert result['input_boundary'] == input_boundary(h)
    assert result['source_window_usage'] == ()
    executor._emit_checkpoint_captured(h)
    assert notices[1] == notices[0]
    assert notices[1].operation_id == notices[0].operation_id
    h.gaps[0].close()


def range_command(f, selected):
    from demiflow.execution.contracts import local_boundary as boundary
    binding=thaw_json(f.command.native_binding)
    binding['gap']['start_range']=selected
    gap=binding['gap'];lease=f.assignment.lease
    key=boundary.checkpoint_gap_capture_key(binding['cut_key'],
        plan_revision=f.assignment.plan_revision,stage_id=f.work.stage_id,partition_id=f.work.partition_id,
        **{name:value for name,value in gap.items() if name!='start_range'},
        work_id=f.work.work_id,allocation_id=lease.allocation_id,boot_id=lease.boot_id,
        assignment_epoch=2,start_range=selected)
    wire=control.checkpoint_capture_command(None,capture_id=key,role='material_only',
        work_id=f.work.work_id,assignment_epoch=2,deadline_ms=10000,
        gap_binding=None,native_binding=binding,bounds=f.bounds)
    value=control.decode_checkpoint_capture_command(wire,bounds=f.bounds)
    control.validate_checkpoint_capture_owner(value,assignment=f.assignment,work=f.work,assignment_epoch=2)
    return value


def test_range_identity_versions_and_original_material_retry():
    f=fixture()
    retry=range_command(f,thaw_json(f.selected))
    assert retry.capture_id==f.command.capture_id and retry.native_binding==f.command.native_binding
    legacy=fixture(version=1)
    assert legacy.command.capture_id!=f.command.capture_id
    assert legacy.command.native_binding['schema']=='demiflow.checkpoint_capture.v1'
    different=thaw_json(f.selected);different['blocks'][0]['rows']=[[3,4]]
    other=range_command(f,different)
    assert other.capture_id!=retry.capture_id
    bad=replace(other,capture_id=retry.capture_id)
    with pytest.raises(DataflowError):
        control.validate_checkpoint_capture_owner(bad,assignment=f.assignment,work=f.work,assignment_epoch=2)


def test_two_selected_captures_coexist_with_business_wait_on_one_real_saver():
    f = fixture()
    notices, saves, closed = [], [], []
    f.store.allocation_scope_id = None
    f.store.with_journal = lambda journal: f.store
    f.store.scoped = lambda *args, **kwargs: f.store
    f.store.close = lambda: closed.append(True)
    services = NS(bounds=f.bounds, assignment=f.assignment, store=f.store, journal=object(),
        work=f.work, assignment_epoch=2)
    e = DataflowWorkerExecutor(services=services, mailbox=NS(send=notices.append))
    e.assignment = f.assignment
    e._physical, e._graph = NS(operator_checkpoint=None), NS()
    e._frame_workspace = FrameWorkspace(f.bounds.max_resident_bytes, lambda why: None)
    runner = NS(e=e, services=services, bounds=f.bounds, _work_binding=(f.work, 2),
        _condition=threading.RLock(), _frame_call=frame_call, _step_lock=threading.Lock(),
        _inputs_sealed=True, wake=lambda: None,
        _checkpoint_ingress={'original': dict(payload=f.value, borrowed=None, processing=False)})
    e._runner, e._work_binding = runner, runner._work_binding
    # The business lane's already fixed image stays waiting for its original
    # fragments. The actual 11 selection, 09 handles/saver and 16 codecs below
    # do all material I/O; this lane must not be replaced or recaptured.
    business_handle = business(f)
    business_handle.gap_handoff = None
    business_handle.gaps[0].adopt(f.value, None)
    runner._checkpoint_ingress.clear()  # Business already consumed the original delivery.
    e._checkpoint_handle = business_handle
    entered, proceed = threading.Event(), threading.Event()
    original_read = f.store.read
    def read(*args, **kwargs):
        saves.append(threading.get_ident())
        entered.set()
        assert proceed.wait(3)
        yield from original_read(*args, **kwargs)
    f.store.read = read
    e._request_checkpoint_capture(f.wire)
    e._pump_checkpoint()
    assert entered.wait(1)
    saver = e._checkpoint_saver
    selection = thaw_json(f.selected)
    selection['blocks'][0]['rows'] = [[3, 4]]
    second = range_command(f, selection)
    wire = control.checkpoint_capture_command(None, capture_id=second.capture_id, role='material_only',
        work_id=f.work.work_id, assignment_epoch=2, deadline_ms=10000,
        gap_binding=None, native_binding=thaw_json(second.native_binding), bounds=f.bounds)
    e._request_checkpoint_capture(wire)
    e._pump_checkpoint()
    assert e._checkpoint_handle is business_handle
    assert e._checkpoint_saver is saver and len(e._material_captures.pending) == 2
    assert all(s.handle is not None for s in e._material_captures.pending.values())
    deadline = e._material_captures.pending[second.capture_id].deadline
    e._request_checkpoint_capture(dict(wire, deadline_ms=20000))
    assert e._material_captures.pending[second.capture_id].deadline == deadline
    proceed.set()
    until = time.monotonic() + 3
    while not all(s.saved for s in e._material_captures.pending.values()) and time.monotonic() < until:
        e._checkpoint_dirty.wait(.01)
        e._checkpoint_dirty.clear()
        e._pump_checkpoint()
    assert all(s.saved for s in e._material_captures.pending.values())
    saver.stop(deadline=time.monotonic() + 2)
    assert len(saves) == 2 and len(set(saves)) == 1
    assert {n.payload['capture_id'] for n in notices if n.kind == 'checkpoint_gap_saved'} == {
        f.command.capture_id, second.capture_id}
    assert e._checkpoint_handle is business_handle and not e._checkpoint_saved
    for state in tuple(e._material_captures.pending.values()):
        receipt = dict(kind='receipt', cut_id=state.command.cut_id, capture_id=state.command.capture_id,
            work_id=f.work.work_id, assignment_epoch=2, commit_id='9'*64, next_prefix=None)
        assert e._material_captures.receipt(receipt)
        e._material_captures.release()
        assert e._checkpoint_handle is business_handle
    assert len(closed) == 2 and not e._material_captures.pending
    for receipt, work in e._material_captures.released.values():
        assert e._material_captures.receipt(receipt)
    assert e._frame_workspace.query() < f.bounds.max_resident_bytes
    e._material_captures.advance_cut(f.command.cut_id)
    assert len(e._material_captures.released) == 2  # Same-cut duplicates stay replayable.
    # A new business cut can need no material-only command. Its validation
    # must still retire these already closed original receipt holders.
    e._material_captures.advance_cut('e' * 64)
    assert not e._material_captures.released
    assert e._frame_workspace.query() == f.bounds.max_resident_bytes
    e._material_captures.close()
    business_handle.gaps[0].close()
    assert e._frame_workspace.query() == f.bounds.max_resident_bytes
