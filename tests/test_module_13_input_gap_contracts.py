"""Original inputs and gap acceptance; real 11/16 proofs, explicit journal/hold seams."""
from copy import deepcopy
import time
from dataclasses import asdict, replace
from threading import RLock
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator as Coordinator, _PendingCut, CaptureRegistration
from demiflow.execution.contracts.dataflow import WorkerEvent, thaw_json, ProducerCompletion
from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.checkpoint_gap_control import checkpoint_gap_adopted
from demiflow.execution.exchange import dataflow_channels as channels
from test_d14_boundary_proof import fixture, evidence
from contextlib import contextmanager
from demiflow.execution.contracts.dataflow import FiniteScope
from demiflow.execution.contracts.record_codec import encode_frame
from demiflow.execution.storage.segments import SegmentForest, FINITE_RECORDS_MEDIA
from test_runtime_v3_x import FakeStore as LegacyStore, make_record


class FakeStore(LegacyStore):
    def read(self, ref, *, max_bytes, chunk_bytes=None):
        for chunk in super().read(ref,max_bytes=max_bytes):
            size=chunk_bytes or max(1,len(chunk))
            for offset in range(0,len(chunk),size):yield chunk[offset:offset+size]



@contextmanager
def store_fixture(tmp_path):
    # Public in-memory store seam; no claim of native custody or physical launch.
    yield None, FakeStore(), None


def finite_fixture(store):
    bounds, _, graph, physical, cut, works, boundaries = fixture()
    spec = replace(physical.exchanges[0], mode='finite_sealed', scope_id='finite-scope',
                   storage_bytes=bounds.max_spill_bytes)
    physical = replace(physical, exchanges=(spec,),
        scopes=(FiniteScope(spec.scope_id,spec.route_epoch,('p',),'input_eoi'),))
    forest = SegmentForest(store,bounds)
    for index in range(4):
        raw = encode_frame(make_record({'value':index},sequence=index),bounds,target='c')
        ref = store.put(iter((raw,)),max_bytes=len(raw),media_type=FINITE_RECORDS_MEDIA)
        forest.append(ref,rows=1)
    manifest = forest.seal()
    boundary = boundaries[works['c'].work_id]
    boundary['inputs'][0]['coverage'] = dict(kind='finite',manifest_ref=asdict(manifest),ranges=[[0,2]])
    boundary['gaps'][0]['coverage'] = dict(kind='finite',manifest_ref=asdict(manifest),ranges=[[2,4]])
    return (bounds,store,graph,physical,cut,works,boundaries), NS(buffers=(manifest,))


def bare(physical, store):
    value = object.__new__(Coordinator)
    value._physical, value._store, value._last_image = physical, store, None
    value._pending = {}
    # Explicit authenticated-ACK seam used by the projection component tests.
    value._last_image_origin = ('run', 1, 'fence')
    value.residency = None
    value._fence, value._closed, value._lock = 'fence', False, RLock()
    bindings = {}
    journal = NS(source_binding=lambda key: bindings.get(key),
        register_checkpoint_capture=lambda fence, **kw: bindings.setdefault(kw['capture_key'], deepcopy(kw['binding'])))
    value._action = NS(action_id='action', context=NS(ref=NS(run_id='run'), attempt=1, fence='fence',
        journal=journal, deadline=time.time()+60, check_stop=lambda:None))
    return value, bindings


def test_whole_fixed_finite_input_and_remaining_boundary_are_verified(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        items, completed = finite_fixture(store)
        bounds, _, _, physical, cut, works, boundaries = items
        spec = physical.exchanges[0]
        seal = channels.seal_scope(spec.scope_id,
            (ProducerCompletion('p', spec.route_epoch, 'succeeded', 3, completed.buffers[0]),), store=store)
        work = replace(works['c'], input_refs=(seal,))
        owner, _ = bare(physical, store)
        assert owner.validate_whole_work_inputs(work) is work
        boundary = boundaries[work.work_id]
        before = deepcopy(boundary)
        owner._validate_whole_input_boundary(work, boundary)
        assert boundary == before and work.input_refs == (seal,)
        assert boundary['inputs'][0]['coverage']['ranges'] == [[0, 2]]
        assert boundary['gaps'][0]['coverage']['ranges'] == [[2, 4]]
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            owner._validate_works((works['c'],), plan_revision=1, allow_chunks=False)
        changed = deepcopy(boundary)
        changed['inputs'][0]['coverage']['ranges'] = [[0, 5]]
        with pytest.raises(DataflowError, match='frozen input scope or range'):
            owner._validate_whole_input_boundary(work, changed)
        changed = deepcopy(boundary)
        changed['gaps'][0]['coverage']['manifest_ref']['digest'] = 'f' * 64
        with pytest.raises(DataflowError, match='frozen input scope or range'):
            owner._validate_whole_input_boundary(work, changed)
        with pytest.raises(DataflowError, match='logical work'):
            owner._validate_whole_input_boundary(work, dict(boundary, work_id='f' * 64))


def gap_fixture(monkeypatch, *, producer_rows=2):
    bounds, store, graph, physical, cut, works, boundaries = fixture()
    original=store
    store=FakeStore()
    store.__dict__.update(original.__dict__)
    owner, bindings = bare(physical, store)
    pending = _PendingCut(cut)
    pending.storage_key = contract.checkpoint_storage_key('action', cut.cut_id)
    owner._pending = {cut.cut_id: pending}
    if producer_rows != 2:
        assert producer_rows == 3
        for boundary in boundaries.values():
            for entry in (*boundary['inputs'], *boundary['gaps']):
                for block in entry['coverage'].get('blocks', ()):
                    block.update(row_count=3,last_route_sequence=3)
            for output in boundary['outputs']:
                if output['blocks']:
                    output.update(end_output=3,rows=3)
                    for item in output['blocks']:
                        item['block'].update(row_count=3,last_route_sequence=3,rows=[[0,3]])
                output['output_id'] = contract.checkpoint_output_id(output,work_id=boundary['work_id'],bounds=bounds)
        receiver = boundaries[works['c'].work_id]
        receiver['gaps'][0]['downstream_boundary'] = contract.local_boundary_digest(**{key:receiver[key]
            for key in ('cut_id','work_id','plan_revision','inputs','outputs','pending_inputs')},state_digests={},bounds=bounds)
    fixed = evidence(boundaries, cut, graph, bounds)
    consumer = works['c']; event = fixed[consumer.work_id]
    boundary = boundaries[consumer.work_id]
    stream = boundary['inputs'][0]['stream']
    projection = dict(schema='demiflow.checkpoint_input_boundary.v1', cut_id=cut.cut_id,
        capture_id=event.payload['capture_id'], work_id=consumer.work_id, assignment_epoch=event.assignment_epoch,
        boundary_digest=event.payload['boundary_digest'], streams=[dict(stream=stream,
            processed=boundary['inputs'][0]['coverage'], pending=dict(kind='edge', through_route=0, blocks=[]))])
    fixed[consumer.work_id] = replace(event, schema='demiflow.dataflow_event.v8',
        scope_id=runtime_scope_id(physical.plan_id,1), controller_epoch=1,
        payload=dict(thaw_json(event.payload), input_boundary=projection, source_window_usage=[]))
    for key, event in fixed.items():
        work = cut.work_specs[key]
        pending.captures[event.payload['capture_id']] = CaptureRegistration(event.payload['capture_id'],
            'business', cut, (work.stage_id, work.partition_id), frozenset({key}))
        owner.observe_captured(event)
    gap = boundary['gaps'][0]
    binding = {**{key: stream[key] for key in ('edge_id','producer_partition','target_partition','route_epoch')},
        'downstream_boundary': gap['downstream_boundary'], 'start_range': gap['coverage']}
    # A later receiver has the same logical partition but a different original birth/epoch.
    capture = owner._register_material_capture(pending, (consumer.stage_id,consumer.partition_id),
        {consumer.work_id:consumer}, {consumer.work_id:('later-allocation','later-boot',4)}, binding)
    saved = WorkerEvent('demiflow.dataflow_event.v4', 'checkpoint_gap_saved', identity('gap-event'),
        'run', 1, 'fence', 'later-allocation','later-boot', 1, runtime_scope_id(physical.plan_id,1), 1, None,
        dict(cut_id=cut.cut_id,capture_id=capture.capture_id,boundary_digest=gap['downstream_boundary'],gap=gap),consumer.work_id,4)
    holds = []
    monkeypatch.setattr(Coordinator, '_retain_pending_root', lambda self,pending,ref: holds.append(ref))
    return owner,pending,works,boundary,binding,capture,saved,holds,bindings


def adopted_event(owner, command):
    work = command['work_id']
    pending = owner._pending[command['cut_id']]
    allocation,boot,epoch = pending.request.work_assignments[work]
    return WorkerEvent('demiflow.dataflow_event.v4','checkpoint_gap_adopted',identity('adopt-event'),
        'run',1,'fence',allocation,boot,1,runtime_scope_id(owner._physical.plan_id,1),1,None,
        checkpoint_gap_adopted(command,bounds=owner._physical.bounds),work,epoch)


def saver_set(command):
    return dict(schema='demiflow.checkpoint_saver_set.v1',stream=command['gap']['stream'],
        boundary_digest=command['boundary_digest'],closed=True,members=[dict(
            capture_id=command['material_capture_id'],binding_digest=command['binding_digest'],gap_digest=command['gap_digest'])])


def test_saved_fragment_holds_before_return_adoption_and_exact_closure(monkeypatch):
    owner,pending,works,boundary,binding,capture,saved,holds,_=gap_fixture(monkeypatch)
    command=owner.contribute_gap_saved(saved)
    assert holds and command['work_id']==works['c'].work_id and command['assignment_epoch']==3
    assert capture.request is None and not pending.contributions and not pending.gap_adopted
    assert owner.contribute_gap_saved(saved)==command and len(holds)==1
    repeated=replace(saved,operation_id=identity('repeated-save'),payload=thaw_json(saved.payload))
    assert owner.contribute_gap_saved(repeated)==command and pending.gap_saved[capture.capture_id][0] is saved
    sealed=saver_set(command)
    with pytest.raises(DataflowError,match='has not saved and been adopted'):
        owner.seal_gap_savers(pending.request.cut_id,work_id=command['work_id'],saver_sets=[sealed])
    ack=adopted_event(owner,command)
    owner.observe_gap_adopted(ack); owner.observe_gap_adopted(ack)
    owner.observe_gap_adopted(replace(ack,operation_id=identity('repeated-adoption'),payload=thaw_json(ack.payload)))
    assert pending.gap_adopted[capture.capture_id] is ack
    with pytest.raises(DataflowError,match='omits or changes'):
        owner.seal_gap_savers(pending.request.cut_id,work_id=command['work_id'],saver_sets=[dict(sealed,members=[])])
    owner.seal_gap_savers(pending.request.cut_id,work_id=command['work_id'],saver_sets=[sealed])
    owner._validate_gap_boundary(pending,pending.captured_events[command['work_id']],boundary)
    changed=deepcopy(boundary); changed['gaps']=[]
    with pytest.raises(DataflowError,match='omits its adopted'):
        owner._validate_gap_boundary(pending,pending.captured_events[command['work_id']],changed)
    changed=deepcopy(boundary); changed['gaps'][0]['recovery']['materials'][0]['data_ref']['digest']='f'*64
    with pytest.raises(DataflowError,match='substituted'):
        owner._validate_gap_boundary(pending,pending.captured_events[command['work_id']],changed)
    # Registered purpose retry is allowed; a new saver after the explicit seal is not.
    consumer=works['c']
    assert owner._register_material_capture(pending,(consumer.stage_id,consumer.partition_id),
        {consumer.work_id:consumer},{consumer.work_id:('later-allocation','later-boot',4)},binding)==capture
    with pytest.raises(DataflowError,match='closed saver set'):
        owner._register_material_capture(pending,(consumer.stage_id,consumer.partition_id),
            {consumer.work_id:consumer},{consumer.work_id:('another','another',5)},binding)


@pytest.mark.parametrize('fault',['birth','native','bytes','hold','scope','controller'])
def test_gap_failures_never_grant_adoption(monkeypatch,fault):
    owner,pending,works,boundary,binding,capture,saved,holds,bindings=gap_fixture(monkeypatch)
    if fault=='birth': saved=replace(saved,boot_id='other',payload=thaw_json(saved.payload))
    elif fault=='scope': saved=replace(saved,scope_id='wrong',payload=thaw_json(saved.payload))
    elif fault=='controller': saved=replace(saved,controller_epoch=2,payload=thaw_json(saved.payload))
    elif fault=='native': bindings[capture.capture_id]['request_digest']='f'*64
    elif fault=='bytes':
        gap=thaw_json(saved.payload['gap']);gap['recovery']['materials'][0]['data_ref']['digest']='f'*64
        saved=replace(saved,payload=dict(thaw_json(saved.payload),gap=gap))
    else:
        monkeypatch.setattr(Coordinator,'_retain_pending_root',lambda *a: (_ for _ in ()).throw(DataflowError('CAPACITY_PENDING','hold lost')))
    with pytest.raises(DataflowError): owner.contribute_gap_saved(saved)
    assert not pending.gap_saved and not pending.gap_adopted and not pending.contributions


def test_gap_selection_cannot_include_processed_or_future_rows(monkeypatch):
    owner,pending,works,boundary,binding,capture,saved,holds,_=gap_fixture(monkeypatch)
    changed=deepcopy(binding);changed['start_range']['blocks'][0]['rows']=[[0,2]]
    with pytest.raises(DataflowError,match='repeats frozen'):
        owner._check_gap_selection(pending,changed)
    changed=deepcopy(binding);changed['start_range']['blocks'][0]['delivery_id']=identity('future')
    with pytest.raises(DataflowError,match='exceeds needed'):
        owner._check_gap_selection(pending,changed)
    pending.captured_events.pop(works['p'].work_id)
    with pytest.raises(DataflowError,match='every original producer boundary') as missing:
        owner._check_gap_selection(pending,binding)
    assert missing.value.code == 'CAPACITY_PENDING'


def test_gap_adoption_cannot_move_to_new_work_epoch_or_capture(monkeypatch):
    owner,pending,works,boundary,binding,capture,saved,holds,_=gap_fixture(monkeypatch)
    command=owner.contribute_gap_saved(saved); event=adopted_event(owner,command)
    for bad in (replace(event,assignment_epoch=4,payload=dict(thaw_json(event.payload),assignment_epoch=4)),
                replace(event,boot_id='new',payload=thaw_json(event.payload)),
                replace(event,payload=dict(thaw_json(event.payload),material_capture_id=identity('other')))):
        with pytest.raises(DataflowError): owner.observe_gap_adopted(bad)
    assert not pending.gap_adopted


def test_gap_retirement_passes_exact_saved_receipt_to_real_journal_validator(monkeypatch):
    from demiflow.execution.journal.checkpoint_gap_receipts import validate_saved
    owner,pending,works,boundary,binding,capture,saved,holds,_=gap_fixture(monkeypatch)
    owner.contribute_gap_saved(saved)
    native=thaw_json(capture.native_binding)
    root=dict(run_id='run',attempt=1,fence='fence',plan_id=owner._physical.plan_id,plan_revision=1,
        cut_id=pending.request.cut_id,logical_units=[dict(unit_id=native['unit_id'],
            stage_id=works['c'].stage_id,partition_id=works['c'].partition_id)])
    seen=[]
    def retire(fence,*,cut_key,bounds,contributions,gap_receipts):
        assert fence=='fence' and cut_key==pending.storage_key and not contributions
        assert gap_receipts=={capture.capture_id:saved}
        seen.append(validate_saved(root,native,capture.capture_id,gap_receipts[capture.capture_id],bounds=bounds))
        return True
    owner._action.context.journal.retire_checkpoint_storage=retire
    assert owner._retire_storage(pending) and seen[0]>0
