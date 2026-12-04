"""Frozen M13 origin contract; missing 16 provider is replaced only in tests.

No replacement touches the 13 implementation, IO, ACK selection or lifecycle.
Native provider integration is exercised separately without this fixture.
"""
from dataclasses import replace
import hashlib
import json
import sys
import time
from types import MappingProxyType, ModuleType, SimpleNamespace

import pytest

from demiflow.execution.checkpoint import recovery_members as recovery
from demiflow.execution.contracts.dataflow import CutContribution, CutRequest, RecoveryImage
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire, compute_whole_work_id, compute_participant_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_module_13_input_gap_contracts import bare
from test_runtime_v3_d import make_graph, make_physical, FakeStore


@pytest.fixture(params=['contract','real'])
def frozen_origin_provider(monkeypatch, request):
    """The exact frozen public codec seam, not a production compatibility shim."""
    if request.param == 'real':
        from demiflow.execution.contracts import recovery_member_origin
        return recovery_member_origin
    from demiflow.execution.contracts import restore_index
    module = ModuleType('demiflow.execution.contracts.recovery_member_origin')
    fields = set('schema run_id action_id plan_id plan_revision origin_commit_id origin_sequence origin_cut_id origin_image_digest participant_id work assignment_epoch contribution'.split())
    def checked(value, bounds):
        from demiflow.execution.contracts.control_memory import owned_control_memory
        owned_control_memory(value, maximum=bounds.max_resident_bytes, unique=True)
        assert set(value) == fields and value['schema'] == recovery.ORIGIN_SCHEMA
        work, c = value['work'], value['contribution']
        assert c.completion_ref is None and c.work_id == work.work_id
        assert c.assignment_epoch == value['assignment_epoch'] and c.cut_id == value['origin_cut_id']
        assert c.participant_id == value['participant_id']
        assert value['origin_commit_id'] == identity([value['run_id'],value['action_id'],value['origin_sequence']])
        return value
    def encode(value, *, bounds):
        value = dict(checked(value,bounds))
        for field, name in [('work','PartitionWork'),('contribution','CutContribution')]:
            value[field] = json.loads(encode_wire(value[field],type_name=name,bounds=bounds))
        raw = json.dumps(value,sort_keys=True,separators=(',',':')).encode()
        if len(raw) > bounds.max_control_bytes:
            raise DataflowError('BUDGET_EXCEEDED','test provider original byte bound')
        return raw
    def decode(raw, *, bounds):
        value = json.loads(raw)
        for field, name in [('work','PartitionWork'),('contribution','CutContribution')]:
            value[field] = decode_wire(json.dumps(value[field]).encode(),type_name=name,bounds=bounds)
        return MappingProxyType(checked(value,bounds))
    def roots(value, *, bounds):
        checked(value,bounds)
        return tuple(sorted(set((*value['work'].input_refs,
            *restore_index.cut_contribution_roots(value['contribution'],bounds=bounds))),key=lambda r:r.key))
    module.encode_recovery_member_origin=encode
    module.decode_recovery_member_origin=decode
    module.recovery_member_origin_roots=roots
    monkeypatch.setitem(sys.modules,module.__name__,module)
    def freeze(members, *, bounds):
        from demiflow.execution.contracts.control_memory import owned_control_memory
        owned_control_memory(members,maximum=bounds.max_resident_bytes,unique=True)
        for m in members:
            assert m['origin_image_ref'].media_type == (recovery.ORIGIN_MEDIA if m['phase']=='parked' else recovery.IMAGE_MEDIA)
        return tuple(MappingProxyType(dict(m)) for m in members)
    monkeypatch.setattr(restore_index,'freeze_recovery_members',freeze)
    return module


def fixture(tmp_path):
    from demiflow.execution.contracts.dataflow import PartitionWork
    store = FakeStore(tmp_path)
    graph = make_graph('action',kinds=('terminal',))
    physical = make_physical('action',graph,store,partitions=('a','b'),plan_revision=0)
    owner,_ = bare(physical,store)
    owner._action.context.ref = SimpleNamespace(run_id='run')
    owner._last_image_origin = ('run',1,'fence')
    works = tuple(PartitionWork('demiflow.partition_work.v1',compute_whole_work_id('action',0,'stage-0',p),
                               'stage-0',p,(),()) for p in ('a','b'))
    return owner,works


def image(owner,work,sequence,inherited=(),roots=()):
    cut = CutRequest(identity(['cut',sequence]),sequence,0,0,
        (compute_participant_id(work.stage_id,work.partition_id),),False,
        schema='demiflow.dataflow_cut_request.v4',work_specs={work.work_id:work},
        work_assignments={work.work_id:('allocation','boot',sequence)},chunk_frontiers={},handoff_completions={})
    c = CutContribution(cut.cut_id,cut.participants[0],'boot',(),{},{},(),(),{},False,
        schema='demiflow.dataflow_cut_contribution.v4',work_id=work.work_id,
        allocation_id='allocation',assignment_epoch=sequence)
    return RecoveryImage(identity(['run','action',sequence]),cut,(*inherited,c),{},(),
        schema='demiflow.dataflow_recovery_image.v5',completed_work={},resume_work_ids=(work.work_id,),
        material_roots=roots,evidence_refs=(),chunk_frontiers={}),c


def save_next(owner,work,sequence,parked):
    roots = recovery.inherited_roots(owner,(parked,),store=owner._store,
        bounds=owner._physical.bounds,deadline=time.monotonic()+10)
    return image(owner,work,sequence,(parked,),roots)


def test_alternating_members_have_constant_evidence_and_cold_restore_after_old_image_gc(tmp_path,frozen_origin_provider):
    owner,works = fixture(tmp_path)
    owner._last_image,current = image(owner,works[0],1)
    original_sizes=[]
    for sequence in range(2,14):
        previous=owner._last_image
        prior_members=owner.recovery_members(previous,bounds=owner._physical.bounds,deadline=time.monotonic()+10)
        next_image,value=save_next(owner,works[(sequence-1)%2],sequence,current)
        origin,=next_image.material_roots
        assert origin.media_type == recovery.ORIGIN_MEDIA
        # Actual image and minimal evidence are serialised, then cold-decoded.
        raw=encode_wire(next_image,type_name='RecoveryImage',bounds=owner._physical.bounds)
        owner._last_image=decode_wire(raw,type_name='RecoveryImage',bounds=owner._physical.bounds)
        for member in prior_members:
            if member['origin_image_ref'] != origin:
                owner._store._path(member['origin_image_ref'].key).unlink(missing_ok=True)
        def no_history(*a,**kw):
            raise AssertionError('cold origin must not query old ACKs')
        owner._action.context.journal=SimpleNamespace(native_recovery_commit_page=no_history)
        members=owner.recovery_members(owner._last_image,bounds=owner._physical.bounds,deadline=time.monotonic()+10)
        parked=next(m for m in members if m['phase']=='parked')
        assert parked['work']==works[(sequence-2)%2] and parked['assignment_epoch']==sequence-1
        assert parked['contribution']==current and parked['origin_commit_id']==previous.commit_id
        original_sizes.append(origin.size_bytes)
        assert frozen_origin_provider.recovery_member_origin_roots(
            frozen_origin_provider.decode_recovery_member_origin(owner._store._path(origin.key).read_bytes(),bounds=owner._physical.bounds),
            bounds=owner._physical.bounds)==()
        current=value
    assert max(original_sizes)-min(original_sizes)<16  # Integer width only, never a historical image chain.


def test_origin_retry_reuses_same_ref_and_preserves_still_parked_member(tmp_path,frozen_origin_provider):
    owner,works=fixture(tmp_path); owner._last_image,old=image(owner,works[0],1)
    second,_=save_next(owner,works[1],2,old)
    assert save_next(owner,works[1],2,old)==(second,second.contributions[-1])
    owner._last_image=second
    third,_=save_next(owner,works[1],3,old)
    assert third.material_roots==second.material_roots


@pytest.mark.parametrize('fault',['epoch','identity','digest','missing','unrooted','deadline','budget','cancel','put_unknown'])
def test_origin_failures_preserve_previous_authority(tmp_path,frozen_origin_provider,monkeypatch,fault):
    owner,works=fixture(tmp_path); owner._last_image,old=image(owner,works[0],1)
    previous=owner._last_image
    if fault=='put_unknown':
        original=owner._store.put
        def unknown(*a,**kw):
            original(*a,**kw);raise OSError('original write unknown')
        monkeypatch.setattr(owner._store,'put',unknown)
        with pytest.raises(OSError,match='unknown'):save_next(owner,works[1],2,old)
        assert owner._last_image is previous
        return
    next_image,_=save_next(owner,works[1],2,old);ref,=next_image.material_roots
    if fault in ('epoch','identity'):
        old=replace(old,**({'assignment_epoch':8} if fault=='epoch' else {'boot_id':'wrong'}))
        next_image=replace(next_image,contributions=(old,next_image.contributions[-1]))
    if fault=='digest':owner._store._path(ref.key).write_bytes(b'x'*ref.size_bytes)
    if fault=='missing':owner._store._path(ref.key).unlink()
    if fault=='unrooted':next_image=replace(next_image,material_roots=())
    owner._last_image=next_image
    bounds=owner._physical.bounds;deadline=time.monotonic()+10
    if fault=='budget':bounds=replace(bounds,max_resident_bytes=1024)
    if fault=='deadline':deadline=time.monotonic()-1
    if fault=='cancel':
        def cancel():raise DataflowError('CANCELLED','original run cancelled')
        owner._action.context.check_stop=cancel
    with pytest.raises(DataflowError):owner.recovery_members(next_image,bounds=bounds,deadline=deadline)
    assert owner._last_image is next_image and owner._last_image_origin==('run',1,'fence')


def test_publication_preserves_parked_original_input_refs(tmp_path,frozen_origin_provider):
    owner,works=fixture(tmp_path)
    ref=owner._store.put(iter((b'original typed input',)),max_bytes=64,media_type='application/octet-stream')
    first=replace(works[0],input_refs=(ref,))
    owner._last_image,old=image(owner,first,1,roots=(ref,))
    owner._last_image,current=save_next(owner,works[1],2,old)
    next_cut,_=image(owner,works[1],3)
    projected=owner._publication_work(next_cut.cut,(old,next_cut.contributions[0]))
    assert projected[first.work_id]==first and projected[first.work_id].input_refs==(ref,)


def test_source_frontier_must_be_current_and_exact():
    from test_module_13_terminal_prefix import setup
    owner,cut,completions,_=setup()
    domain,frontier=next(iter(cut.chunk_frontiers.items()))
    work=SimpleNamespace(source_split_ids=tuple(c.split_id for c in frontier.source_cursors))
    value=SimpleNamespace(sources=frontier.source_cursors)
    recovery.require_source_frontiers(owner,SimpleNamespace(chunk_frontiers={domain:frontier}),((work,value),))
    with pytest.raises(DataflowError,match='omits a required'):
        recovery.require_source_frontiers(owner,SimpleNamespace(chunk_frontiers={}),((work,value),))
    bad=replace(frontier,source_cursors=(replace(frontier.source_cursors[0],next_sequence=3),))
    with pytest.raises(DataflowError,match='original member cursor'):
        recovery.require_source_frontiers(owner,SimpleNamespace(chunk_frontiers={domain:bad}),((work,value),))


def test_legacy_whole_image_remains_readable_without_reinterpreting_v3(tmp_path):
    owner,works=fixture(tmp_path)
    first,old=image(owner,works[0],1)
    owner._last_image=first
    member,=owner.recovery_members(first,bounds=owner._physical.bounds,deadline=time.monotonic()+10)
    second,current=image(owner,works[1],2,(old,),(member['origin_image_ref'],))
    owner._last_image=second
    calls=[]
    def original(fence,action_id,*,after_sequence,bounds,deadline):
        calls.append(after_sequence)
        return dict(status='acked',commit_id=first.commit_id,sequence=1,action_id='action')
    owner._action.context.journal=SimpleNamespace(native_recovery_commit_page=original)
    members=owner.recovery_members(second,bounds=owner._physical.bounds,deadline=time.monotonic()+10)
    parked=next(m for m in members if m['phase']=='parked')
    assert parked['origin_image_ref']==member['origin_image_ref'] and parked['work']==works[0]
    current_ref=next(m for m in members if m['phase']=='resume')['origin_image_ref']
    with pytest.raises(DataflowError,match='Historical ACK lacks a minimal') as failure:
        owner.project_restore_index(second,image_ref=current_ref,restore_refs={m['work'].work_id:current_ref for m in members})
    assert failure.value.code=='INCOMPATIBLE_HISTORY' and set(calls)=={0}
    # A still-running original owner can migrate while its old roots are held;
    # the minimum projection becomes authoritative only in the next real ACK.
    migrated,_=save_next(owner,works[1],3,old)
    assert all(ref.media_type==recovery.ORIGIN_MEDIA for ref in migrated.material_roots)
