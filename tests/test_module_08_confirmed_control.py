"""Original lease/capture replies gate authority; unknown effects retain routes."""
import json
import socket
import threading
import time
from collections import deque
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.endpoints import LocalHostEndpoint
from demiflow.execution.hosts.lease_renewal import application_reply
from demiflow.execution.hosts.worker_bootstrap import send_message, recv_message, ControlFrameReader
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds


@pytest.mark.parametrize('native', [False, True])
def test_original_socket_renewal_applied_ack_loss_retry_and_fencing(native):
    pytest.importorskip('demiflow.execution.contracts.lease_control')
    from demiflow.execution.worker.runtime import WorkerJournalClient
    if 'decode_lease_renewal' not in WorkerJournalClient.renew_lease.__code__.co_names:
        pytest.skip('Requires actual09 confirmed-renewal source')
    bounds = make_bounds()
    lease = make('WorkerLease', expires_at_ms=int(time.time()*1000)+10000)
    owner = WorkerJournalClient.__new__(WorkerJournalClient)
    owner._root = owner
    owner._physical_lease = lease
    owner._last_lease_renewal = None
    owner._bounds = bounds
    owner._lock = threading.RLock()
    owner._grant = lambda: dict(run_id='run',attempt=1,fence='fence')
    runtime = SimpleNamespace(receive=owner.renew_lease)
    from demiflow.execution.hosts.endpoints import NativeHostEndpoint
    endpoint_type = NativeHostEndpoint if native else LocalHostEndpoint
    endpoint = endpoint_type.__new__(endpoint_type)
    endpoint._lease, endpoint._lease_renewal = lease, None
    endpoint._activated = True
    endpoint._closed_flag = endpoint._cleanup_completed = False
    endpoint._assignment = SimpleNamespace(run_id='run',attempt=1,fence='fence')
    endpoint._services = SimpleNamespace(bounds=bounds)
    endpoint._control_residency = None
    endpoint._events = deque()
    endpoint._stop_pending = None
    endpoint.flush_business = endpoint.deliver_pending_journal_replies = lambda: None
    left, right = socket.socketpair()
    reader = ControlFrameReader(left, timeout_s=1)
    endpoint._write_process_control = lambda message, deadline: send_message(left,message)
    endpoint._read_control = lambda max_messages, deadline: reader.read_ready(max_messages=max_messages)
    endpoint._wait_for_process_control = lambda remaining: time.sleep(min(.002,remaining))
    commands=[]
    def worker():
        for number in range(2):
            frame=recv_message(right, deadline=time.monotonic()+3)
            commands.append(frame['command'])
            response=application_reply(runtime,frame['command'],bounds=bounds)
            if number:
                send_message(right,response)
    thread=threading.Thread(target=worker);thread.start()
    renewed=replace(lease,expires_at_ms=lease.expires_at_ms+10000)
    try:
        with pytest.raises(DataflowError): endpoint.update_lease(renewed)
        with pytest.raises(DataflowError,match='DEADLINE_EXCEEDED'):
            endpoint.renew_lease(renewed,deadline_ms=500)
        assert endpoint._lease==lease and owner._physical_lease==renewed
        operation=endpoint._lease_renewal['command']['operation_id']
        with pytest.raises(DataflowError,match='FENCED'):
            endpoint.renew_lease(replace(renewed,expires_at_ms=renewed.expires_at_ms+1),deadline_ms=100)
        endpoint.renew_lease(renewed,deadline_ms=1000)
        endpoint.update_lease(renewed)
        assert endpoint._lease==renewed
        assert len(commands)==2 and commands[0]==commands[1]
        assert commands[0]['operation_id']==operation
        from demiflow.execution.hosts.lease_renewal import capture_reply
        reply=application_reply(runtime,commands[0],bounds=bounds)
        assert capture_reply(endpoint,reply)
        bad=json.loads(json.dumps(reply));bad['receipt']['boot_id']='foreign'
        with pytest.raises(DataflowError,match='FENCED'): capture_reply(endpoint,bad)
        owner._physical_lease=replace(renewed,expires_at_ms=0)
        assert 'error' in application_reply(runtime,commands[0],bounds=bounds)
    finally:
        left.close();right.close();thread.join(timeout=2)
        assert not thread.is_alive()


def original_event(endpoint, command, kind, payload):
    from demiflow.execution.contracts.dataflow import WorkerEvent
    a=endpoint._assignment
    return WorkerEvent('demiflow.dataflow_event.v4',kind,'f'*64,a.run_id,a.attempt,a.fence,
        a.lease.allocation_id,a.lease.boot_id,a.plan_revision,'scope',a.attempt,None,payload,
        command['work_id'],command['assignment_epoch'])


def capture_case():
    pytest.importorskip('demiflow.execution.contracts.checkpoint_gap_control')
    from demiflow.execution.contracts.dataflow import CutRequest,PartitionWork
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id,compute_whole_work_id
    from demiflow.execution.contracts.local_boundary import checkpoint_storage_key,checkpoint_capture_key
    from demiflow.execution.contracts.checkpoint_control import checkpoint_capture_command
    bounds=make_bounds()
    work=PartitionWork('demiflow.partition_work.v1',compute_whole_work_id('action-1',0,'stage-1','partition-1'),
        'stage-1','partition-1',(),())
    participant=compute_participant_id(work.stage_id,work.partition_id)
    cut=CutRequest('d'*64,1,0,0,(participant,),True,schema='demiflow.dataflow_cut_request.v4',
        work_specs={work.work_id:work},work_assignments={work.work_id:('allocation','boot',3)},
        chunk_frontiers={},handoff_completions={})
    assignment=make('WorkerAssignment')
    lease=replace(assignment.lease,allocation_id='allocation',boot_id='boot',stage_id=work.stage_id,partition_ids=(work.partition_id,))
    assignment=replace(assignment,lease=lease,action_id='action-1',plan_revision=0,
        schema='demiflow.dataflow_assignment.v7',capture_cohort=(work.partition_id,))
    key=checkpoint_capture_key(checkpoint_storage_key(assignment.action_id,cut.cut_id),
        plan_revision=0,stage_id=work.stage_id,partition_id=work.partition_id)
    command=checkpoint_capture_command(cut,capture_id=key,role='business',work_id=work.work_id,
        assignment_epoch=3,deadline_ms=5000,gap_binding=None,bounds=bounds)
    endpoint=LocalHostEndpoint.__new__(LocalHostEndpoint)
    endpoint._services=SimpleNamespace(bounds=bounds)
    endpoint._assignment=assignment
    endpoint._allocation_id,endpoint._boot_id='allocation','boot'
    endpoint._activated=endpoint._work_started=True
    endpoint._closed_flag=endpoint._cleanup_completed=False
    endpoint._work_binding=(work.work_id,3)
    endpoint._checkpoint_captures={};endpoint._checkpoint_capture_sizes={};endpoint._checkpoint_capture_releases={}
    endpoint._last_checkpoint_bundle_release=frozenset()
    endpoint._last_checkpoint_release=endpoint._last_completed_capture=None
    endpoint._capture_confirmations={}
    endpoint._work_inputs_hold=endpoint._work_whole_inputs=None
    endpoint._work_dispatch=None
    endpoint._scope_id='scope'
    endpoint._lease_renewal=None
    endpoint._last_released_work=None
    sent=[]
    endpoint.send_business=sent.append;endpoint.flush_business=lambda:None
    return endpoint,command,sent


def test_capture_installation_unknown_does_not_authorize_or_drop_original(monkeypatch):
    from demiflow.execution.hosts import capture_route
    endpoint,command,sent=capture_case()
    from demiflow.execution.contracts.checkpoint_gap_control import checkpoint_capture_installed
    def unknown(*args,**kwargs):
        raise DataflowError('UNKNOWN_EFFECT','injected lost installation reply')
    monkeypatch.setattr(capture_route,'pump',unknown)
    with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'): endpoint.request_capture(command)
    key=command['capture_id'];capture=endpoint._checkpoint_captures[key]
    deadline=endpoint._capture_confirmations[key]['deadline']
    assert not endpoint._capture_confirmations[key]['installed']
    # Business capture fixes its boundary on the original worker lock.
    # Ordinary input remains admissible until that point; unknown install
    # still cannot authorize gap adoption or manufacture an installed ACK.
    endpoint._activity_command({'kind':'data'})
    assert not endpoint._capture_confirmations[key]['installed']
    with pytest.raises(DataflowError,match='FENCED'):
        endpoint.request_capture(dict(command,deadline_ms=command['deadline_ms']+1))
    payload=checkpoint_capture_installed(capture,allocation_id=endpoint._allocation_id,
        boot_id=endpoint._boot_id,bounds=endpoint._services.bounds)
    installed=replace(original_event(endpoint,command,'checkpoint_capture_installed',payload),controller_epoch=endpoint._assignment.attempt)
    with pytest.raises(DataflowError,match='FENCED'):
        endpoint._check_event_identity(replace(installed,boot_id='foreign'))
    def actual(*args,**kwargs): endpoint._check_event_identity(installed)
    monkeypatch.setattr(capture_route,'pump',actual)
    endpoint.request_capture(command)
    assert endpoint._capture_confirmations[key]['deadline']==deadline
    endpoint._work_binding=None
    endpoint._check_event_identity(installed)
    released=replace(original_event(endpoint,command,'checkpoint_released',dict(cut_id=capture.cut_id,capture_id=key)),controller_epoch=endpoint._assignment.attempt)
    endpoint.acknowledge_checkpoint_release(released)
    assert key not in endpoint._capture_confirmations


def test_physical_restore_rejects_legacy_state_without_index():
    from demiflow.execution.hosts.restore_binding import physical_restore_payload,validate_physical_restore
    assignment=make('WorkerAssignment',restore_refs=())
    assert physical_restore_payload(assignment)==dict(assignment_ref=assignment.action_id,restore_point=None,state_refs=[])
    with pytest.raises(DataflowError,match='INCOMPATIBLE_HISTORY'):
        validate_physical_restore(assignment,recovery_image=object())


@pytest.mark.parametrize('version', [2,3])
@pytest.mark.parametrize('phase', ['resume', 'parked'])
def test_physical_restore_preserves_one_authenticated_index_through_k3(phase,version):
    index=pytest.importorskip('demiflow.execution.contracts.restore_index')
    import hashlib
    from dataclasses import asdict
    from demiflow.execution.contracts import dataflow_codec as wire
    from demiflow.execution.hosts.restore_binding import physical_restore_payload,validate_physical_restore
    from demiflow.execution.contracts.worker import validate_payload
    bounds=make_bounds();work=make('PartitionWork')
    value=dict(schema=index.SCHEMA if version==3 else index.SCHEMA_V2,run_id='run',action_id='action',plan_id='a'*64,
        plan_revision=1,commit_id='b'*64,
        image_ref=asdict(make('ArtifactRef',media_type='application/x-demiflow-recovery-image-v3')),
        members=[dict(participant_id=wire.compute_participant_id(work.stage_id,work.partition_id),
            work_id=work.work_id,stage_id=work.stage_id,partition_id=work.partition_id,
            work_digest=wire.wire_digest(work,'PartitionWork',bounds),restore_ref=asdict(make('ArtifactRef')),
            phase=phase,origin_commit_id='b'*64 if phase=='resume' else 'c'*64,
            origin_image_ref=asdict(make('ArtifactRef',media_type=(
                'application/x-demiflow-recovery-member-origin-v1' if version==3 and phase=='parked'
                else 'application/x-demiflow-recovery-image-v3'))),
            prior_assignment_epoch=7)])
    raw=index.encode_restore_index(value,bounds=bounds)
    ref=make('ArtifactRef',digest=hashlib.sha256(raw).hexdigest(),size_bytes=len(raw),media_type=index.MEDIA if version==3 else index.MEDIA_V2)
    binding=index.restore_index_binding(value,index_ref=ref,bounds=bounds)
    assignment=make('WorkerAssignment',run_id='run',action_id='action',plan_id='a'*64,
        plan_revision=1,restore_refs=(),restore_index=binding,bounds=bounds)
    payload=physical_restore_payload(assignment)
    validate_payload('Restore',payload)
    assert payload['restore_index']==binding and 'state_refs' not in payload
    assert payload['restore_point']==dict(checkpoint_id=value['commit_id'])
    from demiflow.execution.hosts.restore_binding import verify_restore_receipt
    verify_restore_receipt(assignment,dict(kind='Restored',state='READY',state_checksums=[ref.digest]))
    with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):
        verify_restore_receipt(assignment,dict(kind='Restored',state='READY',state_checksums=['f'*64]))
    with pytest.raises(DataflowError,match='FENCED'):
        validate_physical_restore(assignment,recovery_image=SimpleNamespace(commit_id='c'*64,cut=SimpleNamespace(plan_revision=1)))


def test_material_only_native_registration_installs_without_a_business_cut(monkeypatch):
    from demiflow.execution.hosts import capture_route
    endpoint,_,sent=capture_case()
    from demiflow.execution.contracts import checkpoint_control as control, checkpoint_gap_control as gap
    from demiflow.execution.contracts import local_boundary as boundary, dataflow_codec as wire
    bounds=endpoint._services.bounds
    work=make('PartitionWork')
    lease=make('WorkerLease',stage_id=work.stage_id,partition_ids=(work.partition_id,))
    edge=make('ExchangeSpec',edge_id='e'*64,producer_partitions=('upstream',),consumer_partitions=(work.partition_id,),route_epoch=1)
    assignment=make('WorkerAssignment',schema='demiflow.dataflow_assignment.v8',bounds=bounds,lease=lease,
        stages=(make('StageSpec',stage_id=work.stage_id,partitions=(work.partition_id,)),),inputs=(edge,))
    coordinates=dict(plan_revision=assignment.plan_revision,stage_id=work.stage_id,partition_id=work.partition_id)
    coverage=dict(kind='edge',through_route=0,blocks=[dict(delivery_id='f'*64,block_id='1'*64,
        first_route_sequence=0,last_route_sequence=2,row_count=2,rows=[[1,2]])])
    selection=dict(edge_id=edge.edge_id,producer_partition='upstream',target_partition=work.partition_id,
        route_epoch=1,downstream_boundary='d'*64,start_range=coverage)
    cut_id='a'*64;root=boundary.checkpoint_storage_key(assignment.action_id,cut_id)
    key=boundary.checkpoint_gap_capture_key(root,**coordinates,**{k:v for k,v in selection.items() if k!='start_range'},
        work_id=work.work_id,allocation_id=lease.allocation_id,boot_id=lease.boot_id,assignment_epoch=2)
    binding=dict(schema='demiflow.checkpoint_capture.v1',cut_key=root,cut_id=cut_id,
        unit_id=boundary.checkpoint_logical_unit_id(**coordinates),plan_revision=assignment.plan_revision,
        role='material_only',request_digest='f'*64,completed=[],gap=selection,
        works=[dict(work_id=work.work_id,work_digest=wire.wire_digest(work,'PartitionWork',bounds),
            allocation_id=lease.allocation_id,boot_id=lease.boot_id,assignment_epoch=2,allocation_scope_id=None)])
    command=control.checkpoint_capture_command(None,capture_id=key,role='material_only',work_id=work.work_id,
        assignment_epoch=2,deadline_ms=1000,gap_binding=None,native_binding=binding,bounds=bounds)
    endpoint._assignment=assignment
    endpoint._allocation_id,endpoint._boot_id=lease.allocation_id,lease.boot_id
    endpoint._work_binding=(work.work_id,2);endpoint._work_dispatch=(work,2,None)
    def installed(*args,**kwargs):
        decoded=endpoint._checkpoint_captures[key]
        assert decoded.cut is None
        payload=gap.checkpoint_capture_installed(decoded,allocation_id=lease.allocation_id,boot_id=lease.boot_id,bounds=bounds)
        event=replace(original_event(endpoint,command,'checkpoint_capture_installed',payload),controller_epoch=assignment.attempt)
        endpoint._check_event_identity(event)
    monkeypatch.setattr(capture_route,'pump',installed)
    endpoint.request_capture(command)
    assert sent==[command] and endpoint._capture_confirmations[key]['installed']
    endpoint._work_binding=endpoint._work_dispatch=None
    endpoint.request_capture(command)
    assert sent==[command]


def test_gap_adoption_unknown_retains_original_handle_and_exact_fragment(monkeypatch):
    from dataclasses import asdict
    from demiflow.execution.hosts import capture_route
    endpoint,command,sent=capture_case()
    from demiflow.execution.scheduler.control_budget import ControlBudget
    budget=ControlBudget(capacity_bytes=8<<20,completion_bytes=1<<20)
    endpoint._control_residency=SimpleNamespace(
        acquire=lambda size,**kwargs:budget.acquire(('gap',),size,**kwargs))
    from demiflow.execution.contracts import checkpoint_gap_control as gap
    def installed(*args,**kwargs):
        capture=endpoint._checkpoint_captures[command['capture_id']]
        payload=gap.checkpoint_capture_installed(capture,allocation_id=endpoint._allocation_id,
            boot_id=endpoint._boot_id,bounds=endpoint._services.bounds)
        endpoint._check_event_identity(original_event(endpoint,command,'checkpoint_capture_installed',payload))
    monkeypatch.setattr(capture_route,'pump',installed)
    endpoint.request_capture(command)
    capture=endpoint._checkpoint_captures[command['capture_id']]
    fragment=dict(stream=dict(kind='edge',edge_id='edge',producer_partition='upstream',target_partition='downstream',route_epoch=1),
        downstream_boundary='d'*64,coverage=dict(kind='edge',through_route=0,blocks=[dict(delivery_id='f'*64,
            block_id='1'*64,first_route_sequence=0,last_route_sequence=2,row_count=2,rows=[[1,2]])]),
        recovery=dict(kind='material',materials=[dict(kind='block',data_ref=asdict(make('ArtifactRef')),
            frame_start=0,frame_end=1,delivery_id='f'*64,block_id='1'*64,block_row_start=1)]))
    adoption=gap.checkpoint_gap_adopt(cut_id=capture.cut_id,capture_id=capture.capture_id,
        work_id=capture.work_id,assignment_epoch=capture.assignment_epoch,boundary_digest='d'*64,
        material_capture_id='e'*64,binding_digest='f'*64,gap=fragment,bounds=endpoint._services.bounds)
    def unknown(*args,**kwargs): raise DataflowError('UNKNOWN_EFFECT','lost original gap adoption reply')
    monkeypatch.setattr(capture_route,'pump',unknown)
    with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):
        endpoint.adopt_checkpoint_gap(adoption,deadline_ms=1000)
    state=endpoint._capture_confirmations[capture.capture_id]['adoptions']['e'*64]
    deadline=state['deadline']
    held=budget.usage()['control']
    assert held>0
    with pytest.raises(DataflowError,match='FENCED'):
        endpoint.adopt_checkpoint_gap(dict(adoption,binding_digest='0'*64),deadline_ms=1000)
    endpoint._work_binding=None
    def actual(*args,**kwargs):
        payload=gap.checkpoint_gap_adopted(adoption,bounds=endpoint._services.bounds)
        endpoint._check_event_identity(original_event(endpoint,command,'checkpoint_gap_adopted',payload))
    monkeypatch.setattr(capture_route,'pump',actual)
    receipt=endpoint.adopt_checkpoint_gap(adoption,deadline_ms=2000)
    assert receipt is state['event']
    assert receipt.kind == 'checkpoint_gap_adopted'
    assert endpoint.adopt_checkpoint_gap(adoption,deadline_ms=3000) is receipt
    from dataclasses import replace
    duplicate=replace(receipt,operation_id='9'*64)
    endpoint._check_event_identity(duplicate)
    assert endpoint.adopt_checkpoint_gap(adoption,deadline_ms=3000) is receipt
    assert budget.usage()['control']==held
    assert state['confirmed'] and state['deadline']==deadline
    assert sent[-2:]==[adoption,adoption]
    capture_route.retire(endpoint,capture.capture_id)
    assert budget.usage()['control']==0


@pytest.mark.parametrize('terminal_error', [False, True])
def test_thread_renewal_keeps_actual_reply_hold_until_physical_retirement(terminal_error):
    pytest.importorskip('demiflow.execution.contracts.lease_control')
    from concurrent.futures import Future
    from demiflow.execution.worker.runtime import WorkerJournalClient
    from demiflow.execution.hosts.thread import ThreadHostEndpoint
    from demiflow.execution.hosts.dataflow_worker_host import HostedDataflowWorker
    from demiflow.execution.action_driver.control_residency import DriverControlResidency,_RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget
    if 'decode_lease_renewal' not in WorkerJournalClient.renew_lease.__code__.co_names:
        pytest.skip('Requires actual09 confirmed-renewal source')
    bounds=make_bounds();lease=make('WorkerLease',expires_at_ms=int(time.time()*1000)+10000)
    client=WorkerJournalClient(transport=None,lease=lease,bounds=bounds,action_id='action')
    client._grant_doc=dict(run_id='run',attempt=1,fence='fence')
    host=HostedDataflowWorker.__new__(HostedDataflowWorker)
    host._runtime=SimpleNamespace(receive=client.renew_lease);host._mailbox=SimpleNamespace(_bounds=bounds)
    budget=ControlBudget(capacity_bytes=32<<20,completion_bytes=2<<20,ingress_bytes=16<<20)
    execution=SimpleNamespace(_action=SimpleNamespace(action_id='action'),_polled_events=deque(),**{name:{} for name in _RETAINED_FIELDS})
    execution._chunk_gc_cursor=None
    residency=DriverControlResidency(execution,budget)
    endpoint=ThreadHostEndpoint.__new__(ThreadHostEndpoint)
    endpoint._lease=lease;endpoint._lease_renewal=None
    endpoint._activated=True;endpoint._closed_flag=endpoint._cleanup_completed=False
    endpoint._assignment=SimpleNamespace(run_id='run',attempt=1,fence='fence')
    endpoint._allocation_id=lease.allocation_id;endpoint._scope_id='scope';endpoint._boot_id=lease.boot_id
    endpoint._services=SimpleNamespace(bounds=bounds)
    endpoint._control_residency=residency;endpoint._events=deque()
    future=Future();commands=[]
    def submit(name,command):
        assert name=='renew_control';commands.append(command)
        return future
    endpoint._connector=SimpleNamespace(units={lease.allocation_id:SimpleNamespace(submit=submit)},pull=lambda *a,**k:())
    endpoint.deliver_pending_journal_replies=lambda:None
    renewed=replace(lease,expires_at_ms=lease.expires_at_ms+10000)
    with pytest.raises(DataflowError,match='DEADLINE_EXCEEDED'):
        endpoint.renew_lease(renewed,deadline_ms=20)
    assert budget.usage()['ingress']>0 and endpoint._lease==lease
    endpoint._state=SimpleNamespace(read_allocation=lambda *args:dict(cleanup='CONFIRMED',boot_id=lease.boot_id))
    endpoint._receive_buffers_retired=False;endpoint._frame_admission=None
    endpoint._capture_confirmations={}
    endpoint._work_inputs_hold=endpoint._work_whole_inputs=None
    if terminal_error:
        endpoint._cleanup_completed=True
        with pytest.raises(DataflowError,match='DEADLINE_EXCEEDED'):
            endpoint.retire_receive_buffers(deadline_ms=20)
        assert endpoint._lease_renewal['future'] is future and budget.usage()['ingress']>0
        future.set_exception(OSError('original worker exited before reply'))
    else:
        future.set_result(host.renew_control(commands[0]))
        endpoint.renew_lease(renewed,deadline_ms=1000)
        assert len(commands)==1 and endpoint._lease==renewed
        assert endpoint._lease_renewal['future'] is None
        assert budget.usage()['ingress']>0 # The decoded original reply is still retained.
        endpoint._cleanup_completed=True
        with pytest.raises(DataflowError,match='FENCED'):
            endpoint.renew_lease(renewed,deadline_ms=1000)
    endpoint.retire_receive_buffers(deadline_ms=1000)
    assert endpoint._lease_renewal is None and budget.usage()['ingress']==0
    residency.close()


def test_renewal_yields_queued_events_and_replays_same_original_request():
    from demiflow.execution.hosts.lease_renewal import renew
    from demiflow.execution.contracts.lease_control import encode_lease_renewed
    bounds = make_bounds()
    lease = make('WorkerLease', expires_at_ms=int(time.time()*1000)+10000)
    target = replace(lease, expires_at_ms=lease.expires_at_ms+10000)
    events, sent = deque(), []
    endpoint = LocalHostEndpoint.__new__(LocalHostEndpoint)
    endpoint._lease, endpoint._lease_renewal = lease, None
    endpoint._activated = True
    endpoint._closed_flag = endpoint._cleanup_completed = False
    endpoint._assignment = SimpleNamespace(run_id='run', attempt=1, fence='fence')
    endpoint._services = SimpleNamespace(bounds=bounds)
    endpoint._events, endpoint._stop_pending = events, None
    endpoint._model = None
    endpoint.flush_business = endpoint.deliver_pending_journal_replies = lambda: None
    endpoint._write_process_control = lambda frame, deadline: sent.append(frame)
    endpoint._event_from_control_frame = lambda frame: frame['event']
    endpoint._early_event = events.append
    endpoint._capture_stop_reply = lambda frame: False
    event = object()
    frames = [({'type':'worker_event', 'event':event},)]
    endpoint._read_control = lambda **kwargs: frames.pop(0)
    endpoint._wait_for_process_control = lambda remaining: pytest.fail('driver event was not yielded')
    with pytest.raises(DataflowError, match='CAPACITY_PENDING') as pending:
        renew(endpoint, target, deadline_ms=1000)
    assert pending.value.retryable and tuple(events) == (event,)
    assert endpoint._lease is lease
    command = endpoint._lease_renewal['command']
    events.popleft()  # Original driver handles and releases this actual event.
    frames.append((dict(response_to=command['operation_id'], receipt=encode_lease_renewed(command, applied_expires_at_ms=target.expires_at_ms, bounds=bounds)),))
    renew(endpoint, target, deadline_ms=900)
    assert endpoint._lease == target and sent[0] == sent[1]
