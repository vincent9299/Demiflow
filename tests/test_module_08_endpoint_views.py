"""Original epoch changes fence passive views and preserve late event identity."""
from dataclasses import FrozenInstanceError, replace
import ast
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts import transport
from demiflow.execution.contracts.dataflow import PartitionWork, WorkerEvent
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.endpoints import _EndpointBase
from test_module_08_host_resources import _stop_endpoint


@pytest.fixture
def snapshot_contract(monkeypatch):
    if hasattr(transport, 'EndpointBindingSnapshot'):
        return transport.EndpointBindingSnapshot
    source = os.environ.get('DEMIFLOW_M08_M16_TRANSPORT_SOURCE')
    if source is None:
        pytest.skip('original M16 EndpointBindingSnapshot is not merged; supply its actual source for contract verification')
    # Execute exactly the provider's class definition against its existing
    # shared types. No test stub or replacement validator defines the contract.
    tree = ast.parse(Path(source).read_text())
    definition = next(item for item in tree.body if isinstance(item, ast.ClassDef) and item.name == 'EndpointBindingSnapshot')
    namespace = dict(vars(transport))
    exec(compile(ast.Module(body=[definition], type_ignores=[]), source, 'exec'), namespace)
    monkeypatch.setattr(transport, 'EndpointBindingSnapshot', namespace['EndpointBindingSnapshot'], raising=False)
    return transport.EndpointBindingSnapshot


def test_passive_snapshot_distinguishes_dispatch_start_release_and_epoch(snapshot_contract):
    endpoint=_stop_endpoint(_EndpointBase,'allocation',None)
    endpoint._assignment=SimpleNamespace(run_id='run',attempt=1,fence='fence',plan_revision=1)
    endpoint._boot_id='boot'
    endpoint._scope_id='scope'
    endpoint._work_binding=endpoint._work_dispatch=endpoint._transport_endpoint=None
    endpoint._work_started=False
    endpoint._activated=True
    endpoint._activity_generation=0
    endpoint._sent_activity_generation=0
    endpoint._activity_send_unknown=False
    endpoint._lease=('original-lease',)
    endpoint._transport_readers={}
    endpoint.transport_endpoint=lambda **_: pytest.fail('passive snapshot installed a transport')
    assert endpoint.binding_snapshot().work is None
    work=PartitionWork('demiflow.partition_work.v1','a'*64,'stage','partition-2',(),())
    endpoint._work_dispatch=(work,1,None)
    endpoint._work_binding=(work.work_id,1)
    snapshot=endpoint.binding_snapshot()
    assert snapshot.work==(work.work_id,1,'partition-2') and not snapshot.work_started
    with pytest.raises(FrozenInstanceError): snapshot.work_started=True
    view=endpoint.execution_view()
    endpoint.validate_execution_view(view)
    assert view.activity_generation == 0
    endpoint._sent_activity_generation=1
    with pytest.raises(DataflowError): endpoint.validate_execution_view(view)
    assert endpoint.execution_view().activity_generation == 1
    # Constructing a batch advances its allocation counter, not its public
    # last-sent watermark. Failed/unknown sends cannot manufacture a view.
    endpoint._activity_generation=2
    assert endpoint.execution_view().activity_generation == 1
    endpoint._send_business_frames=lambda *a,**k:None
    endpoint._send_observed_frames((({'kind':'data','activity_generation':2},b'wire'),),batch=True)
    assert endpoint.execution_view().activity_generation == 2
    def unknown(*args,**kwargs):raise DataflowError('UNKNOWN_EFFECT','lost original send')
    endpoint._send_business_frames=unknown
    with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):
        endpoint._send_observed_frames((({'kind':'data','activity_generation':3},b'wire'),),batch=True)
    with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):endpoint.execution_view()
    endpoint._send_business_frames=lambda *a,**k:None
    endpoint._send_observed_frames((({'kind':'data','activity_generation':4},b'wire'),),batch=True)
    assert endpoint.execution_view().activity_generation == 4
    started=WorkerEvent('demiflow.dataflow_event.v4','work_started','b'*64,'run',1,'fence',
        'allocation','boot',1,'scope',1,None,dict(worker_process_id=123,runner_thread_id=456),work.work_id,1)
    endpoint.validate_event_identity(started)
    assert endpoint.binding_snapshot().work_started
    with pytest.raises(DataflowError): endpoint.validate_execution_view(view)
    previous=endpoint.execution_view()
    newer=replace(work,work_id='b'*64)
    endpoint._work_dispatch=(newer,2,None)
    endpoint._work_binding=(newer.work_id,2)
    endpoint._work_started=False
    with pytest.raises(DataflowError): endpoint.validate_event_identity(started)
    with pytest.raises(DataflowError): endpoint.validate_execution_view(previous)
    assert not endpoint.binding_snapshot().work_started
    endpoint._work_binding=endpoint._work_dispatch=None
    assert endpoint.binding_snapshot().work is None


def test_reader_query_preserves_unknown_qualification_and_fences_changed_identity(snapshot_contract):
    endpoint=_stop_endpoint(_EndpointBase,'allocation',None)
    reader=transport.TransportEndpoint('reader',None,'boot','local','process',None,('local_ref',),('records',))
    endpoint._transport_readers={reader.identity:dict(reader=reader,shared_allowed=None,closed=False,reader_endpoint=object())}
    relation=endpoint.reader_relation(reader)
    assert relation.shared_allowed is None and not relation.closed
    assert not hasattr(relation,'reader_endpoint')
    endpoint._transport_readers[reader.identity]['shared_allowed']=True
    assert relation.shared_allowed is None
    assert endpoint.reader_relation(reader).shared_allowed is True
    with pytest.raises(DataflowError):
        endpoint.reader_relation(replace(reader,host_id='foreign'))
    assert endpoint.reader_relation(replace(reader,process_key='foreign')) is None

def test_receive_retirement_requires_physical_exit_and_keeps_transferred_owner():
    from collections import deque
    endpoint=_stop_endpoint(_EndpointBase,'allocation',None)
    endpoint._receive_buffers_retired=False
    endpoint._scope_id='scope'
    endpoint._boot_id='boot'
    endpoint._cleanup_completed=True
    observed=dict(cleanup='UNCONFIRMED',boot_id='boot')
    endpoint._state=SimpleNamespace(read_allocation=lambda *_:observed)
    queued,transferred=object(),object()
    held={id(queued),id(transferred)}
    endpoint._events=deque([queued])
    endpoint._control_residency=SimpleNamespace(discard_event=lambda event:held.remove(id(event)))
    raw=[]
    endpoint._frame_admission=SimpleNamespace(drained=raw.append)
    endpoint._control_reader=SimpleNamespace(_buffer=bytearray(b'partial'))
    endpoint._pending_control_bytes=b'pending'
    with pytest.raises(DataflowError):
        endpoint.retire_receive_buffers(deadline_ms=100)
    assert endpoint._events and endpoint._control_reader._buffer and not raw
    observed['cleanup']='CONFIRMED'
    endpoint._pending_pull=object()
    with pytest.raises(DataflowError):
        endpoint.retire_receive_buffers(deadline_ms=100)
    endpoint._pending_pull=None
    endpoint.retire_receive_buffers(deadline_ms=100)
    assert not endpoint._events and not endpoint._control_reader._buffer
    assert endpoint._pending_control_bytes is None and raw==[0] and held=={id(transferred)}
    endpoint.retire_receive_buffers(deadline_ms=100)
    assert raw==[0]

def test_wait_control_is_passive_and_reads_no_socket_frame():
    from collections import deque
    import socket
    endpoint=_stop_endpoint(_EndpointBase,'allocation',None)
    endpoint._events=deque()
    left,right=socket.socketpair()
    endpoint._sock=left
    try:
        assert endpoint.wait_control(deadline_ms=2) is False
        right.sendall(b'x')
        assert endpoint.wait_control(deadline_ms=50) is True
        assert left.recv(1)==b'x'
    finally:
        left.close()
        right.close()
