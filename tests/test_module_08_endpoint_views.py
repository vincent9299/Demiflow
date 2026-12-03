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
