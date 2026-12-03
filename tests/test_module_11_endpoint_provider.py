"""Use the actual 08 public snapshot and 16 immutable value at the 11 seam."""
from dataclasses import FrozenInstanceError
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.endpoints import _EndpointBase
from test_module_11_delivery_identity import original, payload_for
from test_module_11_whole_inputs import work_for


class ObservedHost(_EndpointBase):
    def __init__(self,base,bounds):
        physical,logical=base.logical_worker_identity
        services=SimpleNamespace(bounds=bounds,journal_service=None,
            resources=SimpleNamespace(state=None,provider=SimpleNamespace(_control=None)))
        super().__init__(SimpleNamespace(allocation_id=physical[0],boot_id=physical[1]),services=services)
        self.sent=[]
        # Fixture supplies the original authenticated 08 state; 11 can only
        # observe its public projection. Host RPC authentication is 08's test.
        self._transport_endpoint=base.binding_snapshot().installed_transport
        self._work_binding=logical
        self._work_dispatch=(work_for(base.partition),logical[1])
        self._work_started=True
    def send_business(self,command): self.sent.append(command)


def test_actual_host_snapshot_is_immutable_and_exchange_keeps_original_boot_work(original):
    exchange,spec,store,p,c=original
    p,c=ObservedHost(p,store._bounds),ObservedHost(c,store._bounds)
    snapshot=c.binding_snapshot()
    with pytest.raises(FrozenInstanceError): snapshot.work_started=False
    value=payload_for(store,spec)
    exchange.route(value,spec,p,{'c':c},parking=False,bounds=store._bounds)
    c._work_binding=c._work_dispatch=None;c._work_started=False
    assert c.binding_snapshot().work is None
    exchange.acknowledge(value['delivery_id'],c,work_id=snapshot.work[0],assignment_epoch=snapshot.work[1],
        producer_partition='p',consumed_rows=1,admitted=True,released=True)
    assert len(p.sent)==1
    with pytest.raises(DataflowError): exchange.bind_parked_consumer(c,('c',))
