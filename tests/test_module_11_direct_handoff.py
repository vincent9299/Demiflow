"""Original synchronous handoff under the current bounded transport codec."""
import gc
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_d11_transports import bounds, pair, record


def test_bounded_direct_handoff_and_refused_direct_use_original_queue_once(bounds):
    from demiflow.execution.contracts.dataflow import TransferBlock
    from demiflow.execution.contracts.transport import transfer_document
    from demiflow.execution.exchange.dataflow_transport import deliver_local
    a,b=pair(bounds,shared=True)
    row=record({'value':1})
    locator=a.put((row,),format='records',row_count=1,encoded_bytes=row.encoded_bytes,
        carriers=('local_ref','local_channel'),deadline_ms=500)
    block=TransferBlock('demiflow.transfer_block.v1','a'*64,1,row.encoded_bytes,None,locator)
    payload=dict(block=transfer_document(block, bounds=bounds),work_id='b'*64,assignment_epoch=2,kind='data')
    class Receiver:
        def __init__(self):self.accept=False;self.queued=[];self.root=None;self.released=[]
        def direct(self,value,borrowed):
            assert value is payload
            if not self.accept:return False
            borrowed.bind_release(lambda:self.released.append(True));self.root=borrowed;return True
        def enqueue(self,value):self.queued.append(value)
    receiver=Receiver();b.set_local_receiver(receiver.direct);b.set_local_enqueue(receiver.enqueue)
    assert not deliver_local(payload,producer=a,receiver=b.endpoint,deadline_ms=500)
    assert receiver.queued==[payload] and not a._buffers[locator['key']].sending
    receiver.accept=True
    assert deliver_local(payload,producer=a,receiver=b.endpoint,deadline_ms=500)
    assert receiver.root.body[0].inline['value']==1
    assert not b.retire_peer(a.endpoint.identity)
    receiver.root.close();receiver.root=None;gc.collect()
    assert b.drain_releases()==1 and receiver.released==[True]
    a.release(locator['key']);a.close();b.close()


@pytest.mark.parametrize('bind_callback', [True, False])
def test_bounded_direct_receiver_may_physically_release_before_acceptance_returns(bounds, bind_callback):
    from demiflow.execution.contracts.dataflow import TransferBlock
    from demiflow.execution.contracts.transport import transfer_document
    from demiflow.execution.exchange.dataflow_transport import deliver_local
    a, b = pair(bounds, shared=True)
    row = record({'value': 1})
    locator = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
        carriers=('local_ref',), deadline_ms=500)
    block = TransferBlock('demiflow.transfer_block.v1', 'a' * 64, 1, row.encoded_bytes, None, locator)
    payload = dict(block=transfer_document(block, bounds=bounds), work_id='b' * 64, assignment_epoch=2, kind='data')
    released = []
    def direct(value, borrowed):
        assert borrowed.body[0].inline['value'] == 1
        if bind_callback:
            borrowed.bind_release(lambda: released.append(True))
        borrowed.close()
        assert b.drain_releases() == 1
        assert not b._borrows and not a._buffers[locator['key']].sending
        return True
    b.set_local_receiver(direct)
    try:
        if bind_callback:
            assert deliver_local(payload, producer=a, receiver=b.endpoint, deadline_ms=500)
            assert released == [True]
        else:
            with pytest.raises(DataflowError, match='omitted original release callback'):
                deliver_local(payload, producer=a, receiver=b.endpoint, deadline_ms=500)
            assert not released
    finally:
        a.release(locator['key'])
        a.close()
        b.close()
