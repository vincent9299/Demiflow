"""Late selected material uses the existing cut's real body, never redelivery."""
import gc
import pytest
from demiflow.execution.contracts.dataflow import TransferBlock
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.gap_capture import GapCapture
from demiflow.execution.exchange.dataflow_transport import read_peer
from test_d11_transports import bounds, pair, record
from test_d14_gap_capture import (capture, payload, descriptor, stream, CUT, WORK,
    BOUNDARY, FakeStore, frame_call)


def test_late_selection_keeps_original_body_after_business_capture_closes(bounds):
    a, b = pair(bounds, shared=True)
    records = (record({'value': 'first'}), record({'value': 'selected'}))
    locator = a.put(records, format='records', row_count=2,
        encoded_bytes=sum(r.encoded_bytes for r in records), carriers=('local_channel',), deadline_ms=500)
    value = payload(TransferBlock('demiflow.transfer_block.v1', '1'*64, 2,
        sum(r.encoded_bytes for r in records), None, locator), bounds=bounds)
    body = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b, deadline_ms=500,
        on_released=lambda: None)
    original = capture(bounds)
    original.adopt(value, body.retain())
    body.close()
    selected = GapCapture(cut_id=CUT, capture_id='7'*64, work_id=WORK, assignment_epoch=1,
        stream=stream(), downstream_boundary=BOUNDARY,
        selected=dict(kind='edge', through_route=0, blocks=[descriptor(value, [[1, 2]])]), bounds=bounds)
    with pytest.raises(DataflowError, match='FENCED'):
        original.supply_selected(selected)
    charges = []
    selected.bind_capture_admission(charges.append)
    original.supply_selected(selected)
    original.supply_selected(selected)  # Exact retry adds no second body responsibility.
    original.close()
    gc.collect()
    assert charges and b.drain_releases() == 0
    store = FakeStore()
    selected.persist(store=store, owner='original-selected-P', frame_call=frame_call)
    assert selected.snapshot()['coverage']['blocks'][0]['rows'] == ((1, 2),)
    selected.close()
    gc.collect()
    assert b.drain_releases() == 1
    a.release(locator['key'])
    a.close()
    b.close()
