"""Inherited and sparse gap metadata share the original capture admission."""
import pytest

from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow import TransferBlock, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE, encode_frame
from demiflow.execution.contracts.transport import transfer_document
from test_d14_gap_capture import EDGE, FakeStore, capture, frame_call, frontier
from test_d11_transports import bounds, record


def original_material(bounds, rows=2):
    store = FakeStore()
    raw = b''.join(encode_frame(record({'n': n}), bounds) for n in range(rows))
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
    block = TransferBlock('demiflow.transfer_block.v1', '1' * 64, rows, rows * 10, ref, None)
    value = dict(delivery_id='f' * 64, producer_partition='p', target_partition='c', edge_id=EDGE,
                 route_epoch=1, block=transfer_document(block, bounds=bounds),
                 first_route_sequence=0, last_route_sequence=max(2, rows - 1))
    return store, value


def test_inherited_gap_admits_before_copy_and_retries_without_losing_original_material(bounds, monkeypatch):
    store, value = original_material(bounds)
    previous = capture(bounds)
    previous.adopt(value, None)
    previous.set_frontier(frontier(value))
    previous.persist(store=store, owner='previous-P', frame_call=frame_call)
    saved = previous.snapshot()
    previous.close()
    original = thaw_json(saved)
    current = capture(bounds)
    current.set_frontier(frontier(value))
    available = [False]
    def admit(size):
        if not available[0]:
            raise DataflowError('CAPACITY_PENDING', 'original capture window occupied')
    current.bind_capture_admission(admit)
    normalized = []
    normalize = contract.normalize_checkpoint_gap
    def observe(*args, **kwargs):
        normalized.append(True)
        return normalize(*args, **kwargs)
    monkeypatch.setattr(contract, 'normalize_checkpoint_gap', observe)
    retained = current.retained_bytes
    with pytest.raises(DataflowError, match='window occupied'):
        current.adopt_saved_gap(saved)
    assert normalized == []
    assert current.retained_bytes == retained
    assert thaw_json(saved) == original
    with pytest.raises(DataflowError, match='unsaved gap'):
        current.snapshot()
    available[0] = True
    current.adopt_saved_gap(saved)
    assert thaw_json(current.snapshot()) == original
    assert store.physical_writes == 1
    current.close()


def test_explicit_sparse_rows_are_admitted_with_their_payload_before_adoption(bounds):
    _, value = original_material(bounds, rows=32)
    charges = []
    dense = capture(bounds)
    dense.bind_capture_admission(charges.append)
    dense.adopt(value, None)
    dense_charge = charges[-1]
    dense.close()
    sparse = capture(bounds)
    sparse.bind_capture_admission(charges.append)
    rows = [[index, index + 1] for index in range(0, 32, 2)]
    sparse.adopt(value, None, rows=rows)
    assert charges[-1] > dense_charge
    sparse.close()
    limited = capture(bounds)
    def admit(size):
        if size > dense_charge:
            raise DataflowError('CAPACITY_PENDING', 'sparse metadata cannot fit')
    limited.bind_capture_admission(admit)
    retained = limited.retained_bytes
    with pytest.raises(DataflowError, match='sparse metadata'):
        limited.adopt(value, None, rows=rows)
    assert limited.retained_bytes == retained
    # A refused sparse selection did not install an incompatible partial item.
    limited.adopt(value, None)
    limited.close()
