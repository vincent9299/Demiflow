"""Original channel obligations survive shutdown and rejected restoration."""
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ProducerCompletion
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_channels import close_channels, open_channels
from demiflow.execution.exchange.dataflow_state import ChannelSetState
from test_runtime_v3_c import aref, bounds
from test_whole_channel_completion import _channel


def channel_state(**limits):
    spec = replace(_channel('test', 'p', 'c'), credit_rows=4, credit_bytes=64)
    return spec, ChannelSetState((spec,), bounds=bounds(**limits))


def reserve(state, spec, key='a'):
    return state.reserve(spec.channel_id, 'c', rows=1, size_bytes=8, operation_id=key * 64)


def test_empty_buffer_and_carrier_close_are_not_credit_acknowledgements():
    spec, state = channel_state()
    lease = reserve(state, spec)
    calls = []

    class Carrier:
        def __init__(self, fail=False):
            self.fail = fail

        def close(self):
            calls.append(self)
            if self.fail:
                self.fail = False
                raise OSError('retry physical close')

    first, second = Carrier(True), Carrier()
    state.add_carrier(first)
    state.add_carrier(first)
    state.add_carrier(second)
    before = state.snapshot_document(spec.channel_id)
    with pytest.raises(OSError):
        state.close()
    assert state.closed and calls == [first, second]
    assert state.snapshot_document(spec.channel_id) == before
    state.close()
    state.close()
    assert calls == [first, second, first]
    assert state.outstanding_leases() == (lease,)
    with pytest.raises(DataflowError, match='closed'):
        reserve(state, spec, 'b')
    with pytest.raises(DataflowError, match='closed'):
        state.add_carrier(Carrier())
    state.release(lease)  # The real authenticated ACK may arrive after shutdown.
    assert not state.outstanding_leases()
    assert state.reader_credit(spec.channel_id, 'c')['bytes_left'] == 64


def test_pending_slot_pressure_is_retryable_and_never_mutates_credit():
    spec, state = channel_state(max_pending_events=1)
    first = reserve(state, spec)
    before = state.snapshot_document(spec.channel_id)
    with pytest.raises(DataflowError) as raised:
        reserve(state, spec, 'b')
    assert raised.value.code == 'CAPACITY_PENDING' and raised.value.retryable
    assert state.snapshot_document(spec.channel_id) == before
    state.release(first)
    assert reserve(state, spec, 'b').operation_id == 'b' * 64


@pytest.mark.parametrize('corruption', ['balance', 'reader', 'sequence', 'foreign', 'oversize'])
def test_restore_rejection_is_atomic_and_original_image_can_still_restore(corruption):
    spec, original = channel_state()
    reserve(original, spec)
    saved = original.snapshot_document(spec.channel_id)
    altered = deepcopy(saved)
    if corruption == 'balance':
        altered['readers']['c']['bytes_left'] += 1
    elif corruption == 'reader':
        altered['leases'][0]['reader_id'] = 'foreign'
    elif corruption == 'sequence':
        altered['sequence_next'] = True
    elif corruption == 'foreign':
        altered['extra_authority'] = True
    else:
        altered['resident_bytes'] = original.bounds.max_resident_bytes + 1
    target = ChannelSetState((spec,), bounds=original.bounds)
    before = target.snapshot_document(spec.channel_id)
    with pytest.raises(DataflowError):
        target.restore_channel(spec.channel_id, altered)
    assert target.snapshot_document(spec.channel_id) == before
    target.restore_channel(spec.channel_id, saved)
    assert target.outstanding_leases() == original.outstanding_leases()
    with pytest.raises(DataflowError, match='restored or active'):
        target.restore_channel(spec.channel_id, saved)
    assert target.outstanding_leases() == original.outstanding_leases()


def test_restore_cannot_rewind_previously_active_but_now_empty_channel():
    spec, state = channel_state()
    empty = state.snapshot_document(spec.channel_id)
    state.release(reserve(state, spec))
    with pytest.raises(DataflowError, match='active'):
        state.restore_channel(spec.channel_id, empty)


def test_saved_legacy_sequence_round_trips_without_issuing_new_progress():
    spec, original = channel_state()
    saved = original.snapshot_document(spec.channel_id)
    saved['sequence_next'] = 17
    restored = ChannelSetState((spec,), bounds=original.bounds)
    restored.restore_channel(spec.channel_id, saved)
    assert restored.next_sequence(spec.channel_id) == 17
    assert restored.next_sequence(spec.channel_id) == 17
    assert restored.snapshot_document(spec.channel_id) == saved


def test_duplicate_operation_across_restored_channels_never_overwrites_first_owner():
    spec, original = channel_state()
    reserve(original, spec)
    second = replace(spec, channel_id='second')
    target = ChannelSetState((spec, second), bounds=original.bounds)
    saved = original.snapshot_document(spec.channel_id)
    target.restore_channel(spec.channel_id, saved)
    before = target.snapshot_document(second.channel_id)
    with pytest.raises(DataflowError, match='repeat an original operation'):
        target.restore_channel(second.channel_id, dict(saved, channel_id=second.channel_id))
    assert target.snapshot_document(second.channel_id) == before
    assert target.outstanding_leases() == original.outstanding_leases()


def test_restore_metadata_budget_failure_leaves_no_partial_lease():
    spec, original = channel_state()
    reserve(original, spec)
    target = ChannelSetState((spec,), bounds=replace(original.bounds, max_resident_bytes=32))
    before = target.snapshot_document(spec.channel_id)
    with pytest.raises(DataflowError, match='credit descriptions'):
        target.restore_channel(spec.channel_id, original.snapshot_document(spec.channel_id))
    assert target.snapshot_document(spec.channel_id) == before


def test_ordinary_channel_entry_accepts_forward_pairs_and_rejects_chunk_work():
    spec, _ = channel_state()
    paired = replace(spec, routing='forward', producer_partitions=('p0', 'p1'), consumer_partitions=('c0', 'c1'))
    services = SimpleNamespace(bounds=bounds(), check_stop=lambda: None)
    assert open_channels((paired,), services=services).spec(paired.channel_id) == paired
    with pytest.raises(DataflowError, match='producer count'):
        ChannelSetState((replace(paired, consumer_partitions=('c0',)),), bounds=bounds(max_partitions=1))
    with pytest.raises(DataflowError, match='chunk-domain'):
        open_channels((replace(spec, chunk_domain_id='d' * 64, scope_id=None, storage_bytes=0),), services=services)


def test_producer_completion_cannot_change_generation_or_overwrite_original_receipt():
    spec, state = channel_state()
    completion = ProducerCompletion('p', spec.route_epoch, 'succeeded', -1, aref())
    state.register_completion(spec.channel_id, completion)
    state.register_completion(spec.channel_id, completion)
    for changed in (replace(completion, generation=spec.route_epoch + 1), replace(completion, status='failed')):
        with pytest.raises(DataflowError):
            state.register_completion(spec.channel_id, changed)
        assert state.completions(spec.channel_id) == {'p': completion}


def test_first_completion_must_match_the_sealed_channel_generation():
    spec, state = channel_state()
    completion = ProducerCompletion('p', spec.route_epoch, 'succeeded', -1, aref())
    before = state.snapshot_document(spec.channel_id)
    with pytest.raises(DataflowError) as raised:
        state.register_completion(spec.channel_id, replace(completion, generation=spec.route_epoch + 1))
    assert raised.value.code == 'INVALID_CONTRACT'
    assert state.snapshot_document(spec.channel_id) == before
    state.register_completion(spec.channel_id, completion)
    assert state.completions(spec.channel_id) == {'p': completion}


def test_close_channels_retries_only_failed_carriers_without_refunding_credit():
    spec, state = channel_state()
    lease = reserve(state, spec)
    calls = []

    class Carrier:
        def __init__(self, fail=False):
            self.fail = fail

        def close(self):
            calls.append(self)
            if self.fail:
                self.fail = False
                raise OSError('physical carrier still open')

    first, second = Carrier(True), Carrier()
    state.add_carrier(first)
    state.add_carrier(second)
    with pytest.raises(OSError, match='still open'):
        close_channels(state, reason='cancelled', deadline_ms=1000)
    saved = state.snapshot_document(spec.channel_id)
    assert state.closed and calls == [first, second]
    close_channels(state, reason='cancelled', deadline_ms=1000)
    close_channels(state, reason='cancelled', deadline_ms=1000)
    assert calls == [first, second, first]
    assert state.outstanding_leases() == (lease,)
    assert state.snapshot_document(spec.channel_id) == saved
