"""Terminal read holding, staged close duties and cleanup that keeps the first error.

Every case drives the real TerminalSubscription over the real controller
transport and DeliveryExchange; nothing here replaces admission with a stub.
"""
from contextlib import nullcontext
from dataclasses import replace
import gc
from sys import getsizeof
from types import SimpleNamespace
import uuid

import numpy as np
import pyarrow as pa
import pytest

from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.execution.contracts import record_codec as codec
from demiflow.execution.contracts.dataflow import (
    Record, TransferBlock, TransportEndpoint, describe_buffer_block,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.transport import transfer_document
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.outputs import terminals
from demiflow.execution.outputs.arrow_rows import PublishedArrowRows
from demiflow.execution.outputs.terminals import TerminalSubscription
from test_operator_checkpoint_execution import operator_store_capability


def _bounds(**changes):
    values = dict(timeout_ms=500, max_resident_bytes=2**22, max_open_files=32, max_pending_events=32)
    values.update(changes)
    return replace(resolve_runtime_policy({}, {}, provider='local')[1], **values)


def _endpoint(name, *, controller=False):
    birth = uuid.uuid4().hex
    return TransportEndpoint(None if controller else name + '-' + birth,
        name + '-' + birth if controller else None, 'boot-' + birth, 'host', 'process', 'domain',
        ('local_ref', 'local_channel', 'shm', 'tcp'), ('records', 'record_frames', 'buffer_views'))


def _record(index, value):
    return Record(identity(['row', index]), {'source': 'source', 'position': index}, None, value,
                  codec._typed_shape(value, 2**22)[0], index)


class Terminal:
    """One real producer transport, controller reader, exchange and subscription."""

    def __init__(self, bounds, *, wire=None):
        self.bounds = bounds
        # The producer encodes and publishes under its own ordinary grant.
        self.wire = wire or bounds
        self.source, self.controller = _endpoint('source'), _endpoint('reader', controller=True)
        self.sender = PeerBuffers(bounds=self.wire, endpoint=self.source)
        self.sender.bind_peer(self.controller, shared_allowed=True)
        self.commands = []
        self.work = identity(['work'])
        from demiflow.execution.contracts.transport import EndpointBindingSnapshot
        binding = EndpointBindingSnapshot((self.source.allocation_id, self.source.boot_id),
            self.source, (self.work, 1, 'partition'), True)
        self.producer = SimpleNamespace(_transport_endpoint=self.source, send_business=self.commands.append,
            binding_snapshot=lambda: binding,
            logical_worker_identity=((self.source.allocation_id, self.source.boot_id), (self.work, 1)))
        from demiflow.execution.contracts.dataflow import ArtifactRef, PhysicalDataflow, ResidencyPlan
        from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
        from test_whole_channel_completion import _stage
        policy, _ = resolve_runtime_policy({}, {}, provider='local')
        # This live-peer test does not read durable bodies. The exchange still
        # receives the actual closed physical membership and original bounds.
        store = SimpleNamespace(store_id=policy.store_id)
        physical = PhysicalDataflow(schema='demiflow.physical_dataflow.v3', dag_id=identity('dag'),
            plan_id=identity('plan'), plan_revision=1, stages=(_stage('partition'),), exchanges=(),
            residency=ResidencyPlan((), 0, 0, 0), scopes=(), sources=(), splits=(), policy=policy,
            bounds=bounds, recovery='checkpoint', limitations=(),
            constants_ref=ArtifactRef('a' * 64, 2, policy.store_id, 'a' * 64, 'application/json'))
        physical = replace(physical, plan_id=compute_physical_digest(physical))
        self.exchange = DeliveryExchange(bounds=bounds, physical=physical, store=store)
        self.subscription = TerminalSubscription(bounds, self.exchange, batch_commands=nullcontext)
        self.subscription.bind_transport(self.controller, bounds=bounds, shared_min_bytes=1 << 20, deadline_ms=500)
        self.reader = self.subscription.transport
        self.subscription.bind_transport(self.controller, bounds=bounds, shared_min_bytes=1 << 20, deadline_ms=500,
                                         producer=self.source, shared_allowed=True)
        self.locators = {}

    def deliver(self, name, records, *, native):
        size = sum(item.encoded_bytes for item in records)
        if native:
            body, format = describe_buffer_block(tuple(records), bounds=self.wire), 'buffer_views'
        else:
            body, format = b''.join(codec.encode_frame(item, self.wire) for item in records), 'record_frames'
        locator = self.sender.put(body, format=format, row_count=len(records), encoded_bytes=size,
                                  carriers=('local_channel',), deadline_ms=500)
        key = identity(['delivery', name])
        block = TransferBlock('demiflow.transfer_block.v1', identity(['block', name]), len(records), size, None, locator)
        payload = dict(delivery_id=key, producer_partition='partition', target_partition=None, edge_id=None,
            route_epoch=0, block=transfer_document(block, bounds=self.wire), first_route_sequence=records[0].sequence,
            last_route_sequence=records[-1].sequence)
        self.locators[key] = locator
        self.subscription.receive(payload, self.producer, work_id=self.work, assignment_epoch=1)
        return key

    def finish(self):
        for key, locator in self.locators.items():
            self.sender.release(locator['key'])
            self.exchange.confirm_release(key, self.producer, work_id=self.work, assignment_epoch=1,
                                          producer_partition='partition')
        assert self.exchange.can_cut()
        self.sender.close()


def test_read_window_reports_retained_records_not_their_logical_bytes():
    """Tiny encoded rows still keep a Record shell and Python value each."""
    terminal = Terminal(_bounds())
    records = [_record(index, {'n': index}) for index in range(6)]
    terminal.deliver('frames', records, native=False)
    seen = []
    result = terminal.subscription.read_admitted(max_records=6, deadline_ms=500,
        admit=lambda size, rows, held: seen.append((rows, held)))
    assert [item.inline['n'] for item in result] == list(range(6))
    logical = sum(item.encoded_bytes for item in result)
    retained = [codec.retained_record_bytes(item, terminal.bounds) for item in result]
    # Each admission saw exactly what the already returned rows really keep.
    by_rows = dict(seen)
    for rows in range(len(result)):
        # Measuring caches a few shell facts on the Record; allow that slack.
        assert abs(by_rows[rows] - sum(retained[:rows])) <= 64 * rows
    assert sum(retained) > 4 * logical
    del result
    gc.collect()
    terminal.subscription.close()
    terminal.finish()


def test_logical_window_still_limits_one_read_by_encoded_bytes():
    value = {'text': 'x' * 3000}
    records = [_record(index, value) for index in range(4)]
    terminal = Terminal(_bounds(max_batch_bytes=2 * records[0].encoded_bytes + 16))
    terminal.deliver('frames', records, native=False)
    first = terminal.subscription.read_admitted(max_records=4, deadline_ms=500)
    assert len(first) == 2
    second = terminal.subscription.read_admitted(max_records=4, deadline_ms=500)
    assert [item.sequence for item in (*first, *second)] == [0, 1, 2, 3]
    del first, second
    gc.collect()
    terminal.subscription.close()
    terminal.finish()


def test_borrowed_native_block_is_charged_once_while_its_rows_are_held():
    terminal = Terminal(_bounds())
    records = [_record(index, {'array': np.arange(2048, dtype=np.int64) + index}) for index in range(4)]
    terminal.deliver('native', records, native=True)
    subscription = terminal.subscription
    seen = []
    rows = subscription.read_admitted(max_records=4, deadline_ms=500,
        admit=lambda size, count, held: seen.append((size, count, held)))
    assert len(rows) == 4
    backing = rows[0].inline.block.resident_bytes
    assert backing >= 4 * 2048 * 8
    # The transport keeps charging the one borrow while these rows live.
    assert terminal.reader.retained_bytes >= backing
    # No row's own claim repeats that backing, and four rows do not add it.
    assert all(size < backing // 2 for size, _, _ in seen)
    assert seen[-1][2] < backing // 2
    total = subscription.buffered_bytes + seen[-1][2] + seen[-1][0]
    assert backing <= total < 2 * backing
    del rows
    gc.collect()
    subscription.drain_releases()
    assert terminal.reader.retained_bytes == 0
    subscription.close()
    terminal.finish()


def test_consumer_window_returns_its_prefix_without_consuming_the_next_record():
    terminal = Terminal(_bounds())
    subscription = terminal.subscription
    for index in range(4):
        terminal.deliver('block-%d' % index,
            [_record(index, {'array': np.arange(4096, dtype=np.int64)})], native=False)
    limit = []
    def admit(size, count, held):
        if not limit:
            limit.append(2 * size)
        if held + size > limit[0]:
            raise DataflowError('BUDGET_EXCEEDED', 'Actual consumer cannot retain this next view')
    rows = ()
    try:
        rows = subscription.read_admitted(max_records=4, deadline_ms=500, admit=admit)
        assert [row.sequence for row in rows] == [0, 1]
        assert subscription._live_block.consumed == 0
        assert subscription._live_block._pending.sequence == 2
        assert terminal.exchange._inflight[subscription._queue[0]['delivery_id']].consumed_rows == 0
        rows = ()
        gc.collect()
        subscription.drain_releases()
        rows = subscription.read_admitted(max_records=4, deadline_ms=500, admit=admit)
        assert [row.sequence for row in rows] == [2, 3]
        rows = ()
        gc.collect()
        subscription.drain_releases()
        assert not subscription._queue
    finally:
        rows = ()
        subscription.close()
        terminal.finish()


@pytest.mark.parametrize('code,refused_row', [('BUDGET_EXCEEDED', 0), ('INVALID_CONTRACT', 1)])
def test_prefix_handoff_keeps_single_row_refusal_and_non_budget_errors(code, refused_row):
    terminal = Terminal(_bounds())
    terminal.deliver('frames', [_record(i, {'n': i}) for i in range(3)], native=False)
    subscription = terminal.subscription
    def refuse(size, count, held):
        if count == refused_row:
            raise DataflowError(code, 'original refusal')
    try:
        with pytest.raises(DataflowError, match='original refusal') as failure:
            subscription.read_admitted(max_records=3, deadline_ms=500, admit=refuse)
        assert failure.value.code == code
        assert subscription._read_rows == 0
        assert subscription._live_block.consumed == refused_row
        assert subscription._live_block._pending.sequence == refused_row
    finally:
        subscription.close()
        terminal.finish()


def test_rows_already_held_count_against_the_grant_for_the_next_row():
    """Three small blocks: the third row no longer fits beside two held rows."""
    value = {'array': np.arange(4096, dtype=np.int64)}
    records = [_record(index, value) for index in range(3)]

    def read(bounds):
        terminal = Terminal(bounds, wire=_bounds())
        for index, item in enumerate(records):
            terminal.deliver('block-%d' % index, [item], native=False)
        peaks = []
        def admit(size, rows, held):
            queued = sum(codec.metadata_bytes(item) for item in terminal.subscription._queue)
            peaks.append((rows, held + size + terminal.subscription.buffered_bytes, queued))
        try:
            return terminal, terminal.subscription.read_admitted(max_records=3, deadline_ms=500, admit=admit), peaks
        except DataflowError as error:
            return terminal, error, peaks

    terminal, rows, peaks = read(_bounds())
    assert len(rows) == 3
    held = codec.retained_record_bytes(rows[0], terminal.bounds)
    first = max(peak for count, peak, queued in peaks if count == 0)
    first_body = max(peak - queued for count, peak, queued in peaks if count == 0)
    last_body = max(peak - queued for count, peak, queued in peaks if count == 2)
    # Two retained rows coexist at the third admission. Earlier queue
    # envelopes were physically retired and must not be counted again.
    assert last_body >= first_body + 2 * held - 4096
    del rows
    gc.collect()
    terminal.subscription.close()
    terminal.finish()

    terminal, error, peaks = read(_bounds(max_resident_bytes=first + held + held // 2))
    assert isinstance(error, DataflowError) and error.code == 'BUDGET_EXCEEDED'
    # A refused read reports no progress and returns no partial success.
    assert terminal.subscription._read_rows == 0
    gc.collect()
    terminal.subscription.close()
    terminal.finish()


def test_failed_receipt_keeps_close_duty_and_retry_finishes_exactly_once(monkeypatch):
    terminal = Terminal(_bounds())
    keys = [terminal.deliver(name, [_record(index, {'n': index})], native=False)
            for index, name in enumerate(('a', 'b', 'c'))]
    subscription = terminal.subscription
    sent, failures = [], [1]
    original = DeliveryExchange.acknowledge
    def acknowledge(exchange, delivery, receiver, **options):
        if delivery == keys[1] and failures:
            failures.pop()
            raise DataflowError('CAPACITY_PENDING', 'original receipt path is busy')
        sent.append(delivery)
        return original(exchange, delivery, receiver, **options)
    monkeypatch.setattr(DeliveryExchange, 'acknowledge', acknowledge)
    with pytest.raises(DataflowError, match='receipt path is busy'):
        subscription.close()
    # Reading stopped, but the unreturned credit is still owed in order.
    assert subscription.closed and subscription.close_pending
    assert [payload['delivery_id'] for payload in subscription._queue] == keys[1:]
    assert not subscription._transport_closed or subscription._queue
    with pytest.raises(DataflowError, match='CANCELLED'):
        subscription.mark_consumed(0)
    subscription.close()
    assert not subscription.close_pending and subscription._transport_closed
    assert sent == keys
    subscription.close()
    assert sent == keys
    terminal.finish()


def test_open_block_receipt_failure_is_retried_before_later_credit(monkeypatch):
    terminal = Terminal(_bounds())
    first = terminal.deliver('open', [_record(index, {'n': index}) for index in range(3)], native=False)
    second = terminal.deliver('later', [_record(9, {'n': 9})], native=False)
    subscription = terminal.subscription
    rows = subscription.read_admitted(max_records=1, deadline_ms=500)
    assert len(rows) == 1 and subscription._live_block is not None
    del rows
    order, failures = [], [1]
    original = DeliveryExchange.acknowledge
    def acknowledge(exchange, delivery, receiver, **options):
        if delivery == first and options['admitted'] and failures:
            failures.pop()
            raise DataflowError('CAPACITY_PENDING', 'original receipt path is busy')
        order.append((delivery, options['consumed_rows'], options['admitted']))
        return original(exchange, delivery, receiver, **options)
    monkeypatch.setattr(DeliveryExchange, 'acknowledge', acknowledge)
    with pytest.raises(DataflowError, match='receipt path is busy'):
        subscription.close()
    # The later envelope did not overtake the unfinished open block.
    assert subscription.close_pending and not [item for item in order if item[0] == second]
    gc.collect()
    subscription.close()
    assert not subscription.close_pending
    admitted = [item for item in order if item[2]]
    # Discarding the suffix never claims it was consumed.
    assert admitted[0][:2] == (first, 1) and admitted[-1][0] == second and admitted[-1][1] == 0
    terminal.finish()


def test_live_view_keeps_transport_close_owed_until_it_really_exits():
    terminal = Terminal(_bounds())
    terminal.deliver('native', [_record(0, {'array': np.arange(64)})], native=True)
    subscription = terminal.subscription
    rows = subscription.read_admitted(max_records=1, deadline_ms=500)
    view = rows[0].inline['array'][1:]
    del rows
    gc.collect()
    with pytest.raises(DataflowError):
        subscription.close()
    assert subscription.close_pending and not subscription._transport_closed
    assert [item['phase'] for item in terminal.commands] == ['input_admitted']
    del view
    gc.collect()
    subscription.close()
    assert not subscription.close_pending and subscription._transport_closed
    terminal.finish()


class _Handle:
    """The public RuntimeActionHandle over a subscription whose close can fail."""

    def __init__(self, failures):
        from test_runtime_v3_t import make_bounds, make_execution
        self.execution = make_execution(records=[], bounds=make_bounds())
        self.failures, self.closes = list(failures), 0
        subscription = self.execution.subscribe_terminal()
        outer = self
        def close():
            outer.closes += 1
            if outer.failures:
                raise outer.failures.pop(0)
            subscription.closed = True
        subscription.close = close
        type(subscription).close_pending = property(lambda item: not item.closed)
        self.execution.subscribe_terminal = lambda: subscription
        self.subscription = subscription
        from demiflow.execution.outputs.dataflow_handles import RuntimeActionHandle
        self.handle = RuntimeActionHandle(self.execution, bounds=self.execution.services.bounds)


def test_handle_marks_subscription_released_only_after_a_real_close():
    error = DataflowError('CAPACITY_PENDING', 'reader exit is still pending')
    case = _Handle([error])
    handle = case.handle
    handle._release_subscription()
    assert not handle._subscription_released and handle._subscription_error is error
    # The duty is still there: the next cleanup retries the same close.
    handle._release_subscription()
    assert case.closes == 2 and handle._subscription_released and handle._subscription_error is None
    handle._release_subscription()
    assert case.closes == 2


def test_handle_close_reports_a_close_that_is_still_owed():
    first = DataflowError('CAPACITY_PENDING', 'reader exit is still pending')
    second = DataflowError('CAPACITY_PENDING', 'reader exit is still pending again')
    case = _Handle([first, second])
    with pytest.raises(DataflowError, match='still pending'):
        case.handle.close()
    assert not case.handle._subscription_released and case.closes >= 1


def test_execution_retry_of_the_same_close_clears_the_earlier_error():
    error = DataflowError('CAPACITY_PENDING', 'reader exit is still pending')
    case = _Handle([error])
    retry = case.execution.close
    def close():
        # 03 calls the same subscription close again from its own close.
        case.subscription.close()
        return retry()
    case.execution.close = close
    case.handle.close()
    assert case.handle._subscription_released and case.closes == 2


def test_iterate_rows_keeps_the_first_failure_over_cleanup_errors():
    class Records:
        def __iter__(self):
            return self
        def __next__(self):
            raise ValueError('business row failed')
        def close(self):
            raise RuntimeError('reader close failed')
    class Handle:
        bounds = None
        def rows(self):
            return Records()
        def _cleanup(self):
            raise OSError('execution close failed')
        def close(self):
            raise AssertionError('a failed iteration is not a normal close')
    with pytest.raises(ValueError, match='business row failed') as failure:
        list(terminals.iterate_rows(Handle()))
    notes = ' '.join(failure.value.__notes__)
    assert 'OSError' in notes and 'RuntimeError' in notes


def _arrow_rows(batch, bounds):
    rows = PublishedArrowRows.__new__(PublishedArrowRows)
    rows.batch = batch
    rows.positions = pa.record_batch({'fragment_id': pa.array([0] * batch.num_rows, pa.int64()),
        'row_offset': pa.array(range(batch.num_rows), pa.int64()),
        'row_id': pa.array(range(batch.num_rows), pa.int64())})
    rows.lineage = {'source': 'source', 'split': 'split', 'version': 1, 'occurrence': 'occurrence', 'sequence': 0}
    rows.schema_ref, rows.bounds, rows.index = None, bounds, 0
    rows.identities = None
    rows.bytes = batch.get_total_buffer_size() + rows.positions.get_total_buffer_size()
    return rows


def test_arrow_row_is_admitted_with_its_bound_before_python_conversion():
    bounds = _bounds()
    batch = pa.record_batch({'text': pa.array(['中' * 5000, 'short']),
                             'items': pa.array([[1, 2, 3], []])})
    rows = _arrow_rows(batch, bounds)
    amounts = []
    record = rows.record(admit=amounts.append)
    value = record.inline
    actual = getsizeof(value) + getsizeof(value['text']) + getsizeof(value['items']) + 3 * getsizeof(2**40)
    assert len(amounts) == 1 and amounts[0] >= actual + record.encoded_bytes
    def refuse(amount):
        raise DataflowError('BUDGET_EXCEEDED', 'no room for this row')
    with pytest.raises(DataflowError, match='no room for this row'):
        rows.record(admit=refuse)


def test_arrow_value_chunks_share_the_grant_with_other_live_read_holdings():
    batch = pa.record_batch({'n': pa.array(range(64), pa.int64())})
    bounds = _bounds(max_resident_bytes=1 << 16)
    assert len(list(_arrow_rows(batch, bounds).values())) == 64
    rows = _arrow_rows(batch, bounds)
    with pytest.raises(DataflowError, match='read workspace'):
        list(rows.values(retained=lambda: bounds.max_resident_bytes - rows.bytes - 64))


def _executions(monkeypatch):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    started, start = [], DataflowExecution.start
    def remember(execution):
        started.append(execution)
        return start(execution)
    monkeypatch.setattr(DataflowExecution, 'start', remember)
    return started


def test_public_take_all_admits_what_its_prefetched_rows_really_hold(
        tmp_path, monkeypatch, operator_store_capability):
    """SDK take_all -> 03 execution -> real subscription -> collector admission."""
    from demiflow import data
    from demiflow.execution import ExecutionConfig
    from demiflow.execution.pipeline.run_context import RunContext
    seen, read = [], TerminalSubscription.read_admitted
    def observe(subscription, *, admit=None, **options):
        def record(size, rows, held):
            seen.append((rows, held))
            admit(size, rows, held)
        return read(subscription, admit=record if admit is not None else None, **options)
    monkeypatch.setattr(TerminalSubscription, 'read_admitted', observe)
    started = _executions(monkeypatch)
    with RunContext.start(tmp_path / 'run', limits={'timeout_s': 30},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
        rows = data.range(400).map(lambda row: {'id': row['id'], 'text': 'x' * 8}).take_all(
            max_rows=400, max_bytes=1 << 20)
    assert [row['id'] for row in rows] == list(range(400))
    later = [(count, held) for count, held in seen if count]
    # Rows already taken into the read window are charged at their real
    # retained size (shell and value), never zero and never the tiny encoding.
    assert later and all(held >= 200 * count for count, held in later)
    subscription = started[0]._terminal
    assert subscription.closed and not subscription.close_pending


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_public_early_iterator_close_leaves_no_reader_exit_owed(
        tmp_path, monkeypatch, operator_store_capability, mode):
    """SDK iter_rows early close -> handle cleanup -> 03 close -> staged close."""
    from demiflow import data
    from demiflow.execution import ExecutionConfig
    from demiflow.execution.pipeline.run_context import RunContext
    closes, close = [], TerminalSubscription.close
    def observe(subscription):
        closes.append(subscription.close_pending)
        return close(subscription)
    monkeypatch.setattr(TerminalSubscription, 'close', observe)
    started = _executions(monkeypatch)
    with RunContext.start(tmp_path / 'run', limits={'timeout_s': 30},
            execution=ExecutionConfig(workers=2, partitions=2, worker_mode=mode)):
        rows = data.range(1000).iter_rows()
        assert next(rows) == {'id': 0}
        rows.close()
        subscription = started[0]._terminal
        # The handle and the execution both called the same close; the second
        # found nothing owed and changed nothing.
        assert len(closes) >= 2 and subscription.closed and not subscription.close_pending
        assert subscription._transport_closed and not subscription._queue
        assert started[0]._terminal_result.completion == 'terminal_satisfied'


def test_frame_decode_in_peek_shares_the_window_with_rows_already_held():
    """The open block decodes its next row on top of the caller's holding."""
    from demiflow.execution.outputs.terminal_transport import TerminalLiveBlock
    value = {'array': np.arange(4096, dtype=np.int64)}
    def block(bounds):
        terminal = Terminal(bounds, wire=_bounds())
        terminal.deliver('frames', [_record(0, value)], native=False)
        subscription = terminal.subscription
        live = TerminalLiveBlock(subscription._queue[0], bounds=bounds, exchange=terminal.exchange,
            receiver=subscription._receiver, transport=subscription._transport, store=None)
        return terminal, live
    import time
    bounds = _bounds(max_resident_bytes=1 << 20)
    terminal, live = block(bounds)
    record = live.peek(deadline=time.monotonic() + 1, workspace=lambda size: None, retained=lambda: 0)
    assert record.inline['array'].shape == (4096,)
    del record
    live.pop()
    gc.collect()
    terminal.reader.drain_releases()
    terminal.subscription._queue.clear()
    terminal.subscription.close()
    terminal.finish()
    # The same block and grant, but the reader already holds most of it.
    terminal, live = block(bounds)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        live.peek(deadline=time.monotonic() + 1, workspace=lambda size: None,
                  retained=lambda: bounds.max_resident_bytes - 16384)
    assert live._pending is None and live.consumed == 0
    live.close()
    gc.collect()
    terminal.reader.drain_releases()
    terminal.subscription._queue.clear()
    terminal.subscription.close()
    terminal.finish()


def test_unread_peer_block_discarded_at_close_returns_its_credit():
    terminal = Terminal(_bounds())
    key = terminal.deliver('frames', [_record(index, {'n': index}) for index in range(3)], native=False)
    subscription = terminal.subscription
    rows = subscription.read_admitted(max_records=1, deadline_ms=500)
    del rows
    gc.collect()
    subscription.close()
    entry = terminal.exchange._inflight[key]
    # One row was taken over; the discarded suffix is not consumption.
    assert entry.consumed_rows == 1 and entry.admitted
    gc.collect()
    subscription.drain_releases() if not subscription._transport_closed else None
    terminal.finish()


@pytest.mark.parametrize('column', [
    pa.array(['中' * 3000, None, 'short'], pa.string_view()),
    pa.array([b'x' * 5000, b'', None], pa.binary_view()),
    pa.array([[1, 2, 3], None, []], pa.list_view(pa.int64())),
    pa.RunEndEncodedArray.from_arrays([2, 3], ['run' * 1000, None]),
    pa.array(['a' * 2000, 'b', 'a' * 2000]).dictionary_encode(),
    pa.ExtensionArray.from_storage(pa.uuid(), pa.array([b'0123456789abcdef'] * 3, pa.binary(16))),
    pa.ExtensionArray.from_storage(pa.bool8(), pa.array([1, 0, None], pa.int8())),
    pa.ExtensionArray.from_storage(pa.fixed_shape_tensor(pa.int32(), (2, 2)),
                                   pa.array([[1, 2, 3, 4]] * 3, pa.list_(pa.int32(), 4))),
], ids=['string_view', 'binary_view', 'list_view', 'run_end', 'dictionary', 'uuid', 'bool8', 'tensor'])
def test_layout_types_have_a_proven_row_bound_not_an_estimate(column):
    from demiflow.execution.outputs.row_memory import arrow_row_bound
    def deep(value, seen):
        if id(value) in seen:
            return 0
        seen.add(id(value))
        size = getsizeof(value)
        if isinstance(value, dict):
            size += sum(deep(key, seen) + deep(item, seen) for key, item in value.items())
        elif isinstance(value, (list, tuple)):
            size += sum(deep(item, seen) for item in value)
        elif hasattr(value, 'int') and hasattr(value, 'hex'):
            size += getsizeof(value.int)
        return size
    batch = pa.record_batch([column], names=['value'])
    for source in (batch, batch.slice(1, 2)):
        for index in range(source.num_rows):
            row = source.slice(index, 1).to_pylist()[0]
            assert arrow_row_bound(source, index) >= deep(row, set())
    rows = _arrow_rows(batch, _bounds())
    amounts = []
    try:
        rows.record(admit=amounts.append)
    except DataflowError as error:
        # The Record codec may still reject the built value (a UUID object is
        # not row data); that happens after, never instead of, admission.
        assert error.code == 'INVALID_CONTRACT'
    assert amounts and amounts[0] >= deep(batch.slice(0, 1).to_pylist()[0], set())


def test_type_without_a_layout_bound_is_refused_before_conversion():
    union = pa.UnionArray.from_sparse(pa.array([0, 1], pa.int8()),
                                      [pa.array([1, 2]), pa.array(['a', 'b'])])
    rows = _arrow_rows(pa.record_batch([union], names=['value']), _bounds())
    admitted = []
    with pytest.raises(DataflowError, match='UNSUPPORTED_CAPABILITY'):
        rows.record(admit=admitted.append)
    # Nothing was admitted on an estimate and no row was built.
    assert not admitted and rows.index == 0


def test_block_reader_whose_close_fails_is_kept_and_closed_on_retry():
    from demiflow.execution.outputs.terminal_transport import TerminalLiveBlock
    terminal = Terminal(_bounds())
    terminal.deliver('frames', [_record(index, {'n': index}) for index in range(2)], native=False)
    subscription = terminal.subscription
    rows = subscription.read_admitted(max_records=1, deadline_ms=500)
    del rows
    block = subscription._live_block
    assert type(block) is TerminalLiveBlock
    class Reader:
        def __init__(self, inner):
            self.inner, self.closes = inner, 0
        def __next__(self):
            return next(self.inner)
        def close(self):
            self.closes += 1
            if self.closes == 1:
                raise OSError('reader close failed')
            self.inner.close()
    reader = block._iterator = Reader(block._iterator)
    with pytest.raises(OSError, match='reader close failed'):
        subscription.close()
    # The same reader is still owned; it was not dropped before it closed.
    assert block._iterator is reader and not block.admitted and subscription.close_pending
    gc.collect()
    subscription.close()
    assert reader.closes == 2 and block._iterator is None and block.admitted
    assert not subscription.close_pending
    terminal.finish()
