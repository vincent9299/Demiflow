"""M05 code alignment: fixed-file identity, control counters, restore frames,
cleanup and identity reuse (module 05 data sources)."""
from test_runtime_v3_s import source_policy
import os
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

from demiflow.data.datasource import Datasource
from demiflow.data.sources import FileSource, RangeSource, IterableSource, DatasourceSource
from demiflow.execution.contracts.dataflow import SourceCursor, CONTROL_INT_MAX
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.sources import snapshots as source
from demiflow.execution.sources import source_readers as sr
from demiflow.execution.sources.chunk_metadata import source_control_integer
from test_runtime_v3_s import FakeStore, make_bounds, make_services, first_split, drain

# M09-M05-SOURCE-OPEN-OWNERSHIP-T1: this file's writer keeps every source
# opening owner handed to register_opening and cleans it through that owner.
_SOURCE_OPENINGS = []


def register_opening(opening):
    _SOURCE_OPENINGS.append(opening)


@pytest.fixture(autouse=True)
def _close_source_openings():
    start = len(_SOURCE_OPENINGS)
    yield
    owners = _SOURCE_OPENINGS[start:]
    del _SOURCE_OPENINGS[start:]
    for owner in reversed(owners):
        owner.close()


def _file(tmp_path, fmt, names_bodies, options=None):
    paths = []
    for name, body in names_bodies:
        path = tmp_path / name
        path.write_bytes(body)
        paths.append(str(path))
    plan = FileSource(fmt, tuple(paths), options or {})
    store = FakeStore()
    snapshot = source.snapshot_source(plan, action=NS(action_id='action'), store=store, bounds=make_bounds(), policy=source_policy())
    splits = source.plan_source_splits(snapshot, plan, target_partitions=len(paths) or 1, bounds=make_bounds(), required_domain='test-source-domain')
    services = make_services(store, plan, snapshot.source_id)
    return plan, snapshot, splits, services, paths


# -- R1 control counters ------------------------------------------------------

@pytest.mark.parametrize('value,new_code', [(True, 'INVALID_CONTRACT'), (-1, 'INVALID_CONTRACT'),
                                            (CONTROL_INT_MAX + 1, 'BUDGET_EXCEEDED'),
                                            (1.0, 'INVALID_CONTRACT'), ('3', 'INVALID_CONTRACT')])
def test_control_integer_classifies_new_and_restored_values(value, new_code):
    # §控制计数: wrong shape INVALID_CONTRACT, new value beyond C BUDGET_EXCEEDED,
    # any illegal restored value INCOMPATIBLE_HISTORY.
    with pytest.raises(DataflowError) as new:
        source_control_integer(value, 'x')
    assert new.value.code == new_code
    with pytest.raises(DataflowError) as restored:
        source_control_integer(value, 'x', history=True)
    assert restored.value.code == 'INCOMPATIBLE_HISTORY'


def test_control_integer_advance_past_bound_is_budget_without_overflow():
    assert source_control_integer(CONTROL_INT_MAX - 1, 'x', advance=1) == CONTROL_INT_MAX
    with pytest.raises(DataflowError) as caught:
        source_control_integer(CONTROL_INT_MAX, 'x', advance=1)
    assert caught.value.code == 'BUDGET_EXCEEDED'


def _range(count=3):
    plan = RangeSource(count)
    store = FakeStore()
    snapshot = source.snapshot_source(plan, action=NS(action_id='action'), store=store, bounds=make_bounds(), policy=source_policy())
    split = first_split(snapshot, plan)
    return plan, snapshot, split, make_services(store, plan, snapshot.source_id)


def test_restored_cursor_with_illegal_counter_is_incompatible_history():
    plan, snapshot, split, services = _range()
    # The 16 DTO already refuses negative values; values it can carry but this
    # source cannot (bool, beyond the sealed range) are 05's restore check.
    for offset, sequence in (({'next': True}, 0), ({'next': 9}, 0), ({'next': 1}, True)):
        cursor = SourceCursor(split.split_id, {'next': 0}, 0, False, None, ())
        object.__setattr__(cursor, 'offset', offset)
        object.__setattr__(cursor, 'next_sequence', sequence)
        with pytest.raises(DataflowError) as caught:
            source.open_source_reader(snapshot, split, cursor=cursor, services=services, register_opening=register_opening)
        assert caught.value.code == 'INCOMPATIBLE_HISTORY', offset


def test_range_bool_count_is_rejected_not_coerced():
    with pytest.raises(DataflowError):
        source.snapshot_source(RangeSource(True), action=NS(action_id='a'), store=FakeStore(), bounds=make_bounds(), policy=source_policy())


def test_range_advance_at_bound_fails_before_row_or_state_moves():
    plan, snapshot, split, services = _range()
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    reader._value = reader._end = CONTROL_INT_MAX
    assert reader._advance() is None  # proven end: no increment needed
    reader._value = CONTROL_INT_MAX - 1
    row, position = reader._advance()
    assert position == {'next': CONTROL_INT_MAX - 1} and reader._value == CONTROL_INT_MAX
    reader.close()


def test_items_advance_proves_increment_before_reading():
    from demiflow.data.sources import ItemsSource
    plan = ItemsSource([{'a': 1}, {'a': 2}])
    store = FakeStore()
    snapshot = source.snapshot_source(plan, action=NS(action_id='action'), store=store, bounds=make_bounds(), policy=source_policy())
    split = first_split(snapshot, plan)
    reader = source.open_source_reader(snapshot, split, cursor=None, services=make_services(store, plan, snapshot.source_id), register_opening=register_opening)
    reader._index, reader._end = CONTROL_INT_MAX, CONTROL_INT_MAX + 5
    read = []
    reader._iterator = iter(read)  # would raise StopIteration if consulted
    with pytest.raises(DataflowError) as caught:
        reader._advance()
    assert caught.value.code == 'BUDGET_EXCEEDED' and reader._index == CONTROL_INT_MAX
    reader.close()


# -- R2 fixed file identity ---------------------------------------------------

def test_reader_verifies_only_its_split_file_on_the_descriptor_it_reads(tmp_path):
    plan, snapshot, splits, services, paths = _file(
        tmp_path, 'jsonl', [('a.jsonl', b'{"x":1}\n'), ('b.jsonl', b'{"x":2}\n')])
    # Changing the *other* split's file does not affect this worker.
    Path(paths[1]).write_bytes(b'{"x":99}\n')
    reader = source.open_source_reader(snapshot, splits[0], cursor=None, services=services, register_opening=register_opening)
    assert [dict(r.inline) for r in drain(reader)] == [{'x': 1}]
    reader.close()
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, splits[1], cursor=None, services=services, register_opening=register_opening)
    assert caught.value.code == 'SOURCE_CHANGED'


@pytest.mark.parametrize('fmt,body', [('jsonl', b'{"x":1}\n{"x":2}\n'), ('text', b'a\nb\n'),
                                      ('records', b'{"x":1}\n{"x":2}\n')])
def test_change_while_reading_is_rejected_on_the_same_descriptor(tmp_path, fmt, body):
    plan, snapshot, splits, services, paths = _file(tmp_path, fmt, [('f.dat', body)])
    reader = source.open_source_reader(snapshot, splits[0], cursor=None, services=services, register_opening=register_opening)
    stream = reader._input
    assert stream is not None and not stream.closed  # proven before any row
    # A rewrite after the proof changes the descriptor's version stamp.
    with open(paths[0], 'ab') as other:
        other.write(b'{"x":3}\n')
    with pytest.raises(DataflowError) as caught:
        drain(reader)
    assert caught.value.code == 'SOURCE_CHANGED'
    reader.close()
    assert reader._input is None


def test_open_rejects_changed_content_before_returning(tmp_path):
    plan, snapshot, splits, services, paths = _file(tmp_path, 'jsonl', [('a.jsonl', b'{"x":1}\n')])
    Path(paths[0]).write_bytes(b'{"x":7}\n')
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, splits[0], cursor=None, services=services, register_opening=register_opening)
    assert caught.value.code == 'SOURCE_CHANGED'


def test_file_entry_rejects_change_during_hash(tmp_path, monkeypatch):
    path = tmp_path / 'a.jsonl'
    path.write_bytes(b'{"x":1}\n' * 100)
    original = source._hash_file
    def mutate(stream, **kwargs):
        result = original(stream, **kwargs)
        os.utime(path, ns=(1, 1))
        return result
    monkeypatch.setattr(source, '_hash_file', mutate)
    with pytest.raises(DataflowError) as caught:
        source._file_entry(str(path))
    assert caught.value.code == 'SOURCE_CHANGED'


def test_verify_source_snapshot_scopes_to_split_and_file_source_contents_is_gone(tmp_path):
    plan, snapshot, splits, services, paths = _file(
        tmp_path, 'jsonl', [('a.jsonl', b'{"x":1}\n'), ('b.jsonl', b'{"x":2}\n')])
    Path(paths[1]).write_bytes(b'{"x":5}\n')
    source.verify_source_snapshot(snapshot, splits[0], store=services.store, bounds=make_bounds())
    with pytest.raises(DataflowError):
        source.verify_source_snapshot(snapshot, splits[1], store=services.store, bounds=make_bounds())
    assert not hasattr(source, 'file_source_contents')


def test_business_none_row_is_not_end_of_file(tmp_path, monkeypatch):
    plan, snapshot, splits, services, paths = _file(tmp_path, 'jsonl', [('a.jsonl', b'{"x":1}\n')])
    reader = source.open_source_reader(snapshot, splits[0], cursor=None, services=services, register_opening=register_opening)
    reader._iter = iter([None])
    with pytest.raises(DataflowError, match='None row'):
        reader.next_record()
    reader.close()


# -- R4 restored pending frames ------------------------------------------------

def _pending_cursor(tmp_path):
    plan, snapshot, splits, services, paths = _file(
        tmp_path, 'jsonl', [('a.jsonl', b'{"x":1}\n{"x":2}\n')])
    reader = source.open_source_reader(snapshot, splits[0], cursor=None, services=services, register_opening=register_opening)
    reader.next_record()
    cursor = reader.snapshot()
    reader.close()
    return snapshot, splits[0], services, cursor


def test_restored_pending_frame_replays_original_record(tmp_path):
    snapshot, split, services, cursor = _pending_cursor(tmp_path)
    reader = source.open_source_reader(snapshot, split, cursor=cursor, services=services, register_opening=register_opening)
    first = reader.next_record().record
    assert first.sequence == 0 and dict(first.inline) == {'x': 1}
    assert [dict(r.inline) for r in drain(reader)] == [{'x': 2}]
    reader.close()


def test_restored_pending_frame_with_wrong_sequence_is_incompatible(tmp_path):
    snapshot, split, services, cursor = _pending_cursor(tmp_path)
    shifted = replace(cursor, next_sequence=cursor.next_sequence + 1,
                      offset={'file_index': 0, 'record_index': 2})
    reader = source.open_source_reader(snapshot, split, cursor=shifted, services=services, register_opening=register_opening)
    with pytest.raises(DataflowError) as caught:
        reader.next_record()
    assert caught.value.code == 'INCOMPATIBLE_HISTORY'
    reader.close()


def test_more_pending_frames_than_saved_sequence_is_incompatible(tmp_path):
    snapshot, split, services, cursor = _pending_cursor(tmp_path)
    bad = replace(cursor, next_sequence=0, offset={'file_index': 0, 'record_index': 0})
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, split, cursor=bad, services=services, register_opening=register_opening)
    assert caught.value.code == 'INCOMPATIBLE_HISTORY'


# -- R6 cleanup ----------------------------------------------------------------

def test_literal_rows_close_runs_every_owner_and_keeps_first_error():
    # M09-M05-SOURCE-OPEN-OWNERSHIP-2: every owner is attempted, the first error
    # is raised, failed handles and their holding stay for a retried close.
    from demiflow.execution.sources.literal_source import LiteralRows, LiteralSourceReference
    rows = LiteralRows(NS(source_id='s'), LiteralSourceReference(1, 'd' * 64), services=NS(),
                       start=0, end=1, frame_call=None)
    closed = []
    class Fails:
        def __init__(self, name, error):
            self.name, self.error = name, error
        def close(self):
            closed.append(self.name)
            error, self.error = self.error, None
            if error:
                raise error
    stream, segments = Fails('stream', OSError('first')), Fails('segments', ValueError('second'))
    rows._stream, rows._segments = stream, segments
    rows._index_bytes = 7
    with pytest.raises(OSError, match='first') as caught:
        rows.close()
    assert closed == ['stream', 'segments'] and rows._stream is stream and rows._segments is segments
    assert any('ValueError' in note for note in caught.value.__notes__) and rows._index_bytes == 7
    rows.close()  # retries exactly the two failed handles
    assert closed == ['stream', 'segments', 'stream', 'segments']
    assert rows._stream is None and rows._segments is None and rows._index_bytes == 0
    rows.close()  # idempotent
    assert len(closed) == 4


def test_literal_rows_reject_illegal_range():
    from demiflow.execution.sources.literal_source import LiteralRows, LiteralSourceReference
    with pytest.raises(DataflowError):
        LiteralRows(NS(), LiteralSourceReference(2, 'd' * 64), services=NS(), start=2, end=1, frame_call=None)
    with pytest.raises(DataflowError):
        LiteralRows(NS(), LiteralSourceReference(True, 'd' * 64), services=NS(), start=0, end=0, frame_call=None)


def test_chunk_reader_close_continues_after_first_failure():
    from demiflow.execution.sources.chunk_reader import SourceChunkReader
    closed = []
    def closer(name, error=None):
        state = [error]
        def close():
            closed.append(name)
            failure, state[0] = state[0], None
            if failure:
                raise failure
        return NS(close=close)
    wrapper = SourceChunkReader.__new__(SourceChunkReader)
    wrapper._closed, wrapper._stopped, wrapper._closed_owners = False, False, set()
    wrapper.reader = closer('reader', RuntimeError('reader'))
    wrapper._blocks = closer('blocks', ValueError('blocks'))
    wrapper._view = closer('view')
    wrapper._records, wrapper._ready_records = [1], {0: 2}
    with pytest.raises(RuntimeError, match='reader') as caught:
        wrapper.close()
    assert closed == ['reader', 'blocks', 'view'] and any('ValueError' in n for n in caught.value.__notes__)
    # Reading stopped, cleanup not finished: failed owners and records stay.
    assert wrapper._stopped and not wrapper.cleanup_complete and wrapper._records == [1]
    wrapper.close()
    assert closed == ['reader', 'blocks', 'view', 'reader', 'blocks']
    assert wrapper.cleanup_complete and wrapper._records == [] and not wrapper._ready_records
    wrapper.close()
    assert len(closed) == 5


# -- R7 Lance fixed positions ----------------------------------------------------

def test_pinned_payload_position_proof_rejects_incomplete_positions():
    payload = sr.PinnedKeyPayload.__new__(sr.PinnedKeyPayload)
    payload.version, payload.fragment_order = 3, {0: 0, 5: 1}
    good = {'version': 3, 'row_id': 9, 'fragment_id': 5, 'row_offset': 2}
    payload.validate_position(good)
    assert payload.scan_order(good) == (1, 2)
    for change in ({'row_id': -1}, {'row_id': True}, {'fragment_id': 7}, {'row_offset': -1},
                   {'row_offset': CONTROL_INT_MAX + 1}, {'version': 4}):
        with pytest.raises(DataflowError) as caught:
            payload.scan_order({**good, **change})
        assert caught.value.code == 'INCOMPATIBLE_HISTORY', change


# -- R8 identity ---------------------------------------------------------------

def test_iterable_factory_identity_reuses_program_describe_including_defaults_and_closure():
    def make(value):
        def factory(limit=value):
            return iter(range(limit))
        return factory
    a, b, c = make(1), make(2), make(1)
    ia, ib, ic = (source._factory_identity(f) for f in (a, b, c))
    assert ia == ic and ia != ib
    from demiflow.execution.seal.program_identity import describe
    from demiflow.execution.contracts.recovery_contract import identity
    assert ia['identity'] == identity(['iterable-factory-v2', describe(a)])


def test_queue_delivery_datasource_is_refused():
    class Delivery(Datasource):
        def get_read_tasks(self, parallelism, per_task_row_limit=None, data_context=None):
            return []
        def acknowledge(self, position, context):
            pass
    with pytest.raises(DataflowError) as caught:
        source._datasource_kind(Delivery())
    assert caught.value.code == 'UNSUPPORTED_CAPABILITY'
    class Plain(Datasource):
        def get_read_tasks(self, parallelism, per_task_row_limit=None, data_context=None):
            return []
    assert source._datasource_kind(Plain()) == 'task'


# -- R1 split planning ---------------------------------------------------------

def test_partition_ranges_cover_without_overflowing_ceiling():
    assert source._partition_ranges(0, 4) == [(0, 0)]
    assert source._partition_ranges(10, 3) == [(0, 4), (4, 8), (8, 10)]
    ranges = source._partition_ranges(CONTROL_INT_MAX, 2)
    assert ranges[0][0] == 0 and ranges[-1][1] == CONTROL_INT_MAX
    for count, parts in ((True, 1), (-1, 1), (3, 0), (3, True)):
        with pytest.raises(DataflowError):
            source._partition_ranges(count, parts)


def test_split_locator_counters_are_checked_before_construction():
    with pytest.raises(DataflowError):
        source._split('a' * 64, {'start': -1, 'end': 2}, {'index': 0}, estimated_bytes=None, required_domain='local')
    with pytest.raises(DataflowError):
        source._split('a' * 64, {'file_index': 0}, {'file_index': 0, 'record_index': True},
                      estimated_bytes=None, required_domain='local')
    # Opaque connector cursor values are not coerced into engine counters.
    split = source._split('a' * 64, {'partition': '0'}, {'snapshot_id': None, 'partition': '0',
                          'last_key': -5}, estimated_bytes=None, required_domain='local')
    assert split.start_cursor['last_key'] == -5


def test_target_partitions_must_be_strict_positive_int():
    plan, snapshot, split, services = _range()
    for target in (True, 0, -1, 1.0):
        with pytest.raises(DataflowError):
            source.plan_source_splits(snapshot, plan, target_partitions=target, bounds=make_bounds(), required_domain='test-source-domain')
