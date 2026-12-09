"""M05 full-spec follow-up: split verification, sealed counts, restore
classification, chunk sequence span and pending provenance at open."""
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

from demiflow.data.sources import FileSource, RangeSource, ItemsSource
from demiflow.execution.contracts.dataflow import SourceCursor, SourceSplit, ArtifactRef, CONTROL_INT_MAX
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources import snapshots as source
from demiflow.execution.sources import source_readers as sr
from test_runtime_v3_s import FakeStore, make_bounds, make_services, first_split, drain, make_snapshot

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


def _resplit(split, locator):
    return replace(split, locator=locator, split_id=identity([split.source_id, locator]))


def _file(tmp_path, bodies):
    paths = []
    for index, body in enumerate(bodies):
        path = tmp_path / f'f{index}.jsonl'
        path.write_bytes(body)
        paths.append(str(path))
    plan = FileSource('jsonl', tuple(paths), {})
    store = FakeStore()
    snapshot = make_snapshot(plan, store)
    splits = source.plan_source_splits(snapshot, plan, target_partitions=max(1, len(paths)),
                                       bounds=make_bounds(), required_domain='test-source-domain')
    return plan, snapshot, splits, make_services(store, plan, snapshot.source_id), paths


# -- verify_source_snapshot: split identity and locator grammar first ----------

def test_verify_rejects_split_with_tampered_locator_identity(tmp_path):
    plan, snapshot, splits, services, paths = _file(tmp_path, [b'{"x":1}\n'])
    forged = replace(splits[0], locator={'file_index': 0})  # split_id no longer matches
    object.__setattr__(forged, 'split_id', splits[0].split_id)
    object.__setattr__(forged, 'locator', {'file_index': 0, 'extra': 1})
    with pytest.raises(DataflowError) as caught:
        source.verify_source_snapshot(snapshot, forged, store=services.store, bounds=make_bounds())
    assert caught.value.code == 'INVALID_CONTRACT'


@pytest.mark.parametrize('locator', [{}, {'file_index': 0, 'other': 1}, {'file_index': True},
                                     {'file_index': 0, 'empty': True}])
def test_verify_file_locator_grammar_is_not_defaulted_to_whole_source(tmp_path, locator):
    plan, snapshot, splits, services, paths = _file(tmp_path, [b'{"x":1}\n'])
    with pytest.raises(DataflowError) as caught:
        source.verify_source_snapshot(snapshot, _resplit(splits[0], locator),
                                      store=services.store, bounds=make_bounds())
    assert caught.value.code == 'INCOMPATIBLE_HISTORY'


def test_verify_range_locator_must_stay_within_sealed_count():
    plan = RangeSource(4)
    store = FakeStore()
    snapshot = make_snapshot(plan, store)
    split = first_split(snapshot, plan)
    source.verify_source_snapshot(snapshot, split, store=store, bounds=make_bounds())
    for locator in ({'partition': 0, 'start': 0, 'end': 9}, {'partition': 0, 'start': 3, 'end': 1},
                    {'partition': 0, 'start': True, 'end': 2}, {'partition': 0, 'end': 2},
                    {'partition': 0, 'start': 0, 'end': 2, 'extra': 1}):
        with pytest.raises(DataflowError) as caught:
            source.verify_source_snapshot(snapshot, _resplit(split, locator), store=store, bounds=make_bounds())
        assert caught.value.code == 'INCOMPATIBLE_HISTORY', locator


def test_open_source_reader_runs_split_verification_for_file_kind(tmp_path):
    plan, snapshot, splits, services, paths = _file(tmp_path, [b'{"x":1}\n'])
    bad = _resplit(splits[0], {'file_index': 0, 'other': 1})
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, bad, cursor=None, services=services, register_opening=register_opening)
    assert caught.value.code == 'INCOMPATIBLE_HISTORY'
    reader = source.open_source_reader(snapshot, splits[0], cursor=None, services=services, register_opening=register_opening)
    assert [dict(r.inline) for r in drain(reader)] == [{'x': 1}]
    reader.close()


def test_file_entry_requires_regular_file_descriptor(tmp_path):
    fifo = tmp_path / 'pipe'
    import os
    os.mkfifo(fifo)
    with pytest.raises(DataflowError):
        source._file_entry(str(fifo))


# -- sealed counts --------------------------------------------------------------

def test_range_reader_rejects_plan_count_different_from_snapshot():
    plan = RangeSource(4)
    store = FakeStore()
    snapshot = make_snapshot(plan, store)
    split = first_split(snapshot, plan)
    services = make_services(store, RangeSource(9), snapshot.source_id)
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    assert caught.value.code == 'SOURCE_CHANGED'


def test_items_reader_rejects_plan_count_different_from_snapshot():
    plan = ItemsSource([{'a': 1}, {'a': 2}])
    store = FakeStore()
    snapshot = make_snapshot(plan, store)
    split = first_split(snapshot, plan)
    services = make_services(store, ItemsSource([{'a': 1}, {'a': 2}, {'a': 3}]), snapshot.source_id)
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    assert caught.value.code == 'SOURCE_CHANGED'


def test_new_declaration_beyond_control_bound_is_budget_exceeded():
    from demiflow.execution.sources.snapshots import _partition_ranges
    with pytest.raises(DataflowError) as caught:
        _partition_ranges(CONTROL_INT_MAX + 1, 1)
    assert caught.value.code == 'BUDGET_EXCEEDED'


# -- restore provenance at open -------------------------------------------------

def test_pending_refs_with_foreign_media_are_rejected_at_open(tmp_path):
    plan, snapshot, splits, services, paths = _file(tmp_path, [b'{"x":1}\n{"x":2}\n'])
    foreign = ArtifactRef('a' * 64, 1, 'test-store', 'a' * 64, 'application/octet-stream')
    cursor = SourceCursor(splits[0].split_id, {'file_index': 0, 'record_index': 1}, 1, False, None, (foreign,))
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, splits[0], cursor=cursor, services=services, register_opening=register_opening)
    assert caught.value.code == 'INCOMPATIBLE_HISTORY'


def test_replayed_task_frame_position_template_is_checked():
    assert sr._POSITION_FIELDS['datasource'] == ('index',)
    assert sr._POSITION_FIELDS['iterable'] == ('index',)


# -- chunk sequence span ---------------------------------------------------------

def test_chunk_seal_rejects_rows_that_differ_from_cursor_span():
    from demiflow.execution.sources.chunk_reader import SourceChunkReader
    wrapper = SourceChunkReader.__new__(SourceChunkReader)
    start = SourceCursor('a' * 64, {'index': 0}, 0, False, None, ())
    wrapper.reader = NS(_split=NS(split_id='a' * 64), _offset={'index': 2}, _next_sequence=2,
                        _eoi=False, _lease_ref=None, _pending=())
    wrapper._start, wrapper._rows = start, 3
    with pytest.raises(DataflowError, match='sequence span'):
        wrapper._seal()


# -- second round: remaining in-module alignment ---------------------------------

def test_binary_file_content_is_proven_before_open_returns(tmp_path):
    path = tmp_path / 'b.bin'
    path.write_bytes(b'payload')
    plan = FileSource('binary_files', (str(path),), {})
    store = FakeStore()
    snapshot = make_snapshot(plan, store)
    split = first_split(snapshot, plan)
    services = make_services(store, plan, snapshot.source_id)
    path.write_bytes(b'changed')
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    assert caught.value.code == 'SOURCE_CHANGED'
    path.write_bytes(b'payload')
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    assert reader._input is not None  # proven descriptor handed to read_binary_row
    assert [dict(r.inline)['bytes'] for r in drain(reader)] == [b'payload']
    reader.close()


def test_native_row_without_held_backing_is_rejected():
    from demiflow.execution.contracts.dataflow import BufferRowRef
    reader = sr.RangeReader.__new__(sr.RangeReader)
    reader._native_source_block = None
    reader._measure_row_copies = False
    row = BufferRowRef.__new__(BufferRowRef)
    object.__setattr__(row, 'block', object())
    with pytest.raises(DataflowError, match='not held by its original owner'):
        reader.measured_row_size(row)


def test_arrow_block_conversion_is_admitted_before_to_pylist():
    import pyarrow as pa
    peaks = []
    rows = list(sr._block_rows(pa.table({'a': [1, 2, 3]}), max_rows=10, max_bytes=1 << 20,
                               admit=peaks.append))
    assert rows == [{'a': 1}, {'a': 2}, {'a': 3}] and len(peaks) == 3 and min(peaks) > 0
    def refuse(peak):
        raise DataflowError('BUDGET_EXCEEDED', 'grant exhausted')
    with pytest.raises(DataflowError, match='grant exhausted'):
        list(sr._block_rows(pa.table({'a': [1]}), max_rows=10, max_bytes=1 << 20, admit=refuse))


def test_verify_rejects_sql_or_iterable_capability_claims():
    snapshot = NS(source_id='a' * 64, kind='sql', replay='seek', immutable_identity={'snapshot_id': None},
                  finite=True, manifest_ref=None)
    split = SourceSplit(identity(['a' * 64, {'partition': '0'}]), 'a' * 64, {'partition': '0'},
                        {'snapshot_id': None, 'partition': '0', 'last_key': None}, None, 'test-source-domain')
    with pytest.raises(DataflowError):
        source._verify_split_positions(snapshot, 'sql', split)
    iterable = NS(source_id='a' * 64, kind='iterable', replay='seek', immutable_identity={}, finite=True)
    with pytest.raises(DataflowError):
        source._verify_split_positions(iterable, 'iterable', split)


def test_failed_setup_closes_reader_and_keeps_original_error(tmp_path):
    plan = RangeSource(4)
    store = FakeStore()
    snapshot = make_snapshot(plan, store)
    split = first_split(snapshot, plan)
    services = make_services(store, RangeSource(9), snapshot.source_id)
    reader = sr.RangeReader(snapshot, services=services)
    with pytest.raises(DataflowError) as caught:
        reader.open(split, None)
    assert caught.value.code == 'SOURCE_CHANGED' and reader._closed and not reader._opened


def test_chunk_wrapped_reader_refuses_whole_batch_scan():
    reader = sr.LanceReader.__new__(sr.LanceReader)
    reader._closed, reader._stopped, reader._opened, reader._chunk_services_base = False, False, True, None
    reader._chunk_wrapped, reader._eoi = True, False
    with pytest.raises(DataflowError, match='chunk boundary'):
        reader.next_arrow_batch(1, 1)


# -- D16 public ports ------------------------------------------------------------

def test_d16_public_reader_ports_expose_contract_facts_without_private_access(tmp_path):
    plan = RangeSource(2)
    store = FakeStore()
    snapshot = make_snapshot(plan, store)
    split = first_split(snapshot, plan)
    reader = source.open_source_reader(snapshot, split, cursor=None, services=make_services(store, plan, snapshot.source_id), register_opening=register_opening)
    calls = []
    reader.bind_frame_call(lambda function, *a, **k: calls.append(function))
    with pytest.raises(DataflowError):
        reader.bind_frame_call('not callable')
    assert reader.read_sequence == 0 and not reader.end_of_input and reader.pending_record is None
    record = reader.next_record().record
    assert reader.pending_record is record and reader.read_sequence == 1
    reader.next_record()
    assert reader.end_of_input and reader.input_exhausted
    reader.close()
