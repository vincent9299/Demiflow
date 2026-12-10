"""Module 12 alignment: public delivery refusals, reader exits, typed merge keys.

Lance cases run against real temporary datasets and the real key index; the
delivery cases drive the real entry functions with the smallest real inputs.
"""
from dataclasses import replace
from types import SimpleNamespace
import inspect
import json

import lance
import pyarrow as pa
import pytest

from demiflow.errors import InvalidLanceRequest
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs import terminals
from demiflow.execution.outputs.replay import PublishedRecordReader
from demiflow.lance import mutate
from demiflow.lance.model import LanceWriteSpec
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def _bounds(**changes):
    values = dict(timeout_ms=500, max_resident_bytes=2**22, max_open_files=32, max_pending_events=32)
    values.update(changes)
    return replace(resolve_runtime_policy({}, {}, provider='local')[1], **values)


# -- public delivery entry ---------------------------------------------------

@pytest.mark.parametrize('kind', ['run', 'count', 'write_lance'])
def test_delivery_refuses_run_and_unknown_kinds_without_touching_the_handle(kind):
    class Handle:
        def result(self):
            raise AssertionError('a refused kind must not wait for or project a result')
    with pytest.raises(DataflowError) as error:
        terminals.deliver_action_result(SimpleNamespace(kind=kind, arguments={}), Handle(), bounds=_bounds())
    assert error.value.code == 'INVALID_CONTRACT'


@pytest.mark.parametrize('arguments', [
    dict(batch_size=4, drop_last=1), dict(batch_size=4, drop_last=None),
    dict(batch_size=True, drop_last=False), dict(batch_size=type('N', (int,), {})(4), drop_last=False),
    dict(batch_size=0, drop_last=False),
])
def test_batch_iteration_validates_strict_arguments_before_reading(arguments):
    class Handle:
        def rows(self):
            raise AssertionError('invalid arguments must fail before the handle is read')
    with pytest.raises(DataflowError) as error:
        terminals.iterate_batches(Handle(), batch_format='list', **arguments)
    assert error.value.code == 'INVALID_CONTRACT'


def test_published_result_uses_manifest_rows_and_the_driver_completion_only():
    empty = {'manifest': {'total_rows': 0, 'partitions': []}}
    result = terminals.published_result('take', empty, result_ref=None, completion='source_exhausted',
                                        write_receipts={})
    assert (result.rows, result.scalar, result.complete, result.completion) == (0, None, True, 'source_exhausted')
    # A partition's stray scalar is never promoted into the public result.
    stray = {'manifest': {'total_rows': 3, 'partitions': [{'scalar': 7}]}}
    result = terminals.published_result('take', stray, result_ref=None, completion='cancelled', write_receipts={})
    assert (result.rows, result.scalar, result.complete, result.completion) == (3, None, False, 'cancelled')
    with pytest.raises(TypeError, match='completion'):
        terminals.published_result('take', empty, result_ref=None)


class _Rows:
    def __init__(self, values, *, fail_close=False):
        self._values, self.closed, self._fail_close = iter(values), 0, fail_close

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._values)

    def close(self):
        self.closed += 1
        if self._fail_close:
            raise RuntimeError('inner reader close failed')


class _PlainHandle:
    """A non-runtime handle that still reports its own delivery confirmations."""
    def __init__(self, rows):
        self._rows, self.confirmed, self.closed, self.cleaned = rows, 0, 0, 0

    def rows(self):
        return self._rows

    def mark_consumed(self, count):
        self.confirmed += count

    def close(self):
        self.closed += 1

    def _cleanup(self):
        self.cleaned += 1


def test_plain_row_iteration_confirms_only_successfully_converted_rows(monkeypatch):
    def convert(record, handle, **_):
        if record == 'bad':
            raise ValueError('conversion failed')
        return {'value': record}
    monkeypatch.setattr(terminals, '_record_row', convert)
    handle = _PlainHandle(_Rows(['a', 'b', 'bad', 'c']))
    rows = terminals.iterate_rows(handle)
    assert next(rows) == {'value': 'a'} and handle.confirmed == 1
    assert next(rows) == {'value': 'b'} and handle.confirmed == 2
    with pytest.raises(ValueError, match='conversion failed'):
        next(rows)
    # The failed row was never delivered; both owned exits were still tried.
    assert handle.confirmed == 2 and handle.cleaned == 1 and handle._rows.closed == 1


def test_inner_reader_close_failure_does_not_strand_the_handle(monkeypatch):
    monkeypatch.setattr(terminals, '_record_row', lambda record, handle, **_: record)
    handle = _PlainHandle(_Rows(['a'], fail_close=True))
    rows = terminals.iterate_rows(handle)
    assert next(rows) == 'a'
    with pytest.raises(RuntimeError, match='inner reader close failed'):
        next(rows)
    assert handle.cleaned == 1


# -- replay cursor -------------------------------------------------------------

@pytest.mark.parametrize('publication', [
    None, {}, {'manifest': []}, {'manifest': {'partitions': None}},
    {'manifest': {'partitions': [{'rows': -1, 'data_ref': {}}]}},
    {'manifest': {'partitions': [{'rows': True, 'data_ref': {}}]}},
    {'manifest': {'partitions': [{'rows': 1, 'data_ref': None}]}},
    {'manifest': {'partitions': [], 'schema_ref': 'ref'}},
])
def test_replay_cursor_refuses_a_shape_it_could_only_misread(publication):
    with pytest.raises(DataflowError) as error:
        PublishedRecordReader(publication, store=None, bounds=_bounds())
    assert error.value.code == 'CORRUPT_ARTIFACT'


def test_replay_early_close_ends_the_segment_index_walk(monkeypatch):
    from demiflow.execution.storage import segments
    digest = 'a' * 64
    leaf = ArtifactRef(digest, 128, 'store', 'objects/' + digest, segments.ARROW_STREAM_MEDIA)
    root = ArtifactRef(digest, 64, 'store', 'objects/' + digest, segments.SEGMENTS_MEDIA)
    state = {'closed': False}

    def walk(store, ref, bounds, **options):
        try:
            yield leaf, 0, 1
            yield leaf, 1, 1
        finally:
            state['closed'] = True
    monkeypatch.setattr(segments, 'tree_refs', walk)
    # The Arrow unit itself is not under test: a passive stand-in keeps the
    # cursor suspended inside the real index walk.
    from demiflow.execution.outputs import arrow_rows
    monkeypatch.setattr(arrow_rows, 'PublishedArrowRows',
                        lambda ref, *, rows, **_: SimpleNamespace(rows=rows, bytes=0))
    publication = {'manifest': {'schema_ref': dict(vars(leaf)), 'partitions': [
        {'rows': 2, 'data_ref': dict(vars(root))}]}}
    reader = PublishedRecordReader(publication, store=SimpleNamespace(), bounds=_bounds())
    assert reader.peek_unit().rows == 1
    assert state['closed'] is False
    reader.close()
    assert state['closed'] is True


# -- typed merge keys ------------------------------------------------------------

def test_merge_key_module_no_longer_uses_pickle_or_sql():
    source = inspect.getsource(mutate)
    assert 'pickle' not in source and '.sql(' not in source and 'GROUP BY' not in source


def test_key_encoding_is_typed_and_injective():
    integer, text, binary = (mutate._key_tag(kind) for kind in (pa.int64(), pa.string(), pa.binary()))
    assert mutate._encode_key((integer,), (1,)) != mutate._encode_key((text,), ('1',))
    assert mutate._encode_key((text,), ('a',)) != mutate._encode_key((binary,), (b'a',))
    assert mutate._encode_key((text, text), ('a', 'bc')) != mutate._encode_key((text, text), ('ab', 'c'))
    assert mutate._encode_key((integer,), (-1,)) != mutate._encode_key((integer,), (2**64 - 1,))
    assert mutate._encode_key((integer, text), (7, 'x')) == mutate._encode_key((integer, text), (7, 'x'))
    with pytest.raises(InvalidLanceRequest):
        mutate._key_tag(pa.float64())
    with pytest.raises(InvalidLanceRequest):
        mutate._encode_key((integer,), (None,))


def test_payload_index_returns_caller_order_marks_matches_and_counts_unmatched():
    payload = pa.schema([('added', pa.string()), ('score', pa.int64())])
    keys = mutate._UniqueMergeKeys(payload_schema=payload, max_cache_bytes=65536, max_disk_bytes=2**20)
    try:
        keys.check(pa.table({'id': [3, 1, 2], 'added': ['c', 'a', None], 'score': [30, 10, 20]}), ['id'])
        assert keys.unmatched_rows() == 3
        found = keys.payload_rows([(2,), (9,), (3,)], max_bytes=2**20)
        assert found[1] is None
        rows = [pa.ipc.read_record_batch(pa.py_buffer(raw), payload).to_pylist()[0] for raw in (found[0], found[2])]
        assert rows == [{'added': None, 'score': 20}, {'added': 'c', 'score': 30}]
        assert keys.unmatched_rows() == 1
        keys.mark_matched([(1,), (8,)])
        assert keys.unmatched_rows() == 0
        with pytest.raises(InvalidLanceRequest, match='byte'):
            keys.payload_rows([(1,)], max_bytes=8)
        with pytest.raises(InvalidLanceRequest, match='unique'):
            keys.check(pa.table({'id': [1], 'added': ['x'], 'score': [1]}), ['id'])
    finally:
        keys.close()
    with pytest.raises(InvalidLanceRequest):
        keys.unmatched_rows()
    plain = mutate._UniqueMergeKeys(max_cache_bytes=65536, max_disk_bytes=2**20)
    try:
        with pytest.raises(InvalidLanceRequest):
            plain.payload_rows([(1,)], max_bytes=1024)
        with pytest.raises(InvalidLanceRequest):
            plain.unmatched_rows()
    finally:
        plain.close()


def test_key_index_close_releases_storage_even_when_the_connection_close_fails():
    released = []

    class Storage:
        def __init__(self, maximum, tmp):
            self.tmp = tmp

        def __enter__(self):
            return self.tmp / 'keys.sqlite', lambda size: None

        def __exit__(self, *error):
            released.append(True)

    import tempfile
    from pathlib import Path
    with tempfile.TemporaryDirectory() as directory:
        keys = mutate._UniqueMergeKeys(max_cache_bytes=65536, max_disk_bytes=2**20,
                                       storage=lambda maximum: Storage(maximum, Path(directory)))
        real = keys.connection

        class Broken:
            def close(self):
                real.close()
                raise RuntimeError('connection close failed')
        keys.connection = Broken()
        with pytest.raises(RuntimeError, match='connection close failed'):
            keys.close()
    assert released == [True]


def _target(tmp_path, table):
    uri = str(tmp_path / 'target.lance')
    lance.write_dataset(table, uri)
    return uri


def test_target_key_scan_proves_uniqueness_without_any_sql_engine(tmp_path, monkeypatch):
    def refuse(self, *args, **kwargs):
        raise AssertionError('the target key proof must not use a SQL engine')
    monkeypatch.setattr(lance.LanceDataset, 'sql', refuse, raising=False)
    unique = lance.dataset(_target(tmp_path / 'a', pa.table({'id': list(range(3000)), 'v': ['x'] * 3000})))
    stops = []
    assert mutate._target_keys(unique, ['id'], check_stop=lambda: stops.append(1)) == 3000
    assert len(stops) >= 2  # more than one bounded key batch was scanned
    duplicated = lance.dataset(_target(tmp_path / 'b', pa.table({'id': [1, 2, 1], 'v': ['a', 'b', 'c']})))
    with pytest.raises(InvalidLanceRequest, match='not unique'):
        mutate._target_keys(duplicated, ['id'])
    nulls = lance.dataset(_target(tmp_path / 'c', pa.table({'id': pa.array([1, None], pa.int64()), 'v': ['a', 'b']})))
    with pytest.raises(InvalidLanceRequest, match='nulls'):
        mutate._target_keys(nulls, ['id'])
    composite = lance.dataset(_target(tmp_path / 'd', pa.table({'a': ['x', 'xy'], 'b': ['yz', 'z'], 'v': [1, 2]})))
    assert mutate._target_keys(composite, ['a', 'b']) == 2


def test_merge_stops_inside_the_target_key_scan_and_publishes_nothing(tmp_path):
    uri = _target(tmp_path, pa.table({'id': list(range(3000)), 'v': ['old'] * 3000}))
    before = lance.dataset(uri).version

    class Stop(Exception):
        pass

    def stop():
        raise Stop()
    spec = LanceWriteSpec(uri, mode='merge', on='id', update_columns=['v'])
    with pytest.raises(Stop):
        mutate.merge_lance(spec, [pa.table({'id': [1], 'v': ['new']})], check_stop=stop)
    assert lance.dataset(uri).version == before


def test_merge_reports_rows_after_and_keeps_typed_values(tmp_path):
    uri = _target(tmp_path, pa.table({'id': [1, 2, 3], 'v': ['a', 'b', 'c']}))
    spec = LanceWriteSpec(uri, mode='merge', on='id', update_columns=['v'], when_not_matched='insert')
    prepared = mutate._prepare_merge(spec, [pa.table({'id': [2, 9], 'v': ['B', 'N']})])
    assert (prepared.updated_rows, prepared.inserted_rows, prepared.target_rows_after, prepared.schema_changed) == (
        1, 1, 4, False)
    receipt = mutate._commit_merge(spec, prepared)
    assert receipt.status == 'committed'
    assert sorted(lance.dataset(uri).to_table().to_pylist(), key=lambda row: row['id']) == [
        {'id': 1, 'v': 'a'}, {'id': 2, 'v': 'B'}, {'id': 3, 'v': 'c'}, {'id': 9, 'v': 'N'}]


# -- internal result marker and base contract ----------------------------------------

def _artifact_sink(tmp_path, calls):
    from demiflow.execution.outputs.sinks import _DataflowArtifactSink
    sink = object.__new__(_DataflowArtifactSink)
    sink._sink_id, sink._bounds, sink._root = 'take', _bounds(), tmp_path / 'sink'
    sink._store = SimpleNamespace(inspect=lambda ref: True)

    class Run:
        def allocate_artifact(self, path, *, commit_id=None, size=0, atomic=True):
            calls.append(('allocate', path.name, commit_id, size, atomic, path.exists()))

        def reserve_artifact_bytes(self, path, size, *, atomic=False):
            calls.append(('reserve', path.name, size, atomic))

        def release_temporaries(self, paths):
            calls.append(('release', [path.name for path in paths]))
    sink._action = SimpleNamespace(context=Run())
    digest = 'b' * 64
    prepared = {'ref': {'digest': digest, 'size_bytes': 10, 'store_id': 'store', 'key': 'objects/' + digest,
                        'media_type': 'application/json'}, 'rows': 2, 'bytes': 20}
    return sink, prepared, SimpleNamespace(commit_id='commit-1', action_id='action')


def test_result_marker_bytes_are_reserved_before_the_atomic_write(tmp_path):
    calls = []
    sink, prepared, context = _artifact_sink(tmp_path, calls)
    receipt = sink.commit(prepared, context)
    marker = sink._marker(context)
    raw = marker.read_bytes()
    assert json.loads(raw) == receipt
    # Final file and staging file are charged first, while no marker exists yet;
    # only the vanished staging bytes are settled after the confirmed rename.
    assert calls == [('allocate', marker.name, 'commit-1', len(raw), True, False),
                     ('release', [marker.name + '.staging'])]
    assert sink.commit(prepared, context) == receipt
    assert calls[-1] == ('release', [marker.name + '.staging']) and len(calls) == 3


def test_oversized_damaged_marker_is_unresolved_and_read_only_to_its_bound(tmp_path, monkeypatch):
    from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
    calls = []
    sink, prepared, context = _artifact_sink(tmp_path, calls)
    marker = sink._marker(context)
    marker.parent.mkdir(parents=True)
    limit = sink._bounds.max_control_bytes
    marker.write_bytes(b' ' * (limit + 4096))
    reads = []
    original = type(marker).open

    def observed(self, *args, **kwargs):
        stream = original(self, *args, **kwargs)
        read = stream.read

        class Stream:
            def __enter__(inner):
                return inner

            def __exit__(inner, *error):
                stream.close()

            def read(inner, size=-1):
                reads.append(size)
                return read(size)
        return Stream()
    monkeypatch.setattr(type(marker), 'open', observed)
    with pytest.raises(UnresolvedCommit, match='corrupt'):
        sink.inspect(prepared, context)
    assert reads == [limit + 1]


def test_datasink_commit_contract_does_not_promise_idempotence():
    from demiflow.data.datasink import Datasink
    text = Datasink.commit.__doc__
    assert 'idempotently' not in text and 'does not promise idempotence' in text


# -- Lance target receipt and marker ---------------------------------------------------

def _receipt_check(mode, *, table_rows, written, inserted=None):
    from demiflow.execution.outputs.lance_sink import verify_target_write_receipt
    from demiflow.lance.model import LanceWriteReceipt
    options = dict(on=('id',)) if mode == 'merge' else {}
    spec = LanceWriteSpec('/data/target.lance', mode=mode, **options)
    declaration = {'kind': 'write_table', 'sink': {
        'type': 'demiflow.lance.model.LanceWriteSpec',
        'fields': dict(uri=spec.uri, mode=mode, **options)}}
    stats = None if inserted is None else dict(updated_rows=written - inserted, inserted_rows=inserted, ignored_rows=0)
    parsed = LanceWriteReceipt(spec.content_hash, spec.uri, None, 5, written, written, 'schema', 'committed',
                               merge_stats=stats)
    metadata = dict(version=5, schema_hash='schema', schema_identity='identity', row_count=table_rows)
    return verify_target_write_receipt(parsed, declaration, None, expected_uri=spec.uri,
        require_current_head=False, deadline=None, metadata_reader=lambda uri, version: metadata,
        check_deadline=lambda deadline: None)


def test_receipt_row_check_separates_this_write_from_the_whole_table():
    from demiflow.execution.contracts.errors import PublicationMismatch
    # An append onto earlier rows: the table total is not this write's row count.
    assert _receipt_check('append', table_rows=10, written=3)['row_count'] == 10
    assert _receipt_check('merge', table_rows=10, written=4, inserted=1)['row_count'] == 10
    with pytest.raises(PublicationMismatch, match='fewer rows'):
        _receipt_check('append', table_rows=2, written=3)
    with pytest.raises(PublicationMismatch, match='fewer rows'):
        _receipt_check('merge', table_rows=0, written=4, inserted=1)
    # create/overwrite publish the whole table, so the counts must be equal.
    assert _receipt_check('create', table_rows=3, written=3)['row_count'] == 3
    for mode in ('create', 'overwrite'):
        with pytest.raises(PublicationMismatch, match='differs from receipt'):
            _receipt_check(mode, table_rows=10, written=3)


@pytest.mark.parametrize('commit_id', ['../escape', 'a/b', '', 'x' * 400])
def test_lance_marker_path_requires_a_strict_commit_identifier(tmp_path, commit_id):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.execution.outputs.lance_sink import LanceSink
    sink = object.__new__(LanceSink)
    sink.root = tmp_path
    assert sink._marker(SimpleNamespace(commit_id='commit-1')) == tmp_path / 'commit-1.receipt.json'
    with pytest.raises(RecoveryContractError):
        sink._marker(SimpleNamespace(commit_id=commit_id))
