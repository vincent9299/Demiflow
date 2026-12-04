"""File preparation converts and encodes inside the publication's one grant.

Real RunContext, journal, CommitCoordinator and FileSink; the public chain test
runs the SDK write through GraphWriteService and the original generator.
"""
from contextlib import contextmanager
import csv
import io
import json
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from demiflow.data.datasink import FileWriteTarget
from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import SourcePosition, identity
from demiflow.execution.outputs import file_sink
from demiflow.execution.outputs.file_sink import FileSink
from demiflow.execution.outputs.sinks import PublicationWindow
from demiflow.execution.pipeline.run_context import RunAction, RunContext, payload_scope
from _publication_consumer_fixtures import protocol_action


@contextmanager
def write_scope(path, *, memory=None, unfinished=False):
    # A refused preparation leaves its commit pending; the run says so on exit.
    from contextlib import nullcontext
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with (pytest.raises(RecoveryContractError, match='Run has unconfirmed') if unfinished else nullcontext()), \
            RunContext.start(path / 'run') as run:
        with protocol_action(run) as parent:
            declaration = {'schema': 'demiflow.write.v1', 'node_id': 'writer', 'request': {'scope': 'whole'}}
            scope_id = identity([parent.action_id, 'file-window'])
            run.journal.bind_commit_scope(run.fence, scope_id, parent.action_id, declaration)
            limits = {} if memory is None else {'memory_bytes': memory}
            with payload_scope(run, None, owner_limits=limits):
                yield run, RunAction(run, scope_id, declaration)
            parent.complete({'fixture': True})


def publish(scope, sink, blocks, rows):
    return CommitCoordinator(scope).commit(1, outputs={'file': (sink, blocks)},
                                           position=SourcePosition('input', rows))


def staged(run):
    with run.journal._connection() as db:
        return {name: size for name, size in db.execute(
            "SELECT path,bytes FROM runtime_artifacts WHERE path LIKE '%.prepared'")}


class Blocks:
    """Blocks as the original generator hands them over: with its live window."""

    def __init__(self, blocks, *, limit, held=0, schema=None):
        self.publication_window = PublicationWindow(SimpleNamespace(max_resident_bytes=limit))
        self.publication_window._held = lambda: held
        self.publication_window.schema = schema
        self._blocks = iter(blocks)
        self.admitted = []
        admit = self.publication_window.admit
        def observe(amount, *, block=None):
            admit(amount, block=block)
            # Only what was actually granted; a refused chunk is retried smaller.
            self.admitted.append(amount)
        self.publication_window = SimpleNamespace(admit=observe, schema=schema)

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._blocks)


def reference(table, format):
    """The existing row encoding, computed independently of the sink."""
    rows = table.to_pylist()
    if format == 'json':
        return b''.join((json.dumps(row, ensure_ascii=False, allow_nan=False) + '\n').encode() for row in rows)
    text = io.StringIO(newline='')
    writer = csv.DictWriter(text, fieldnames=list(table.schema.names))
    writer.writeheader()
    for row in rows:
        writer.writerow(row)
    return text.getvalue().encode()


def rows_table(count):
    return pa.table({
        'id': pa.array(range(count), pa.int64()),
        'text': pa.array([None if i % 5 == 0 else ('中文😀,"q"\n' * (i % 4)) + 'row' for i in range(count)]),
        'value': pa.array([None if i % 3 == 0 else i / 7 for i in range(count)]),
        'tags': pa.array([[str(i), 'same'] if i % 2 else [] for i in range(count)]),
        'same': pa.array(['duplicate'] * count),
    })


@pytest.mark.parametrize('format', ['json', 'csv'])
def test_rows_nulls_duplicates_and_order_are_byte_identical_across_blocks(tmp_path, format):
    table = rows_table(300)
    blocks = [table.slice(0, 1), table.slice(1, 128).to_batches()[0], table.slice(129)]
    target = tmp_path / ('rows.' + format)
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget(format, str(target)), mode='create')
        fact = publish(scope, sink, iter(blocks), table.num_rows)
        assert fact['receipts']['file']['data']['rows'] == 300
    assert target.read_bytes() == reference(table, format)


def test_parquet_blocks_keep_schema_values_and_options(tmp_path):
    table = rows_table(50)
    target = tmp_path / 'rows.parquet'
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget('parquet', str(target), (('compression', 'zstd'),)), mode='create')
        publish(scope, sink, iter([table.slice(0, 20), table.slice(20)]), 50)
    assert pq.read_table(target).equals(table)
    assert pq.ParquetFile(target).metadata.row_group(0).column(0).compression == 'ZSTD'


@pytest.mark.parametrize('format', ['json', 'csv'])
def test_small_window_converts_in_chunks_and_never_exceeds_the_grant(tmp_path, format):
    table = rows_table(2000)
    held = 200_000
    limit = held + table.get_total_buffer_size() + 150_000
    target = tmp_path / ('rows.' + format)
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget(format, str(target)), mode='create')
        blocks = Blocks([table], limit=limit, held=held)
        publish(scope, sink, blocks, table.num_rows)
    assert target.read_bytes() == reference(table, format)
    # Whole-block conversion alone needs more than the room that was left.
    from demiflow.execution.outputs.row_memory import arrow_rows_bound
    assert arrow_rows_bound(table.to_batches()[0], 0, 2000) > 150_000
    assert max(blocks.admitted) + held <= limit
    assert len(blocks.admitted) > 2000


@pytest.mark.parametrize('format', ['json', 'csv'])
def test_generator_holding_and_encoding_share_one_grant(tmp_path, format):
    """Either phase fits alone; together they do not, and that is refused."""
    table = pa.table({'text': pa.array(['wide ' * 20_000])})
    limit = 2_000_000
    def attempt(directory, held, *, unfinished=False):
        directory.mkdir()
        target = directory / ('row.' + format)
        with write_scope(directory, unfinished=unfinished) as (run, scope):
            sink = FileSink(scope, FileWriteTarget(format, str(target)), mode='create')
            blocks = Blocks([table], limit=limit, held=held)
            try:
                publish(scope, sink, blocks, 1)
            except DataflowError as error:
                result = error, target, staged(run), list(sink.root.glob('*.prepared'))
            else:
                result = None, target, staged(run), list(sink.root.glob('*.prepared'))
        return result
    error, target, _, _ = attempt(tmp_path / 'alone', 0)
    assert error is None and target.read_bytes() == reference(table, format)
    error, target, registered, files = attempt(tmp_path / 'together', limit - 600_000, unfinished=True)
    assert error.code == 'BUDGET_EXCEEDED'
    assert not target.exists() and not files
    assert list(registered.values()) == [0]


def test_single_row_without_room_is_refused_before_python_conversion(tmp_path, monkeypatch):
    table = pa.table({'text': pa.array(['x' * 400_000, 'y'])})
    monkeypatch.setattr(file_sink, '_text_workspace',
                        lambda *args, **kwargs: pytest.fail('a row was built before its admission'))
    with write_scope(tmp_path, memory=table.get_total_buffer_size() + 100_000, unfinished=True) as (run, scope):
        sink = FileSink(scope, FileWriteTarget('json', str(tmp_path / 'row.json')), mode='create')
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            publish(scope, sink, iter([table]), 2)
        assert list(staged(run).values()) == [0]
    assert not (tmp_path / 'row.json').exists()


def test_row_text_that_does_not_fit_beside_its_chunk_is_retried_alone(tmp_path):
    wide = 'w' * 60_000
    table = pa.table({'text': pa.array(['a', 'b', wide, 'c', 'd'])})
    held = 50_000
    limit = held + 620_000
    target = tmp_path / 'rows.json'
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget('json', str(target)), mode='create')
        blocks = Blocks([table], limit=limit, held=held)
        publish(scope, sink, blocks, 5)
    assert target.read_bytes() == reference(table, 'json')
    assert max(blocks.admitted) + held <= limit


@pytest.mark.parametrize('format,expected', [
    ('parquet', None), ('csv', b'id,name\r\n'), ('json', b'')])
def test_empty_input_keeps_the_declared_publication_schema(tmp_path, format, expected):
    schema = pa.schema([('id', pa.int64()), ('name', pa.string())], metadata={b'origin': b'declared'})
    target = tmp_path / ('empty.' + format)
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget(format, str(target)), mode='create')
        fact = publish(scope, sink, Blocks([], limit=1 << 20, schema=schema), 0)
        assert fact['receipts']['file']['data']['rows'] == 0
    if format == 'parquet':
        actual = pq.read_table(target)
        assert actual.num_rows == 0 and actual.schema.equals(schema, check_metadata=True)
    else:
        assert target.read_bytes() == expected


@pytest.mark.parametrize('format,expected', [('csv', b'id,name\r\n'), ('json', b'')])
def test_zero_row_block_supplies_the_header_it_actually_carries(tmp_path, format, expected):
    block = pa.table({'id': pa.array([], pa.int64()), 'name': pa.array([], pa.string())})
    target = tmp_path / ('empty.' + format)
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget(format, str(target)), mode='create')
        publish(scope, sink, iter([block]), 0)
    assert target.read_bytes() == expected


@pytest.mark.parametrize('format', ['parquet', 'csv', 'json'])
def test_unknown_empty_input_keeps_the_existing_empty_target(tmp_path, format):
    target = tmp_path / ('empty.' + format)
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget(format, str(target)), mode='create')
        publish(scope, sink, iter(()), 0)
    if format == 'parquet':
        assert pq.read_table(target).schema == pa.schema([])
    else:
        assert target.read_bytes() == (b'\r\n' if format == 'csv' else b'')


@pytest.mark.parametrize('format', ['parquet', 'csv'])
def test_empty_overwrite_keeps_the_original_target_structure(tmp_path, format):
    target = tmp_path / ('kept.' + format)
    original = pa.table({'id': pa.array([1, 2], pa.int64()), 'name': pa.array(['a', None])})
    if format == 'parquet':
        pq.write_table(original, target)
    else:
        target.write_bytes(b'id,name\r\n1,a\r\n')
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget(format, str(target)), mode='overwrite')
        publish(scope, sink, iter(()), 0)
    if format == 'parquet':
        actual = pq.read_table(target)
        assert actual.num_rows == 0 and actual.schema.equals(original.schema)
    else:
        assert target.read_bytes() == b'id,name\r\n'


@pytest.mark.parametrize('format', ['json', 'csv', 'parquet'])
def test_failed_source_keeps_its_error_removes_staging_and_settles_registration(tmp_path, format):
    table = rows_table(40)
    def blocks():
        yield table
        raise ValueError('original source failed')
    target = tmp_path / ('rows.' + format)
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget(format, str(target)), mode='create')
        with pytest.raises(ValueError, match='original source failed') as failure:
            publish(scope, sink, blocks(), 40)
        assert not getattr(failure.value, '__notes__', [])
        assert not list(sink.root.glob('*.prepared')) and not target.exists()
        # The commit still owns its registration; its extent is the real zero.
        assert list(staged(run).values()) == [0]
        # The same pending commit prepares again from the start.
        fact = publish(scope, sink, iter([table]), 40)
        assert fact['status'] == 'acked'
    if format == 'parquet':
        assert pq.read_table(target).equals(table)
    else:
        assert target.read_bytes() == reference(table, format)


def test_cleanup_failure_is_a_note_and_leaves_the_reservation_untouched(tmp_path, monkeypatch):
    table = rows_table(40)
    def blocks():
        yield table
        raise ValueError('original source failed')
    with write_scope(tmp_path, unfinished=True) as (run, scope):
        sink = FileSink(scope, FileWriteTarget('json', str(tmp_path / 'rows.json')), mode='create')
        unlink = Path.unlink
        def refuse(path, *args, **kwargs):
            if path.name.endswith('.prepared'):
                raise PermissionError('staging cannot be removed')
            return unlink(path, *args, **kwargs)
        with monkeypatch.context() as patch:
            patch.setattr(Path, 'unlink', refuse)
            with pytest.raises(ValueError, match='original source failed') as failure:
                publish(scope, sink, blocks(), 40)
        assert any('PermissionError' in note for note in failure.value.__notes__)
        registered, = staged(run).values()
        files = list(sink.root.glob('*.prepared'))
        # Removal was not proven: nothing was refunded for bytes still on disk.
        assert len(files) == 1 and registered >= files[0].stat().st_size > 0


def test_cancelled_preparation_cleans_up_and_keeps_the_stop(tmp_path):
    table = rows_table(40)
    class Stop(Exception):
        pass
    def blocks():
        yield table
        raise Stop('run is stopping')
    with write_scope(tmp_path, unfinished=True) as (run, scope):
        sink = FileSink(scope, FileWriteTarget('parquet', str(tmp_path / 'rows.parquet')), mode='create')
        with pytest.raises(Stop):
            publish(scope, sink, blocks(), 40)
        assert not list(sink.root.glob('*.prepared'))
        assert list(staged(run).values()) == [0]


def test_public_write_reaches_the_sink_with_the_original_generator_window(tmp_path, monkeypatch):
    """SDK write -> GraphWriteService -> CommitCoordinator -> FileSink.prepare."""
    from demiflow import data
    from demiflow.execution.pipeline.local_kernel import local_execution

    windows, amounts = [], []
    prepare = FileSink.prepare
    def observe(sink, blocks, context):
        windows.append(getattr(blocks, 'publication_window', None))
        return prepare(sink, blocks, context)
    admit = PublicationWindow.admit
    def record(window, amount, *, block=None):
        amounts.append((window, amount, window.held_bytes(block), window.bounds.max_resident_bytes))
        return admit(window, amount, block=block)
    monkeypatch.setattr(FileSink, 'prepare', observe)
    monkeypatch.setattr(PublicationWindow, 'admit', record)
    target = tmp_path / 'rows.csv'
    with RunContext.start(tmp_path / 'run'), local_execution(
            workers=2, worker_mode='thread', temp_directory=str(tmp_path)):
        written = data.range(500).map(lambda row: {'id': row['id'], 'text': 'v' * (row['id'] % 7)})
        result = written.write(data.FileWriteTarget('csv', str(target)), mode='overwrite').take_all(
            max_rows=500, max_bytes=1 << 20)
        assert len(result) == 500
    lines = target.read_text().splitlines()
    assert lines[0] == 'id,text' and len(lines) == 501
    assert sorted(int(line.split(',')[0]) for line in lines[1:]) == list(range(500))
    # The sink saw the selected view of the one original generator window.
    assert len(windows) == 1 and type(windows[0]._window) is PublicationWindow
    assert amounts and all(window is windows[0]._window for window, _, _, _ in amounts)
    # Every sink admission was made on top of the generator's live holding.
    assert all(held > 0 and amount + held <= limit for _, amount, held, limit in amounts)


def test_layout_typed_columns_are_written_from_their_proven_bounds(tmp_path):
    table = pa.table({
        'view': pa.array(['中文' * 200, None, 'c'], pa.string_view()),
        'run': pa.RunEndEncodedArray.from_arrays([2, 3], ['run' * 300, 'tail']),
        'code': pa.array(['a' * 500, 'b', 'a' * 500]).dictionary_encode(),
        'items': pa.array([[1, 2], None, []], pa.list_view(pa.int64())),
        'flag': pa.ExtensionArray.from_storage(pa.bool8(), pa.array([1, 0, None], pa.int8())),
    })
    target = tmp_path / 'rows.json'
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget('json', str(target)), mode='create')
        blocks = Blocks([table], limit=4 << 20)
        publish(scope, sink, blocks, 3)
    assert target.read_bytes() == reference(table, 'json')
    assert blocks.admitted


def test_column_without_a_layout_bound_is_refused_before_any_row_is_built(tmp_path, monkeypatch):
    union = pa.UnionArray.from_sparse(pa.array([0, 1], pa.int8()),
                                      [pa.array([1, 2]), pa.array(['a', 'b'])])
    table = pa.table({'id': pa.array([1, 2]), 'value': union})
    monkeypatch.setattr(file_sink, '_text_workspace',
                        lambda *args, **kwargs: pytest.fail('a row was built without a proven bound'))
    target = tmp_path / 'rows.csv'
    with write_scope(tmp_path, unfinished=True) as (run, scope):
        sink = FileSink(scope, FileWriteTarget('csv', str(target)), mode='create')
        blocks = Blocks([table], limit=64 << 20)
        with pytest.raises(DataflowError, match='UNSUPPORTED_CAPABILITY'):
            publish(scope, sink, blocks, 2)
        # Ample memory changes nothing: the refusal is about proof, not size.
        assert not blocks.admitted
        assert not list(sink.root.glob('*.prepared')) and list(staged(run).values()) == [0]
    assert not target.exists()


class _FailingFlush(io.FileIO):
    """A real descriptor whose final write fails, under a real BufferedWriter."""
    refuse = False

    def write(self, data):
        if self.refuse:
            raise OSError(28, 'No space left on device')
        return super().write(data)


class _NeverClosed:
    """A handle that cannot be shown closed: the unknown this sink must report."""

    def __init__(self, raw):
        self._raw = raw

    def __getattr__(self, name):
        return getattr(self._raw, name)

    closed = False

    def close(self):
        raise OSError('close did not complete')


def _staging_files(monkeypatch, make):
    opened, fdopen = [], file_sink.os.fdopen
    def wrap(fd, mode, *args, **kwargs):
        # Only the sink's own staging file; every other descriptor is real.
        if mode != 'wb' or not file_sink.os.readlink('/proc/self/fd/%d' % fd).endswith('.prepared'):
            return fdopen(fd, mode, *args, **kwargs)
        opened.append((fd, make(fd)))
        return opened[-1][1]
    monkeypatch.setattr(file_sink.os, 'fdopen', wrap)
    return opened


def _failing_source(table):
    def blocks():
        yield table
        raise ValueError('original source failed')
    return blocks()


def test_failed_final_flush_still_closes_the_real_descriptor_then_removes_and_settles(tmp_path, monkeypatch):
    """Real BufferedWriter over a real fd: close raises, yet the fd is closed."""
    import os
    table = rows_table(4)
    with write_scope(tmp_path, unfinished=True) as (run, scope):
        sink = FileSink(scope, FileWriteTarget('json', str(tmp_path / 'rows.json')), mode='create')
        with monkeypatch.context() as patch:
            opened = _staging_files(patch, lambda fd: io.BufferedWriter(_FailingFlush(fd, 'wb'), buffer_size=1 << 20))
            def blocks():
                yield table
                # Everything is still in the buffer; its flush at close fails.
                opened[0][1].raw.refuse = True
                raise ValueError('original source failed')
            with pytest.raises(ValueError, match='original source failed') as failure:
                publish(scope, sink, blocks(), 4)
        fd, stream = opened[0]
        assert any('No space left' in note for note in failure.value.__notes__)
        assert stream.closed
        with pytest.raises(OSError):
            os.fstat(fd)
        # The descriptor is really gone, so removal and settlement are sound.
        assert not list(sink.root.glob('*.prepared')) and list(staged(run).values()) == [0]


class _ClosesLater:
    """A real file whose close fails until allowed; ``closed`` is the truth."""

    def __init__(self, raw):
        self._raw, self.allowed, self.attempts = raw, False, 0

    def __getattr__(self, name):
        return getattr(self._raw, name)

    @property
    def closed(self):
        return self._raw.closed

    def close(self):
        self.attempts += 1
        if not self.allowed:
            raise OSError('close did not complete')
        self._raw.close()


def test_descriptor_not_known_closed_keeps_its_real_handle_until_a_pure_close(tmp_path, monkeypatch):
    import os
    table = rows_table(40)
    with write_scope(tmp_path, unfinished=True) as (run, scope):
        sink = FileSink(scope, FileWriteTarget('json', str(tmp_path / 'rows.json')), mode='create')
        with monkeypatch.context() as patch:
            opened = _staging_files(patch, lambda fd: _ClosesLater(io.open(fd, 'wb')))
            with pytest.raises(ValueError, match='original source failed') as failure:
                publish(scope, sink, _failing_source(table), 40)
        fd, handle = opened[0]
        notes = ' '.join(failure.value.__notes__)
        assert 'close did not complete' in notes and 'not known closed' in notes
        # Unknown: nothing unlinked, nothing refunded, and the very handle is
        # still owned by the sink with the descriptor really open.
        files = list(sink.root.glob('*.prepared'))
        registered, = staged(run).values()
        assert len(files) == 1 and registered > 0
        assert sink.close_pending and sink._unclosed == [(files[0], handle)]
        os.fstat(fd)
        # A pure close that still fails keeps the duty and says so.
        prepare = FileSink.prepare
        monkeypatch.setattr(FileSink, 'prepare', lambda *args: pytest.fail('cleanup must not prepare again'))
        with pytest.raises(OSError, match='close did not complete'):
            sink.close()
        assert sink.close_pending and files[0].exists() and list(staged(run).values()) == [registered]
        # Once the descriptor really closes, the same pure close settles.
        handle.allowed = True
        sink.close()
        assert not sink.close_pending and handle.closed
        with pytest.raises(OSError):
            os.fstat(fd)
        assert not files[0].exists() and list(staged(run).values()) == [0]
        sink.close()
        monkeypatch.setattr(FileSink, 'prepare', prepare)


def test_write_service_keeps_the_unclosed_sink_and_closes_it_from_its_lifecycle(tmp_path, monkeypatch):
    """SDK whole write: failed prepare -> service holds the sink -> execution close."""
    from demiflow import data
    from demiflow.execution.outputs.write_operator import GraphWriteService
    from demiflow.execution.pipeline.local_kernel import local_execution

    held, closed = [], []
    prepare = FileSink.prepare
    def failing_prepare(sink, blocks, context):
        class Failing:
            publication_window = getattr(blocks, 'publication_window', None)
            def __iter__(self):
                return self
            def __next__(self):
                next(blocks)
                raise ValueError('original source failed')
        return prepare(sink, Failing(), context)
    lifecycle = GraphWriteService.close_unclosed_sinks
    def observe(service):
        held.extend((sink.close_pending, [handle for _, handle in sink._unclosed])
                    for sink in service._unclosed_sinks)
        for sink in service._unclosed_sinks:
            for _, handle in sink._unclosed:
                handle.allowed = True
        result = lifecycle(service)
        closed.append(list(service._unclosed_sinks))
        return result
    monkeypatch.setattr(FileSink, 'prepare', failing_prepare)
    monkeypatch.setattr(GraphWriteService, 'close_unclosed_sinks', observe)
    opened = _staging_files(monkeypatch, lambda fd: _ClosesLater(io.open(fd, 'wb')))
    target = tmp_path / 'rows.json'
    with pytest.raises(Exception) as failure:
        with RunContext.start(tmp_path / 'run'), local_execution(
                workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
            data.range(20).write(data.FileWriteTarget('json', str(target)), mode='overwrite').take_all(
                max_rows=20, max_bytes=1 << 20)
    assert opened, 'the public write reached FileSink.prepare'
    handle = opened[0][1]
    # The service held the very sink that still owned the open handle, and
    # its lifecycle close (not another prepare) closed that handle for real.
    assert held == [(True, [handle])]
    assert handle.closed and handle.attempts >= 2 and closed[-1] == []
    assert not target.exists()


def test_failed_staging_close_retains_run_lease_until_actual_descriptor_exit(tmp_path, monkeypatch):
    import os
    from demiflow import data
    from demiflow.execution.pipeline.local_kernel import local_execution

    sinks, preparations = [], []
    prepare = FileSink.prepare

    def failing_prepare(sink, blocks, context):
        sinks.append(sink)
        preparations.append(context.commit_id)

        class Failing:
            publication_window = getattr(blocks, 'publication_window', None)

            def __iter__(self):
                return self

            def __next__(self):
                next(blocks)
                raise ValueError('original source failed')

        return prepare(sink, Failing(), context)

    monkeypatch.setattr(FileSink, 'prepare', failing_prepare)
    opened = _staging_files(monkeypatch, lambda fd: _ClosesLater(io.open(fd, 'wb')))
    run = RunContext.start(tmp_path / 'run')
    target = tmp_path / 'rows.json'
    try:
        with pytest.raises(Exception):
            with run, local_execution(workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
                data.range(20).write(data.FileWriteTarget('json', str(target)), mode='overwrite').take_all(
                    max_rows=20, max_bytes=1 << 20)
        assert len(preparations) == 1 and len(opened) == 1
        fd, handle = opened[0]
        assert run._draining and run.active and run._drain_finalizer.is_alive()
        lease = run._lease
        os.fstat(lease)
        os.fstat(fd)
        assert not handle.closed and sinks[0].close_pending
        files = list(sinks[0].root.glob('*.prepared'))
        assert len(files) == 1 and files[0].exists()
        assert not target.exists()
        # Exit does not imply closure. Only the real handle becoming closable
        # lets the existing run finalizer collect files and release the lease.
        handle.allowed = True
        run._drain_finalizer.join(10)
        assert not run._drain_finalizer.is_alive()
        assert handle.closed and not run.active and run._lease is None
        assert not files[0].exists() and not target.exists()
        assert len(preparations) == 1
        with pytest.raises(OSError):
            os.fstat(fd)
    finally:
        for _, handle in opened:
            handle.allowed = True
        finalizer = getattr(run, '_drain_finalizer', None)
        if finalizer is not None:
            finalizer.join(10)


def test_close_failure_after_a_complete_write_is_cleaned_by_the_same_prepare(tmp_path, monkeypatch):
    table = rows_table(40)
    class FailsOnce(io.BufferedWriter):
        failed = False
        def close(self):
            if not self.failed:
                self.failed = True
                raise OSError('final close failed')
            super().close()
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget('json', str(tmp_path / 'rows.json')), mode='create')
        with monkeypatch.context() as patch:
            opened = _staging_files(patch, lambda fd: FailsOnce(io.FileIO(fd, 'wb')))
            with pytest.raises(OSError, match='final close failed') as failure:
                publish(scope, sink, iter([table]), 40)
        # prepare's own close failed with the handle still named; the cleanup
        # of that same call closed it for real, then removed and settled.
        assert not getattr(failure.value, '__notes__', [])
        assert opened[0][1].closed
        assert not list(sink.root.glob('*.prepared')) and list(staged(run).values()) == [0]
        fact = publish(scope, sink, iter([table]), 40)
        assert fact['status'] == 'acked'
    assert (tmp_path / 'rows.json').read_bytes() == reference(table, 'json')


class _Source:
    """An original publication with a known structure and no rows."""

    def __init__(self, schema, blocks=()):
        self.publication_window = PublicationWindow(SimpleNamespace(max_resident_bytes=1 << 20))
        self.publication_window.schema = schema
        self._blocks = iter(blocks)

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._blocks)

    def close(self):
        pass


@pytest.mark.parametrize('format', ['parquet', 'csv'])
def test_empty_known_schema_follows_the_target_column_selection(tmp_path, format):
    from demiflow.execution.outputs.write_projection import selected_blocks
    full = pa.schema([('id', pa.int64()), ('name', pa.string()), ('internal', pa.binary())],
                     metadata={b'origin': b'sealed'})
    target = tmp_path / ('empty.' + format)
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget(format, str(target)), mode='create')
        source = _Source(full)
        blocks = selected_blocks(source, choices=iter(()), columns=['name', 'id', 'absent'],
                                 bounds=SimpleNamespace(max_resident_bytes=1 << 20))
        publish(scope, sink, blocks, 0)
        # The input declaration itself was not narrowed.
        assert source.publication_window.schema.names == ['id', 'name', 'internal']
    if format == 'parquet':
        actual = pq.read_table(target)
        assert actual.num_rows == 0
        assert actual.schema.equals(pa.schema([('name', pa.string()), ('id', pa.int64())],
                                              metadata={b'origin': b'sealed'}), check_metadata=True)
    else:
        assert target.read_bytes() == b'name,id\r\n'


def test_selection_without_columns_keeps_the_whole_known_schema_and_same_window(tmp_path):
    from demiflow.execution.outputs.write_projection import selected_blocks
    full = pa.schema([('id', pa.int64()), ('name', pa.string())])
    source = _Source(full, [pa.table({'id': [1, 2], 'name': ['a', 'b']})])
    blocks = selected_blocks(source, bounds=SimpleNamespace(max_resident_bytes=1 << 20))
    assert blocks.publication_window.schema.equals(full)
    # Admission is the original window's own, not a second allowance.
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        blocks.publication_window.admit((1 << 20) + 1)
    target = tmp_path / 'rows.csv'
    with write_scope(tmp_path) as (run, scope):
        sink = FileSink(scope, FileWriteTarget('csv', str(target)), mode='create')
        publish(scope, sink, blocks, 2)
    assert target.read_bytes() == b'id,name\r\n1,a\r\n2,b\r\n'
