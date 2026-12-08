"""Real Arrow streaming/parser semantics and original source recovery gates."""
import importlib
import json
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
import pytest

from demiflow.data.sources import FileSource
from demiflow.execution.contracts.dataflow import ArtifactRef, ProgramDeclaration
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.seal.plan import _stage_one_program, verify_dataflow_program
from demiflow.execution.contracts.recovery_contract import identity
from test_runtime_v3_s import (FakeStore, drain, first_split, make_bounds,
                               make_services, make_snapshot, open_reader)


def reader_for(path, *, options, bounds=None):
    bounds = bounds or make_bounds()
    source = FileSource('csv', (str(path),), options)
    store = FakeStore()
    snapshot = make_snapshot(source, store, bounds=bounds)
    split = first_split(snapshot, source, bounds=bounds)
    services = make_services(store, source, snapshot.source_id, bounds=bounds)
    return open_reader(snapshot, split, services), snapshot, split, services


def test_native_read_parse_convert_options_preserve_values_types_and_compressed_cursor(tmp_path):
    import gzip
    path = tmp_path / 'native.csv.gz'
    with gzip.open(path, 'wt', encoding='latin1', newline='') as stream:
        stream.write('discard\nid;name;flag;ignored\n0;skip;N;0\n'
                     '1;André;Y;x\n2;missing;N;x\n3;"line\nnext";Y;x\n')
    options = dict(
        read_options=pacsv.ReadOptions(block_size=64, skip_rows=1,
                                      skip_rows_after_names=1, encoding='latin1'),
        parse_options=pacsv.ParseOptions(delimiter=';', newlines_in_values=True),
        convert_options=pacsv.ConvertOptions(column_types={'id': pa.int32(), 'flag': pa.bool_()},
            null_values=['missing'], true_values=['Y'], false_values=['N'], strings_can_be_null=True,
            include_columns=['id', 'name', 'flag']),
        include_paths=True)
    reader, snapshot, split, services = reader_for(path, options=options)
    first = reader.next_record().record
    assert dict(first.inline) == {'id': 1, 'name': 'André', 'flag': True, 'path': str(path)}
    reader.acknowledge_output()
    cursor = reader.snapshot()
    schema = reader._schemas.read(first.schema_ref)
    assert schema.field('id').type == pa.int32()
    assert schema.field('flag').type == pa.bool_()
    assert schema.field('path').type == pa.string()
    remaining = drain(reader)
    reader.close()
    resumed = open_reader(snapshot, split, services, cursor=cursor)
    replayed = drain(resumed)
    resumed.close()
    assert [dict(r.inline) for r in replayed] == [
        {'id': 2, 'name': None, 'flag': False, 'path': str(path)},
        {'id': 3, 'name': 'line\nnext', 'flag': True, 'path': str(path)}]
    assert [(r.record_id, r.sequence) for r in replayed] == [(r.record_id, r.sequence) for r in remaining]


def test_no_native_options_retains_legacy_string_values(tmp_path):
    path = tmp_path / 'legacy.csv'
    path.write_text('id,value\n001,\n2,NULL\n')
    reader, *_ = reader_for(path, options={})
    try:
        assert [dict(r.inline) for r in drain(reader)] == [{'id': '001', 'value': ''}, {'id': '2', 'value': 'NULL'}]
    finally:
        reader.close()


def test_explicit_block_size_over_budget_rejected_before_native_open(tmp_path, monkeypatch):
    path = tmp_path / 'small.csv'
    path.write_text('id\n1\n')
    opened = []
    original = pacsv.open_csv
    def tracked(*args, **kwargs):
        opened.append(True)
        return original(*args, **kwargs)
    monkeypatch.setattr(pacsv, 'open_csv', tracked)
    options = pacsv.ReadOptions(block_size=1024)
    reader, *_ = reader_for(path, options={'read_options': options},
                            bounds=make_bounds(max_batch_bytes=1024, max_row_bytes=256))
    try:
        with pytest.raises(DataflowError, match='CSV input blocks'):
            reader.next_record()
        assert opened == []
        assert options.block_size == 1024
    finally:
        reader.close()


def test_native_numeric_expansion_is_rejected_before_row_publication(tmp_path):
    path = tmp_path / 'numbers.csv'
    path.write_text('id\n' + '1\n' * 400)
    reader, *_ = reader_for(path,
        options={'read_options': pacsv.ReadOptions(block_size=256)},
        bounds=make_bounds(max_batch_bytes=1024, max_row_bytes=256))
    try:
        with pytest.raises(DataflowError, match='decoded buffers and input blocks'):
            reader.next_record()
        assert reader._next_sequence == 0
        assert reader._pending_record is None
    finally:
        reader.close()


def test_native_wide_row_rejected_before_publication(tmp_path):
    path = tmp_path / 'wide.csv'
    path.write_text('value\n' + 'x' * 400 + '\n')
    reader, *_ = reader_for(path,
        options={'read_options': pacsv.ReadOptions(block_size=512)},
        bounds=make_bounds(max_batch_bytes=4096, max_row_bytes=256))
    try:
        with pytest.raises(DataflowError, match='CSV row exceeds'):
            reader.next_record()
        assert reader._next_sequence == 0
    finally:
        reader.close()


@pytest.mark.parametrize('binding', ['global', 'partial'])
def test_csv_invalid_row_handler_runs_and_business_helper_drift_refuses_loaded_program(tmp_path, monkeypatch, binding):
    import functools
    import uuid
    helper_name = 'csv_helper_' + uuid.uuid4().hex
    handler_name = 'csv_handler_' + uuid.uuid4().hex
    helper = tmp_path / (helper_name + '.py')
    helper.write_text('def decision():\n    return "skip"\n')
    handler_path = tmp_path / (handler_name + '.py')
    handler_path.write_text(
        f'import {helper_name}\ndef handle(row):\n    return {helper_name}.decision()\n'
        if binding == 'global' else 'def handle(row, *, helper):\n    return helper.decision()\n')
    monkeypatch.syspath_prepend(str(tmp_path))
    handler = importlib.import_module(handler_name).handle
    if binding == 'partial':
        handler = functools.partial(handler, helper=importlib.import_module(helper_name))
    path = tmp_path / 'invalid.csv'
    path.write_text('id,name\n1,ok\n2,bad,wide\n3,tail\n')
    options = {'parse_options': pacsv.ParseOptions(invalid_row_handler=handler),
               'read_options': pacsv.ReadOptions(block_size=64)}
    reader, _, _, services = reader_for(path, options=options)
    try:
        assert [dict(r.inline) for r in drain(reader)] == [{'id': 1, 'name': 'ok'}, {'id': 3, 'name': 'tail'}]
    finally:
        reader.close()
    source = FileSource('csv', (str(path),), options)
    declaration = ProgramDeclaration(identity('csv-source'), None, source, None, {})
    ref = _stage_one_program(declaration, store=services.store, bounds=services.bounds)
    manifest = json.loads(b''.join(services.store.read(ref, max_bytes=services.bounds.max_control_bytes)))
    assert {helper_name, handler_name} <= set(manifest['business_sources'])
    expected_pin = manifest['code_identity']
    verified = verify_dataflow_program(ref, expected_pin=expected_pin,
                                      store=services.store, bounds=services.bounds)
    restored = verified.value.options['parse_options'].invalid_row_handler
    assert restored(None) == 'skip'
    for name, path in ((helper_name, helper), (handler_name, handler_path)):
        archive_ref = ArtifactRef(**manifest['business_sources'][name])
        assert b''.join(services.store.read(archive_ref, max_bytes=archive_ref.size_bytes)) == path.read_bytes()
    helper.write_text('def decision():\n    return "error"\n')
    try:
        with pytest.raises(DataflowError, match='Loaded program code differs'):
            verify_dataflow_program(ref, expected_pin=expected_pin,
                                    store=services.store, bounds=services.bounds)
    finally:
        sys.modules.pop(handler_name, None)
        sys.modules.pop(helper_name, None)


def test_string_csv_replays_pending_multiline_and_accepts_real_eof(tmp_path):
    from dataclasses import replace

    path = tmp_path / 'input.csv'
    path.write_bytes(b'id,value,note\r\n001,"one\r\ntwo",\r\n\r\n002,NULL\r\n')
    reader, snapshot, split, services = reader_for(path, options={'include_paths': True})
    try:
        first = reader.next_record().record
        pending = reader.snapshot()
        rest = drain(reader)
        eoi = reader.snapshot()
    finally:
        reader.close()
    assert dict(first.inline) == {'id': '001', 'value': 'one\r\ntwo', 'note': '', 'path': str(path)}
    assert [dict(record.inline) for record in rest] == [
        {'id': '002', 'value': 'NULL', 'note': None, 'path': str(path)}]
    assert pending.pending_refs and pending.offset['record_index'] == 1

    for cursor, expected in ((pending, [first, *rest]),
                             (replace(pending, offset={'file_index': 0, 'record_index': 2},
                                      next_sequence=2, pending_refs=()), []),
                             (eoi, [])):
        resumed = open_reader(snapshot, split, services, cursor=cursor)
        try:
            rows = drain(resumed)
            assert [(r.record_id, r.sequence, r.inline) for r in rows] == [
                (r.record_id, r.sequence, r.inline) for r in expected]
            assert resumed.snapshot().end_of_input
        finally:
            resumed.close()

    beyond = replace(pending, offset={'file_index': 0, 'record_index': 3})
    with pytest.raises(DataflowError, match='ended before its saved cursor') as failure:
        open_reader(snapshot, split, services, cursor=beyond)
    assert failure.value.code == 'SOURCE_CHANGED'


@pytest.mark.parametrize('oversized', [
    'x' * 10000,
    '"line\n' + 'next\n' * 500 + 'last"',
    ',' * 150,
])
def test_string_csv_bounds_physical_logical_and_field_amplification(tmp_path, oversized):
    path = tmp_path / 'oversized.csv'
    path.write_text('value\n' + oversized + '\n')
    reader, *_ = reader_for(path, options={},
        bounds=make_bounds(max_batch_bytes=8192, max_row_bytes=512))
    try:
        with pytest.raises(DataflowError, match='CSV record exceeds its input workspace') as failure:
            reader.next_record()
        assert failure.value.code == 'BUDGET_EXCEEDED'
        assert reader._next_sequence == 0 and reader._pending_record is None
    finally:
        reader.close()


@pytest.mark.parametrize('arrow', [False, True])
def test_csv_split_uses_its_bound_file_options_and_descriptor(tmp_path, monkeypatch, arrow):
    from demiflow.execution.sources import snapshots

    monkeypatch.chdir(tmp_path)
    Path('first.csv').write_text('n\nold\n')
    Path('other.csv').write_text('n\nsecond\n')
    options = {'include_paths': True}
    if arrow:
        options['read_options'] = pacsv.ReadOptions(block_size=64)
    source = FileSource('csv', ('first.csv', 'other.csv'), options)
    store = FakeStore()
    snapshot = make_snapshot(source, store)
    first, other = snapshots.plan_source_splits(snapshot, source, target_partitions=8, bounds=make_bounds())
    services = make_services(store, source, snapshot.source_id)
    different = make_services(store, FileSource('csv', source.paths, {}), snapshot.source_id)
    with pytest.raises(DataflowError, match='declaration differs') as failure:
        open_reader(snapshot, first, different)
    assert failure.value.code == 'SOURCE_CHANGED'
    different_path = make_services(store, FileSource('csv', source.paths[::-1], source.options), snapshot.source_id)
    with pytest.raises(DataflowError, match='file path differs') as failure:
        open_reader(snapshot, first, different_path)
    assert failure.value.code == 'SOURCE_CHANGED'

    # The other split can fail without changing this split's bound input.
    Path('other.csv').write_text('n\nchange\n')
    worker_directory = tmp_path / 'worker'
    worker_directory.mkdir()
    monkeypatch.chdir(worker_directory)
    Path('first.csv').write_text('n\nwrong\n')
    reader = open_reader(snapshot, first, services)
    try:
        assert [dict(record.inline) for record in drain(reader)] == [{'n': 'old', 'path': 'first.csv'}]
    finally:
        reader.close()

    with pytest.raises(DataflowError, match='file changed') as failure:
        open_reader(snapshot, other, services)
    assert failure.value.code == 'SOURCE_CHANGED'

    # Model a same-size overwrite on a filesystem that exposes the same stamp.
    monkeypatch.setattr(snapshots, '_version_stamp', lambda stat: ())
    reader = open_reader(snapshot, first, services)
    try:
        (tmp_path / 'first.csv').write_text('n\nnew\n')
        with pytest.raises(DataflowError, match='file changed') as failure:
            reader.next_record()
        assert failure.value.code == 'SOURCE_CHANGED'
        assert reader._next_sequence == 0
    finally:
        reader.close()


def test_csv_fingerprint_spill_is_bounded_and_closed_with_reader(tmp_path):
    path = tmp_path / 'many-blocks.csv'
    path.write_text('n\n' + '1\n' * 20_000)
    bounds = make_bounds(max_control_bytes=512, max_row_bytes=384, max_batch_bytes=1024,
                         max_spill_bytes=2048)
    reader, snapshot, split, services = reader_for(path, options={}, bounds=bounds)
    fingerprints = reader._stream.raw._fingerprints
    try:
        assert dict(reader.next_record().record.inline) == {'n': '1'}
    finally:
        reader.close()
    assert fingerprints.closed
    too_small = make_services(services.store, FileSource('csv', (str(path),), {}), snapshot.source_id,
                              bounds=make_bounds(max_control_bytes=512, max_row_bytes=384,
                                                 max_batch_bytes=1024, max_spill_bytes=1024))
    with pytest.raises(DataflowError, match='fingerprint index exceeds') as failure:
        open_reader(snapshot, split, too_small)
    assert failure.value.code == 'BUDGET_EXCEEDED'


def test_public_csv_runs_in_local_worker_with_datafusion_import_blocked(tmp_path):
    import os
    import subprocess
    import textwrap

    (tmp_path / 'sitecustomize.py').write_text(textwrap.dedent("""
        import importlib.abc
        import sys

        class ImportBarrier(importlib.abc.MetaPathFinder):
            def find_spec(self, fullname, path=None, target=None):
                if fullname == 'datafusion' or fullname.startswith('datafusion.'):
                    raise ModuleNotFoundError('DataFusion intentionally blocked', name=fullname)

        sys.meta_path.insert(0, ImportBarrier())
    """))
    (tmp_path / 'csv_worker_check.py').write_text(textwrap.dedent("""
        import os
        import sys

        def assert_isolated(row):
            assert not any(n == 'datafusion' or n.startswith('datafusion.') for n in sys.modules)
            try:
                import datafusion
            except ModuleNotFoundError as exc:
                assert str(exc) == 'DataFusion intentionally blocked'
            else:
                raise AssertionError('DataFusion import unexpectedly succeeded')
            return {**row, 'worker_pid': os.getpid()}
    """))
    script = tmp_path / 'public_csv.py'
    script.write_text(textwrap.dedent("""
        import json
        import os
        from pathlib import Path

        import pyarrow as pa
        import pyarrow.csv as pacsv
        from csv_worker_check import assert_isolated
        from demiflow import data
        from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
        from demiflow.execution.pipeline.run_context import RunContext

        if __name__ == '__main__':
            file = Path.cwd() / 'input.csv'
            file.write_text('id,value\\n001,"line\\nnext"\\n002,NULL\\n')
            assert_isolated({})
            with RunContext.start('run'), _local_execution(workers=1, worker_mode='process'):
                cases = {
                    'string': ({}, [{'id': '001', 'value': 'line\\nnext'}, {'id': '002', 'value': 'NULL'}]),
                    'arrow': ({
                        'read_options': pacsv.ReadOptions(block_size=64),
                        'parse_options': pacsv.ParseOptions(newlines_in_values=True),
                        'convert_options': pacsv.ConvertOptions(column_types={'id': pa.int32(), 'value': pa.string()},
                            null_values=['NULL'], strings_can_be_null=True),
                    }, [{'id': 1, 'value': 'line\\nnext'}, {'id': 2, 'value': None}]),
                }
                evidence = {}
                for kind, (options, expected) in cases.items():
                    ds = data.read_csv(str(file), include_paths=True, **options).map(assert_isolated)
                    rows = ds.take_all()
                    pids = {row.pop('worker_pid') for row in rows}
                    assert pids and os.getpid() not in pids, pids
                    assert rows == [{**row, 'path': str(file)} for row in expected], rows
                    diagnostics = ds.execution_metadata().diagnostics
                    assert {pid for pid, _ in diagnostics['workers_used']} == pids
                    evidence[kind] = {'driver': os.getpid(), 'worker': sorted(pids), 'rows': rows}
                print(json.dumps(evidence))
    """))
    root = Path(__file__).resolve().parents[1]
    env = {**os.environ, 'PYTHONPATH': os.pathsep.join((str(tmp_path), str(root)))}
    completed = subprocess.run([sys.executable, '-B', str(script)], cwd=tmp_path, env=env,
                               text=True, capture_output=True, timeout=90)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    evidence = json.loads(completed.stdout.splitlines()[-1])
    assert set(evidence) == {'string', 'arrow'}
    print(json.dumps(evidence))
