"""Single-CAS native column addition using the fixed Lance runtime."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from pathlib import Path

import pyarrow as pa
import pytest

from demiflow.errors import InvalidLanceRequest, LanceWriteConflict
from demiflow.lance.model import LanceWriteSpec
from demiflow.lance.schema_merge import publish_schema_merge, run_schema_merge_preparation


lance = pytest.importorskip('lance')


def _dataset(tmp_path):
    from lance.blob import blob_array, blob_field

    uri = tmp_path / 'table.lance'
    schema = pa.schema([pa.field('id', pa.int64(), nullable=False), ('keep', pa.string()),
                        blob_field('blob', inline_size_threshold=0)])
    rows = pa.Table.from_arrays([pa.array(list(range(8))), pa.array([str(i) for i in range(8)]),
                                 blob_array([bytes([i])*8192 for i in range(8)])], schema=schema)
    result = lance.write_dataset(rows, uri, max_rows_per_file=3, enable_stable_row_ids=True,
                                 data_storage_version='2.2')
    result.create_scalar_index('id', 'BTREE', name='by_id')
    result.delete('id = 2 OR id = 5')
    return lance.dataset(uri)


def _prepare(tmp_path, target, patch, *, schema=None, unmatched='error', disk=16 * 1024**2):
    spec = LanceWriteSpec(str(tmp_path / 'table.lance'), mode='merge', on=('id',),
                          expected_version=target.version, when_not_matched=unmatched,
                          schema=schema or pa.schema([('id', pa.int64()), ('added', pa.string())]))
    source = tmp_path / 'source.arrow'
    with source.open('wb') as stream:
        with pa.ipc.new_stream(stream, spec.schema) as writer:
            writer.write_table(pa.Table.from_pylist(patch, schema=spec.schema))
    stage = tmp_path / 'stage'
    stage.mkdir(exist_ok=True)
    staged = run_schema_merge_preparation(spec, source=source, source_rows=len(patch), stage=stage,
        diagnostics=tmp_path / 'diagnostics', disk_bytes=disk, batch_rows=2, max_output_rows=128,
        timeout_s=8)
    return spec, staged, stage


def test_native_merge_one_cas_preserves_blobs_index_deletes_and_old_snapshot(tmp_path):
    base = _dataset(tmp_path)
    data = tmp_path / 'table.lance' / 'data'
    old_files = {path.name for path in data.iterdir()}
    old = [fragment.metadata.to_json() for fragment in base.get_fragments()]
    original_blobs = [value.read() for value in base.take_blobs('blob', indices=[0, 1, 5])]
    spec, prepared, stage = _prepare(tmp_path, base, [
        {'id': 1, 'added': 'a'}, {'id': 3, 'added': None}, {'id': 7, 'added': 'g'},
        {'id': 5, 'added': 'deleted'}, {'id': 99, 'added': 'missing'},
    ], unmatched='ignore')
    assert lance.dataset(spec.uri).version == base.version
    assert {path.name for path in data.iterdir()} == old_files

    receipt = publish_schema_merge(spec, prepared, stage=stage)
    assert receipt.status == 'committed'
    assert receipt.committed_version == base.version + 1
    assert receipt.merge_stats == dict(updated_rows=3, inserted_rows=0, ignored_rows=2)
    published = lance.dataset(spec.uri)
    published_fact = published.read_transaction(published.version).transaction_properties or {}
    assert '__lance_commit_message' not in published_fact
    assert published.count_rows() == base.count_rows()
    assert published.to_table(columns=['id', 'added']).to_pylist() == [
        {'id': i, 'added': {1: 'a', 7: 'g'}.get(i)} for i in (0, 1, 3, 4, 6, 7)]
    assert published.to_table(columns=['id', 'keep']).equals(base.to_table(columns=['id', 'keep']))
    assert published.list_indices() == base.list_indices()
    assert lance.dataset(spec.uri, version=base.version).schema == base.schema
    assert [value.read() for value in published.take_blobs('blob', indices=[0, 1, 5])] == original_blobs
    for original, current in zip(old, published.get_fragments()):
        metadata = current.metadata.to_json()
        changed = {'files', 'last_updated_at_version_meta'}
        assert {k: v for k, v in metadata.items() if k not in changed} == {
            k: v for k, v in original.items() if k not in changed}
        assert metadata['last_updated_at_version_meta'] != original['last_updated_at_version_meta']
        assert metadata['files'][:len(original['files'])] == original['files']
    for fragment in prepared['fragments']:
        for file in fragment['files']:
            name = file['entry']['path']
            assert (data / name).samefile(stage / 'clone' / 'data' / name)


@pytest.mark.parametrize('patch,schema,unmatched,match', [
    ([{'id': None, 'added': 'x'}], None, 'error', 'keys may not be null'),
    ([{'id': 1, 'added': 'x'}] * 2, None, 'error', 'Duplicate source'),
    ([{'id': 2, 'added': 'x'}], None, 'error', 'absent from the original'),
    ([], pa.schema([('id', pa.string()), ('added', pa.string())]), 'error', 'original target types'),
    ([], pa.schema([('id', pa.int64()), ('keep', pa.string()), ('added', pa.string())]),
     'error', 'only add columns'),
    ([], None, 'insert', 'explicit add-only schema'),
])
def test_invalid_native_patch_leaves_target_unchanged(tmp_path, patch, schema, unmatched, match):
    base = _dataset(tmp_path)
    data = tmp_path / 'table.lance' / 'data'
    original_files = set(data.iterdir())
    with pytest.raises(InvalidLanceRequest, match=match):
        _prepare(tmp_path, base, patch, schema=schema, unmatched=unmatched)
    assert lance.dataset(tmp_path / 'table.lance').version == base.version
    assert set(data.iterdir()) == original_files
    assert not any((tmp_path / 'stage').iterdir())


def test_empty_patch_adds_column_in_one_commit(tmp_path):
    base = _dataset(tmp_path)
    spec, prepared, stage = _prepare(tmp_path, base, [])
    receipt = publish_schema_merge(spec, prepared, stage=stage)
    assert receipt.committed_version == base.version + 1
    assert receipt.input_rows == receipt.written_rows == 0
    assert lance.dataset(spec.uri).to_table(columns=['added'])['added'].null_count == base.count_rows()


def test_conflict_after_staging_keeps_other_commit_and_removes_exclusive_links(tmp_path):
    base = _dataset(tmp_path)
    spec, prepared, stage = _prepare(tmp_path, base, [{'id': 1, 'added': 'x'}])
    data = Path(spec.uri) / 'data'
    files = {file['entry']['path'] for group in prepared['fragments'] for file in group['files']}

    def inject_after_link():
        if all((data / name).is_file() for name in files):
            lance.dataset(spec.uri).delete('id = 1')

    with pytest.raises(LanceWriteConflict):
        publish_schema_merge(spec, prepared, stage=stage, check_stop=inject_after_link)
    assert not any((data / name).exists() for name in files)
    current = lance.dataset(spec.uri)
    assert current.version == base.version + 1 and 'added' not in current.schema.names
    assert current.to_table(columns=['id']).column('id').to_pylist() == [0, 3, 4, 6, 7]


def test_native_key_disk_budget_fails_before_target_sidecars(tmp_path):
    from demiflow.execution.contracts.errors import ExecutionBudgetExceeded

    uri = tmp_path / 'table.lance'
    base = lance.write_dataset(pa.table({'id': list(range(50000))}), uri,
                               data_storage_version='2.2')
    data = uri / 'data'
    originals = set(data.iterdir())
    with pytest.raises(ExecutionBudgetExceeded, match='keys exceed their disk budget'):
        _prepare(tmp_path, base, [{'id': 1, 'added': 'value'}], disk=2*1024**2)
    assert not any((tmp_path / 'stage').iterdir())
    assert lance.dataset(uri).version == base.version
    assert set(data.iterdir()) == originals


def test_owned_scratch_retains_original_charge_until_child_releases_lease(tmp_path):
    import subprocess
    import sys

    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.execution.hosts.native_preparation import PreparationExitUnknown
    from demiflow.execution.hosts.preparation_staging import (
        owned_preparation_stage, reclaim_preparation_stage,
    )
    from demiflow.execution.pipeline.run_context import RunContext

    with RunContext.start(tmp_path / 'run') as run:
        before = run.journal.storage_usage()
        with pytest.raises(PreparationExitUnknown):
            with owned_preparation_stage(run, 1024**2) as (location, fd):
                child = subprocess.Popen([sys.executable, '-B', '-c', 'import time; time.sleep(60)'],
                                         pass_fds=(fd,))
                (location / 'staged').write_bytes(b'owned')
                raise PreparationExitUnknown('test cannot establish exit', {})
        try:
            assert run.journal.storage_usage() == before + 1024**2
            with pytest.raises(RecoveryContractError, match='still owns'):
                reclaim_preparation_stage(location)
            assert (location / 'staged').read_bytes() == b'owned'
        finally:
            child.terminate()
            child.wait(timeout=5)
        run.journal.clean_orphans(run.fence)
        assert not location.exists()
        assert run.journal.storage_usage() == before


def _graph_after_write(row, *, target, version):
    assert lance.dataset(target).version == version + 1
    return {'seen': row['id']}


def _graph_source(count, *, trace):
    with open(trace, 'a') as stream:
        stream.write(str(count['id']) + '\n')
    return {'id': count['id'] + 3, 'added': 'value'}


@pytest.mark.parametrize('mode,memory,code', [
    ('append', 1024**3, 'UNSUPPORTED_CAPABILITY'),
    ('merge', 256*1024**2, 'RESOURCE_INFEASIBLE'),
])
def test_unsupported_graph_write_fails_before_computing_rows(tmp_path, mode, memory, code):
    from demiflow import data
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.pipeline.run_context import RunContext

    base = _dataset(tmp_path)
    spec = LanceWriteSpec(str(tmp_path / 'table.lance'), mode=mode, on=('id',) if mode == 'merge' else (),
                          expected_version=base.version,
                          schema=pa.schema([('id', pa.int64()), ('added', pa.string())]))
    trace = tmp_path / 'source.trace'
    with pytest.raises(DataflowError) as failure, RunContext.start(
            tmp_path / 'run', limits={'memory_bytes': memory}), _local_execution(
                workers=2, worker_mode='thread', memory_bytes=memory):
        data.range(2).map(_graph_source, fn_kwargs={'trace': str(trace)}).write(spec, mode=mode).take(1)
    assert failure.value.code == code
    assert not trace.exists()
    assert lance.dataset(spec.uri).version == base.version


@pytest.mark.parametrize('fault', [None, 'marker_exists', 'marker_missing'])
def test_public_whole_write_and_original_marker_recovery(tmp_path, monkeypatch, fault):
    from demiflow import data
    from demiflow.execution.checkpoint import commit
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.pipeline.run_context import RunContext

    base = _dataset(tmp_path)
    spec = LanceWriteSpec(str(tmp_path / 'table.lance'), mode='merge', on=('id',),
                          expected_version=base.version, schema=pa.schema([
                              ('id', pa.int64()), ('added', pa.string())]))
    trace = tmp_path / 'source.trace'
    limits = {'memory_bytes': 1024**3, 'max_scratch_bytes': 64 * 1024**2}

    def pipeline():
        return data.range(2).map(_graph_source, fn_kwargs={'trace': str(trace)}).write(spec, mode='merge').map(
            _graph_after_write, fn_kwargs={'target': spec.uri, 'version': base.version})

    def fail_after_publish(where, commit_id):
        fact = run.journal.execution_commit(commit_id)
        if where == 'after_sink_commit_before_receipt' and fact['action_id'] != 'action-1':
            marker, = (run.directory / 'materializations').glob(f'*/lance/{commit_id}.receipt.json')
            if fault == 'marker_missing':
                marker.unlink()
            raise RuntimeError('fault after native CAS')

    if fault:
        with pytest.raises(RuntimeError, match='fault after native CAS'), RunContext.start(
                tmp_path / 'run', limits=limits) as run, _local_execution(
                    workers=2, worker_mode='thread', memory_bytes=limits['memory_bytes']):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(commit, 'fault_point', fail_after_publish)
                pipeline().take_all(max_rows=2, max_bytes=65536)
        context = RunContext.resume(ref)
        assert lance.dataset(spec.uri).version == base.version + 1
    else:
        context = RunContext.start(tmp_path / 'run', limits=limits)
    if fault == 'marker_missing':
        with pytest.raises(DataflowError) as failure, context as run, _local_execution(
                workers=2, worker_mode='thread', memory_bytes=limits['memory_bytes']):
            pipeline().take_all(max_rows=2, max_bytes=65536)
        assert failure.value.code == 'UNKNOWN_EFFECT'
        assert trace.read_text().splitlines() == ['0', '1']
        assert lance.dataset(spec.uri).version == base.version + 1
        with run.journal._connection() as db:
            scope, = db.execute('SELECT scope_id FROM runtime_commit_scopes').fetchall()
        original = run.journal.latest_execution_commit(scope[0])
        assert original['status'] == 'prepared' and original['receipts'] == {}
        prepared = original['prepared']['sinks']['lance']['schema_merge']
        assert all((run.directory / reference['path']).is_file() for reference in prepared['artifacts'])
        return
    with context as run, _local_execution(workers=2, worker_mode='thread', memory_bytes=limits['memory_bytes']):
        graph = pipeline()
        assert lance.dataset(spec.uri).version == base.version + int(fault is not None)
        assert graph.take_all(max_rows=2, max_bytes=65536) == [{'seen': 3}, {'seen': 4}]
        with run.journal._connection() as db:
            scope, = db.execute('SELECT scope_id FROM runtime_commit_scopes').fetchall()
        result = run.journal.latest_execution_commit(scope[0])
        assert result['status'] == 'acked'
        assert result['receipts']['lance']['data']['committed_version'] == base.version + 1
        prepared = result['prepared']['sinks']['lance']['schema_merge']
        with run.journal._connection() as db:
            for reference in prepared['artifacts']:
                protected, size = db.execute('SELECT protected,bytes FROM runtime_artifacts WHERE path=?',
                                              (reference['path'],)).fetchone()
                assert protected and size == (run.directory / reference['path']).stat().st_size
        assert not any((run.directory / 'scratch').glob('native-preparation-*'))
    assert trace.read_text().splitlines() == ['0', '1']
    actual = lance.dataset(spec.uri)
    assert actual.version == base.version + 1
    assert actual.to_table(columns=['id', 'added'], filter='id >= 3').to_pylist() == [
        {'id': i, 'added': 'value' if i in (3, 4) else None} for i in (3, 4, 6, 7)]
