"""Common whole writes fix their target before input and preserve original CAS."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from pathlib import Path

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.errors import LanceWriteConflict
from demiflow.execution.checkpoint import commit
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.lance.model import LanceWriteSpec


def mark(row, *, trace):
    with open(trace, 'a') as stream:
        stream.write(str(row['id']) + '\n')
    return row


@pytest.mark.parametrize('mode', ['create', 'append', 'overwrite'])
def test_lance_whole_write_publishes_once_before_downstream(tmp_path, mode):
    uri = str(tmp_path / 'target.lance')
    if mode != 'create':
        lance.write_dataset(pa.table({'id': [99]}), uri)
    target = LanceWriteSpec(uri, mode=mode, schema=pa.schema([('id', pa.int64())]))
    def check(row):
        visible = lance.dataset(uri).to_table()['id'].to_pylist()
        assert visible == ([99] if mode == 'append' else []) + list(range(4))
        return row
    with RunContext.start(tmp_path / 'run') as run, _local_execution(workers=3, worker_mode='thread'):
        graph = data.range(4).write(target, mode=mode)
        assert graph.map(check).take_all(max_rows=4, max_bytes=65536) == [{'id': i} for i in range(4)]
        with run.journal._connection() as connection:
            scopes = connection.execute('SELECT scope_id FROM runtime_commit_scopes').fetchall()
        assert len(scopes) == 1
        fact = run.journal.latest_execution_commit(scopes[0][0])
        assert fact['status'] == 'acked'
        assert fact['receipts']['lance']['data']['input_rows'] == 4
    assert lance.dataset(uri).version == (1 if mode == 'create' else 2)


@pytest.mark.parametrize('kind', ['file', 'lance'])
def test_create_existing_target_rejects_before_business_input(tmp_path, kind):
    path, trace = tmp_path / 'target', tmp_path / 'calls'
    if kind == 'file':
        path.write_text('original\n')
        target = data.FileWriteTarget('json', str(path))
    else:
        lance.write_dataset(pa.table({'id': [99]}), str(path))
        target = LanceWriteSpec(str(path), mode='create')
    with pytest.raises((DataflowError, LanceWriteConflict)), RunContext.start(tmp_path / 'run'), \
            _local_execution(workers=3, worker_mode='thread'):
        data.range(4).map(mark, fn_kwargs={'trace': str(trace)}).write(target, mode='create').take(1)
    assert not trace.exists()
    if kind == 'file':
        assert path.read_text() == 'original\n'
    else:
        assert lance.dataset(str(path)).version == 1


def test_create_file_and_two_whole_targets_preserve_input(tmp_path):
    first, second = tmp_path / 'one.jsonl', tmp_path / 'two.jsonl'
    with RunContext.start(tmp_path / 'run'), _local_execution(workers=3, worker_mode='thread'):
        graph = data.range(3).write(data.FileWriteTarget('json', str(first)), mode='create')
        graph = graph.write(data.FileWriteTarget('json', str(second)), mode='create')
        assert graph.take_all(max_rows=3, max_bytes=65536) == [{'id': i} for i in range(3)]
    assert first.read_bytes() == second.read_bytes() and first.read_bytes()


@pytest.mark.parametrize('kind', ['file', 'lance'])
def test_target_changed_after_admission_is_not_adopted(tmp_path, kind):
    path = tmp_path / 'target'
    if kind == 'file':
        path.write_text('{"id":99}\n')
        target = data.FileWriteTarget('json', str(path))
    else:
        lance.write_dataset(pa.table({'id': [99]}), str(path))
        target = LanceWriteSpec(str(path), mode='overwrite')
    def foreign_publish(row):
        if row['id'] == 0:
            if kind == 'file':
                path.write_text('{"id":77}\n')
            else:
                lance.write_dataset(pa.table({'id': [77]}), str(path), mode='overwrite')
        return row
    with pytest.raises((DataflowError, LanceWriteConflict, UnresolvedCommit), match='changed|baseline'), RunContext.start(tmp_path / 'run'), \
            _local_execution(workers=3, worker_mode='thread'):
        data.range(3).map(foreign_publish).write(target, mode='overwrite').take(1)
    if kind == 'file':
        assert path.read_text() == '{"id":77}\n'
    else:
        assert lance.dataset(str(path)).to_table()['id'].to_pylist() == [77]


def test_lance_whole_lost_receipt_recovers_without_repeating_input_or_commit(tmp_path, monkeypatch):
    from demiflow.execution.outputs.lance_sink import LanceSink
    path, trace = tmp_path / 'target.lance', tmp_path / 'calls'
    target = LanceWriteSpec(str(path), mode='create', schema=pa.schema([('id', pa.int64())]))
    commits = []
    original = LanceSink.commit
    def counted(sink, prepared, context):
        commits.append(context.commit_id)
        return original(sink, prepared, context)
    monkeypatch.setattr(LanceSink, 'commit', counted)
    def execute():
        return data.range(4).map(mark, fn_kwargs={'trace': str(trace)}).write(
            target, mode='create').take_all(max_rows=4, max_bytes=65536)
    with pytest.raises(RuntimeError, match='lost receipt'), RunContext.start(tmp_path / 'run') as run, \
            _local_execution(workers=3, worker_mode='thread'):
        reference = run.ref
        def fault(where, commit_id):
            fact = run.journal.execution_commit(commit_id)
            if where == 'after_sink_commit_before_receipt' and fact['action_id'] != 'action-1':
                raise RuntimeError('lost receipt')
        with monkeypatch.context() as patch:
            patch.setattr(commit, 'fault_point', fault)
            execute()
    assert len(commits) == 1 and lance.dataset(str(path)).version == 1
    with RunContext.resume(reference), _local_execution(workers=3, worker_mode='thread'):
        assert execute() == [{'id': i} for i in range(4)]
    assert len(commits) == 1 and trace.read_text().splitlines() == list('0123')
    assert lance.dataset(str(path)).version == 1
