"""The public graph write through finite handoff, native scope, and downstream."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import json
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution.checkpoint import commit
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.file_sink import FileSink
from demiflow.execution.pipeline.run_context import RunContext


def _read(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines()]


def _mark(row, *, trace):
    with open(trace, 'a') as stream:
        stream.write(str(row['id']) + '\n')
    return row


def _after_write(row, *, path, total):
    assert _read(path) == [{'id': i} for i in range(total)]
    return {'seen': row['id']}


def _plan(path, trace, *, count=4):
    rows = data.range(count).map(_mark, fn_kwargs={'trace': str(trace)})
    return rows.write(data.FileWriteTarget('json', str(path)), mode='overwrite')


def _scoped_commits(run):
    with run.journal._connection() as db:
        scope_ids = [row[0] for row in db.execute(
            'SELECT scope_id FROM runtime_commit_scopes WHERE parent_action_id=?', ('action-1',))]
    return [run.journal.latest_execution_commit(scope_id) for scope_id in scope_ids]


def test_write_is_lazy_and_original_rows_follow_whole_commit(tmp_path):
    target, trace = tmp_path / 'rows.jsonl', tmp_path / 'trace'
    with RunContext.start(tmp_path / 'run') as run, _local_execution(
            workers=3, worker_mode='thread', temp_directory=str(tmp_path)):
        written = _plan(target, trace)
        assert not target.exists() and not trace.exists()
        assert run.journal.execution_action('action-1') is None
        actual = written.map(_after_write, fn_kwargs={'path': str(target), 'total': 4}).take_all(
            max_rows=4, max_bytes=65536)
        assert actual == [{'seen': i} for i in range(4)]
        assert _read(target) == [{'id': i} for i in range(4)]
        assert trace.read_text().splitlines() == list('0123')
        assert run.position == 1
        scoped, = _scoped_commits(run)
        assert scoped['status'] == 'acked'
        assert scoped['receipts']['file']['data']['rows'] == 4
        cuts = run.journal.execution_commits('action-1')
        assert len(cuts) >= 2 and all(fact['status'] == 'acked' for fact in cuts)
        assert all('file' not in fact['receipts'] for fact in cuts)


def test_process_worker_uses_the_same_whole_write_and_downstream_path(tmp_path, monkeypatch):
    from demiflow.execution.outputs.write_operator import GraphWriteService

    seen = []
    request = GraphWriteService.request

    def observe(service, command, record, *, lease, work_id, partition_id):
        assert work_id and partition_id == record['partition']
        with pytest.raises(DataflowError, match='authenticated work partition'):
            request(service, command, record, lease=lease, work_id=work_id, partition_id='another-work')
        seen.append((work_id, partition_id))
        return request(service, command, record, lease=lease, work_id=work_id, partition_id=partition_id)

    monkeypatch.setattr(GraphWriteService, 'request', observe)
    target = tmp_path / 'rows.jsonl'
    target.write_text('{"old":1}\n')
    with RunContext.start(tmp_path / 'run') as run, _local_execution(
            workers=3, worker_mode='process', temp_directory=str(tmp_path)):
        rows = data.range(4).write(data.FileWriteTarget('json', str(target)), mode='overwrite')
        assert _read(target) == [{'old': 1}]
        assert rows.rename_columns({'id': 'seen'}).take_all(max_rows=4, max_bytes=65536) == [
            {'seen': i} for i in range(4)]
        assert _read(target) == [{'old': None, 'id': i} for i in range(4)]
        scope, = _scoped_commits(run)
        assert scope['status'] == 'acked' and run.position == 1
    assert len(seen) == 1


@pytest.mark.parametrize('preview', [0, 1])
def test_take_limits_public_rows_after_the_entire_write(tmp_path, preview):
    target, trace = tmp_path / 'rows.jsonl', tmp_path / 'trace'
    with RunContext.start(tmp_path / 'run'), _local_execution(
            workers=3, worker_mode='thread', temp_directory=str(tmp_path)):
        written = _plan(target, trace)
        output = written if preview else written.map(lambda row: 1 / 0)
        assert output.take(preview) == [{'id': 0}] * preview
        assert _read(target) == [{'id': i} for i in range(4)]


def test_empty_graph_end_of_input_writes_empty_file(tmp_path):
    target, trace = tmp_path / 'rows.jsonl', tmp_path / 'trace'
    with RunContext.start(tmp_path / 'run') as run, _local_execution(
            workers=2, worker_mode='thread', temp_directory=str(tmp_path)):
        assert _plan(target, trace, count=0).take_all(max_rows=0, max_bytes=65536) == []
        assert target.read_bytes() == b''
        scoped, = _scoped_commits(run)
        assert scoped['receipts']['file']['data']['rows'] == 0


@pytest.mark.parametrize('options', [
    {'mode': 'append'}, {'mode': 'overwrite', 'commit_scope': 'batch'},
    {'mode': 'overwrite', 'request_policy': 'unsupported'},
])
def test_unsupported_target_contract_rejects_before_source_and_file_prepare(tmp_path, monkeypatch, options):
    from demiflow.execution.action_driver import dataflow

    def forbidden(*args, **kwargs):
        pytest.fail('unsupported write entered effectful preparation')

    monkeypatch.setattr(FileSink, '__init__', forbidden)
    monkeypatch.setattr(dataflow, 'snapshot_source', forbidden)
    target, trace = tmp_path / 'rows.jsonl', tmp_path / 'trace'
    with pytest.raises(DataflowError) as error, RunContext.start(tmp_path / 'run'), _local_execution(
            workers=2, worker_mode='thread', temp_directory=str(tmp_path)):
        data.range(4).map(_mark, fn_kwargs={'trace': str(trace)}).write(
            data.FileWriteTarget('json', str(target)), **options).take(1)
    assert error.value.code == 'UNSUPPORTED_CAPABILITY'
    assert not target.exists() and not trace.exists()


def test_passive_graph_declaration_never_invokes_unsupported_target_hooks():
    class UnrecognizedTarget:
        def recovery_identity(self):
            pytest.fail('an unrecognized target ran a declaration hook')

    with pytest.raises(DataflowError) as error:
        data.range(1).write(UnrecognizedTarget(), mode='overwrite')
    assert error.value.code == 'UNSUPPORTED_CAPABILITY'


@pytest.mark.parametrize('fault', ['after_prepared', 'after_sink_commit_before_receipt', 'after_acked'])
def test_publication_recovery_reuses_the_original_finite_input_and_file(tmp_path, monkeypatch, fault):
    target, trace = tmp_path / 'rows.jsonl', tmp_path / 'trace'
    calls = []
    original = FileSink.commit

    def counted(sink, prepared, context):
        calls.append(context.commit_id)
        return original(sink, prepared, context)

    monkeypatch.setattr(FileSink, 'commit', counted)
    with pytest.raises(RuntimeError, match='injected graph write fault'), RunContext.start(
            tmp_path / 'run') as run, _local_execution(
                workers=3, worker_mode='thread', temp_directory=str(tmp_path)):
        run_ref = run.ref

        def fail_at(where, commit_id):
            fact = run.journal.execution_commit(commit_id)
            if where == fault and fact is not None and fact['action_id'] != 'action-1':
                raise RuntimeError('injected graph write fault')

        with monkeypatch.context() as patch:
            patch.setattr(commit, 'fault_point', fail_at)
            _plan(target, trace).map(_after_write, fn_kwargs={'path': str(target), 'total': 4}).take_all(
                max_rows=4, max_bytes=65536)

    assert trace.read_text().splitlines() == list('0123')
    if fault == 'after_prepared':
        assert not target.exists() and calls == []
    else:
        assert target.exists() and len(calls) == 1
        original_inode = target.stat().st_ino

    with RunContext.resume(run_ref) as run, _local_execution(
            workers=3, worker_mode='thread', temp_directory=str(tmp_path)):
        actual = _plan(target, trace).map(_after_write, fn_kwargs={'path': str(target), 'total': 4}).take_all(
            max_rows=4, max_bytes=65536)
        assert actual == [{'seen': i} for i in range(4)]
        assert trace.read_text().splitlines() == list('0123')
        assert len(calls) == 1
        if fault != 'after_prepared':
            assert target.stat().st_ino == original_inode
        scoped, = _scoped_commits(run)
        assert scoped['status'] == 'acked' and scoped['commit_id'] == calls[0]


def test_an_incomplete_source_cannot_submit_a_whole_write(tmp_path, monkeypatch):
    target = tmp_path / 'rows.jsonl'
    monkeypatch.setattr(FileSink, '__init__',
                        lambda *args, **kwargs: pytest.fail('write prepared without true source EOI'))

    def fail_before_eoi(row):
        if row['id'] == 2:
            raise RuntimeError('incomplete upstream')
        return row

    with pytest.raises(RuntimeError, match='incomplete upstream'), RunContext.start(
            tmp_path / 'run'), _local_execution(
                workers=3, worker_mode='thread', temp_directory=str(tmp_path)):
        data.range(4).map(fail_before_eoi).write(
            data.FileWriteTarget('json', str(target)), mode='overwrite').take(1)
    assert not target.exists()


def test_lost_original_file_evidence_prevents_repeat_or_downstream_output(tmp_path, monkeypatch):
    target, trace = tmp_path / 'rows.jsonl', tmp_path / 'trace'
    calls = []
    original = FileSink.commit

    def counted(sink, prepared, context):
        calls.append(context.commit_id)
        return original(sink, prepared, context)

    monkeypatch.setattr(FileSink, 'commit', counted)
    with pytest.raises(RuntimeError, match='fault after original file published'), RunContext.start(
            tmp_path / 'run') as run, _local_execution(
                workers=3, worker_mode='thread', temp_directory=str(tmp_path)):
        run_ref = run.ref

        def fail_after_publish(where, commit_id):
            fact = run.journal.execution_commit(commit_id)
            if where == 'after_sink_commit_before_receipt' and fact['action_id'] != 'action-1':
                raise RuntimeError('fault after original file published')

        with monkeypatch.context() as patch:
            patch.setattr(commit, 'fault_point', fail_after_publish)
            _plan(target, trace).take_all(max_rows=4, max_bytes=65536)

    other = target.with_name('another-publication')
    other.write_text('{}\n')
    other.replace(target)
    with pytest.raises(DataflowError) as failure, RunContext.resume(run_ref) as run, _local_execution(
            workers=3, worker_mode='thread', temp_directory=str(tmp_path)):
        _plan(target, trace).take_all(max_rows=4, max_bytes=65536)
    assert failure.value.code == 'UNKNOWN_EFFECT'
    assert target.read_text() == '{}\n'
    assert trace.read_text().splitlines() == list('0123')
    assert len(calls) == 1
