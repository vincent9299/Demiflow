"""Passive target admission through the original whole-write driver."""
from _publication_consumer_fixtures import consume_lance, consume_target, write_facts
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from dataclasses import replace
import json
from pathlib import Path

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.data.datasink import Datasink
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
from demiflow.execution.outputs.file_sink import FileWriteTarget
from demiflow.execution.outputs.lance_sink import LanceSink
from demiflow.execution.outputs.sinks import describe_target
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.lance.model import LanceWriteSpec


def forbidden(*args, **kwargs):
    pytest.fail('passive admission started the source or destination')


def test_describe_target_is_passive_and_does_not_trust_callback_flags(tmp_path, monkeypatch):
    table = str(tmp_path / 'unopened.lance')
    ordinary = LanceWriteSpec(table, mode='append')
    merge = LanceWriteSpec(table, mode='merge', on=('id',))
    file = FileWriteTarget.from_arguments({'format': 'json', 'path': str(tmp_path / 'unopened.json')})

    class Formal(Datasink):
        commit_lookup = 'supported'
        controlled_attempts = True
        recovery_identity = prepare = inspect = commit = abort = forbidden

    class Callback(Datasink):
        controlled_attempts = True
        commit_lookup = 'supported'
        write = recovery_identity = forbidden

    monkeypatch.setattr(Path, 'is_symlink', forbidden)
    monkeypatch.setattr(LanceSink, '__init__', forbidden)
    assert describe_target(ordinary, mode='append', commit_scope='whole') == {
        'modes': ('create', 'append', 'overwrite', 'merge'), 'scopes': ('whole', 'batch'),
        'commit_lookup': 'supported', 'durable_prepare': True, 'output_ref': True,
        'controlled_attempts': False,
    }
    assert describe_target(merge, mode='merge', commit_scope='whole')['commit_lookup'] == 'limited'
    capabilities = describe_target(file, mode='overwrite', commit_scope='whole')
    assert capabilities['commit_lookup'] == 'supported' and not capabilities['output_ref']
    capabilities = describe_target(Formal(), mode='write', commit_scope='whole')
    assert capabilities['commit_lookup'] == 'limited' and not capabilities['controlled_attempts']
    assert not capabilities['durable_prepare']
    callback = describe_target(Callback(), mode='write', commit_scope='whole')
    assert callback['commit_lookup'] == 'none' and not callback['controlled_attempts']
    assert not callback['durable_prepare']


@pytest.mark.parametrize('bad_options,exception,error', [
    ({'commit_scope': 'chunk'}, ValueError, 'commit_scope'),
    ({'mode': 'insert'}, ValueError, 'mode'),
    ({'request_policy': 'quota'}, DataflowError, 'actual request attempts'),
])
def test_real_lance_entry_refuses_unimplemented_contract_before_opening_source(tmp_path, monkeypatch,
                                                                            bad_options, exception, error):
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'snapshot_source', forbidden)
    monkeypatch.setattr(LanceSink, '__init__', forbidden)
    target = tmp_path / 'untouched.lance'
    with pytest.raises(exception, match=error) as caught, RunContext.start(tmp_path/'run'):
        options = {'mode':'create', **bad_options}
        data.range(2).write(LanceWriteSpec(str(target),mode='create'), **options).run()
    if exception is DataflowError:
        assert caught.value.code == 'UNSUPPORTED_CAPABILITY'
    assert not target.exists()


def test_json_contract_rejected_before_source_snapshot(tmp_path, monkeypatch):
    from demiflow.execution.action_driver import dataflow

    target = tmp_path / 'untouched.json'
    monkeypatch.setattr(dataflow, 'snapshot_source', forbidden)
    with pytest.raises(DataflowError, match='lines=True'):
        consume_target(data.range(2), FileWriteTarget.from_arguments({'format': 'json', 'path': str(target), 'options': {'lines': False}}), mode='overwrite')
    assert not target.exists()


def test_existing_whole_writes_preserve_file_and_lance_publication(tmp_path):
    target = str(tmp_path / 'output.lance')
    output = tmp_path / 'output.json'
    schema = pa.schema([('id', pa.int64())])
    with _local_execution(workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        one = data.from_items([{'id': 1}])
        two = data.from_items([{'id': 2}])
        created = consume_lance(one, LanceWriteSpec(target, mode='create', schema=schema))
        appended = consume_lance(two, LanceWriteSpec(target, mode='append', expected_version=created.committed_version, schema=schema))
        overwritten = consume_lance(two, LanceWriteSpec(target, mode='overwrite', expected_version=appended.committed_version, schema=schema))
        consume_target(one, FileWriteTarget.from_arguments({'format': 'json', 'path': str(output)}), mode='overwrite')
        consume_target(two, FileWriteTarget.from_arguments({'format': 'json', 'path': str(output)}), mode='overwrite')
    assert [created.committed_version, appended.committed_version, overwritten.committed_version] == [1, 2, 3]
    assert lance.dataset(target, version=2).to_table()['id'].to_pylist() == [1, 2]
    assert lance.dataset(target, version=3).to_table()['id'].to_pylist() == [2]
    assert [json.loads(line) for line in output.read_text().splitlines()] == [{'id': 2}]


def test_merge_without_original_marker_is_unknown_and_never_reissued(tmp_path, monkeypatch):
    uri = str(tmp_path / 'output.lance')
    lance.write_dataset(pa.table({'id': [1], 'value': [10]}), uri)
    original = LanceSink.commit
    commits = []

    def drop_receipt(sink, prepared, context, **kwargs):
        receipt = original(sink, prepared, context, **kwargs)
        assert sink.spec.mode == 'merge'
        commits.append(context.commit_id)
        sink._marker(context).unlink()
        return receipt

    def execute():
        consume_lance(data.from_items([{'id': 1, 'value': 99}]), LanceWriteSpec(uri, mode='merge', on='id'))

    monkeypatch.setattr(LanceSink, 'commit', drop_receipt)
    with pytest.raises(DataflowError) as first:
        with RunContext.start(tmp_path / 'run') as run, _local_execution(
                workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
            reference = run.ref
            execute()
    assert first.value.code == 'UNKNOWN_EFFECT'
    with pytest.raises(DataflowError) as second:
        with RunContext.resume(reference) as run, _local_execution(
                workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
            execute()
    assert second.value.code == 'UNKNOWN_EFFECT'
    assert len(commits) == 1
    facts = write_facts(run.journal)
    assert facts[-1]['commit_id'] == commits[0] and facts[-1]['status'] == 'prepared'
    assert not facts[-1]['receipts']
    assert lance.dataset(uri).version == 2
    assert lance.dataset(uri).to_table().to_pylist() == [{'id': 1, 'value': 99}]
