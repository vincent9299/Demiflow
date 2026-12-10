"""Professional writes lower to the original lazy WriteOp and recovery authority."""
from pathlib import Path
import json

import pyarrow as pa
import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig, report_run
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.lance import LanceWriteSpec
from test_dataset_run_entry import independent
from test_graph_custom_write import Callback, FourMethod
from test_operator_checkpoint_execution import operator_store_capability


SCHEMA = pa.schema([('id', pa.int64())])
NAMES = ('write_lance', 'write_parquet', 'write_json', 'write_csv', 'write_datasink')


def test_professional_declarations_are_passive_and_equal_generic_writes(tmp_path, monkeypatch):
    rows = data.range(3)
    def forbidden(*args, **kwargs):
        raise AssertionError('A write declaration started execution or invoked its selector')
    monkeypatch.setattr(RunContext, 'start', forbidden)
    monkeypatch.setattr(rows._executor, 'execute', forbidden)
    target = LanceWriteSpec(str(tmp_path/'table'), mode='create', schema=SCHEMA, commit_scope='batch')
    pairs = [(rows.write_lance(target.uri, mode='create', schema=SCHEMA, commit_scope='batch',
                              when=forbidden, output_ref='saved'),
              rows.write(target, mode='create', when=forbidden, output_ref='saved'))]
    for kind in ('parquet', 'json', 'csv'):
        path = str(tmp_path/('rows.'+kind))
        options = {'compression': 'zstd'} if kind == 'parquet' else {'lines': True} if kind == 'json' else {}
        pairs.append((getattr(rows, 'write_'+kind)(path, when=forbidden, **options),
            rows.write(data.FileWriteTarget(kind, path, tuple(options.items())), mode='overwrite', when=forbidden)))
    sink = FourMethod(tmp_path/'custom')
    pairs.append((rows.write_datasink(sink, when=forbidden), rows.write(sink, mode='append', when=forbidden)))
    for professional, generic in pairs:
        assert professional._source is rows._source
        assert professional._executor is rows._executor
        assert professional._plan == generic._plan
        assert type(professional._plan.operations[-1]).__name__ == 'WriteOp'
    for name in NAMES:
        semantic = getattr(data.Dataset, name).__demiflow_flow__
        assert semantic['kind'] == 'write' and semantic['execution'] == 'lazy'
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('mode,scope', [('create', 'whole'), ('append', 'batch'), ('overwrite', 'whole'), ('merge', 'whole')])
def test_lance_options_keep_original_target_and_matching_semantics(tmp_path, mode, scope):
    options = dict(mode=mode, schema=SCHEMA, commit_scope=scope,
        expected_version=None if mode == 'create' else 3,
        storage_options={'region': 'fixture'})
    if mode == 'merge':
        options.update(on='id', update_columns=['value'], when_not_matched='ignore')
    path = str(tmp_path/'table')
    rows = data.range(1)
    professional = rows.write_lance(path, **options)
    target = LanceWriteSpec(path, **options)
    generic = rows.write(target, mode=mode, on=target.on if mode == 'merge' else None,
        when_not_matched=target.when_not_matched or 'error')
    assert professional._plan == generic._plan
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('name,options', [
    ('write_lance', {'return_receipt': True}),
    ('write_lance', {'mode': 'merge', 'on': 'id', 'commit_scope': 'batch'}),
    ('write_json', {'lines': False}), ('write_csv', {'delimiter': '|'}),
    ('write_parquet', {'filesystem': object()}), ('write_json', {'mode': 'append'}),
    ('write_datasink', {}),
])
def test_unsupported_professional_options_do_not_execute(tmp_path, name, options):
    with pytest.raises((TypeError, ValueError, DataflowError)):
        getattr(data.range(1), name)(str(tmp_path/'absent'), **options)
    assert not list(tmp_path.iterdir())


def declared(kind, target, *, callback=False):
    rows = data.range(3)
    if kind in ('lance', 'lance_batch'):
        return rows.write_lance(str(target), mode='create', schema=SCHEMA,
            commit_scope='batch' if kind == 'lance_batch' else 'whole')
    if kind == 'datasink':
        return rows.write_datasink((Callback if callback else FourMethod)(target))
    return getattr(rows, 'write_'+kind)(str(target), mode='create')


def persisted(kind, target, *, callback=False):
    if kind in ('lance', 'lance_batch'):
        import lance
        table = lance.dataset(str(target))
        assert table.version == (3 if kind == 'lance_batch' else 1)
        return table.to_table().to_pylist()
    if kind == 'parquet':
        import pyarrow.parquet as pq
        return pq.read_table(target).to_pylist()
    if kind == 'csv':
        import pyarrow.csv as csv
        return csv.read_csv(target).to_pylist()
    if kind == 'json' or callback:
        return [json.loads(line) for line in target.read_text().splitlines()]
    return json.loads(target.read_text())


@pytest.mark.parametrize('kind', ['lance', 'lance_batch', 'parquet', 'json', 'csv', 'datasink'])
def test_process_professional_write_uses_one_run_and_original_receipt(tmp_path, independent, kind, execution=None):
    target = tmp_path/('output.'+kind)
    flow = declared(kind, target)
    assert not target.exists()
    result = flow.run(directory=tmp_path/'run',
        execution=execution or ExecutionConfig(workers=1, partitions=1, worker_mode='process', batch_rows=1))
    assert result.committed_output_rows == 3 and result.action_id == 'action-1'
    receipt, = result.write_receipts.values()
    assert receipt['status'] == 'committed'
    assert persisted(kind, target) == [{'id': i} for i in range(3)]
    journal = RunJournal(result.run_ref.directory)
    assert journal.execution_action('action-2') is None
    assert journal.execution_commit(receipt['commit_id'])['status'] == 'acked'
    report = report_run(result)
    assert report['native_facts']['identity']['run_id'] == result.run_ref.run_id
    assert report['state']['status'] == 'succeeded'


@pytest.mark.parametrize('kind', ['lance', 'parquet', 'datasink'])
def test_public_resume_reconciles_original_publication_once(tmp_path, monkeypatch, independent, kind, execution=None):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint import commit
    from demiflow.execution.outputs.file_sink import FileSink
    from demiflow.execution.outputs.lance_sink import LanceSink
    target, directory = tmp_path/('output.'+kind), tmp_path/'run'
    interrupted = []
    published = []
    sink_type = LanceSink if kind == 'lance' else FileSink if kind == 'parquet' else FourMethod
    publish = sink_type.commit
    def counted(*args, **kwargs):
        receipt = publish(*args, **kwargs)
        published.append(receipt)
        return receipt
    if kind != 'datasink':
        monkeypatch.setattr(sink_type, 'commit', counted)
    def fault(point, commit_id):
        if point != 'after_sink_commit_before_receipt' or interrupted:
            return
        fact = RunJournal(directory).execution_commit(commit_id)
        if fact is not None and fact['action_id'] != 'action-1':
            interrupted.append(commit_id)
            raise RuntimeError('lost original write receipt')
    monkeypatch.setattr(commit, 'fault_point', fault)
    with pytest.raises(Exception, match='lost original write receipt') as caught:
        declared(kind, target).run(directory=directory,
            execution=execution or ExecutionConfig(workers=1, partitions=1, worker_mode='process'))
    reference = caught.value.run_ref
    assert interrupted and persisted(kind, target) == [{'id': i} for i in range(3)]
    monkeypatch.setattr(commit, 'fault_point', lambda *args: None)
    def forbidden(*args, **kwargs):
        raise AssertionError('Write recovery recompiled the original plan')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    result = declared(kind, target).run(resume=reference)
    assert result.run_ref == reference and result.action_id == 'action-1'
    receipt, = result.write_receipts.values()
    assert receipt['commit_id'] == interrupted[0]
    assert persisted(kind, target) == [{'id': i} for i in range(3)]
    assert RunJournal(directory).execution_status()['attempt'] == 2
    if kind == 'datasink':
        # The custom target is sealed and reconstructed; observe its durable
        # fixture events rather than a patch on the caller's class object.
        assert Path(str(target)+'.events').read_text().splitlines().count('commit') == 1
    else:
        assert len(published) == 1


def test_plain_callback_unknown_effect_is_not_republished(tmp_path, monkeypatch, independent):
    from demiflow.execution.checkpoint import commit
    target, directory = tmp_path/'rows', tmp_path/'run'
    def fault(point, commit_id):
        if point == 'after_sink_commit_before_receipt' and target.exists():
            raise RuntimeError('lost callback result')
    monkeypatch.setattr(commit, 'fault_point', fault)
    with pytest.raises(Exception, match='lost callback result') as caught:
        declared('datasink', target, callback=True).run(directory=directory,
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread'))
    monkeypatch.setattr(commit, 'fault_point', lambda *args: None)
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        declared('datasink', target, callback=True).run(resume=caught.value.run_ref)
    assert persisted('datasink', target, callback=True) == [{'id': i} for i in range(3)]
    assert Path(str(target)+'.events').read_text().splitlines().count('write') == 1


@pytest.mark.parametrize('kind', ['csv', 'parquet'])
def test_empty_unknown_professional_write_keeps_schema_unknown(tmp_path, independent, kind):
    from test_graph_write_empty_schema import forbidden
    target = tmp_path/('empty.'+kind)
    rows = data.range(0).map(forbidden)
    written = getattr(rows, 'write_'+kind)(str(target), mode='create')
    assert written.schema() is None
    result = written.run(directory=tmp_path/'run',
        execution=ExecutionConfig(workers=2, worker_mode='thread'))
    assert result.committed_output_rows == 0
    if kind == 'parquet':
        import pyarrow.parquet as pq
        table = pq.read_table(target)
        assert table.num_rows == table.num_columns == 0
    else:
        assert target.read_bytes() == b'\r\n'  # Original CSV encoding of an empty header.
