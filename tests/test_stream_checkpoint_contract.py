"""Historical checkpoint guarantees on the original managed run protocol."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import json
from pathlib import Path

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.lance.model import LanceWriteSpec
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, RunRef
from demiflow.execution.contracts.dataflow_errors import DataflowError


def declared(tmp_path):
    schema = data.schema({'fields': [{'name': 'id', 'type': 'string', 'nullable': False}]})
    return schema, {'out': {'uri': str(tmp_path / 'out.lance'), 'schema': schema}}


def save(rows, outputs, schema, **options):
    source = data.from_items(rows) if rows else data.from_arrow(pa.Table.from_pylist([], schema=schema))
    declaration = outputs['out']
    target = LanceWriteSpec(str(declaration['uri']), schema=schema,
        mode=declaration.get('mode', 'create'), expected_version=declaration.get('expected_version'))
    with _local_execution(worker_mode='thread', batch_rows=1):
        return source.write(target, mode=target.mode, commit_scope='batch', **options).run()


def output_reference(result):
    receipt, = result.write_receipts.values()
    value = receipt['data']
    native = value.get('native')
    if native is not None:
        return {'uri': native['data']['uri'], 'version': native['data']['committed_version']}
    return dict(value['reference'])


def native_scopes(journal):
    with journal._connection() as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
            return []
        rows = db.execute('SELECT scope_id,declaration FROM runtime_commit_scopes ORDER BY rowid').fetchall()
    return [(key, json.loads(raw)) for key, raw in rows
            if json.loads(raw).get('schema') == 'demiflow.write.v1']


def interrupt_after_success(directory, execute, *, entry_identity=None):
    with pytest.raises(OSError, match='stop after original action receipt'):
        with RunContext.start(directory, entry_identity=entry_identity, execution=ExecutionConfig(batch_rows=1)) as run:
            reference = run.ref
            execute()
            raise OSError('stop after original action receipt')
    return reference


def test_empty_checkpoint_read_and_fixed_completed_read(tmp_path):
    schema, outputs = declared(tmp_path)
    # A typed empty native publication supplies an actual fixed read receipt.
    # There is no independently writable checkpoint descriptor.
    empty = output_reference(save([], outputs, schema))
    outputs['out'].update(mode='append', expected_version=empty['version'])
    assert data.read_lance(**empty).take_all(max_rows=1_000_000, max_bytes=1024**3) == []
    first = output_reference(save([{'id': 'a'}], outputs, schema))
    outputs['out']['expected_version'] = first['version']
    fixed = data.read_lance(**first)
    assert fixed.take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'id': 'a'}]
    second = output_reference(save([{'id': 'b'}], outputs, schema))
    assert fixed.take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'id': 'a'}]
    assert data.read_lance(**empty).count().take_all(max_rows=1,max_bytes=65536) == [{'count':0}]
    assert data.read_lance(**second).count().take_all(max_rows=1,max_bytes=65536) == [{'count':2}]


def test_checkpoint_empty_stream_really_commits_schema(tmp_path):
    schema, outputs = declared(tmp_path)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(batch_rows=1)) as run:
        ref = output_reference(save([], outputs, schema))
    assert ref['version'] == 1 and lance.dataset(**ref).count_rows() == 0
    assert lance.dataset(**ref).schema.equals(schema, check_metadata=True)
    facts = [f for key, _ in native_scopes(run.journal) for f in run.journal.execution_commits(key)]
    assert facts and all(f['status'] == 'acked' for f in facts)
    assert any(receipt['data']['native']['data']['committed_version'] == ref['version']
               for fact in facts for receipt in fact['receipts'].values())


def test_checkpoint_rejects_redirect_before_opening_table(tmp_path, monkeypatch):
    _assert_redirect_rejected(tmp_path, monkeypatch, change='prepared')


@pytest.mark.parametrize('change', ['declared_reference', 'declared_spec'])
def test_native_scope_cannot_redirect_its_sealed_writer(tmp_path, monkeypatch, change):
    _assert_redirect_rejected(tmp_path, monkeypatch, change=change)


def _assert_redirect_rejected(tmp_path, monkeypatch, *, change):
    schema, outputs = declared(tmp_path)
    def execute():
        return save([{'id': 'a'}, {'id': 'b'}], outputs, schema)
    reference = interrupt_after_success(tmp_path / 'run', execute)
    journal = RunJournal(reference.directory)
    scopes = [(key, declaration) for key, declaration in native_scopes(journal)
              if (declaration['no_effect'] is None if change == 'declared_spec' else
                  declaration['no_effect'] is not None and declaration['reference'] is not None)]
    assert scopes
    key, declaration = scopes[0]
    fact = journal.execution_commits(key)[0]
    prepared = fact['prepared']
    foreign = tmp_path / 'foreign.lance'
    if change != 'declared_spec':
        prepared['sinks'][declaration['sink_id']]['reference'] = {'uri': str(foreign), 'version': 1}
    if change == 'declared_reference':
        declaration['reference'] = dict(prepared['sinks'][declaration['sink_id']]['reference'])
    elif change == 'declared_spec':
        declaration['target']['fields']['uri'] = str(foreign)
    with journal._transaction() as db:
        db.execute('UPDATE runtime_commits SET prepared=? WHERE commit_id=?',
                   (json.dumps(prepared), fact['commit_id']))
        db.execute('UPDATE runtime_commit_scopes SET declaration=? WHERE scope_id=?',
                   (json.dumps(declaration), key))
    opened = []
    from demiflow.lance import storage
    original = storage.open_lance_dataset
    def guarded(uri=None, *args, **kwargs):
        target = uri or kwargs.get('uri')
        if target == str(foreign):
            opened.append(target)
            pytest.fail('unowned URI was opened before native reference ownership validation')
        return original(uri, *args, **kwargs)
    monkeypatch.setattr(storage, 'open_lance_dataset', guarded)
    with pytest.raises(DataflowError, match='reference.*declaration|declared.*reference|sealed CAS chain|Prepared fixed write') as failure:
        with RunContext.resume(reference):
            execute()
    assert failure.value.code == 'CORRUPT_ARTIFACT'
    assert opened == [] and not foreign.exists()
    assert lance.dataset(outputs['out']['uri']).to_table().to_pylist() == [{'id': 'a'}, {'id': 'b'}]


def test_checkpoint_schema_change_and_symlink_are_rejected(tmp_path):
    schema, outputs = declared(tmp_path)
    def execute():
        return save([{'id': 'a'}], outputs, schema)
    reference = interrupt_after_success(tmp_path / 'run', execute)
    journal = RunJournal(reference.directory)
    original = journal.execution_commits('action-1')
    changed = pa.schema([('id', pa.int64())])
    with pytest.raises(RecoveryContractError, match='identity|schema|declaration'):
        with RunContext.resume(reference):
            save([{'id': 'a'}], outputs, changed)
    alias = tmp_path / 'alias-run'
    alias.symlink_to(Path(reference.directory), target_is_directory=True)
    with pytest.raises(RecoveryContractError, match='symlink|symbolic'):
        with RunContext.resume(RunRef(str(alias), reference.run_id)):
            execute()
    assert journal.execution_commits('action-1') == original
    assert lance.dataset(outputs['out']['uri']).to_table().to_pylist() == [{'id': 'a'}]


def test_declared_checkpoint_rejects_wrong_sink_before_write(tmp_path):
    schema, outputs = declared(tmp_path)
    def execute():
        return save([{'id': 'a'}], outputs, schema)
    reference = interrupt_after_success(tmp_path / 'run', execute)
    other = tmp_path / 'other.lance'
    original = lance.dataset(outputs['out']['uri']).version
    with pytest.raises(RecoveryContractError, match='identity|declaration|changed'):
        with RunContext.resume(reference):
            save([{'id': 'a'}], {'out': {'uri': str(other)}}, schema)
    assert not other.exists()
    assert lance.dataset(outputs['out']['uri']).version == original
    assert lance.dataset(outputs['out']['uri']).to_table().to_pylist() == [{'id': 'a'}]


def test_legacy_checkpoint_cannot_supply_declared_resource_read(tmp_path):
    from types import SimpleNamespace
    path = tmp_path / 'old.json'
    path.write_text(json.dumps({'format': 1, 'identity': 'historical', 'outputs': {}}))
    before = path.read_bytes()
    with pytest.raises(AttributeError, match='read_checkpoint'):
        data.read_checkpoint(SimpleNamespace(path=path, state=json.loads(before)), 'out')
    assert path.read_bytes() == before


@pytest.mark.parametrize('commit_number', [1, 2])
def test_recovery_after_table_commit_before_checkpoint_publish(tmp_path, monkeypatch, commit_number):
    from demiflow.execution.checkpoint import commit
    schema, outputs = declared(tmp_path)
    rows = [{'id': 'a'}, {'id': 'b'}]
    calls = []
    def execute():
        return save(rows, outputs, schema)
    def fault(name, commit_id):
        if name != 'after_sink_commit_before_receipt':
            return
        fact = run.journal.execution_commit(commit_id)
        if fact['action_id'] not in {key for key, _ in native_scopes(run.journal)}:
            return
        calls.append(commit_id)
        if len(calls) == commit_number:
            raise OSError('injected original native receipt interruption')
    with monkeypatch.context() as patch:
        patch.setattr(commit, 'fault_point', fault)
        with pytest.raises((OSError, DataflowError), match='injected original native receipt'):
            with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(batch_rows=1)) as run:
                reference = run.ref
                execute()
    assert len(calls) == commit_number
    assert lance.dataset(outputs['out']['uri']).count_rows() == commit_number
    before = run.journal.execution_commit(calls[-1])
    assert before['status'] == 'prepared' and before['receipts'] == {}
    with RunContext.resume(reference) as recovered:
        stats = execute()
    assert output_reference(stats)['version'] == 2
    assert data.read_lance(**output_reference(stats)).take_all(max_rows=1_000_000, max_bytes=1024**3) == rows
    assert recovered.journal.execution_commit(calls[-1])['status'] == 'acked'
    facts = [f for key, _ in native_scopes(recovered.journal) for f in recovered.journal.execution_commits(key)]
    assert all(f['status'] == 'acked' for f in facts)
    with recovered.journal._connection() as db:
        assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='output_rows'").fetchone()[0] == 2


def test_retired_hidden_key_index_options_cannot_enter_ordinary_write(tmp_path):
    schema, outputs = declared(tmp_path)
    target = LanceWriteSpec(outputs['out']['uri'], schema=schema, mode='create')
    # S-F02 removes hidden keyed deduplication and its private disk index.
    # Actual bounded publication refusal is retained in test_runtime_v3_stream_lance.
    with pytest.raises(TypeError, match='key|max_index_bytes'):
        data.from_items([{'id': 'a'}]).write(target, mode='create', key='id', max_index_bytes=8192)
    assert not Path(target.uri).exists()


@pytest.mark.parametrize('scope', ['batch', 'whole'])
def test_confirmed_write_reads_original_version_without_republishing_or_workers(tmp_path, monkeypatch, scope):
    from demiflow.execution.checkpoint.commit import CommitCoordinator
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.execution.action_driver.dataflow import DataflowExecution

    schema, outputs = declared(tmp_path)
    target = LanceWriteSpec(outputs['out']['uri'], mode='create', schema=schema)
    def execute():
        with _local_execution(workers=2, worker_mode='thread', batch_rows=1):
            return data.from_items([{'id': 'a'}, {'id': 'b'}]).write(target,
                mode='create', commit_scope=scope).run()
    reference = interrupt_after_success(tmp_path / 'run', execute)
    original = lance.dataset(target.uri).version
    # A later independent publication does not rewrite the historical reference.
    lance.write_dataset(pa.Table.from_pylist([{'id': 'later'}], schema=schema), target.uri, mode='append')
    before = RunJournal(reference.directory)
    facts = {key: before.execution_commits(key) for key, _ in native_scopes(before)}
    def forbidden(*args, **kwargs):
        pytest.fail('Confirmed write attempted execution or publication')
    # The bounded enumerator must not acquire a write guard for its index DDL.
    from demiflow.execution.journal.dataflow_stage_facts import stream_scopes
    declarations = native_scopes(before)
    node_ids = {declaration['node_id'] for _, declaration in declarations}
    from contextlib import contextmanager
    statements = []
    original_connection = before._connection
    @contextmanager
    def traced_connection(*args, **kwargs):
        with original_connection(*args, **kwargs) as db:
            db.set_trace_callback(statements.append)
            try:
                yield db
            finally:
                db.set_trace_callback(None)
    with monkeypatch.context() as patch:
        patch.setattr(before, 'execution_guard', forbidden)
        patch.setattr(before, '_connection', traced_connection)
        observed = [entry for node in node_ids for entry in stream_scopes(before, None,
            'action-1', node, max_commits=64, max_control_bytes=65536,
            schema='demiflow.write.v1', readonly=True)]
    assert sorted(observed) == sorted(declarations)
    assert statements and not any(sql.lstrip().upper().startswith(('CREATE', 'ALTER', 'DROP')) for sql in statements)
    with monkeypatch.context() as patch:
        patch.setattr(LanceSink, 'prepare', forbidden)
        patch.setattr(LanceSink, 'commit', forbidden)
        patch.setattr(CommitCoordinator, 'commit', forbidden)
        patch.setattr(DataflowExecution, '_prepare_launch', forbidden)
        with RunContext.resume(reference):
            result = execute()
    receipt, = result.write_receipts.values()
    value = receipt['data']
    version = value['native']['data']['committed_version'] if scope == 'batch' else value['committed_version']
    assert version == original
    assert lance.dataset(target.uri, version=version).to_table().to_pylist() == [{'id': 'a'}, {'id': 'b'}]
    assert lance.dataset(target.uri).version == original + 1
    assert {key: before.execution_commits(key) for key, _ in native_scopes(before)} == facts


@pytest.mark.parametrize('change', ['target', 'prepared'])
def test_completed_whole_write_rejects_redirect_before_target_access(tmp_path, monkeypatch, change):
    schema, outputs = declared(tmp_path)
    target = LanceWriteSpec(outputs['out']['uri'], mode='create', schema=schema)
    def execute():
        with _local_execution(workers=2, worker_mode='thread'):
            return data.from_items([{'id': 'a'}]).write(target, mode='create').run()
    reference = interrupt_after_success(tmp_path / 'run', execute)
    journal = RunJournal(reference.directory)
    key, declaration = native_scopes(journal)[0]
    fact = journal.execution_commits(key)[0]
    foreign = tmp_path / 'foreign'
    if change == 'target':
        declaration['target']['fields']['uri'] = str(foreign)
    else:
        fact['prepared']['sinks']['lance']['path'] = str(foreign)
    with journal._transaction() as db:
        db.execute('UPDATE runtime_commit_scopes SET declaration=? WHERE scope_id=?', (json.dumps(declaration), key))
        db.execute('UPDATE runtime_commits SET prepared=? WHERE commit_id=?',
                   (json.dumps(fact['prepared']), fact['commit_id']))
    from demiflow.execution.outputs import lance_sink
    original = lance_sink.open_lance_dataset
    def guarded(uri, *args, **kwargs):
        assert uri != str(foreign), 'Redirected URI opened before sealed target validation'
        return original(uri, *args, **kwargs)
    monkeypatch.setattr(lance_sink, 'open_lance_dataset', guarded)
    with pytest.raises(DataflowError) as failure, RunContext.resume(reference):
        execute()
    assert failure.value.code == 'CORRUPT_ARTIFACT'
    assert not foreign.exists() and lance.dataset(target.uri).version == 1


@pytest.mark.parametrize('scope', ['batch', 'whole'])
def test_original_write_baseline_cannot_be_recreated_from_current_head(tmp_path, monkeypatch, scope):
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.outputs import lance_sink

    schema, outputs = declared(tmp_path)
    target = LanceWriteSpec(outputs['out']['uri'], mode='overwrite', schema=schema, expected_version=1)
    lance.write_dataset(pa.Table.from_pylist([{'id': 'old'}], schema=schema), target.uri)
    def execute():
        with _local_execution(workers=2, worker_mode='thread'):
            return data.from_items([{'id': 'a'}]).write(target, mode='overwrite', commit_scope=scope).run()
    reference = interrupt_after_success(tmp_path / 'run', execute)
    journal = RunJournal(reference.directory)
    key, declaration = native_scopes(journal)[0]
    binding = (identity(['action-1', declaration['node_id'], 'write-target']) if scope == 'batch' else key) + '-lance-target'
    assert journal.source_binding(binding) is not None
    with journal._transaction() as db:
        assert db.execute('DELETE FROM runtime_sources WHERE action_id=?', (binding,)).rowcount == 1
    def target_facts():
        with journal._connection() as db:
            return db.execute("SELECT action_id,document FROM runtime_sources WHERE action_id LIKE '%-target' ORDER BY action_id").fetchall()
    before = target_facts()
    scopes = {key: journal.execution_commits(key) for key, _ in native_scopes(journal)}
    def forbidden(*args, **kwargs):
        pytest.fail('Historical inspection reobserved the current target head')
    monkeypatch.setattr(lance_sink, 'inspect_lance', forbidden)
    with pytest.raises(DataflowError, match='lost its target baseline'), RunContext.resume(reference):
        execute()
    assert journal.source_binding(binding) is None and target_facts() == before
    assert {key: journal.execution_commits(key) for key, _ in native_scopes(journal)} == scopes
    assert lance.dataset(target.uri).version == 2
