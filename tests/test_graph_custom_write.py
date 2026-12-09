"""Ordinary write callbacks use original commit qualification, never retry fiction."""
from demiflow.execution import ExecutionConfig
import json
from pathlib import Path

import pytest

from demiflow import data
from demiflow.data.datasink import Datasink, WriteResult
from demiflow.execution.checkpoint import commit
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
from demiflow.execution.pipeline.run_context import RunContext


class Callback(Datasink):
    # These claims must not turn into platform capabilities.
    commit_lookup = 'supported'
    controlled_attempts = True

    def __init__(self, path, *, bad=False):
        self.path, self.bad = str(path), bad

    def recovery_identity(self):
        return dict(path=self.path, bad=self.bad)

    def event(self, value):
        with open(self.path + '.events', 'a') as stream:
            stream.write(value + '\n')

    def on_write_start(self, schema):
        self.event('start')

    def write(self, blocks, context):
        self.event('write')
        rows = 0
        with open(self.path, 'a') as stream:
            for block in blocks:
                for row in block.to_pylist():
                    stream.write(json.dumps(row) + '\n')
                    rows += 1
        return WriteResult(rows, target=self.path) if not self.bad else None

    def on_write_complete(self, result):
        self.event('complete')

    def on_write_failed(self, error):
        self.event('failed')


def execute(path):
    return data.range(3).write(Callback(path), mode='append').take_all(max_rows=3, max_bytes=65536)


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_callback_success_preserves_rows_and_reuses_recorded_receipt(tmp_path, worker_mode, monkeypatch):
    path = tmp_path / 'rows.jsonl'
    with pytest.raises(RuntimeError, match='later'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode=worker_mode)) as run:
            reference = run.ref
            assert execute(path) == [{'id': i} for i in range(3)]
            from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
            ledger = OperatorCheckpointJournal(run.journal, run.fence, 'action-1')
            # Allowing completed cleanup must not reopen capture authority.
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            with pytest.raises(DataflowError, match='unfinished'):
                ledger.activate()
            raise RuntimeError('later')
    def forbidden(*args, **kwargs):
        pytest.fail('Completed write recovery attempted a new checkpoint or publication')
    from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
    monkeypatch.setattr(OperatorCheckpointJournal, 'activate', forbidden)
    monkeypatch.setattr(OperatorCheckpointJournal, 'begin_recovery_selection', forbidden)
    monkeypatch.setattr(commit.CommitCoordinator, 'commit', forbidden)
    with RunContext.resume(reference, execution=ExecutionConfig(workers=2, worker_mode=worker_mode)):
        assert execute(path) == [{'id': i} for i in range(3)]
    assert path.read_text().count('\n') == 3
    assert Path(str(path) + '.events').read_text().splitlines() == ['start', 'write', 'complete']


@pytest.mark.parametrize('boundary,expected_writes', [('after_prepared', 0), ('after_sink_commit_before_receipt', 1)])
def test_callback_lost_first_qualification_is_unknown_not_reissued(tmp_path, monkeypatch, boundary, expected_writes):
    path = tmp_path / 'rows.jsonl'
    tripped = []

    def fault(name, commit_id):
        if name == boundary and not tripped:
            import sqlite3
            db = sqlite3.connect(tmp_path / 'run' / 'run.sqlite')
            try:
                if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
                    return
                if not db.execute('SELECT 1 FROM runtime_commits c JOIN runtime_commit_scopes s '
                        'ON c.action_id=s.scope_id WHERE c.commit_id=?', (commit_id,)).fetchone():
                    return
            finally:
                db.close()
            tripped.append(commit_id)
            raise RuntimeError('interrupted publication')

    monkeypatch.setattr(commit, 'fault_point', fault)
    with pytest.raises(Exception, match='interrupted publication'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')) as run:
            reference = run.ref
            execute(path)
    monkeypatch.setattr(commit, 'fault_point', lambda *args: None)
    with pytest.raises((DataflowError, UnresolvedCommit), match='UNKNOWN_EFFECT|qualification'):
        with RunContext.resume(reference, execution=ExecutionConfig(workers=2, worker_mode='thread')):
            execute(path)
    events = Path(str(path) + '.events')
    assert (events.read_text().splitlines().count('write') if events.exists() else 0) == expected_writes


def test_callback_request_policy_and_batch_reject_passively(tmp_path):
    from demiflow.execution.outputs.sinks import describe_target
    target = Callback(tmp_path / 'rows')
    capabilities = describe_target(target, mode='append', commit_scope='whole')
    assert capabilities['commit_lookup'] == 'none' and not capabilities['controlled_attempts']
    assert not capabilities['durable_prepare']
    with pytest.raises(DataflowError, match='mode or scope'):
        describe_target(target, mode='append', commit_scope='batch')
    with pytest.raises(DataflowError, match='actual request attempts'), RunContext.start(tmp_path / 'run'):
        data.range(1).write(target, mode='append', request_policy='business').run()
    assert not Path(target.path).exists()


class FourMethod(Callback):
    sink_id = 'custom'

    def prepare(self, blocks, context):
        self.event('prepare')
        staged = self.path + '.prepared'
        rows = []
        for block in blocks:
            rows.extend(block.to_pylist())
        raw = json.dumps(rows)
        Path(staged).write_text(raw)
        import hashlib
        return dict(path=staged, digest=hashlib.sha256(raw.encode()).hexdigest(), rows=len(rows))

    def inspect(self, prepared, context):
        import hashlib
        raw = Path(prepared['path']).read_bytes()
        if hashlib.sha256(raw).hexdigest() != prepared['digest']:
            raise UnresolvedCommit('Original prepared material changed')
        marker = Path(self.path + '.receipt')
        if not marker.exists():
            return None
        receipt = json.loads(marker.read_text())
        if receipt['commit_id'] != context.commit_id:
            raise UnresolvedCommit('Original receipt identity differs')
        return receipt

    def commit(self, prepared, context):
        self.event('commit')
        Path(self.path).write_bytes(Path(prepared['path']).read_bytes())
        receipt = dict(commit_id=context.commit_id, sink_id=self.sink_id, status='committed',
                       data={'written_rows': prepared['rows'], 'target': self.path})
        Path(self.path + '.receipt').write_text(json.dumps(receipt))
        return receipt

    def abort(self, prepared, context):
        return None


@pytest.mark.parametrize('corrupt', [False, True])
def test_four_methods_recover_original_prepare_and_refuse_corruption(tmp_path, monkeypatch, corrupt):
    path = tmp_path / 'rows.json'
    target = FourMethod(path)

    def execute_four():
        return data.range(3).write(target, mode='append').run()

    def fault(name, commit_id):
        if name == 'after_prepared' and Path(str(path) + '.prepared').exists():
            raise RuntimeError('prepared scope interrupted')

    monkeypatch.setattr(commit, 'fault_point', fault)
    with pytest.raises(Exception, match='prepared scope interrupted'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')) as run:
            reference = run.ref
            execute_four()
    assert not path.exists()
    monkeypatch.setattr(commit, 'fault_point', lambda *args: None)
    if corrupt:
        Path(str(path) + '.prepared').write_text('changed')
        with pytest.raises((DataflowError, UnresolvedCommit), match='UNKNOWN_EFFECT|material changed'):
            with RunContext.resume(reference, execution=ExecutionConfig(workers=2, worker_mode='thread')):
                execute_four()
        assert not path.exists()
    else:
        with RunContext.resume(reference, execution=ExecutionConfig(workers=2, worker_mode='thread')):
            result = execute_four()
            assert len(result.write_receipts) == 1
        assert json.loads(path.read_text()) == [{'id': i} for i in range(3)]
    assert Path(str(path) + '.events').read_text().splitlines() == (
        ['start', 'prepare', 'failed'] if corrupt else
        ['start', 'prepare', 'failed', 'start', 'commit', 'complete'])


def test_callback_invalid_result_remains_unknown_and_failure_hook_runs_once(tmp_path):
    path = tmp_path / 'bad.json'
    target = Callback(path, bad=True)
    with pytest.raises(Exception, match='WriteResult'), RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')) as run:
        reference = run.ref
        data.range(1).write(target, mode='append').run()
    with pytest.raises((DataflowError, UnresolvedCommit), match='UNKNOWN_EFFECT|qualification'), \
            RunContext.resume(reference, execution=ExecutionConfig(workers=2, worker_mode='thread')):
        data.range(1).write(target, mode='append').run()
    assert Path(str(path) + '.events').read_text().splitlines() == ['start', 'write', 'failed']


def test_old_prepared_custom_scope_has_no_invented_first_dispatch(tmp_path, monkeypatch):
    path = tmp_path/'old-prepared.json'
    target = FourMethod(path)

    def fault(name, commit_id):
        if name == 'after_prepared' and Path(str(path) + '.prepared').exists():
            raise RuntimeError('prepared scope interrupted')

    monkeypatch.setattr(commit, 'fault_point', fault)
    with pytest.raises(Exception, match='prepared scope interrupted'), \
            RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')) as run:
        reference = run.ref
        data.range(1).write(target, mode='append').run()
    from _publication_consumer_fixtures import write_facts
    fact, = write_facts(run.journal)
    # This is the exact migration value of a historical prepared fact; absent
    # witness cannot be interpreted as a never-sent current publication.
    with run.journal._transaction() as db:
        db.execute('UPDATE runtime_commits SET publication_dispatches=NULL WHERE commit_id=?',
                   (fact['commit_id'],))
    before = Path(str(path) + '.events').read_bytes()
    monkeypatch.setattr(commit, 'fault_point', lambda *args: None)
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'), \
            RunContext.resume(reference, execution=ExecutionConfig(worker_mode='thread')):
        data.range(1).write(target, mode='append').run()
    assert write_facts(run.journal) == (fact,)
    assert Path(str(path) + '.events').read_bytes() == before
    assert not path.exists()


@pytest.mark.parametrize('window', ['before_sink_commit', 'after_sink_commit_before_receipt'])
def test_custom_dispatch_witness_survives_both_external_call_edges(tmp_path, monkeypatch, window):
    path = tmp_path/'dispatch.json'
    target = FourMethod(path)
    def fault(name, commit_id):
        if name == window and Path(str(path) + '.prepared').exists():
            raise RuntimeError('external call boundary interrupted')
    monkeypatch.setattr(commit, 'fault_point', fault)
    with pytest.raises(Exception, match='external call boundary interrupted'), \
            RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')) as run:
        reference = run.ref
        data.range(1).write(target, mode='append').run()
    from _publication_consumer_fixtures import write_facts
    fact, = write_facts(run.journal)
    with run.journal._connection() as db:
        claimed, = db.execute('SELECT publication_dispatches FROM runtime_commits WHERE commit_id=?',
                              (fact['commit_id'],)).fetchone()
    assert json.loads(claimed) == [target.sink_id]
    assert not fact['receipts'] and fact['status']=='prepared'
    before = Path(str(path) + '.events').read_bytes()
    monkeypatch.setattr(commit, 'fault_point', lambda *args: None)
    if window == 'before_sink_commit':
        with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'), \
                RunContext.resume(reference, execution=ExecutionConfig(worker_mode='thread')):
            data.range(1).write(target, mode='append').run()
        assert not path.exists() and write_facts(run.journal)==(fact,)
    else:
        with RunContext.resume(reference, execution=ExecutionConfig(worker_mode='thread')):
            data.range(1).write(target, mode='append').run()
        assert json.loads(path.read_text())==[{'id':0}]
        assert write_facts(run.journal)[0]['status']=='acked'
    assert Path(str(path) + '.events').read_bytes()==before



def test_confirmed_callback_rejects_changed_prepared_scope_without_business_hooks(tmp_path, monkeypatch):
    path = tmp_path / 'rows.jsonl'
    with pytest.raises(RuntimeError, match='later'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')) as run:
            reference = run.ref
            execute(path)
            raise RuntimeError('later')
    from test_stream_checkpoint_contract import native_scopes
    key, declaration = native_scopes(run.journal)[0]
    fact = run.journal.execution_commits(key)[0]
    sink_id, = fact['prepared']['sinks']
    fact['prepared']['sinks'][sink_id]['target']['path'] = str(tmp_path / 'foreign')
    with run.journal._transaction() as db:
        db.execute('UPDATE runtime_commits SET prepared=? WHERE commit_id=?',
                   (json.dumps(fact['prepared']), fact['commit_id']))
    before = Path(str(path) + '.events').read_bytes()
    def forbidden(*args, **kwargs):
        pytest.fail('Completed callback invoked a business hook')
    from demiflow.execution.outputs.sinks import _CallbackSink
    monkeypatch.setattr(_CallbackSink, 'commit', forbidden)
    with pytest.raises(DataflowError, match='whole write receipt differs'), RunContext.resume(reference, execution=ExecutionConfig(workers=2, worker_mode='thread')):
        execute(path)
    assert Path(str(path) + '.events').read_bytes() == before
    assert not (tmp_path / 'foreign').exists()
