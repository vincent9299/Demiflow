"""Original graph-write bindings, verified programs and real publication recovery.

The former delivery-only action/admission protocol is retired. These cases use
WriteOp and its original child scope; host output grants are covered by the
real explicit-write Forge suite, without a second workbench admission writer.
"""
import hashlib
import importlib
import json
import os
from pathlib import Path
import subprocess
import sys

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.errors import LanceWriteConflict
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, RunRef
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.lance.model import LanceWriteSpec


def keep_row(row):
    return row


def _dataset(fn=keep_row):
    return data.from_items([{'value': 2}, {'value': 3}]).map(fn)


def _write(spec, fn=keep_row):
    return _dataset(fn).write(spec, mode=spec.mode).run()


def _pause_native(tmp_path, monkeypatch, *, fn=keep_row):
    """Stop after original producer ACK and target admission, before publication."""
    from demiflow.execution.outputs.write_operator import GraphWriteService, whole_work_id, write_scope_id
    original = GraphWriteService._bind_whole_target
    spec = LanceWriteSpec(str(tmp_path/'out.lance'), mode='create')
    captured = {'spec': spec}
    def stop(service, node, stage):
        original(service, node, stage)
        action = service.action
        seal = service.run.journal.source_binding(action.action_id+'-dataflow-sealed')
        work = whole_work_id(service.execution._physical.plan_id, stage.stage_id, stage.partitions[0])
        scope = write_scope_id(action.action_id, node.occurrence_id, work, 0)
        captured.update(action_id=action.action_id, declaration=action.declaration,
                        plan_ref=seal['programs'][0], target_key=scope+'-lance-target')
    def stop_request(service, *args, **kwargs):
        cuts = service.run.journal.execution_commits(service.action.action_id)
        assert cuts and cuts[-1]['status'] == 'acked'
        raise InterruptedError('after original target binding')
    with monkeypatch.context() as fault:
        fault.setattr(GraphWriteService, '_bind_whole_target', stop)
        fault.setattr(GraphWriteService, 'request', stop_request)
        with pytest.raises(DataflowError, match='after original target binding') as failure:
            with RunContext.start(tmp_path/'run') as run:
                captured['ref'] = run.ref
                _write(spec, fn)
        assert failure.value.code == 'INTERNAL_PROTOCOL'  # Original RPC reports the injected driver fault.
    journal = RunJournal(tmp_path/'run')
    assert all(fact['status']=='acked' for fact in journal.execution_commits(captured['action_id']))
    assert journal.source_binding(captured['target_key'])['base_version'] is None
    return captured


def test_existing_target_after_original_absence_never_overwrites_foreign_rows(tmp_path, monkeypatch):
    paused = _pause_native(tmp_path, monkeypatch)
    uri = paused['spec'].uri
    lance.write_dataset(pa.table({'value': [999]}), uri)
    with pytest.raises(LanceWriteConflict, match='changed|already exists'):
        with RunContext.resume(paused['ref']):
            _write(paused['spec'])
    with pytest.raises(LanceWriteConflict):
        with RunContext.start(tmp_path/'fresh-run'):
            _write(paused['spec'])
    assert lance.dataset(uri).to_table().to_pylist() == [{'value': 999}]
    assert lance.dataset(uri).version == 1


@pytest.mark.parametrize('mode', ['append', 'merge', 'overwrite'])
def test_original_create_identity_cannot_authorize_another_write_mode(tmp_path, monkeypatch, mode):
    paused = _pause_native(tmp_path, monkeypatch)
    changed = LanceWriteSpec(paused['spec'].uri, mode=mode, on=('value',) if mode=='merge' else ())
    with pytest.raises((RecoveryContractError, DataflowError), match='differ|changed|identity|INCOMPATIBLE'):
        with RunContext.resume(paused['ref']):
            _write(changed)
    assert not Path(changed.uri).exists()


def test_resume_reuses_original_program_manifest_and_bindings(tmp_path, monkeypatch):
    from demiflow.execution.seal import plan
    paused = _pause_native(tmp_path, monkeypatch)
    journal = RunJournal(tmp_path/'run')
    keys = (paused['action_id']+'-dataflow-sealed', paused['target_key'])
    before = {key: journal.source_binding(key) for key in keys}
    ref = paused['plan_ref']
    carrier = tmp_path/'run'/'.dataflow-store'/ref['store_id']/'objects'/ref['key']
    assert hashlib.sha256(carrier.read_bytes()).hexdigest() == ref['digest']
    assert carrier.stat().st_size == ref['size_bytes']
    def forbidden(*args, **kwargs):
        pytest.fail('Resume restaged original code or seal')
    monkeypatch.setattr(plan, 'stage_dataflow_programs', forbidden)
    monkeypatch.setattr(plan, 'seal_dataflow', forbidden)
    with RunContext.resume(paused['ref']):
        result = _write(paused['spec'])
    receipt, = result.write_receipts.values()
    assert receipt['data']['written_rows'] == 2
    assert {key: journal.source_binding(key) for key in keys} == before


def test_resume_corrupt_original_binding_is_refused_without_restaging(tmp_path, monkeypatch):
    paused = _pause_native(tmp_path, monkeypatch)
    ref = RunJournal(tmp_path/'run').source_binding(paused['action_id']+'-dataflow-sealed')['physical_ref']
    (tmp_path/'run'/'.dataflow-store'/ref['store_id']/'objects'/ref['key']).write_bytes(b'{}')
    with pytest.raises(DataflowError, match='artifact size differs'):
        with RunContext.resume(paused['ref']):
            _write(paused['spec'])
    assert not Path(paused['spec'].uri).exists()


@pytest.mark.parametrize('field', ['request_hash', 'uri', 'mode'])
def test_original_target_identity_fields_cannot_be_rebound(tmp_path, monkeypatch, field):
    paused = _pause_native(tmp_path, monkeypatch)
    with pytest.raises(RecoveryContractError, match='immutable|changed|rebound|differ'):
        with RunContext.resume(paused['ref']) as run:
            binding = run.journal.source_binding(paused['target_key'])
            run.journal.bind_source(run.fence, paused['target_key'], {**binding, field:'different'})
    assert not Path(paused['spec'].uri).exists()


def test_changed_business_source_is_refused_before_publication(tmp_path, monkeypatch):
    name = 'recovery_business_'+tmp_path.name.replace('-', '_')
    path = tmp_path/(name+'.py')
    path.write_text('def transform(row):\n    return row\n')
    monkeypatch.syspath_prepend(str(tmp_path))
    module = importlib.import_module(name)
    try:
        paused = _pause_native(tmp_path, monkeypatch, fn=module.transform)
        path.write_text('def transform(row):\n    return {"value": 999}\n')
        with pytest.raises((RecoveryContractError, DataflowError), match='identity|code|sealed|CODE_MISMATCH'):
            with RunContext.resume(paused['ref']):
                _write(paused['spec'], module.transform)
        assert not Path(paused['spec'].uri).exists()
    finally:
        sys.modules.pop(name, None)


def _commit_child(root, crash=False):
    root = Path(root)
    journal = RunJournal(root/'run')
    identity = journal.recovery_identity()
    scope = RunContext.resume(RunRef(str(root/'run'), identity['run_id'])) if identity else RunContext.start(root/'run')
    if crash:
        from demiflow.execution.checkpoint import commit
        def fault(name, commit_id):
            fact = journal.execution_commit(commit_id)
            if name=='after_sink_commit_before_receipt' and fact['action_id']!='action-1':
                os._exit(37)
        commit.fault_point = fault
    with scope:
        result = _write(LanceWriteSpec(str(root/'out.lance'), mode='create'))
        receipt, = result.write_receipts.values()
        return dict(receipt['data'])


def test_actual_process_exit_after_native_effect_recovers_without_republication(tmp_path):
    repo = Path(__file__).resolve().parents[1]
    env = {**os.environ, 'PYTHONPATH':str(repo)+os.pathsep+str(repo/'tests'),
           'OPENBLAS_NUM_THREADS':'1','OMP_NUM_THREADS':'1','MALLOC_ARENA_MAX':'2',
           'RAYON_NUM_THREADS':'2','TOKIO_WORKER_THREADS':'2','LANCE_CPU_THREADS':'2'}
    def child(crash):
        return subprocess.run([sys.executable,'-B','-c',
            'from test_gpt_write_recovery import _commit_child; import sys,json; '
            'print(json.dumps(_commit_child(sys.argv[1],sys.argv[2]=="true")))',
            str(tmp_path),str(crash).lower()],cwd=repo,env=env,capture_output=True,text=True,timeout=45)
    failed = child(True)
    assert failed.returncode==37, failed.stdout+failed.stderr
    journal = RunJournal(tmp_path/'run')
    with journal._connection() as db:
        scope, = [row[0] for row in db.execute('SELECT scope_id FROM runtime_commit_scopes WHERE parent_action_id=?',('action-1',))]
    before, = journal.execution_commits(scope)
    assert before['status']=='prepared'
    assert lance.dataset(str(tmp_path/'out.lance')).version==1
    resumed = child(False)
    assert resumed.returncode==0, resumed.stdout+resumed.stderr
    result=json.loads(resumed.stdout)
    after, = journal.execution_commits(scope)
    assert after['status']=='acked' and after['commit_id']==before['commit_id']
    assert result['committed_version']==lance.dataset(str(tmp_path/'out.lance')).version==1
    assert lance.dataset(str(tmp_path/'out.lance')).to_table().to_pylist()==[{'value':2},{'value':3}]


@pytest.mark.parametrize('field', ['schema', 'parent_action', 'occurrence'])
def test_original_native_scope_identity_cannot_be_rebound(tmp_path, monkeypatch, field):
    """Retired kind/action/operation guards live on the real current child scope."""
    from demiflow.execution.checkpoint import commit as protocol
    from demiflow.execution.outputs.lance_sink import LanceSink
    from _publication_consumer_fixtures import write_facts
    spec = LanceWriteSpec(str(tmp_path/'out.lance'), mode='create')
    journal = RunJournal(tmp_path/'run')
    def pause(name, commit_id):
        if name == 'after_prepared' and journal.execution_commit(commit_id)['action_id'] != 'action-1':
            raise RuntimeError('pause after native prepare')
    with monkeypatch.context() as fault:
        fault.setattr(protocol, 'fault_point', pause)
        with pytest.raises(RuntimeError, match='pause after native prepare'):
            with RunContext.start(tmp_path/'run') as run:
                reference = run.ref
                _write(spec)
    fact, = write_facts(journal)
    assert fact['status'] == 'prepared' and not fact['receipts']
    with journal._transaction() as db:
        parent, encoded = db.execute('SELECT parent_action_id,declaration FROM runtime_commit_scopes WHERE scope_id=?',
                                     (fact['action_id'],)).fetchone()
        declaration = json.loads(encoded)
        if field == 'parent_action':
            parent = 'foreign-action'
        else:
            declaration['schema' if field == 'schema' else 'node_id'] = 'foreign-kind-or-occurrence'
        db.execute('UPDATE runtime_commit_scopes SET parent_action_id=?,declaration=? WHERE scope_id=?',
                   (parent, json.dumps(declaration), fact['action_id']))
    def forbidden(*args, **kwargs):
        pytest.fail('corrupted original scope must never prepare or publish')
    monkeypatch.setattr(LanceSink, 'prepare', forbidden)
    monkeypatch.setattr(LanceSink, 'commit', forbidden)
    with pytest.raises((RecoveryContractError, DataflowError)):
        with RunContext.resume(reference):
            _write(spec)
    assert not Path(spec.uri).exists()
    assert journal.execution_commit(fact['commit_id']) == fact
