"""Actual public streaming writes: original child scopes, CAS and crash recovery."""
from demiflow.execution import ExecutionConfig
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import threading
import lance
import pyarrow as pa
import pytest
from demiflow import data
from demiflow.lance.model import LanceWriteSpec
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.contracts.dataflow_errors import DataflowError

SCHEMA=pa.schema([('id',pa.string()),('value',pa.int64())])


def scopes(run):
    with run.journal._connection() as db:
        return [(key,json.loads(raw)) for key,raw in db.execute('SELECT scope_id,declaration FROM runtime_commit_scopes')
                if json.loads(raw).get('schema')=='demiflow.write.v1']


def test_when_and_output_ref_are_visible_only_from_original_confirmed_receipts(tmp_path):
    rows=[{'id':'a','value':1,'keep':True},{'id':'b','value':2,'keep':False},{'id':'c','value':3,'keep':True}]
    target=tmp_path/'out.lance'
    spec=LanceWriteSpec(str(target),commit_scope='batch',schema=SCHEMA,mode='create')
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(batch_rows=1)) as run:
        result=data.from_items(rows).write(spec,mode='create',
            when=lambda row:row['keep'],output_ref='snapshot').take_all(max_rows=3,max_bytes=65536)
        assert 'snapshot' not in result[1]
        assert [result[i]['snapshot']['version'] for i in (0,2)]==[1,2]
        assert lance.dataset(**result[0]['snapshot']).to_table().to_pylist()==[{'id':'a','value':1}]
        assert lance.dataset(**result[2]['snapshot']).to_table().to_pylist()==[{'id':'a','value':1},{'id':'c','value':3}]
        for key,declaration in scopes(run):
            assert declaration['batch']['rows'] or declaration['batch']['finish']
            assert run.journal.execution_commits(key)[0]['status']=='acked'
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_actions').fetchone()[0]==1
        assert all(decl['node_id'] for _,decl in scopes(run))
    assert lance.dataset(str(target)).version==2


@pytest.mark.parametrize('mode',['create','overwrite','append'])
def test_empty_input_gets_a_confirmed_native_table_receipt(tmp_path,mode):
    target=tmp_path/'empty.lance'
    if mode!='create':lance.write_dataset(pa.Table.from_pylist([],schema=SCHEMA),str(target),mode='create')
    spec=LanceWriteSpec(str(target),commit_scope='batch',schema=SCHEMA,mode=mode,expected_version=None if mode=='create' else 1)
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(batch_rows=1)) as run:
        result=data.from_arrow(pa.Table.from_pylist([],schema=SCHEMA)).write(spec,mode=mode).run()
        receipt,=result.write_receipts.values()
        value=receipt['data']
        if value['no_effect'] is not None:
            reference=value['reference']
        else:
            native=value['native']['data']
            reference={'uri':native['uri'],'version':native['committed_version']}
        assert reference=={'uri':str(target),'version':2 if mode=='overwrite' else 1}
        assert lance.dataset(**reference).count_rows()==0
        assert any(decl['batch']['finish'] for _,decl in scopes(run))
        assert all(run.journal.execution_commits(key)[-1]['status']=='acked' for key,_ in scopes(run))


def test_overwrite_preparation_failure_preserves_original_table_version_and_bytes(tmp_path):
    target=tmp_path/'old.lance'
    old=lance.write_dataset(pa.Table.from_pylist([{'id':'old','value':7}],schema=SCHEMA),str(target),mode='create')
    before={str(path.relative_to(target)):path.read_bytes() for path in target.rglob('*') if path.is_file()}
    spec=LanceWriteSpec(str(target),commit_scope='batch',schema=SCHEMA,mode='overwrite',expected_version=1)
    with pytest.raises(ValueError,match="Lance schema mismatch on column 'value': expected int64"):
        with RunContext.start(tmp_path/'run', execution=ExecutionConfig(batch_rows=1)):
            data.from_items([{'id':'bad','value':'not an integer'}]).write(spec,mode='overwrite').run()
    assert lance.dataset(str(target)).version==old.version
    assert {str(path.relative_to(target)):path.read_bytes() for path in target.rglob('*') if path.is_file()}==before
    assert lance.dataset(str(target)).to_table().to_pylist()==[{'id':'old','value':7}]


def test_ordinary_append_keeps_duplicates_without_implicit_key_deduplication(tmp_path):
    # S-F02 intentionally removes the old writer's hidden keyed reconciliation.
    # Explicit merge/unique-key operations retain their own strict contracts.
    target=tmp_path/'existing.lance'
    original=[{'id':'a','value':1}]
    lance.write_dataset(pa.Table.from_pylist(original,schema=SCHEMA),str(target),mode='create')
    added=[{'id':'a','value':1},{'id':'a','value':1},{'id':'b','value':2}]
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(batch_rows=1)) as run:
        spec=LanceWriteSpec(str(target),commit_scope='batch',schema=SCHEMA,mode='append',expected_version=1)
        assert data.from_items(added).write(spec,mode='append').take_all(max_rows=3,max_bytes=65536)==added
        assert all(run.journal.execution_commits(key)[-1]['status']=='acked' for key,_ in scopes(run))
    assert lance.dataset(str(target)).version==4
    assert lance.dataset(str(target)).to_table().to_pylist()==original+added
    with RunContext.start(tmp_path/'changed', execution=ExecutionConfig(batch_rows=1)):
        spec=LanceWriteSpec(str(target),commit_scope='batch',schema=SCHEMA,mode='append',expected_version=4)
        data.from_items([{'id':'a','value':9}]).write(spec,mode='append').run()
    assert lance.dataset(str(target)).to_table().to_pylist()==original+added+[{'id':'a','value':9}]


def test_later_failure_retains_visible_confirmed_microbatch(tmp_path):
    target=tmp_path/'partial.lance'
    spec=LanceWriteSpec(str(target),commit_scope='batch',schema=SCHEMA,mode='create')
    with pytest.raises(ValueError,match="Lance schema mismatch on column 'value': expected int64"):
        with RunContext.start(tmp_path/'run', execution=ExecutionConfig(batch_rows=1)) as run:
            data.from_items([{'id':'a','value':1},{'id':'b','value':'invalid'}]).write(
                spec,mode='create').run()
    assert lance.dataset(str(target)).version==1
    assert lance.dataset(str(target)).to_table().to_pylist()==[{'id':'a','value':1}]
    assert sum(f['status']=='acked' for key,_ in scopes(run) for f in run.journal.execution_commits(key))==1


CHILD=r'''
import json,os,sys
from pathlib import Path
import pyarrow as pa
from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.lance.model import LanceWriteSpec
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.contracts.recovery_contract import RunRef
from demiflow.execution.checkpoint import commit
root=Path(sys.argv[1]);boundary=sys.argv[2];mode=sys.argv[3]
directory=root/'run';prior=RunJournal(directory).recovery_identity() if directory.exists() else None
execution=ExecutionConfig(batch_rows=1)
context=RunContext.resume(RunRef(str(directory),prior['run_id']),execution=execution) if prior else RunContext.start(directory,limits={'timeout_s':45},execution=execution)
with context as run:
    if mode=='crash':
        def fault(name,commit_id):
            if name!=boundary:return
            fact=run.journal.execution_commit(commit_id)
            with run.journal._connection() as db:
                if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():return
                own=db.execute('SELECT declaration FROM runtime_commit_scopes WHERE scope_id=?',(fact['action_id'],)).fetchone()
            if not own or json.loads(own[0]).get('schema')!='demiflow.write.v1':return
            (root/'boundary.json').write_text(json.dumps({'commit_id':commit_id,'scope':fact['action_id'],'fence':run.fence}))
            os._exit(77)
        commit.fault_point=fault
    schema=pa.schema([('id',pa.string()),('value',pa.int64())])
    target=json.loads((root/'original-target.json').read_text())
    spec=LanceWriteSpec(str(root/'output.lance'),commit_scope='batch',schema=schema,mode=target['mode'],expected_version=target['version'])
    stats=data.from_items([{'id':'a','value':1},{'id':'b','value':2}]).write(spec,mode=target['mode']).run()
    receipt,=stats.write_receipts.values()
    with run.journal._connection() as db:
        child=[(key,json.loads(d)) for key,d in db.execute('SELECT scope_id,declaration FROM runtime_commit_scopes')]
        budgets=dict(db.execute('SELECT name,consumed FROM runtime_budgets'))
    (root/'result.json').write_text(json.dumps({'outputs':{'saved':dict(receipt['data']['reference'])},'attempt':run.attempt,'fence':run.fence,
        'commits':[f for key,_ in child for f in run.journal.execution_commits(key)],'budgets':budgets}))
'''
WORKTREE=Path(__file__).resolve().parents[1]


def child(root,boundary,mode):
    original=root/'original-target.json'
    if not original.exists():
        target=root/'output.lance'
        original.write_text(json.dumps({'mode':'overwrite' if target.exists() else 'create',
            'version':lance.dataset(str(target)).version if target.exists() else None}))
    env=dict(os.environ,PYTHONPATH=str(WORKTREE)+':'+str(WORKTREE/'tests'),PYTHONDONTWRITEBYTECODE='1')
    return subprocess.run([sys.executable,'-B','-c',CHILD,str(root),boundary,mode],cwd=WORKTREE,env=env,
                          capture_output=True,text=True,timeout=75)


@pytest.mark.parametrize('boundary',['after_intent','after_prepare_before_record','after_prepared',
    'after_sink_commit_before_receipt','after_sink_receipt','after_checkpoint_committed'])
def test_real_native_microbatch_crash_reuses_original_scope_and_never_reoverwrites(tmp_path,boundary):
    target=tmp_path/'output.lance'
    lance.write_dataset(pa.Table.from_pylist([{'id':'old','value':-1}],schema=SCHEMA),str(target),mode='create')
    first=child(tmp_path,boundary,'crash')
    assert first.returncode==77,first.stderr
    boundary_fact=json.loads((tmp_path/'boundary.json').read_text())
    second=child(tmp_path,boundary,'resume')
    assert second.returncode==0,second.stderr
    result=json.loads((tmp_path/'result.json').read_text())
    assert result['attempt']==2 and result['fence']!=boundary_fact['fence']
    assert result['outputs']['saved']['version']==3  # old=1, overwrite a=2, append b=3
    assert lance.dataset(str(target)).to_table().to_pylist()==[{'id':'a','value':1},{'id':'b','value':2}]
    assert len(result['commits'])==3 and all(f['status']=='acked' for f in result['commits'])
    assert any(f['commit_id']==boundary_fact['commit_id'] for f in result['commits'])
    assert result['budgets']['output_rows']==2


def test_pending_native_intent_rejects_corrupt_original_material_before_overwrite(tmp_path):
    from demiflow.execution.journal.run_journal import RunJournal
    target = tmp_path/'output.lance'
    lance.write_dataset(pa.Table.from_pylist([{'id':'old','value':-1}], schema=SCHEMA),
                        str(target), mode='create')
    before = {str(p.relative_to(target)):p.read_bytes() for p in target.rglob('*') if p.is_file()}
    first = child(tmp_path, 'after_intent', 'crash')
    assert first.returncode == 77, first.stderr
    boundary = json.loads((tmp_path/'boundary.json').read_text())
    journal = RunJournal(tmp_path/'run')
    fact = journal.execution_commit(boundary['commit_id'])
    assert fact['status'] == 'pending' and fact['prepared'] is None
    with journal._connection() as db:
        declaration = json.loads(db.execute('SELECT declaration FROM runtime_commit_scopes WHERE scope_id=?',
                                            (boundary['scope'],)).fetchone()[0])
    ref = declaration['batch']['data_ref']
    assert ref['store_id'] == 'local' and ref['size_bytes'] < 4096
    material = tmp_path/'run'/'.dataflow-store'/'local'/'objects'/ref['key']
    raw = material.read_bytes()
    # Same-length damage must fail the original digest, before any publication.
    material.write_bytes(bytes((raw[0] ^ 1,)) + raw[1:])
    second = child(tmp_path, 'after_intent', 'resume')
    assert second.returncode != 0 and 'CORRUPT_ARTIFACT' in second.stderr, second.stderr
    assert journal.execution_commit(boundary['commit_id']) == fact
    assert lance.dataset(str(target)).version == 1
    assert {str(p.relative_to(target)):p.read_bytes() for p in target.rglob('*') if p.is_file()} == before


def test_unknown_foreign_successor_is_never_adopted_or_overwritten(tmp_path):
    first=child(tmp_path,'after_prepared','crash')
    assert first.returncode==77,first.stderr
    target=tmp_path/'output.lance'
    lance.write_dataset(pa.Table.from_pylist([{'id':'foreign','value':9}],schema=SCHEMA),str(target),mode='create')
    second=child(tmp_path,'after_prepared','resume')
    assert second.returncode!=0 and 'does not prove this publication' in second.stderr,second.stderr
    assert lance.dataset(str(target)).to_table().to_pylist()==[{'id':'foreign','value':9}]


def test_changed_record_membership_cannot_reuse_confirmed_invocation(tmp_path,monkeypatch):
    from dataclasses import replace, asdict
    from demiflow.execution.outputs.write_operator import GraphWriteService
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.record_codec import decode_frame, decode_document, encode_frame
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.operator_llm.journal import request_key
    original = GraphWriteService.request
    def corrupt(service, command, record, **kwargs):
        reply = original(service, command, record, **kwargs)
        manifest = ArtifactRef(**record['manifest'])
        batch = json.loads(b''.join(service.store.read(manifest, max_bytes=service.bounds.max_control_bytes)))
        if batch['finish']:
            return reply
        data_ref = ArtifactRef(**batch['data_ref'])
        frame = b''.join(service.store.read(data_ref, max_bytes=service.bounds.max_batch_bytes))
        raw, item = decode_frame(frame, service.bounds)
        row = decode_document(raw, record_id=item['record_id'], sequence=item['sequence'], bounds=service.bounds)
        altered_frame = encode_frame(replace(row, record_id='f' * 64), service.bounds)
        altered_data = service.store.put(iter((altered_frame,)), max_bytes=len(altered_frame), media_type=data_ref.media_type)
        altered_batch = document({**batch, 'data_ref': asdict(altered_data)}, service.bounds.max_control_bytes)
        altered_manifest = service.store.put(iter((altered_batch,)), max_bytes=len(altered_batch), media_type=manifest.media_type)
        changed = {**record, 'manifest': asdict(altered_manifest)}
        body = document(changed, service.bounds.max_control_bytes)
        ref = service.store.put(iter((body,)), max_bytes=len(body), media_type='application/json')
        altered = replace(command, request_key=request_key(changed), request_ref=ref)
        request = service.execution.services.journal_service._native_request(altered)
        assert request == changed
        return original(service, altered, request, **kwargs)
    monkeypatch.setattr(GraphWriteService, 'request', corrupt)
    target = tmp_path / 'membership.lance'
    spec = LanceWriteSpec(str(target),commit_scope='batch', schema=SCHEMA, mode='create')
    with pytest.raises(DataflowError, match='original members or bytes|original scope'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(batch_rows=1)) as run:
            data.from_items([{'id': 'a', 'value': 1}]).write(spec, mode='create').run()
    assert lance.dataset(str(target)).version == 1
    assert lance.dataset(str(target)).to_table().to_pylist() == [{'id': 'a', 'value': 1}]
    assert sum(f['status'] == 'acked' for key, _ in scopes(run) for f in run.journal.execution_commits(key)) == 1


def test_cancel_preserves_only_acknowledged_microbatches_and_releases_workers(tmp_path):
    from types import SimpleNamespace
    from runtime_v3_owned_crash import assert_released
    target, ready = tmp_path / 'cancel.lance', tmp_path / 'visible'
    token = SimpleNamespace(requested=False)
    def source():
        yield {'id': 'a', 'value': 1}
        until = time.monotonic() + 12
        while not ready.exists() and time.monotonic() < until:
            time.sleep(.01)
        while True:
            yield {'id': 'b', 'value': 2}
            time.sleep(.02)
    def observe(row):
        ready.write_text(json.dumps(row['ref']))
        return row
    spec = LanceWriteSpec(str(target),commit_scope='batch', schema=SCHEMA, mode='create')
    from _source_access_fixture import local_source_access
    with RunContext.start(
            tmp_path / 'run', limits={'timeout_s': 30, 'checkpoint_rows': 1,
            'max_row_bytes': 65536, 'max_batch_bytes': 262144},
            execution=ExecutionConfig(workers=4, worker_mode='process', batch_rows=1)) as run:
        dataset = data.from_iter(source).write(spec, mode='create', output_ref='ref').map(observe)
        def cancel():
            until = time.monotonic() + 12
            while not ready.exists() and time.monotonic() < until:
                time.sleep(.01)
            token.requested = True
        thread = threading.Thread(target=cancel)
        thread.start()
        try:
            with local_source_access(dataset, tmp_path/'source-access'):
                result = dataset.run(cancellation=token)
        finally:
            thread.join(14)
        assert not thread.is_alive() and ready.exists()
        assert result.completion == 'cancelled'
    assert lance.dataset(**json.loads(ready.read_text())).to_table().to_pylist()[0] == {'id': 'a', 'value': 1}
    facts = [f for key, _ in scopes(run) for f in run.journal.execution_commits(key)]
    assert any(f['status'] == 'acked' for f in facts)
    assert not any(decl['batch']['finish'] for _, decl in scopes(run))
    with local_source_access(dataset, tmp_path/'source-access'):
        assert_released(run.ref.directory)


def test_original_publication_byte_caps_reject_before_overwrite(tmp_path):
    schema=pa.schema([('id',pa.string()),('value',pa.large_string())]);target=tmp_path/'bounded.lance'
    lance.write_dataset(pa.Table.from_pylist([{'id':'old','value':'preserved'}],schema=schema),str(target),mode='create')
    # F owns conversion copies through its explicit resident grant. The original
    # narrow caps now reject the authenticated carrier even before conversion.
    with pytest.raises(DataflowError,match='record metadata exceeds control byte budget') as failure:
        with RunContext.start(tmp_path/'run',limits={'max_row_bytes':12288,'max_batch_bytes':16384},execution=ExecutionConfig(batch_rows=1)):
            spec=LanceWriteSpec(str(target),commit_scope='batch',schema=schema,mode='overwrite',expected_version=1)
            data.from_items([{'id':'a','value':'x'*20000}]).write(spec,mode='overwrite').run()
    assert failure.value.code=='BUDGET_EXCEEDED'
    assert lance.dataset(str(target)).version==1
    assert lance.dataset(str(target)).to_table().to_pylist()==[{'id':'old','value':'preserved'}]
