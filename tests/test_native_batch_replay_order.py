"""A saved batch survives a crash after its checkpoint; resume adds only the remaining rows."""
import json
import os
from pathlib import Path
import subprocess
import sys

import lance
import pytest

WORKTREE = Path(__file__).resolve().parents[1]
CHILD = r'''
import json,os,sys,time
from pathlib import Path
import pyarrow as pa
import demiflow
from demiflow import data
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution import RunRef
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.lance.model import LanceWriteSpec
from demiflow.execution.checkpoint import commit
root=Path(sys.argv[1]);mode=sys.argv[2]
budget_test=sys.argv[4]=='budget'
assert Path(demiflow.__file__).resolve().parents[1]==Path(sys.argv[3]).resolve()
os.environ['NATIVE_BATCH_REPLAY_ORDER']=mode
class Reorder:
    def __call__(self,row):
        mode=os.environ['NATIVE_BATCH_REPLAY_ORDER']
        # Deliberately reverse live completion order, including across the
        # original batch boundary. This is a test callback, not engine patching.
        rank=('bacdefghijklmnop' if mode=='crash' else 'cdefghijklmnopab').index(row['id'])
        time.sleep(rank*.05)
        return dict(row)
prior=json.loads((root/'ref.json').read_text()) if mode!='crash' else None
limits={'timeout_s':45,**({'max_row_bytes':32768,'max_batch_bytes':65536} if budget_test else {})}
context=RunContext.resume(RunRef(prior['directory'],prior['run_id'])) if prior else RunContext.start(root/'native',limits=limits,execution=ExecutionConfig(batch_rows=2))
with context as run,_local_execution(workers=8,worker_mode='thread',batch_rows=2):
    (root/'ref.json').write_text(json.dumps({'directory':run.ref.directory,'run_id':run.ref.run_id}))
    if mode=='crash':
        def fault(name,cid):
            if name!='after_checkpoint_committed':return
            fact=run.journal.execution_commit(cid)
            with run.journal._connection() as db:
                if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():return
                scope=db.execute('SELECT declaration FROM runtime_commit_scopes WHERE scope_id=?',(fact['action_id'],)).fetchone()
            if scope and json.loads(scope[0]).get('schema')=='demiflow.write.v1':os._exit(77)
        commit.fault_point=fault
    schema=pa.schema([('id',pa.string()),('value',pa.int64())])
    # Each original row fits the publication carrier proof; sixteen pending
    # records exceed the same original 64 KiB replay window on resume.
    rows=data.from_items([{'id':key,'value':1,'padding':'x'*5000} for key in 'abcdefghijklmnop']).map(Reorder,concurrency=16)
    result=rows.write(LanceWriteSpec(str(root/'stage.lance'),schema=schema,mode='create'),
        mode='create',commit_scope='batch',output_ref='saved').take_all(max_rows=128, max_bytes=256*1024)
    (root/'result.json').write_text(json.dumps(result))
'''


@pytest.mark.parametrize('mode', ['resume', 'budget'])
def test_resume_after_committed_batch_keeps_it_and_saves_only_the_rest(tmp_path, mode):
    # Crash and resume share one domain; unrelated test scenarios must not
    # inherit each other's deliberately unconfirmed hard-exit allocations.
    env = {**os.environ, 'PYTHONPATH': str(WORKTREE), 'PYTHONDONTWRITEBYTECODE': '1',
           'DEMIFLOW_RESOURCE_ROOT': str(tmp_path/'resources'),
           'DEMIFLOW_RESOURCE_HOME': str(tmp_path/'resource-home')}
    def child(value):
        return subprocess.run([sys.executable, '-B', '-c', CHILD, str(tmp_path), value, str(WORKTREE), mode],
            cwd=WORKTREE, env=env, capture_output=True, text=True, timeout=90)
    first = child('crash')
    assert first.returncode == 77, first.stderr
    original = lance.dataset(str(tmp_path/'stage.lance')).to_table().to_pylist()
    assert original == [{'id': 'b', 'value': 1}, {'id': 'a', 'value': 1}]
    second = child(mode)
    saved = lance.dataset(str(tmp_path/'stage.lance'))
    if mode == 'resume':
        assert second.returncode == 0, second.stderr
        assert saved.version == 8
        # The committed batch is not rewritten; remaining rows may reorder.
        rows = saved.to_table().to_pylist()
        assert rows[:2] == original
        assert sorted(rows[2:], key=lambda r: r['id']) == [{'id': key, 'value': 1} for key in 'cdefghijklmnop']
        result = json.loads((tmp_path/'result.json').read_text())
        assert [r['id'] for r in result[:2]] == ['b', 'a'] and sorted(r['id'] for r in result[2:]) == list('cdefghijklmnop')
        assert [r['saved']['version'] for r in result] == [version for version in range(1,9) for _ in range(2)]
    else:
        assert second.returncode != 0, second.stderr
        assert 'BUDGET_EXCEEDED' in second.stderr and 'original batch window' in second.stderr, second.stderr
        assert saved.version == 1 and saved.to_table().to_pylist() == original
