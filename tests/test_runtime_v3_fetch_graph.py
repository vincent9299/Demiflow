"""Ordinary multi-input fetch preserves invocation identity and original accounting."""
import pytest
from demiflow import data
from demiflow.collect import FetchPolicy,HttpSource
from demiflow.objects import ObjectRef
from demiflow.execution.pipeline.run_context import RunContext
from test_raw_fetch import BODY,origin_server
from test_runtime_v3_native_rpc_replay import IntentionalInterruption


def _fetch(tmp_path,url,key,*,output='result',source=None):
    source=source if source is not None else data.from_items([{'key':key,'request':{'uri':url+'/file'}}])
    return source.map_fetch(output=output,policy=FetchPolicy(max_object_bytes=128*1024,
        http=HttpSource(allow_private=True)),concurrency=1)


def _scopes(run,count):
    with run.journal._connection() as db:
        ids=[r[0] for r in db.execute('SELECT scope_id FROM runtime_raw_scopes')]
        assert len(set(ids))==count
        assert db.execute('SELECT sum(requests),sum(finalized) FROM runtime_raw_attempts').fetchone()==(count,count)
        assert db.execute("SELECT count(*) FROM runtime_receipts WHERE sink_id='raw'").fetchone()==(0,)
    assert run.journal.budget_consumed('requests')==count
    assert run.journal.budget_consumed('raw_wire_bytes')==count*len(BODY)
    return set(ids)


@pytest.mark.parametrize('shared',[False,True])
def test_nested_fetch_union_keeps_occurrences_and_original_charges(tmp_path,shared):
    with origin_server() as (url,calls),RunContext.start(tmp_path/'run') as run:
        left=_fetch(tmp_path,url,1);right=left if shared else _fetch(tmp_path,url,2)
        rows=left.union(right).take_all(max_rows=8,max_bytes=1024**2)
        assert sorted(row['key'] for row in rows)==([1,1] if shared else [1,2])
        _scopes(run,1 if shared else 2)
        assert calls['/file']==(1 if shared else 2)
        assert run.journal.execution_commits('action-1')[-1]['status']=='acked'
        assert all(ObjectRef(**row['result']['raw_ref']).read(max_bytes=len(BODY))==BODY for row in rows)


def test_sequential_fetches_keep_distinct_original_request_scopes(tmp_path):
    with origin_server() as (url,calls),RunContext.start(tmp_path/'run') as run:
        first=_fetch(tmp_path,url,1,output='first')
        rows=_fetch(tmp_path,url,1,output='second',source=first).take_all(max_rows=8,max_bytes=1024**2)
        assert len(rows)==1 and calls['/file']==2
        _scopes(run,2)
        assert all(ObjectRef(**rows[0][name]['raw_ref']).read(max_bytes=len(BODY))==BODY for name in ('first','second'))


def test_fetch_graph_read_does_not_mutate_declarations(tmp_path):
    from dataclasses import asdict
    from demiflow.collect.fetch_declaration import FetchDeclaration,FetchFactory
    with origin_server() as (url,calls),RunContext.start(tmp_path/'run'):
        ds=_fetch(tmp_path,url,1)
        spec=ds._plan.operations[-1].callable
        assert spec.target is FetchFactory
        declaration,=spec.constructor_args
        assert type(declaration) is FetchDeclaration
        before=asdict(declaration)
        assert ds.take_all(max_rows=8,max_bytes=1024**2)[0]['result']['status']=='ok'
        assert asdict(declaration)==before and calls['/file']==1


@pytest.mark.parametrize('nested',[False,True])
def test_fetch_graph_confirmed_output_replay_does_not_repeat_requests(tmp_path,nested):
    with origin_server() as (url,calls):
        def execute():
            if nested:return _fetch(tmp_path,url,1).union(_fetch(tmp_path,url,2)).take_all(max_rows=8,max_bytes=1024**2)
            source=data.from_items([{'key':key,'request':{'uri':url+'/file'}} for key in (1,2)])
            return _fetch(tmp_path,url,None,source=source).take_all(max_rows=8,max_bytes=1024**2)
        with pytest.raises(IntentionalInterruption):
            with RunContext.start(tmp_path/'run') as run:
                ref=run.ref;rows=execute();scopes=_scopes(run,2)
                commits=run.journal.execution_commits('action-1')
                assert commits[-1]['status']=='acked'
                raise IntentionalInterruption
        with RunContext.resume(ref) as resumed:
            assert execute()==rows
            assert _scopes(resumed,2)==scopes
            assert resumed.journal.execution_commits('action-1')==commits
        assert sorted(row['key'] for row in rows)==[1,2] and calls['/file']==2


# Retired: a raw-only subcommit before any ordinary Dataset cut. Unknown transport
# admission/close and recovery fencing remain in test_map_fetch_native_material;
# the original ordinary checkpoint ACK now owns confirmed result replay above.
