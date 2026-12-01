"""Real ordinary search results, shared request accounting and confirmed replay."""
import pytest

from demiflow import data
from demiflow.collect.search_contract import session_declaration
from demiflow.execution.pipeline.run_context import RunContext
from test_native_search_runtime import engines, server
from test_search_ordinary_kernel import session as _session, dataset
from test_runtime_v3_native_rpc_replay import IntentionalInterruption


def _dataset(session,query='oak'):
    return dataset(session,(query,))


def _attempts(run,count):
    with run.journal._connection() as db:
        assert db.execute("SELECT count(*) FROM runtime_receipts WHERE sink_id='search'").fetchone()==(0,)
        assert db.execute('SELECT count(*),sum(finalized) FROM runtime_raw_attempts').fetchone()==(count,count)
    assert run.journal.budget_consumed('requests')==count
    assert run.journal.budget_consumed('raw_disk_bytes')==0


def test_standalone_search_uses_original_accounting_and_generic_metrics(tmp_path,engines,server):
    session=_session(tmp_path,engines)
    before=session_declaration(session)
    with RunContext.start(tmp_path/'run') as run:
        ds=_dataset(session)
        rows=ds.take_all(max_rows=8,max_bytes=1024**2)
        assert len(rows)==1 and rows[0]['found'][0]['status']=='ok'
        assert rows[0]['found'][0]['candidates'] and len(server[1])==1
        assert run.journal.execution_commits('action-1')[-1]['status']=='acked'
        _attempts(run,1)
        observed,=ds.execution_metadata().diagnostics['operators']
        assert observed['scope']=='attempt'
        assert observed['counters']['search.http_requests']==observed['counters']['search.search_requests']==1
    # Captured configuration stays cold; worker instances own runtime resources.
    assert session_declaration(session)==before and session.native is None


def test_search_confirmed_output_resume_never_repeats_http(tmp_path,engines,server):
    with pytest.raises(IntentionalInterruption):
        with RunContext.start(tmp_path/'run') as run:
            ref=run.ref
            rows=_dataset(_session(tmp_path,engines)).take_all(max_rows=8,max_bytes=1024**2)
            commits=run.journal.execution_commits('action-1')
            assert commits[-1]['status']=='acked'
            raise IntentionalInterruption
    assert len(server[1])==1
    for cache in tmp_path.glob('*.sqlite*'):
        if cache.is_file():cache.unlink()
    with RunContext.resume(ref) as resumed:
        assert _dataset(_session(tmp_path,engines)).take_all(max_rows=8,max_bytes=1024**2)==rows
        assert resumed.journal.execution_commits('action-1')==commits
        _attempts(resumed,1)
    assert len(server[1])==1


def test_independent_union_searches_share_cold_declaration_with_distinct_accounting(tmp_path,engines,server):
    session=_session(tmp_path,engines)
    with RunContext.start(tmp_path/'run') as run:
        rows=_dataset(session,'oak').union(_dataset(session,'pine')).take_all(max_rows=8,max_bytes=1024**2)
        assert sorted(row['found'][0]['query'] for row in rows)==['oak','pine']
        assert len(server[1])==2
        _attempts(run,2)
    assert session.native is None


def test_fetch_then_search_uses_original_request_accounting(tmp_path,engines,server):
    from demiflow.collect import FetchPolicy,HttpSource
    from demiflow.objects import ObjectRef
    from test_raw_fetch import origin_server,BODY
    session=_session(tmp_path,engines)
    with origin_server() as (url,calls),RunContext.start(tmp_path/'run') as run:
        ds=(data.from_items([{'request':{'uri':url+'/file'},'queries':[{'query':'oak'}]}])
            .map_fetch(policy=FetchPolicy(max_object_bytes=128*1024,http=HttpSource(allow_private=True)),concurrency=1)
            .map_search_web(requests='queries',output='found',session=session,query_concurrency=1,concurrency=1,queue_depth=1))
        rows=ds.take_all(max_rows=8,max_bytes=1024**2)
        assert len(rows)==1 and rows[0]['result']['raw_ref'] and rows[0]['found'][0]['status']=='ok'
        assert ObjectRef(**rows[0]['result']['raw_ref']).read(max_bytes=len(BODY))==BODY
        _attempts(run,2)
    assert calls['/file']==1 and len(server[1])==1 and session.native is None


def test_search_stream_consumer_retains_generic_metrics(tmp_path,engines,server):
    with RunContext.start(tmp_path/'run'):
        stats=_dataset(_session(tmp_path,engines)).run_stream()
    assert stats.emitted==1 and len(server[1])==1
    observed,=stats.metrics['operators']
    assert observed['counters']['search.http_requests']==1


# Retired: per-row NativeSearchResultSink commits and StreamResources late binding.
# Unknown paid HTTP remains covered by test_search_ordinary_kernel's lost child and
# test_search_request_shares' killed sender; confirmed replay is exercised above.


def test_ordinary_stream_lifecycle_does_not_import_http_client():
    import subprocess
    import sys
    import textwrap

    probe = textwrap.dedent("""
        import sys
        sys.modules['httpx'] = None
        from demiflow import data

        class Actor:
            async def astart(self):
                self.started = True
            async def __call__(self, row):
                assert self.started
                return {'id': row['id'] + 1}

        actor = Actor()
        rows = [{'id': 1}]
        ds = data.from_items(rows).map_async(actor, concurrency=1, queue_depth=1)
        assert ds.take_all(max_rows=128, max_bytes=65536) == [{'id': 2}]
        assert ds.run_stream().emitted == 1
        assert 'demiflow.collect.operators' not in sys.modules
    """)
    subprocess.run([sys.executable, '-B', '-c', probe], check=True, timeout=30)
