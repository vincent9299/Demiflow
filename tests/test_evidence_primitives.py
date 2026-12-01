"""Generic contract tests; no external website or provider calls."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import asyncio
import gzip
from pathlib import Path
import httpx
import lance
import pyarrow as pa
import pytest
from demiflow.collect.documents import store_document,read_document,DocumentError
from demiflow.collect.web import WebClient
from demiflow.services.request_limits import RequestGate, ServiceStopped
from demiflow import data
from demiflow.lance.model import LanceWriteSpec
from demiflow.execution.pipeline.run_context import RunContext


class Bytes(httpx.AsyncByteStream):
    def __init__(self,value):self.value=value
    async def __aiter__(self):
        for i in range(0,len(self.value),13):yield self.value[i:i+13]


def response(body=b'',code=200,**headers):
    return httpx.Response(code,headers=headers,stream=Bytes(body))


def test_document_structure_and_immutable_integrity(tmp_path):
    body=b'<html><title>Source</title><nav>navigation</nav><article><h1>Scope</h1><p>A condition.</p><table><tr><th>Stage</th><th>Value</th></tr><tr><td>Adult</td><td>X</td></tr></table><figure><figcaption>Caption</figcaption></figure></article><footer>footer</footer></html>'
    args=dict(url='https://example.org',final_url='https://example.org',content_type='text/html',retrieved_at='fixed')
    ref=store_document(tmp_path,body,**args)
    doc=read_document(ref)
    assert doc['source']['title']=='Source'
    assert {'heading','paragraph','table','caption'}<={b['kind'] for b in doc['blocks']}
    assert 'navigation' not in str(doc['blocks']) and 'footer' not in str(doc['blocks'])
    assert doc['blocks'][2]['text'].startswith('Stage | Value\nAdult | X')
    assert store_document(tmp_path,body,**args)==ref
    from urllib.parse import urlsplit
    Path(urlsplit(ref['uri']).path).write_bytes(b'corrupt')
    with pytest.raises(DocumentError,match='sha256'):read_document(ref)


def test_ordinary_batch_writer_preserves_fixed_versions_and_explicit_merge_keys(tmp_path):
    schema=pa.schema([('id',pa.string()),('value',pa.int64())]);uri=str(tmp_path/'rows.lance')
    rows=[{'id':str(i),'value':i} for i in range(5)]
    with RunContext.start(tmp_path/'run'),_local_execution(batch_rows=2):
        result=data.from_items(rows).write(LanceWriteSpec(uri,schema=schema,mode='create'),mode='create',commit_scope='batch').run()
    receipt,=result.write_receipts.values();old=dict(receipt['data']['reference'])
    assert old=={'uri':uri,'version':3} and lance.dataset(**old).to_table().to_pylist()==rows
    # Overwrite is a new declared write; its original version stays readable.
    with RunContext.start(tmp_path/'overwrite'):
        data.from_items([{'id':'0','value':9}]).write(
            LanceWriteSpec(uri,schema=schema,mode='overwrite',expected_version=3),mode='overwrite').run()
    assert lance.dataset(**old).count_rows()==5 and lance.dataset(uri).to_table().to_pylist()==[{'id':'0','value':9}]
    # Merge owns key uniqueness explicitly. Ordinary append never silently deduplicates.
    with pytest.raises(ValueError,match='unique|duplicate'):
        # Merge's real preparation process reserves 288 MiB beside the worker.
        with RunContext.start(tmp_path/'bad-merge',limits={'memory_bytes':1024**3,
                'max_row_bytes':65536,'max_batch_bytes':1024**2}):
            data.from_items([{'id':'0','value':9}]*2).write(LanceWriteSpec(uri,schema=schema,
                mode='merge',on=['id'],expected_version=4,when_not_matched='error'),mode='merge').run()
    assert lance.dataset(uri).version==4


def test_gate_limits_and_service_stop():
    async def run():
        gate=RequestGate(2,failures=2)
        async def one():
            async with gate.enter():await asyncio.sleep(.001)
        await asyncio.gather(*(one() for _ in range(12)))
        assert gate.peak==2 and gate.active==0
        gate.result(transient=True);gate.result(success=True);gate.result(transient=True)
        with pytest.raises(ServiceStopped):gate.result(transient=True)
        with pytest.raises(ServiceStopped):
            async with gate.enter():pass
    asyncio.run(run())






def test_explicit_role_counting_scales_with_system_content():
    from demiflow.operator_llm.tokens import TextTokenCounter
    profile={'encoding':'o200k_base','tokens_per_message':3,'reply_tokens':6,'models':['fixture'],
             'context_tokens':40000,'max_output_tokens':8000,'verification':'synthetic repeated system accounting',
             'verified':False,'role_content_copies':{'system':2}}
    counter=TextTokenCounter(profile)
    messages=[{'role':'system','content':'Return JSON.'},{'role':'user','content':'银杏'}]
    base=counter.messages(messages)
    messages[0]['content']+=' A new property.'
    difference=counter.text(messages[0]['content'])-counter.text('Return JSON.')
    assert counter.messages(messages)-base==2*difference








def test_unknown_write_is_reconciled_before_delivery(tmp_path,monkeypatch):
    from demiflow.execution.checkpoint import commit
    uri=str(tmp_path/'out.lance');seen=tmp_path/'delivered'
    schema=pa.schema([('id',pa.string()),('v',pa.int64())])
    def after(row):
        seen.write_text(row['id']);return row
    def execute():
        return data.from_items([{'id':'a','v':1}]).write(
            LanceWriteSpec(uri,schema=schema,mode='create'),mode='create').map(after).take_all(max_rows=1,max_bytes=65536)
    def fault(name,commit_id):
        if name!='after_sink_commit_before_receipt':return
        fact=run.journal.execution_commit(commit_id)
        if 'lance' in fact['prepared']['sinks']:
            raise OSError('receipt lost after successful commit')
    with pytest.raises(OSError,match='receipt lost'):
        with RunContext.start(tmp_path/'run') as run:
            ref=run.ref
            with monkeypatch.context() as patch:
                patch.setattr(commit,'fault_point',fault)
                execute()
    assert not seen.exists() and lance.dataset(uri).version==1
    with RunContext.resume(ref):
        assert execute()==[{'id':'a','v':1}]
    assert seen.read_text()=='a' and lance.dataset(uri).version==1


def test_request_gate_host_pacing_is_not_hidden_concurrency():
    async def run():
        gate=RequestGate(2,interval_s=.025);starts=[]
        async def one():
            async with gate.enter():starts.append(asyncio.get_running_loop().time());await asyncio.sleep(.03)
        await asyncio.gather(*(one() for _ in range(4)))
        assert gate.peak<=2 and all(b-a>=.024 for a,b in zip(starts,starts[1:]))
    asyncio.run(run())


def test_empty_results_with_engine_failures_are_not_normal_no_results(tmp_path):
    async def run():
        client=WebClient(cache_path=tmp_path/'cache.sqlite',object_directory=tmp_path/'objects',search_url='https://s.example/search')
        client.client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r:response(
            b'{"results":[],"unresponsive_engines":[["engine","timeout"]]}',**{'content-type':'application/json'})))
        result=await client.search('q')
        assert result['status']=='search_incomplete' and 'timeout' in result['reason']
        await client.aclose()
    asyncio.run(run())


def test_http_200_engine_failures_stop_new_searches_and_preserve_receipt(tmp_path):
    async def run():
        calls=[]
        def handler(req):
            calls.append(req.url.params['q'])
            if req.url.params['q']=='healthy':
                return response(b'{"results":[]}',**{'content-type':'application/json'})
            return response(b'{"results":[],"unresponsive_engines":[["engine","too many requests"]]}',
                            **{'content-type':'application/json'})
        client=WebClient(cache_path=tmp_path/'cache.sqlite',object_directory=tmp_path/'objects',
                         search_url='https://s.example/search',failure_limit=2,retries=1)
        client.client=httpx.AsyncClient(transport=httpx.MockTransport(handler))
        try:
            assert (await client.search('first-failure'))['status']=='search_incomplete'
            assert (await client.search('healthy'))['status']=='no_results'
            assert client.search_gate.consecutive==0
            assert (await client.search('second-failure'))['status']=='search_incomplete'
            last=await client.search('third-failure')
            assert last['status']=='search_incomplete' and 'too many requests' in last['reason']
            assert client.snapshot_metrics()['admission']['search']['stopped']=='service_consecutive_failure_limit'
            assert await client.search('third-failure')==last  # saved receipt, not an interrupted placeholder
            with pytest.raises(ServiceStopped):await client.search('must-not-send')
            assert calls==['first-failure','healthy','second-failure','third-failure']
        finally:await client.aclose()
    asyncio.run(run())


def test_search_pacing_is_shared_by_queries_and_cache_does_not_consume_slots(tmp_path):
    async def run():
        starts=[]
        def handler(req):
            starts.append(asyncio.get_running_loop().time())
            return response(b'{"results":[]}',**{'content-type':'application/json'})
        client=WebClient(cache_path=tmp_path/'cache.sqlite',object_directory=tmp_path/'objects',
                         search_url='https://s.example/search',search_concurrency=3,search_interval_s=.05)
        client.client=httpx.AsyncClient(transport=httpx.MockTransport(handler))
        try:
            results=await asyncio.gather(*(client.search(str(i)) for i in range(4)))
            assert all(r['status']=='no_results' for r in results)
            assert len(starts)==4 and all(b-a>=.045 for a,b in zip(starts,starts[1:]))
            await client.search('0')
            assert len(starts)==4 and client.search_gate.admitted==4
        finally:await client.aclose()
    asyncio.run(run())


def test_search_initial_pacing_is_outside_network_deadline_but_redirect_wait_is_inside(tmp_path):
    async def run():
        web=WebClient(cache_path=tmp_path/'search.sqlite',search_url='https://search.example/',
                      search_interval_s=.05,timeout_s=.01,retries=0)
        calls=[]
        async def hop(url,totals,params=None,**kwargs):
            calls.append(url)
            if url.endswith('/redirect'):return 302,{'location':'/final'},b'',url
            return 200,{},b'{"results":[]}',url
        web._hop=hop
        try:
            assert (await web.search('one'))['status']=='no_results'
            assert (await web.search('two'))['status']=='no_results'
            result=await web._get('https://search.example/redirect')
            assert result['status']=='network_error'
            assert calls==['https://search.example/','https://search.example/','https://search.example/redirect']
        finally:await web.aclose()
    asyncio.run(run())
