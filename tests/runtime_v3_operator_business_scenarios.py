"""D15 business composition through ordinary kernels, material and output contracts."""
from contextlib import contextmanager
from dataclasses import replace
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
from unittest.mock import patch


def body(key):
    return ('Verified ordinary content for ' + key).encode()


@contextmanager
def external_transport():
    calls=[]
    class Handler(BaseHTTPRequestHandler):
        protocol_version='HTTP/1.1'
        def log_message(self,*args):pass
        def do_GET(self):
            parsed=urlsplit(self.path)
            calls.append((parsed.path,self.headers.get('Authorization')))
            status=200
            if parsed.path=='/search':
                query=parse_qs(parsed.query)['q'][0]
                payload=json.dumps({'results':[{'url':base+'/objects/'+query+'-'+str(i),
                    'title':query+'-'+str(i),'content':'ordinary content'} for i in range(2)]}).encode()
            else:
                key=parsed.path.rsplit('/',1)[-1]
                status=404 if key=='pine-1' else 200
                payload=b'' if status==404 else body(key)
            self.send_response(status)
            self.send_header('Content-Type','application/json')
            self.send_header('Content-Length',str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    base=f'http://127.0.0.1:{server.server_port}'
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:yield base,calls
    finally:server.shutdown();server.server_close();thread.join()


def requests(row):
    for result in row['found']:
        assert result['status']=='ok'
        for candidate in result['candidates']:
            key=candidate['title']
            yield {'key':key,'request':{'uri':candidate['url'],
                'expected_sha256':'0'*64 if key=='oak-1' else hashlib.sha256(body(key)).hexdigest()}}


def result_row(row):
    from demiflow.objects import ObjectRef
    value=row['result']
    if value['status']=='ok':
        raw=ObjectRef(**value['raw_ref']).read(max_bytes=65536)
        assert raw==body(row['key'])
        return {'key':row['key'],'status':'ok','sha256':hashlib.sha256(raw).hexdigest()}
    assert value['raw_ref'] is None
    return {'key':row['key'],'status':value['reason'],'sha256':None}


def visible(row, *, target):
    actual=[json.loads(line) for line in Path(target).read_text().splitlines()]
    assert len(actual)==4 and row in actual
    return row


def build(root,base):
    from demiflow import data
    from demiflow.collect import SearchConfig,FetchPolicy,HttpSource
    from demiflow.collect.session import WebSession
    engine={'name':'ordinary','module':'tests.native_search_fixtures.adapter','revision':'fixture-v1',
            'base_url':base+'/search','enable_http':True,'weight':1}
    session=WebSession(cache_path=root/'search.sqlite',object_directory=root/'search-objects',
        search=SearchConfig(engines=(engine,),language='en',host_interval_s=0,workers=1,
                            max_bytes=65536,max_results=8))
    return (data.from_items([{'queries':[{'query':query}]} for query in ('oak','pine')])
        .map_search_web(requests='queries',output='found',session=session,
                        query_concurrency=1,concurrency=1,queue_depth=1,request_policy='shared')
        .flat_map(requests)
        .map_fetch(policy=FetchPolicy(max_object_bytes=65536,max_attempts=1,
                    http=HttpSource(allow_private=True)),max_bytes=65536,concurrency=1,request_policy='shared')
        .map(result_row)
        .write(data.FileWriteTarget('json',str(root/'confirmed.jsonl')),mode='overwrite')
        .map(visible,fn_kwargs={'target':str(root/'confirmed.jsonl')}))


def run_business(root,provider='local',*,recover=True,worker_mode='process'):
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.journal.run_journal import RunJournal
    from runtime_v3_residency_scenarios import _provider
    from test_map_fetch_request_shares import _execution
    from test_runtime_v3_native_rpc_replay import IntentionalInterruption
    root=Path(root);root.mkdir(parents=True,exist_ok=True)
    with external_transport() as (base,calls), patch.dict('os.environ',
            {'DF_TEST_FETCH_KEY':'ordinary-business-fixture'}):
        fx=SimpleNamespace(root=root,provider=provider)
        with _provider(fx,workers=4):
            execution=replace(_execution(base,worker_mode=worker_mode),workers=4)
            try:
                with RunContext.start(root/'run',execution=execution) as run:
                    rows=build(root,base).take_all(max_rows=4,max_bytes=2*1024**2)
                    reference=run.ref
                    commits=run.journal.execution_commits('action-1')
                    assert commits[-1]['status']=='acked'
                    assert run.journal.budget_consumed('requests')==6
                    assert run.journal.budget_consumed('raw_disk_bytes')==0
                    assert not run.request_shares._senders
                    if recover:raise IntentionalInterruption
            except IntentionalInterruption:
                assert recover
            assert sorted((r['key'],r['status']) for r in rows)==[
                ('oak-0','ok'),('oak-1','sha256_mismatch'),('pine-0','ok'),('pine-1','not_found')]
            assert len(calls)==6 and all(auth=='Bearer ordinary-business-fixture' for _,auth in calls)
            if recover:
                with RunContext.resume(reference) as resumed:
                    assert build(root,base).take_all(max_rows=4,max_bytes=2*1024**2)==rows
                    assert resumed.journal.execution_commits('action-1')==commits
                    assert resumed.journal.budget_consumed('requests')==6
                assert len(calls)==6
            visible_rows=[json.loads(line) for line in (root/'confirmed.jsonl').read_text().splitlines()]
            assert visible_rows==rows
            with RunJournal(reference.directory)._connection() as db:
                assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='queue_tasks'").fetchone()
                assert db.execute("SELECT count(*) FROM runtime_receipts WHERE sink_id IN ('raw','search')").fetchone()==(0,)
                requests_,wire,unfinished=db.execute(
                    'SELECT sum(requests),sum(used),sum(1-finalized) FROM runtime_raw_attempts').fetchone()
                assert requests_==6 and wire>0 and unfinished==0
            return {'rows':rows,'http_requests':len(calls),'charged_requests':requests_,
                'wire_bytes':wire,'confirmed_replay':recover,'confirmed_output':str(root/'confirmed.jsonl'),
                'native_scopes':[str(root/'run')]}


def operator_full_business(fx,fault=None):
    if fault is not None:raise ValueError('ordinary business includes its explicit confirmed recovery')
    return run_business(fx.root/'ordinary-business',fx.provider,recover=True)
