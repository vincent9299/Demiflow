"""Named model policies use the original sender at each real HTTP attempt."""
from contextlib import contextmanager
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time

import pytest

from demiflow import data
from demiflow.embeddings import EmbeddingModel
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import QuotaLimit, RateLimit, RequestPolicyDeclaration, RequestResourceDeclaration
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.operator_llm.parser import parse_prompt_pack
from demiflow.secrets import Secret
from test_map_prompt_async import PACK


@pytest.fixture
def model_server(monkeypatch):
    state = dict(calls=[], active=0, peak=0, failed_once=False)
    lock=threading.Lock()
    class Handler(BaseHTTPRequestHandler):
        def respond(self, body):
            with lock:
                state['calls'].append((self.command,self.path,self.headers.get('Authorization'),body,time.monotonic()))
                state['active']+=1
                state['peak']=max(state['peak'],state['active'])
            try:
                time.sleep(.03)
                if self.command=='GET':
                    value={'data':[{'id':'mock-model','capabilities':{'model_revision':'r1',
                        'batch':{'supported':True,'quality_verified':True,'max_size':8,'evidence_sha256':'proof'}}}]}
                elif self.path.endswith('/systemone_batch'):
                    value={'model':'mock-model','evidence_sha256':'proof','responses':[
                        {'answers':{'match':{'type':'noul','noul':.8}}} for _ in body['requests']]}
                elif self.path.endswith('/embeddings'):
                    value={'model':'mock-model','data':[{'index':i,'embedding':[3.,4.]} for i,_ in enumerate(body['input'])]}
                else:
                    value={'choices':[{'message':{'content':'{"result":"ok"}'}}]}
                raw=json.dumps(value).encode()
                status = 200
                if self.command=='POST':
                    if state.get('failures_remaining',0):
                        state['failures_remaining']-=1
                        status=429
                    elif state.get('retry_once') and not state['failed_once']:
                        state['failed_once']=True
                        status=429
                self.send_response(status)
                self.send_header('Content-Type','application/json')
                self.send_header('Content-Length',str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
            finally:
                with lock: state['active']-=1
        def do_GET(self): self.respond(None)
        def do_POST(self): self.respond(json.loads(self.rfile.read(int(self.headers['Content-Length']))))
        def log_message(self,*args): pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    worker=threading.Thread(target=server.serve_forever,daemon=True);worker.start()
    state['origin']=f'http://127.0.0.1:{server.server_port}'
    state['base']=state['origin']+'/v1'
    monkeypatch.setenv('TEST_PROMPT_URL',state['base']);monkeypatch.setenv('TEST_PROMPT_KEY','original-key')
    try: yield state
    finally: server.shutdown();server.server_close();worker.join()


def configuration(state, mode='thread'):
    return ExecutionConfig(worker_mode=mode,workers=4,partitions=1,batch_rows=1,
        request_policies={name:RequestPolicyDeclaration(accounts=('account',),egresses=('direct',),services=('replica',)) for name in ('p','q')},
        request_resources={
            'account':RequestResourceDeclaration('account','same-account',credential_ref=Secret('TEST_PROMPT_KEY'),origins=(state['origin'],)),
            'direct':RequestResourceDeclaration('egress','direct',egress_identity_kind='entry'),
            'replica':RequestResourceDeclaration('replica','same-replica',endpoint=state['base']),
            'target':RequestResourceDeclaration('target','target',origins=(state['origin'],),limit=QuotaLimit(1,RateLimit(1,.04)))})


@pytest.mark.parametrize('mode',['thread','process'])
@pytest.mark.parametrize('kind',['routed','embedding'])
def test_original_model_sender_enforces_shared_actual_target_and_returns_shares(model_server,tmp_path,mode,kind):
    state=model_server
    with RunContext.start(tmp_path/'run',execution=configuration(state,mode),limits={'max_requests':6}) as run:
        if kind=='routed':
            ds=data.from_items([{'item':str(i),'route':'a' if i%2 else 'b'} for i in range(6)]).map_prompt(
                'enrich',config=parse_prompt_pack(PACK),inputs={'payload':'item'},output='answer',max_requests=6,
                concurrency=4,queue_depth=2,route='route',routes={
                    'a':{'concurrency':2,'request_policy':'p'},'b':{'concurrency':2,'request_policy':'q'}},
                options={'verify_model':True})
        else:
            ds=data.from_items([{'text':str(i)} for i in range(6)]).map_embeddings(
                model=EmbeddingModel('mock-model','r1',2,state['base'],api_key_env='TEST_PROMPT_KEY'),
                inputs={'text':'text'},batch_size=1,concurrency=3,request_policy='p',max_requests=6)
        rows=ds.take_all(max_rows=6,max_bytes=65536)
        assert len(rows)==6
        assert all(row.get('answer')=='ok' if kind=='routed' else len(row['embedding'])==2 for row in rows)
        with run.journal._connection() as db:
            assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()[0]==6
        assert not run.request_shares._senders
    assert state['peak']==1
    posts=[call for call in state['calls'] if call[0]=='POST']
    assert len(posts)==6
    assert all(call[2]=='Bearer original-key' for call in state['calls'])
    assert len([call for call in state['calls'] if call[0]=='GET'])==(2 if kind=='routed' else 0)
    assert all(b[4]-a[4]>=.025 for a,b in zip(state['calls'],state['calls'][1:]))


def test_unknown_reference_rejects_before_source_and_policy_dict_or_proxy_is_not_accepted(model_server,tmp_path,monkeypatch):
    def no_source(*args,**kwargs): raise AssertionError('unknown reference must precede source snapshot')
    import demiflow.execution.action_driver.dataflow as driver
    monkeypatch.setattr(driver,'snapshot_source',no_source)
    with pytest.raises(DataflowError,match='Unknown run request policy'):
        with RunContext.start(tmp_path/'run',execution=configuration(model_server)):
            data.from_items([{'item':1}]).map_prompt('enrich',config=parse_prompt_pack(PACK),
                inputs={'payload':'item'},output='answer',request_policy='missing',max_requests=1).run()
    with pytest.raises(TypeError,match='name a run'):
        data.from_items([]).map_prompt('enrich',config=parse_prompt_pack(PACK),inputs={'payload':'item'},output='answer',request_policy={'enabled':True})
    with pytest.raises(DataflowError,match='trust_env=False'):
        data.from_items([]).map_prompt('enrich',config=parse_prompt_pack(PACK),inputs={'payload':'item'},output='answer',request_policy='p',options={'trust_env':True})
    assert not model_server['calls']


@pytest.mark.parametrize('mode',['thread','process'])
def test_named_batch_has_one_actual_post_per_vector_and_original_row_budget(model_server,tmp_path,monkeypatch,mode):
    from test_prompt_systemone import PACK as BATCH_PACK
    state=model_server
    monkeypatch.setenv('TEST_SYSTEMONE_URL',state['base'])
    pack=BATCH_PACK.replace('name: mock-decision','name: mock-model').replace(
        'base_url_env: TEST_SYSTEMONE_URL','base_url_env: TEST_SYSTEMONE_URL\n      api_key_env: TEST_PROMPT_KEY')
    with RunContext.start(tmp_path/'run',execution=configuration(state,mode),limits={'max_requests':6}) as run:
        rows=data.from_items([{'item':i} for i in range(6)]).map_prompt('match',config=parse_prompt_pack(pack),
            inputs={'payload':'item'},output='answer',max_requests=6,request_policy='p',concurrency=4,
            options={'model_revision':'r1','systemone_batch':{'max_size':4,'wait_ms':100}}).take_all(max_rows=6,max_bytes=65536)
        assert len(rows)==6 and all(row['answer']['noul']==.8 for row in rows)
        with run.journal._connection() as db:
            assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()[0]==6
            assert db.execute('SELECT count(*) FROM calls WHERE response_json IS NOT NULL').fetchone()[0]==6
        assert not run.request_shares._senders
    posts=[call for call in state['calls'] if call[0]=='POST']
    assert 1 <= len(posts)<6 and sum(len(call[3]['requests']) for call in posts)==6
    assert len([call for call in state['calls'] if call[0]=='GET'])==1
    assert state['peak']==1


def test_named_retry_reacquires_original_http_share_and_charges_each_attempt(model_server,tmp_path):
    state=model_server;state['retry_once']=True
    with RunContext.start(tmp_path/'run',execution=configuration(state),limits={'max_requests':2}) as run:
        rows=data.from_items([{'item':'x'}]).map_prompt('enrich',config=parse_prompt_pack(PACK),
            inputs={'payload':'item'},output='answer',max_requests=2,request_policy='p',
            options={'verify_model':True,'http_error_retry':{'statuses':[429],'max_retries':1,'backoff_s':[0]}}).take_all(max_rows=1,max_bytes=65536)
        assert rows==[{'item':'x','answer':'ok'}]
        assert run.journal.budget_consumed('requests')==2
    assert [call[0] for call in state['calls']]==['GET','POST','POST']
    assert state['calls'][2][4]-state['calls'][1][4]>=.025
