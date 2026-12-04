"""None means a proven inapplicable account/service, never a missing credential."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import (
    QuotaLimit, RequestIdentity, RequestPolicyDeclaration, RequestResourceDeclaration,
)
from demiflow.execution.journal.request_shares import RequestShareState
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.secrets import Secret
from test_runtime_v3_request_shares import binding, lease


def original_authority(*, unknown_account=False, mixed_target=False, restricted_pair=False):
    _,bounds=resolve_runtime_policy({}, {}, provider='local')
    return RequestShareState(run_id='run',fence='fence',quota_epoch=1,bounds=bounds,
        policies={'p':RequestPolicyDeclaration(accounts=('account',),egresses=('egress',),services=('service',),
            allowed_pairs=(('account','egress'),) if restricted_pair else None)},
        resources={
            'account':RequestResourceDeclaration('account','model',origins=() if unknown_account else ('https://model.example',),
                credential_ref=None if unknown_account else Secret('TEST_MODEL_KEY')),
            'egress':RequestResourceDeclaration('egress','direct',egress_identity_kind='entry',limit=QuotaLimit(1)),
            'service':RequestResourceDeclaration('replica','model',endpoint='https://model.example/v1'),
            **({} if mixed_target else {'model':RequestResourceDeclaration('target','model-origin',origins=('https://model.example',))}),
            'cdn':RequestResourceDeclaration('target','cdn-origin',origins=(('https://cdn.example','https://model.example') if mixed_target else ('https://cdn.example',)),limit=QuotaLimit(1))})


def test_original_authority_allows_only_proven_cross_origin_absence_and_keeps_egress():
    state=original_authority();sender=binding(state,'worker',policies=('p',));state.register_sender(sender)
    identity=RequestIdentity('p',None,'egress','cdn',None)
    assert len(lease(state,sender,1,identity=identity))==2
    for forged in (replace(identity,target='model'),replace(identity,egress=None)):
        with pytest.raises(DataflowError,match='member selection'):
            lease(state,sender,2,identity=forged)


@pytest.mark.parametrize('options',[{'unknown_account':True},{'mixed_target':True},{'restricted_pair':True}])
def test_unknown_origins_intersecting_targets_or_explicit_pairs_cannot_use_missing_identity(options):
    state=original_authority(**options);sender=binding(state,'worker',policies=('p',));state.register_sender(sender)
    with pytest.raises(DataflowError):
        lease(state,sender,1,identity=RequestIdentity('p',None,'egress','cdn',None))


def test_real_sender_rejects_missing_same_origin_or_hidden_credentials(monkeypatch):
    from types import SimpleNamespace
    import httpx
    from demiflow.execution.operator_bindings.http_request_route import HttpRequestRoute
    from demiflow.execution.operator_bindings.model_request_sender import ModelRequestSender
    monkeypatch.setenv('TEST_MODEL_KEY','secret')
    state=original_authority()
    route=HttpRequestRoute(SimpleNamespace(),None,'p',keys=state.keys,select_resources=False)
    sender=ModelRequestSender(None,'node','p',1);sender.route=route
    for url,headers in [('https://model.example/v1/chat/completions',{}),
                        ('https://cdn.example/asset.png',{'X-Api-Key':'hidden'}),
                        ('https://cdn.example/asset.png',{'Authorization':'Bearer secret'})]:
        with pytest.raises(DataflowError):
            sender._identity(httpx.Request('GET',url,headers=headers))
    identity,keys=sender._identity(httpx.Request('GET','https://cdn.example/asset.png'))
    assert identity.account is None and identity.replica is None and identity.egress=='egress'
    assert len(keys)==2


@pytest.fixture
def media_server():
    from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
    import threading
    from image_http_fixture import picture
    state={'requests':[],'raw':picture()}
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            state['requests'].append((self.path,self.headers.get('Authorization')))
            self.send_response(200);self.send_header('Content-Type','image/png')
            self.send_header('Content-Length',str(len(state['raw'])));self.end_headers()
            self.wfile.write(state['raw'])
        def log_message(self,*args):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    state['origin']=f'http://127.0.0.1:{server.server_port}'
    try:yield state
    finally:server.shutdown();server.server_close();thread.join()


from image_http_fixture import fixture_http


@pytest.mark.parametrize('mode',['thread','process'])
def test_cross_origin_media_uses_original_sender_without_model_credentials(fixture_http,media_server,tmp_path,monkeypatch,mode):
    import json
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.objects import ObjectRef
    from demiflow.operator_llm.parser import parse_prompt_pack
    from image_http_fixture import definition
    from test_model_request_shares import configuration
    from test_prompt_image import settings
    from test_managed_image_execution import run_limits
    state=fixture_http;state['origin']=state['base'].removesuffix('/v1')
    state['response_override']={'data':[{'url':media_server['origin']+'/asset.png'}]}
    monkeypatch.setenv('TEST_PROMPT_KEY','original-key')
    pack=definition(state['base']);pack['prompts']['generate']['model']['api_key_env']='TEST_PROMPT_KEY'
    cfg=configuration(state,mode)
    cfg=replace(cfg,request_resources={**cfg.request_resources,
        'cdn':RequestResourceDeclaration('target','cdn-origin',origins=(media_server['origin'],),limit=QuotaLimit(1))})
    with RunContext.start(tmp_path/'run',execution=cfg,limits=run_limits()|{'max_requests':1}) as run:
        row,=data.from_items([{'instruction':'paint','refs':[]}]).map_prompt('generate',
            config=parse_prompt_pack(json.dumps(pack)),inputs={'instruction':'instruction','refs':'refs'},
            output='image',call_output='call',error_output='error',max_requests=1,request_policy='p',
            options=settings(tmp_path/'assets')).take_all(max_rows=1,max_bytes=65536)
        assert row['error'] is None
        assert ObjectRef(**row['image']).read(max_bytes=4096)==media_server['raw']
        assert run.journal.budget_consumed('requests')==1
        assert not run.request_shares._senders
    assert [(r['method'],r['authorization']) for r in state['requests']]==[('POST','Bearer original-key')]
    assert media_server['requests']==[('/asset.png',None)]
