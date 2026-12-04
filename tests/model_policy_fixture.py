"""Run-owned named model request declarations for real loopback tests."""
from demiflow.execution.contracts.request_shares import (
    QuotaLimit, RequestPolicyDeclaration, RequestResourceDeclaration, request_origin,
)
from demiflow.execution.pipeline.run_context import ExecutionConfig
from demiflow.secrets import Secret


def execution_policy(base, *, credential_env=None, adaptive=None, concurrency=4, mode='thread'):
    origin=request_origin(base,endpoint=True)
    resources={
        'egress':RequestResourceDeclaration('egress','direct',egress_identity_kind='entry'),
        'replica':RequestResourceDeclaration('replica','model-endpoint',endpoint=base),
        'target':RequestResourceDeclaration('target','model-origin',origins=(origin,),limit=QuotaLimit(concurrency)),
    }
    if credential_env is not None:
        resources['account']=RequestResourceDeclaration('account','model-account',origins=(origin,),
            credential_ref=Secret(credential_env))
    return ExecutionConfig(worker_mode=mode,workers=2,partitions=1,
        request_resources=resources,request_policies={'model':RequestPolicyDeclaration(
            accounts=('account',) if credential_env else (),egresses=('egress',),services=('replica',),adaptive=adaptive)})


import pytest


@pytest.fixture
def pool_connections(monkeypatch):
    """Observe real sockets per client; logical-work replacement owns a new pool."""
    import httpx
    clients={}
    original=httpx.AsyncClient.send
    async def observed(client,*args,**kwargs):
        response=await original(client,*args,**kwargs)
        stream=response.extensions.get('network_stream')
        if stream is not None:
            address=stream.get_extra_info('client_addr')
            if address is not None:
                clients.setdefault(client,[]).append(address[1])
        return response
    monkeypatch.setattr(httpx.AsyncClient,'send',observed)
    return clients


def assert_reused_pools(clients,expected_requests,concurrency):
    ports=list(clients.values())
    assert sum(map(len,ports))==expected_requests
    assert all(len(set(values))<=concurrency for values in ports)
    assert sum(len(set(values)) for values in ports)<expected_requests
