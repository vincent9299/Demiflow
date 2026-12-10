"""One original sender occurrence can authenticate several sealed route policies."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.action_driver import dataflow as driver
from demiflow.execution.contracts.dataflow_codec import _thaw_json, compute_graph_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_quota_keys import RequestQuotaKeys
from demiflow.execution.contracts.request_shares import (
    QuotaLimit, RequestIdentity, RequestPolicyDeclaration, encode_worker_request_share,
    request_policy_ref_set, sealed_request_policy_refs,
)
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_runtime_v3_worker_request_shares import controls, _scope_request, _return


def test_reference_sets_are_closed_bounded_and_do_not_infer_whole_run_policies():
    def node(occurrence, **configuration):
        return SimpleNamespace(occurrence_id=occurrence,kernel=SimpleNamespace(configuration=configuration))
    graph=SimpleNamespace(nodes=(node('a', request_policy_ref='p'),
        node('b', request_policy_refs=('p','q')), node('c',request_policy_ref='unowned'), node('d')))
    assert sealed_request_policy_refs(graph, ('a','b','d')) == {'a':('p',),'b':('p','q')}
    for value in ((), ('p','p'), ('q','p'), [str(i) for i in range(33)], True, [None]):
        with pytest.raises(DataflowError):
            request_policy_ref_set(value)
    with pytest.raises(DataflowError, match='both'):
        sealed_request_policy_refs(SimpleNamespace(nodes=(node('a',request_policy_ref='p',request_policy_refs=('p',)),)), ('a',))


def test_original_worker_authorizes_each_sealed_policy_and_refuses_unsealed_policy(tmp_path, monkeypatch, controls):
    before=driver.lower_action
    def multi(request, *, bounds, inputs=None):
        compiled=before(request,bounds=bounds,inputs=inputs)
        nodes=[]
        for node in compiled.graph.nodes:
            config=_thaw_json(node.kernel.configuration)
            if node.kind=='transform':
                config.pop('request_policy_ref', None)
                config['request_policy_refs']=['http-policy','other-policy']
                node=replace(node,kernel=replace(node.kernel,configuration=config))
            nodes.append(node)
        graph=replace(compiled.graph,nodes=tuple(nodes))
        return replace(compiled,graph=replace(graph,dag_id=compute_graph_digest(graph)))
    monkeypatch.setattr(driver,'lower_action',multi)
    config=replace(controls,workers=1,partitions=1,
        request_policies={**controls.request_policies,'forbidden-policy':RequestPolicyDeclaration()},
        request_resources={'service':replace(controls.request_resources['service'],limit=QuotaLimit(1))})
    push=WorkerGraphRunner._push_node
    seen=[]
    with RunContext.start(tmp_path/'run',execution=config) as run:
        keys=RequestQuotaKeys(run.ref.run_id,config.request_bindings)
        def exercise(runner,occurrence,port,record):
            client=runner.services.journal
            if client._request_policy_refs and occurrence in client._request_policy_refs and not seen:
                assert client._request_policy_refs[occurrence]==('http-policy','other-policy')
                client.bind_request_share_receiver(lambda _:None)
                wrong=_scope_request(client,keys,RequestIdentity('forbidden-policy',None,None,'service',None),1)
                with pytest.raises(DataflowError,match='sealed occurrence'):
                    client.check_request_share_work(occurrence,'forbidden-policy')
                payload=encode_worker_request_share(wrong,occurrence_id=occurrence,bounds=runner.bounds)
                with pytest.raises(DataflowError,match='sealed occurrence'):
                    client._request('request_share_request',wrong.operation_id,payload)
                for sequence,policy in ((1,'http-policy'),(3,'other-policy')):
                    command=_scope_request(client,keys,RequestIdentity(policy,None,None,'service',None),sequence)
                    grant,=client.request_quota_shares(occurrence,command)
                    seen.append((policy,grant.sender_id))
                    _return(client,grant,sequence+1,concurrency=1)
            return push(runner,occurrence,port,record)
        monkeypatch.setattr(WorkerGraphRunner,'_push_node',exercise)
        assert data.range(1).map(lambda row:row).take_all(max_rows=1,max_bytes=65536)==[{'id':0}]
        assert not run.request_shares._senders
    assert [policy for policy,_ in seen]==['http-policy','other-policy']
    assert len({sender for _,sender in seen})==1
