"""Physical composition: real10 provider;04 sealing is an explicit test boundary."""
from dataclasses import replace
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.operator_bindings.operator_residency import process_lifecycle_requirements
from demiflow.execution.operator_bindings.process_lifecycle import (
    search_requirements, freeze_requirements, managed_http_requirements,
)
from demiflow.execution.contracts.dataflow_kinds import binding_adapter_for
from test_runtime_v3_c import make


@pytest.mark.parametrize('browser,count', [(False, 3), (True, 6)])
def test_actual_search_passive_and_runtime_share_inventory(browser,count,tmp_path):
    from demiflow import data
    from demiflow.collect import SearchConfig
    from demiflow.collect.session import WebSession
    from demiflow.execution.operator_bindings.passive_facts import operator_declaration_facts
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    config = SearchConfig(workers=3, engines=({'name':'google','backend':'browser' if browser else 'http'},), language='en', max_bytes=65536)
    operation = data.from_items([{'q':[]}]).map_search_web(requests='q', output='r',
        session=WebSession(cache_path=tmp_path/'cold',search=config))._plan.operations[-1]
    facts = operator_declaration_facts(operation,bounds=bounds,concurrency=1)
    inventory = facts['configuration']['process_lifecycle']
    assert inventory == list(search_requirements(config,protocol_limit=bounds.max_batch_bytes))
    assert inventory[0]['count'] == count
    #04 has not registered this field in its closed configuration yet. This
    #test seals the declared value at the public KernelSpec boundary only.
    kernel = replace(make('KernelSpec'),kind='MapOp',configuration=facts['configuration'])
    value = process_lifecycle_requirements(kernel,bounds=bounds)
    assert value[0]['ipc_limit'] == min(65536*16+1024*1024,bounds.max_batch_bytes)
    with pytest.raises(TypeError): value[0]['count'] = 0
    assert not (tmp_path/'cold').exists()


def test_unknown_and_invalid_are_not_zero():
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    kernel = replace(make('KernelSpec'),kind='MapOp', configuration={'resource_budget':{}})
    assert process_lifecycle_requirements(kernel,bounds=bounds) is None
    for value in ([{'count':True,'ipc_limit':1,'inherited_files':0}],
                  [{'count':1,'ipc_limit':0,'inherited_files':0}], [{'count':1}],
                  [{'count':1,'ipc_limit':1,'inherited_files':bounds.max_open_files+1}]):
        with pytest.raises(DataflowError): freeze_requirements(value,bounds=bounds)
    from demiflow.data.plan import RepartitionOp
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    kernel = compile_kernel_spec(RepartitionOp(1),program_ref=None,bounds=bounds)
    assert process_lifecycle_requirements(kernel,bounds=bounds) == ()


def test_original_managed_service_inventory():
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    kernel = replace(make('KernelSpec'),kind='prompt',configuration={'managed_http_service_digest':'a'*64})
    value = process_lifecycle_requirements(kernel,bounds=bounds)
    assert value == managed_http_requirements()
    assert value[0] == {'count':1,'ipc_limit':65536,'inherited_files':2}


def test_real08_cost_query_consumes_real10_inventory_without_launch():
    from demiflow.execution.hosts.configuration import instance_control_requirements
    from demiflow.execution.hosts.guarded_process import requirements
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from test_runtime_v3_d import make_graph
    _,bounds=resolve_runtime_policy({}, {},provider='local')
    graph=make_graph('action',kinds=('source',))
    node=graph.nodes[0]
    stage=replace(make('StageSpec'),occurrences=(node.occurrence_id,))
    baseline=instance_control_requirements(graph,(stage,),bounds=bounds)
    assert baseline is not None
    node=replace(node,kernel=replace(node.kernel,configuration={'process_lifecycle':[
        dict(count=2,ipc_limit=65536,inherited_files=0)]}))
    changed=replace(graph,nodes=(node,))
    actual=instance_control_requirements(changed,(stage,),bounds=bounds)
    #08 owns the fixed per-member inventory and real pipe formula. This test
    #checks monotonic composition, not a second copy of its private constants.
    assert actual['control_bytes']-baseline['control_bytes'] >= 2*requirements(65536).resident_bytes
