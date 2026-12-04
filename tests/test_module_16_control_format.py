"""Static closed-format proof covers the original meters and raw parse peak."""
from types import MappingProxyType
import pytest
from demiflow.execution.contracts.completion_bounds import control_value_format_bound
from demiflow.execution.contracts.control_memory import json_memory, owned_control_memory, control_frame_memory
from demiflow.execution.contracts.recovery_contract import document


def nodes(value):
    if type(value) is dict:
        return 1+sum(nodes(child) for child in value.values())
    if type(value) is list:
        return 1+sum(nodes(child) for child in value)
    return 1


def frozen(value):
    if type(value) is dict:
        return MappingProxyType({key:frozen(child) for key,child in value.items()})
    if type(value) is list:
        return tuple(frozen(child) for child in value)
    return value


@pytest.mark.parametrize('value', [
    {str(i):{} for i in range(256)},
    {str(i):[None,False,2**63-1,-2**63,''] for i in range(128)},
    {'\x01'*1024:'中文😀'*1024},
    [[[[{str(i):['x',{'y':[]},-0.0] for i in range(64)}]]]],
])
def test_complete_value_bound_covers_frozen_mutable_and_raw_ownership(value):
    raw=document(value)
    proof=control_value_format_bound(encoded_bytes=len(raw),nodes=nodes(value))
    maximum=2**63-1
    retained=max(json_memory(value,maximum=maximum),
        owned_control_memory(value,maximum=maximum),
        owned_control_memory(frozen(value),maximum=maximum),
        owned_control_memory(frozen(value),maximum=maximum,unique=True))
    assert proof.decoded_resident_bytes>=retained
    assert proof.peak_bytes>=control_frame_memory(raw)+retained+len(raw)
    assert proof.peak_bytes>=6*retained+4*len(raw)


def test_binding_fee_query_does_not_freeze_before_original_admission(monkeypatch):
    from demiflow.execution.contracts import physical_composition as contract
    from test_module_08_unified_decisions import binding_case
    from dataclasses import asdict
    e,a,g,raw,o=binding_case()
    binding=dict(schema=contract.BINDING_SCHEMA,
        **{key:getattr(a,key) for key in ('run_id','action_id','attempt','fence','plan_id','plan_revision')},
        controller_epoch=a.attempt,scope_id=e._scope_id,allocation_id=e._allocation_id,boot_id=e._boot_id,
        grant_ref=asdict(a.lease.grant_ref),spec_hash=o['spec_hash'],observation_revision=1,
        composition_id=g['composition_id'],effective_resources=o['observation']['effective_resources'])
    monkeypatch.setattr(contract,'freeze_physical_binding',lambda *a,**k:pytest.fail('fee query froze a binding'))
    fee=contract.physical_binding_format_bound(binding,bounds=a.bounds)
    assert fee['peak_bytes']>fee['resident_bytes']>fee['encoded_bytes']>0
