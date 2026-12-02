"""Resource DTO admission survives caller and provider mutation without new authority."""
from dataclasses import replace
import json
from types import MappingProxyType, SimpleNamespace
from unittest.mock import patch

import pytest

from demiflow.resources import contracts as c


def declarations():
    requests = dict(cpu_millis=1000, memory_bytes=4096,
                    accelerators=[dict(type='gpu', count=1)],
                    custom={'disk': dict(amount=2, unit='GiB')})
    profile = c.ResourceProfile(requests, requirements={'devices': {'tags': ['fast']}})
    launch = c.WorkerLaunchSpec({'code': {'digest': 'a' * 64, 'location': '/code'}},
        'worker', ['--worker'], 'bootstrap', {'journal': 'access'}, dict(major=1, minor=1))
    placement = {'required': {'host': ['one']}}
    worker = c.WorkerRequest('worker', 'allocation', profile, launch, 1000, placement)
    return requests, placement, worker


def test_inputs_and_to_dict_outputs_are_independent_at_every_level():
    requests, placement, worker = declarations()
    original = c.document(worker.to_dict())
    requests['accelerators'][0]['count'] = 9
    requests['custom']['disk']['amount'] = 9
    placement['required']['host'].append('two')
    exposed = worker.to_dict()
    exposed['profile']['requirements']['devices']['tags'].append('slow')
    exposed['profile']['requests']['custom']['disk']['amount'] = 99
    exposed['launch']['artifact_refs']['code']['location'] = '/changed'
    exposed['placement']['required']['host'].append('three')
    assert c.document(worker.to_dict()) == original
    with pytest.raises(TypeError):
        worker.profile.requests['accelerators'][0]['count'] = 4
    assert c.document(replace(worker).to_dict()) == original
    assert c.document(replace(worker.profile).to_dict()) == c.document(worker.profile.to_dict())
    assert c.document(replace(worker.launch).to_dict()) == c.document(worker.launch.to_dict())


def test_scope_context_and_plan_do_not_retain_mutable_containers():
    _, _, worker = declarations()
    binding = {'native': {'host': ['one']}}
    budget = {'cpu_millis': 2000, 'memory_bytes': 8192}
    scope = c.ResourceScope('scope', 'run', binding, 'authority', budget)
    version = dict(major=1, minor=1)
    context = c.MutationContext(version, 'scope', 1, 'token', 'operation', 1)
    workers = [worker]
    plan = c.ResourcePlan('scope', workers, [], budget)
    before = tuple(c.document(x.to_dict()) for x in (scope, context, plan))
    binding['native']['host'].append('two')
    budget['memory_bytes'] = 1
    version['major'] = 9
    workers.clear()
    scope.to_dict()['provider_binding']['native']['host'].append('three')
    assert before == tuple(c.document(x.to_dict()) for x in (scope, context, plan))
    assert type(plan.desired_workers) is tuple
    with pytest.raises(c.ResourceError, match='exact resource'):
        replace(worker, profile=SimpleNamespace(to_dict=lambda: {}))


@pytest.mark.parametrize('value', [
    {'escaped': '\x00\\"\n', 'unicode': '你好😀', 'values': [None, False, True, -0.0, 1e-9, -123]},
    {'a': (), 'b': {}, 'c': [1, {'x': [2, 3]}]},
])
def test_resource_document_is_byte_identical_and_rejects_before_encoding(value):
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                     separators=(',', ':')).encode()
    frozen = c._resource_value(value, freeze=True)
    assert c.document(frozen, len(raw)) == raw
    with patch.object(c.json, 'dumps', side_effect=AssertionError('encoded before admission')):
        with pytest.raises(c.ResourceError, match='byte budget'):
            c.document(frozen, len(raw) - 1)


@pytest.mark.parametrize('value', [{'x': float('inf')}, {'x': object()}, {'x': '\ud800'},
                                  {'x': 10**5000}, {1: 'bad'}, {'x': [0] * 257}])
def test_closed_resource_values_reject_before_json(value):
    with patch.object(c.json, 'dumps', side_effect=AssertionError('encoded invalid value')):
        with pytest.raises(c.ResourceError):
            c.document(value)


def test_complete_wire_frame_is_admitted_before_encoding():
    from demiflow.execution.contracts import dataflow_codec as wire
    from demiflow.execution.contracts.dataflow import SourceCursor
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_x import make_bounds
    value = SourceCursor('a' * 64, {'escaped': '\x00' * 100}, 0, False, None, ())
    bounds = make_bounds()
    raw = wire.encode_wire(value, type_name='SourceCursor', bounds=bounds)
    assert wire.decode_wire(raw, type_name='SourceCursor', bounds=bounds) == value
    with patch.object(wire.json, 'dumps', side_effect=AssertionError('encoded before full frame admission')):
        with pytest.raises(DataflowError, match='control byte'):
            wire.encode_wire(value, type_name='SourceCursor', bounds=replace(bounds, max_control_bytes=len(raw)-1))
