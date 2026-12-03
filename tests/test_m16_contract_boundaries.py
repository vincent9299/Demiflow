"""Reject malformed boundary values before hooks, mutation or wire admission."""
from collections.abc import Mapping
from dataclasses import replace
from types import MappingProxyType
import inspect
import json
import sys

import pytest

from demiflow.data.execution_contract import Take
from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
from demiflow.execution.contracts.control_memory import json_memory, owned_control_memory
from demiflow.resources import contracts as resources
from test_runtime_v3_c import bounds, make


class HookMapping(Mapping):
    def __iter__(self):
        raise AssertionError('untrusted mapping iteration')

    def __getitem__(self, key):
        raise AssertionError('untrusted mapping lookup')

    def __len__(self):
        raise AssertionError('untrusted mapping length')


@pytest.mark.parametrize('operation', [
    lambda value: resources.document(value),
    lambda value: resources._resource_value(value, freeze=True),
    lambda value: resources.ResourceProfile(value),
    lambda value: resources.decode_allocation_envelope(value),
    lambda value: resources.validate_budget(value),
    lambda value: resources.negotiate_version(resources.RESOURCE_PROTOCOL_VERSION, value),
    lambda value: owned_control_memory(value, maximum=1 << 20),
    lambda value: owned_control_memory(value, maximum=1 << 20, unique=True),
    lambda value: json_memory(value, maximum=1 << 20),
])
def test_proxy_cannot_hide_user_mapping_hooks(operation):
    with pytest.raises((resources.ResourceError, d.DataflowError)):
        operation(MappingProxyType(HookMapping()))


def test_proxy_backing_capacity_is_counted_and_alias_is_not_duplicated():
    backing = {str(i): i for i in range(2000)}
    for key in tuple(backing):
        del backing[key]
    proxy = MappingProxyType(backing)
    measured = owned_control_memory(proxy, maximum=1 << 20, unique=True, retained_only=True)
    assert measured >= sys.getsizeof(proxy) + sys.getsizeof(backing)
    assert resources.document(proxy) == b'{}'
    with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
        owned_control_memory(proxy, maximum=sys.getsizeof(backing), unique=True)


def test_nested_residency_freezes_actual_members_before_caller_mutates():
    group = ['stage']
    plan = d.ResidencyPlan([group], 1, 1, 1)
    before = wire.encode_wire(plan, type_name='ResidencyPlan', bounds=bounds())
    group.append('later')
    assert plan.simultaneous_groups == (('stage',),)
    assert wire.encode_wire(plan, type_name='ResidencyPlan', bounds=bounds()) == before


def test_opaque_source_positions_keep_negative_and_large_business_values():
    value = make('SourceCursor', offset={'signed': -1, 'opaque': -(2 ** 100)})
    raw = wire.encode_wire(value, type_name='SourceCursor', bounds=bounds())
    assert wire.decode_wire(raw, type_name='SourceCursor', bounds=bounds()) == value
    with pytest.raises(d.DataflowError):
        replace(value, next_sequence=2 ** 63)
    frame = json.loads(raw)
    frame['payload']['next_sequence'] = 2 ** 63
    with pytest.raises(d.DataflowError):
        wire.validate_dataflow_record(frame['payload'], type_name='SourceCursor', bounds=bounds())


@pytest.mark.parametrize('name,field', [
    ('BlockPartition', 'count'), ('Record', 'sequence'), ('WorkerEvent', 'controller_epoch'),
    ('ProducerCompletion', 'generation'), ('ArtifactCommand', 'size_bytes'),
])
def test_control_integer_overflow_rejected_at_constructor_and_dictionary_entry(name, field):
    original = make(name)
    with pytest.raises(d.DataflowError):
        replace(original, **{field: 2 ** 63})
    frame = json.loads(wire.encode_wire(original, type_name=name, bounds=bounds()))
    frame['payload'][field] = 2 ** 63
    with pytest.raises(d.DataflowError):
        wire.validate_dataflow_record(frame['payload'], type_name=name, bounds=bounds())


def test_business_exchange_columns_match_distribution_text_contract():
    exchange = make('ExchangeSpec', keys=('中文 列',))
    raw = wire.encode_wire(exchange, type_name='ExchangeSpec', bounds=bounds())
    assert wire.decode_wire(raw, type_name='ExchangeSpec', bounds=bounds()).keys == ('中文 列',)


def test_inline_record_cannot_misreport_encoded_length():
    with pytest.raises(d.DataflowError, match='inline byte length'):
        make('EncodedRecord', data=b'actual', encoded_bytes=1)


@pytest.mark.parametrize('operation', [
    lambda: resources.ReleaseSpec('allocation', [], 'receipt', 1, 'reason'),
    lambda: resources.validate_budget({5: 1, 'cpu_millis': 1, 'memory_bytes': 1}),
    lambda: resources.validate_observation(dict(allocation_id='allocation', phase=[],
        observation='FRESH', observed_at_ms=0, cleanup='NONE', observation_revision=0)),
])
def test_bad_resource_types_have_the_resource_error_category(operation):
    with pytest.raises(resources.ResourceError) as error:
        operation()
    assert error.value.code == 'INVALID_SPEC'


def launch():
    return resources.WorkerLaunchSpec({'code': {'digest': 'a' * 64, 'location': '/code'}},
        'worker', (), 'bootstrap', {}, {'major': 1, 'minor': 1}).to_dict()


def plan():
    return {'scope_id': 'scope', 'desired_workers': [dict(worker_id='worker',
        allocation_id='allocation', profile={'requests': {'cpu_millis': 1, 'memory_bytes': 1}},
        launch=launch(), provision_deadline_ms=1)]}


@pytest.mark.parametrize('field', ['profile', 'launch'])
def test_plan_requires_exactly_one_inline_or_template(field):
    value = plan()
    value['profiles' if field == 'profile' else 'launches'] = {'template': value['desired_workers'][0][field]}
    value['desired_workers'][0][field + '_ref'] = 'template'
    with pytest.raises(resources.ResourceError, match='exactly one'):
        resources.parse_plan(value)
    del value['desired_workers'][0][field]
    assert resources.parse_plan(value).desired_workers[0].allocation_id == 'allocation'


def test_plan_rejects_unsupported_groups_and_bounds_ignored_note():
    value = plan()
    value['reservation_groups'] = ['group']
    with pytest.raises(resources.ResourceError) as error:
        resources.parse_plan(value)
    assert error.value.code == 'UNSUPPORTED_CAPABILITY'
    value['reservation_groups'] = []
    value['note'] = 'x' * (resources.MAX_DOCUMENT_BYTES + 1)
    with pytest.raises(resources.ResourceError, match='byte budget'):
        resources.parse_plan(value)


def test_launch_never_consumes_arbitrary_iterators_as_argv():
    def arbitrary():
        raise AssertionError('user generator invoked')
        yield 'bad'
    for argv in ('abc', arbitrary()):
        value = launch()
        value['argv'] = argv
        with pytest.raises(resources.ResourceError, match='argv'):
            resources._launch(value)


def test_agreed_public_defaults_and_deadline_are_explicit():
    assert Take(None, None, 0).format == 'rows'
    for name in ('ensure_present', 'inspect'):
        parameter = inspect.signature(getattr(resources.ResourceProvider, name)).parameters['deadline']
        assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
        assert parameter.default is inspect.Parameter.empty


def test_validate_only_profile_uses_resource_rules_without_encoding(monkeypatch):
    payload = json.loads(wire.encode_wire(make('KernelSpec'), type_name='KernelSpec', bounds=bounds()))['payload']
    payload['profile']['requests']['memory_bytes'] = 0
    def encode_forbidden(*args, **kwargs):
        raise AssertionError('validation cannot encode')
    monkeypatch.setattr(resources.json, 'dumps', encode_forbidden)
    with pytest.raises(d.DataflowError, match='resource declarations'):
        wire.validate_dataflow_record(payload, type_name='KernelSpec', bounds=bounds())


def test_reference_error_categories_are_stable_and_history_labels_survive():
    ref = wire.artifact_reference_fields(make('ArtifactRef'))
    ref['digest'] = 'bad'
    for decode in (wire.artifact_reference_from_fields, wire.decode_sink_reference):
        with pytest.raises(d.DataflowError) as error:
            decode(ref)
        assert error.value.code == 'CORRUPT_ARTIFACT'
    for value in (ref, {}):
        with pytest.raises(d.DataflowError, match='original source') as error:
            wire.decode_history_reference(value, 'original source')
        assert error.value.code == 'INVALID_CONTRACT'
    with pytest.raises(d.DataflowError):
        wire.history_reference_list(())
    with pytest.raises(d.DataflowError):
        wire.history_carrier_reference({})


def test_effect_and_write_commands_reject_unrecognized_fields_and_combinations():
    command = make('EffectCommand')
    payload = json.loads(wire.encode_wire(command, type_name='EffectCommand', bounds=bounds()))['payload']
    assert wire.decode_effect_command(payload) == command
    with pytest.raises(d.DataflowError, match='closed'):
        wire.decode_effect_command(dict(payload, extra=True))
    command = make('NativeJournalCommand', operation='write')
    for change in ({'options': {'extra': 1}}, {'value_ref': make('ArtifactRef')},
                   {'reservation': ('reservation', {})}):
        with pytest.raises(d.DataflowError, match='write carries'):
            replace(command, **change)


def test_runtime_scope_requires_original_plan_digest_and_finite_attempt():
    assert wire.runtime_scope_id('a' * 64, 1) == 'df-' + 'a' * 64
    for plan_id, attempt in [('not a digest', 1), ('a' * 64, 2 ** 63), ('a' * 64, True)]:
        with pytest.raises(d.DataflowError):
            wire.runtime_scope_id(plan_id, attempt)


def test_optional_document_limit_counts_utf8_not_codepoints():
    options = dict(schema='demiflow.optional_document.v1', method='read',
        input_document='中' * ((16 * 1024**2) // 3 + 1), value_document=None, arguments={})
    with pytest.raises(d.DataflowError, match='finite wire maximum'):
        d._optional_document_options(options)
    options.update(input_document='valid', method=[])
    with pytest.raises(d.DataflowError, match='closed'):
        d._optional_document_options(options)


def test_declaration_projection_preserves_keys_and_copies_containers():
    from dataclasses import dataclass
    @dataclass(frozen=True)
    class Declaration:
        config: object
    source = {'outer': [{'中文': 'value'}]}
    projected = wire._json_config(Declaration(MappingProxyType(source)))
    source['outer'][0]['中文'] = 'changed'
    assert projected == {'config': {'outer': [{'中文': 'value'}]}}
    with pytest.raises(d.DataflowError, match='keys must be strings'):
        wire._json_config({1: 'first', '1': 'second'})


@pytest.mark.parametrize('value', [2 ** 63, -(2 ** 63) - 1, float('nan'), '\ud800', object()])
def test_declaration_projection_rejects_invalid_control_values(value):
    with pytest.raises(d.DataflowError, match='INVALID_CONTRACT'):
        wire._json_config(value)


def test_declaration_projection_rejects_cycles_and_cumulative_budget():
    cycle = []
    cycle.append(cycle)
    for value in [cycle, [None] * 16385, [['x' * 1000] * 1000, 'x' * 50000]]:
        with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
            wire._json_config(value)
    assert wire._json_config({'lower': -(2 ** 63), 'upper': 2 ** 63 - 1}) == {
        'lower': -(2 ** 63), 'upper': 2 ** 63 - 1}


def test_embedding_residency_does_not_imply_row_local_execution():
    from demiflow.execution.contracts.dataflow_kinds import (
        EMBEDDING_WORK_ADAPTER, binding_adapter_for, permits_instance_residency,
        permits_execution_adapter)
    adapter = binding_adapter_for('embedding', EMBEDDING_WORK_ADAPTER)
    assert adapter == {'adapter_id': 'demiflow.operator.embedding.detachable_http', 'version': '1'}
    assert permits_instance_residency('embedding', adapter)
    assert permits_execution_adapter('embedding', adapter, row_local=False)
    assert not permits_execution_adapter('embedding', adapter, row_local=True)
    assert not permits_instance_residency('embedding', dict(adapter, version='2'))


@pytest.mark.parametrize('value', [
    wire.ExecutionGrant('1', 1, ('allocation', 'boot'), 'node', 2),
    wire.QuotaGrant('2', 1, ('allocation', 'boot'), 'sender', 'quota', 1, 3, 1.5),
    wire.ShareWait('cooldown', 10),
    wire.RequestIdentity('policy', 'account', None, 'https://example.test', None, ('pool',)),
    wire.ExecutionShareRequest('node', 2, '3', 1),
    wire.ExecutionShareReturn('1', 1, '4', 1),
    wire.RequestShareRequest('sender', 1, '5', wire.RequestIdentity('policy', None, None, 'target', None), 1, {'quota': 2}),
    wire.RequestShareReturn('sender', 1, '6', '2', 0, True),
])
def test_share_values_use_closed_wire_without_live_authority(value, monkeypatch):
    name = type(value).__name__
    raw = wire.encode_wire(value, type_name=name, bounds=bounds())
    assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v6'
    assert wire.decode_wire(raw, type_name=name, bounds=bounds()) == value
    payload = json.loads(raw)['payload']
    def forbidden(*args, **kwargs):
        raise AssertionError('validate-only must not construct DTOs')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    wire.validate_dataflow_record(payload, type_name=name, bounds=bounds())
    with pytest.raises(d.DataflowError):
        wire.validate_dataflow_record(dict(payload, authority='forged'), type_name=name, bounds=bounds())


def test_share_validate_only_rejects_composite_invalid_grants():
    value = wire.QuotaGrant('1', 1, ('a', 'b'), 'sender', 'quota', 1, None, None)
    payload = json.loads(wire.encode_wire(value, type_name='QuotaGrant', bounds=bounds()))['payload']
    for changes in [{'concurrency': None}, {'rate_shares': 1}, {'holder': ['a']},
                    {'grant_id': '01'}, {'sender_id': 'bad:id'}, {'period_s': True}]:
        with pytest.raises(d.DataflowError):
            wire.validate_dataflow_record(dict(payload, **changes), type_name='QuotaGrant', bounds=bounds())
    returned = {'sender_id': 'sender', 'quota_epoch': 1, 'operation_id': '2', 'grant_id': '1',
                'idle_concurrency': 0, 'return_rate': False}
    with pytest.raises(d.DataflowError):
        wire.validate_dataflow_record(returned, type_name='RequestShareReturn', bounds=bounds())


@pytest.mark.parametrize('name,changes', [
    ('SourceCursor', {'offset': {}}),
    ('BlockPartition', {'index': 1, 'count': 1}),
    ('ValueEdge', {'kind': 'model_manifest', 'step': None, 'output_port': 'manifest'}),
    ('RuntimePolicy', {'worker_mode': 'invented'}),
    ('RuntimePolicy', {'native_limits': {'threads': 2 ** 63}}),
    ('StageSpec', {'kernel_memory_bytes': {'unassigned': 1}}),
    ('HostDescriptor', {'source_domains': ['same', 'same'], 'online_reclamation_domains': []}),
    ('HostDescriptor', {'source_domains': [], 'online_reclamation_domains': ['unknown']}),
])
def test_dictionary_validation_enforces_value_constructor_relations(name, changes, monkeypatch):
    original = make(name)
    payload = json.loads(wire.encode_wire(original, type_name=name, bounds=bounds()))['payload']
    def forbidden(*args, **kwargs):
        raise AssertionError('validate-only must not construct DTOs')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    wire.validate_dataflow_record(payload, type_name=name, bounds=bounds())
    with pytest.raises(d.DataflowError):
        wire.validate_dataflow_record(dict(payload, **changes), type_name=name, bounds=bounds())


def test_validate_only_admits_full_frame_before_encoding(monkeypatch):
    value = make('WorkerEvent', payload={'text': '\x01' * 1000})
    raw = wire.encode_wire(value, type_name='WorkerEvent', bounds=bounds())
    payload = json.loads(raw)['payload']
    budget = bounds(max_control_bytes=len(raw) - 1)
    def forbidden(*args, **kwargs):
        raise AssertionError('validate-only must not serialize')
    monkeypatch.setattr(wire.json, 'dumps', forbidden)
    for check in [lambda: wire.validate_dataflow_record(payload, type_name='WorkerEvent', bounds=budget),
                  lambda: wire.validate_control_payload(value, budget)]:
        with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
            check()
    wire.validate_control_payload(value, bounds(max_control_bytes=len(raw)))


def test_wire_rejects_invalid_unicode_with_contract_error():
    payload = json.loads(wire.encode_wire(make('WorkerEvent'), type_name='WorkerEvent', bounds=bounds()))['payload']
    payload['payload'] = {'text': '\udfff'}
    with pytest.raises(d.DataflowError, match='INVALID_CONTRACT'):
        wire.validate_dataflow_record(payload, type_name='WorkerEvent', bounds=bounds())
