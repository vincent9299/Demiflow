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


@pytest.mark.parametrize('boundary', ['host', 'host_wire', 'native_limits', 'run'])
def test_finite_numeric_boundaries_reject_huge_integer_without_overflow(boundary):
    value = 2 ** 4096
    if boundary == 'run':
        from demiflow.data.execution_contract import Run
        with pytest.raises(ValueError, match='stall_timeout'):
            Run(None, None, None, None, 0, None, value, None)
    elif boundary == 'host_wire':
        frame = json.loads(wire.encode_wire(make('HostDescriptor'),
                                           type_name='HostDescriptor', bounds=bounds()))
        frame['payload']['logical_resources'] = {'cpu': value}
        with pytest.raises(d.DataflowError, match='INVALID_CONTRACT'):
            wire._validate_payload(frame['payload'], 'HostDescriptor', wire_schema=frame['schema'])
    else:
        with pytest.raises(d.DataflowError, match='INVALID_CONTRACT'):
            if boundary == 'host':
                replace(make('HostDescriptor'), logical_resources={'cpu': value})
            else:
                replace(make('RuntimePolicy'), native_limits={'timeout_s': value})


def test_finite_logical_resource_numbers_keep_the_original_float_domain():
    host = replace(make('HostDescriptor'), logical_resources={'cpu': 2 ** 100})
    assert host.logical_resources['cpu'] == float(2 ** 100)
    raw = wire.encode_wire(host, type_name='HostDescriptor', bounds=bounds())
    assert wire.decode_wire(raw, type_name='HostDescriptor', bounds=bounds()) == host


@pytest.mark.parametrize('operation', [[], {}, [None], {'x': None}])
def test_native_operation_type_is_rejected_before_dynamic_field_selection(operation):
    frame = json.loads(wire.encode_wire(make('NativeJournalCommand'),
                                       type_name='NativeJournalCommand', bounds=bounds()))
    frame['payload']['operation'] = operation
    with pytest.raises(d.DataflowError, match='INVALID_CONTRACT'):
        wire.decode_wire_document(frame, type_name='NativeJournalCommand', bounds=bounds())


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


@pytest.mark.parametrize('ordered', [1, 1.0])
def test_chunk_policy_literal_bool_is_strict_before_dto_construction(ordered, monkeypatch):
    original = make('ChunkPolicy')
    frame = json.loads(wire.encode_wire(original, type_name='ChunkPolicy', bounds=bounds()))
    assert frame['payload']['ordered'] is True
    assert wire.decode_wire_document(frame, type_name='ChunkPolicy', bounds=bounds()) == original
    with pytest.raises(d.DataflowError, match='INVALID_CONTRACT'):
        replace(original, ordered=ordered)

    frame['payload']['ordered'] = ordered
    def forbidden(*args, **kwargs):
        raise AssertionError('invalid literals must fail before DTO construction')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    with pytest.raises(d.DataflowError, match='INVALID_CONTRACT'):
        wire.validate_dataflow_record(frame['payload'], type_name='ChunkPolicy', bounds=bounds())
    with pytest.raises(d.DataflowError, match='INVALID_CONTRACT'):
        wire.decode_wire_document(frame, type_name='ChunkPolicy', bounds=bounds())


def test_wire_codec_imports_its_neutral_receipt_without_sink_implementation():
    import subprocess
    import sys
    from pathlib import Path
    source = '''import importlib.abc, sys
class BlockDomainOwners(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname in {'demiflow.data.datasink', 'demiflow.data.plan'} or fullname.startswith((
                'demiflow.execution.outputs', 'demiflow.execution.journal',
                'demiflow.execution.pipeline', 'demiflow.execution.hosts')):
            raise AssertionError('neutral codec imported domain implementation ' + fullname)
sys.meta_path.insert(0, BlockDomainOwners())
from demiflow.execution.contracts import dataflow_codec as codec
from demiflow.execution.contracts.write_result import WriteResult
assert codec.WriteResult is WriteResult
value = codec._construct_field({'written_rows': None, 'failed_rows': 0,
    'blocks_written': 0, 'target': 'historical', 'metadata': {}},
    ('opt_writeresult',), 'original receipt')
assert type(value) is WriteResult and value.written_rows is None
'''
    result = subprocess.run([sys.executable, '-B', '-c', source],
                            cwd=Path(__file__).resolve().parents[1],
                            capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stdout + result.stderr


def _strict_chunk_restore_fixture():
    from test_module_16_fixtures import image
    from demiflow.execution.contracts.chunk_restore import encode_chunk_restore
    saved = image()
    contribution = saved.contributions[0]
    work = saved.cut.work_specs[contribution.work_id]
    chunk = replace(work.chunk,
        start_cursor=replace(work.chunk.start_cursor, offset={'position': '中' * 700}),
        end_cursor=replace(work.chunk.end_cursor, offset={'position': '中' * 700}))
    work = replace(work, chunk=chunk)
    contribution = replace(contribution, chunk=chunk,
        sources=tuple(chunk.start_cursor for _ in work.source_split_ids))
    raw = encode_chunk_restore(contribution, None, work=work, bounds=bounds())
    return work, contribution, raw


def test_chunk_restore_uses_original_utf8_frame_without_reencoding(monkeypatch):
    from demiflow.execution.contracts.chunk_restore import decode_chunk_restore
    work, contribution, raw = _strict_chunk_restore_fixture()
    # Leave the original conservative per-field estimate intact while staying
    # below the unnecessary ASCII-escaped nested copy made by the old reader.
    narrow = bounds(max_control_bytes=len(raw) * 3 // 2)
    assert len(json.dumps(json.loads(raw)['contribution'], separators=(',', ':')).encode()) > narrow.max_control_bytes
    assert decode_chunk_restore(raw, work=work, bounds=narrow) == (contribution, None)
    original = json.dumps
    def no_nested_frame(value, *args, **kwargs):
        if type(value) is dict and set(value) == {'schema', 'type', 'payload'}:
            raise AssertionError('strict parsed frames must not be serialized again')
        return original(value, *args, **kwargs)
    monkeypatch.setattr(json, 'dumps', no_nested_frame)
    assert decode_chunk_restore(raw, work=work, bounds=narrow) == (contribution, None)


def test_chunk_restore_admits_outer_depth_before_encoding_nested_frames(monkeypatch):
    from demiflow.execution.contracts import chunk_restore
    work, contribution, _ = _strict_chunk_restore_fixture()
    admitted = bounds(max_depth=6)
    raw = chunk_restore.encode_chunk_restore(contribution, None, work=work, bounds=admitted)
    assert chunk_restore.decode_chunk_restore(raw, work=work, bounds=admitted) == (contribution, None)
    def forbidden(*args, **kwargs):
        raise AssertionError('nested wire was allocated before the outer depth admission')
    monkeypatch.setattr(chunk_restore, 'encode_wire', forbidden)
    with pytest.raises(d.DataflowError, match='depth budget'):
        chunk_restore.encode_chunk_restore(contribution, None, work=work, bounds=bounds(max_depth=5))


@pytest.mark.parametrize('target', [b'"contribution":', b'"source_frontier":', b'"assignment_epoch":'])
def test_chunk_restore_rejects_duplicate_keys_before_lost_fields(target):
    from demiflow.execution.contracts.chunk_restore import decode_chunk_restore
    work, _, raw = _strict_chunk_restore_fixture()
    corrupt = raw.replace(target, target + b'null,' + target, 1)
    with pytest.raises(d.DataflowError, match='INVALID_CONTRACT'):
        decode_chunk_restore(corrupt, work=work, bounds=bounds())


@pytest.mark.parametrize('raw', [b'\xff', b'{"schema":', b'NaN', b'{"schema":"x","schema":"y"}'])
def test_control_readers_report_malformed_original_bytes_as_contract_errors(raw):
    from demiflow.execution.contracts.chunk_restore import decode_chunk_restore
    work, _, _ = _strict_chunk_restore_fixture()
    for read in (lambda: wire.decode_wire(raw, type_name='CutContribution', bounds=bounds()),
                 lambda: decode_chunk_restore(raw, work=work, bounds=bounds())):
        with pytest.raises(d.DataflowError, match='INVALID_CONTRACT'):
            read()


def test_chunk_restore_admits_full_original_workspace_before_parse_or_construction(monkeypatch):
    from demiflow.execution.contracts.chunk_restore import decode_chunk_restore
    work, _, raw = _strict_chunk_restore_fixture()
    def forbidden(*args, **kwargs):
        raise AssertionError('restore parsed or constructed before workspace admission')
    monkeypatch.setattr(wire.json, 'loads', forbidden)
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
        decode_chunk_restore(raw, work=work, bounds=bounds(max_resident_bytes=len(raw)))


def test_source_restore_parses_contribution_and_frontier_from_one_original_frame(monkeypatch):
    from demiflow.execution.contracts.chunk_restore import encode_chunk_restore, decode_chunk_restore
    from test_module_16_fixtures import frontier
    work, contribution, _ = _strict_chunk_restore_fixture()
    source = replace(work, chunk=None, input_refs=())
    contribution = replace(contribution, chunk=None,
        participant_id=wire.compute_participant_id(source.stage_id, source.partition_id))
    window = frontier(source_cursors=contribution.sources)
    raw = encode_chunk_restore(contribution, window, work=source, bounds=bounds())
    from demiflow.execution.contracts.control_json import _Parser
    original, parsed, passes = json.loads, [], []
    run = _Parser.run
    def parse_once(self):
        if self.emit:
            passes.append(self.raw)
        return run(self)
    def observe(value, *args, **kwargs):
        parsed.append(value)
        return original(value, *args, **kwargs)
    monkeypatch.setattr(json, 'loads', observe)
    monkeypatch.setattr(_Parser, 'run', parse_once)
    assert decode_chunk_restore(raw, work=source, bounds=bounds()) == (contribution, window)
    assert passes == [raw]
    assert parsed and all(value.startswith(b'"') and len(value) < len(raw) for value in parsed)
    with pytest.raises(d.DataflowError, match='FENCED'):
        decode_chunk_restore(raw, work=replace(source, work_id='f' * 64), bounds=bounds())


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


def _request_binding_fixture(*, quota=True):
    from demiflow.secrets import Secret
    from demiflow.execution.contracts.request_shares import request_pool_membership
    resources = {
        'account': wire.RequestResourceDeclaration('account', 'shared_account',
            credential_ref=Secret('M16_TEST_SECRET'), origins=('https://example.test',)),
        'alias': wire.RequestResourceDeclaration('account', 'shared_account'),
        'pool': wire.RequestResourceDeclaration('pool', 'pool', members=('account',), member_kind='account'),
        'target': wire.RequestResourceDeclaration('target', 'target', origins=('https://example.test',)),
    }
    rules = {'rule': wire.QuotaRule({'account': 'account'}, wire.QuotaLimit(concurrency=2))} if quota else {}
    return wire.RequestBindings({'policy': wire.RequestPolicyDeclaration(quotas=rules, accounts=('account',))},
                                resources, request_pool_membership(resources))


@pytest.mark.parametrize('quota', [False, True])
def test_request_binding_wire_preserves_routes_and_secret_names_without_resolving(quota, monkeypatch):
    from demiflow.secrets import Secret
    from demiflow.execution.contracts.request_quota_keys import RequestQuotaKeys
    value = _request_binding_fixture(quota=quota)
    def forbidden(*args, **kwargs):
        raise AssertionError('secret resolution and DTO construction forbidden during validation')
    monkeypatch.setattr(Secret, 'resolve', forbidden)
    raw = wire.encode_wire(value, type_name='RequestBindings', bounds=bounds())
    restored = wire.decode_wire(raw, type_name='RequestBindings', bounds=bounds())
    assert restored == value
    assert restored.resources['account'].credential_ref.env == 'M16_TEST_SECRET'
    assert restored.member_pools == {'account': ('pool',), 'alias': ('pool',)}
    assert bool(RequestQuotaKeys('run', restored).limits) == quota
    payload = json.loads(raw)['payload']
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    wire.validate_dataflow_record(payload, type_name='RequestBindings', bounds=bounds())
    payload['member_pools'].pop('alias')
    with pytest.raises(d.DataflowError, match='pool index'):
        wire.validate_dataflow_record(payload, type_name='RequestBindings', bounds=bounds())


def test_request_binding_wire_enforces_closed_resource_semantics_and_total_bound():
    value = _request_binding_fixture()
    payload = json.loads(wire.encode_wire(value, type_name='RequestBindings', bounds=bounds()))['payload']
    with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
        wire.validate_dataflow_record(payload, type_name='RequestBindings', bounds=bounds(max_nodes=1))
    for changes in [dict(credential_ref={'token': 'never-accepted'}), dict(origins=[]),
                    dict(proxy='http://proxy.test'), dict(members=['account']),
                    dict(credential_header='Host')]:
        malformed = json.loads(json.dumps(payload))
        malformed['resources']['account'].update(changes)
        with pytest.raises(d.DataflowError):
            wire.validate_dataflow_record(malformed, type_name='RequestBindings', bounds=bounds())


def _external_material():
    from test_runtime_v3_c import sha
    domain = make('DomainProof', store_id='external', durable=True)
    return d.ExternalContent('external_content', 'local_sha256_v1', 'external',
        {'uri': 'file:///unopened-original-root/aa/content', 'sha256': sha('external')},
        8, domain, 'provider_persistent')


def test_external_material_value_freezes_shape_without_granting_access():
    material = _external_material()
    source = dict(material.object_ref)
    copied = replace(material, object_ref=source)
    source['uri'] = 'file:///different'
    assert copied == material
    assert wire.decode_record_material_reference(wire.encode_record_material_reference(material)) == material
    for changes in [dict(object_ref={'uri': 'relative/path', 'sha256': material.object_ref['sha256']}),
                    dict(domain=replace(material.domain, durable=False)), dict(store_id='other'),
                    dict(size_bytes=True), dict(retention='unknown')]:
        with pytest.raises(d.DataflowError):
            replace(material, **changes)
    with pytest.raises(d.DataflowError, match='conflicting'):
        d.validate_record_material_refs((material, replace(material, size_bytes=9)))
    with pytest.raises(d.DataflowError, match='duplicate'):
        d.validate_record_material_refs((material, material))


def test_external_material_survives_record_frames_clone_state_and_dependency_read():
    from test_runtime_v3_c import sha
    from demiflow.execution.contracts import record_codec, state_codec
    material = _external_material()
    row = {'x': 1}
    plain = d.Record(sha('original_record'), {}, None, row,
                     record_codec.row_bytes(row, max_bytes=bounds().max_row_bytes), 0)
    old = record_codec.encode_document(plain, bounds())
    record = d.clone_record(plain, material_refs=(material,))
    frame = record_codec.encode_frame(record, bounds(), target='p0')
    raw, envelope = record_codec.decode_frame(frame, bounds(), finite=True)
    restored = record_codec.decode_document(raw, record_id=envelope['record_id'],
                                            sequence=envelope['sequence'], bounds=bounds())
    assert restored == record
    assert json.loads(old)['v'] == 3 and json.loads(raw)['v'] == 5
    assert d.clone_record(record, inline={'x': 2}).material_refs == (material,)
    assert record_codec.record_dependency_refs(json.loads(raw)) == ((), (material,))
    # Dependency projection scans the original frame incrementally and keeps
    # external facts even though it never decodes the business payload.
    fragments = (frame[index:index + 7] for index in range(0, len(frame), 7))
    assert list(record_codec.iter_record_dependencies(fragments, bounds(),
        max_bytes=len(frame), max_rows=1, allow_target=True)) == [((), (material,), None, True)]
    encoded_state = state_codec.dumps({'pending': [record]}, max_bytes=bounds().max_state_bytes)
    assert state_codec.loads(encoded_state, max_bytes=bounds().max_state_bytes)['pending'][0] == record
    assert record_codec.record_material_resident_bytes(record) > 0
    legacy = json.loads(raw)
    legacy['v'] = 4
    with pytest.raises(d.DataflowError, match='CORRUPT_ARTIFACT'):
        record_codec.record_dependency_refs(legacy)
    with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
        record_codec.encode_document(record, bounds(max_control_bytes=128))


def test_external_material_survives_native_layout_with_its_explicit_version():
    from test_runtime_v3_c import sha
    from demiflow.execution.contracts import buffer_layout, record_codec
    row = {'bytes': b'native immutable data'}
    material = _external_material()
    record = d.Record(sha('native_record'), {}, None, row,
        record_codec.row_bytes(row, max_bytes=bounds().max_row_bytes), 0, material_refs=(material,))
    block = buffer_layout.describe_buffer_block((record,), bounds=bounds())
    assert block.layout['schema'] == 'demiflow.buffer_layout.v2'
    restored, = buffer_layout.restore_buffer_block(block.layout, block.buffers, owner=block, bounds=bounds())
    assert restored.material_refs == (material,)
    assert restored.inline['bytes'] == row['bytes']
    old = d.thaw_json(block.layout)
    old['schema'] = 'demiflow.buffer_layout.v1'
    with pytest.raises(d.DataflowError, match='buffer_layout.v2'):
        buffer_layout.validate_buffer_layout(old, block.buffers, bounds=bounds())


def test_control_residency_includes_passive_secret_and_external_descriptors():
    values = (_request_binding_fixture(), _external_material())
    assert owned_control_memory(values, maximum=10_000_000, unique=True) > 0


def test_distinct_native_layouts_count_original_parent_once_until_last_slice():
    from test_runtime_v3_c import sha
    from demiflow.execution.contracts import buffer_layout as native, record_codec
    row = {'bytes': b'x' * 8192}
    record = d.Record(sha('parent'), {}, None, row,
        record_codec.row_bytes(row, max_bytes=bounds().max_row_bytes), 0)
    first = native.describe_buffer_block((record,), bounds=bounds())
    second = native.BufferBlock(first.layout, first.buffers, first.owner, first.resident_bytes)
    a = d.clone_record(record, inline=native.BufferRowRef(first, 0))
    b = d.clone_record(record, inline=native.BufferRowRef(second, 0))
    rows = (a, b)
    separate = sum(record_codec.retained_record_bytes(item, bounds()) for item in rows)
    together = record_codec.retained_records_bytes(rows, bounds())
    assert separate + sys.getsizeof(rows) - together == first.resident_bytes
    sizes = record_codec.retained_record_suffix_sizes(rows, bounds())
    assert sum(sizes) == together - sys.getsizeof(rows)
    assert sizes[-1] == record_codec.retained_record_bytes(b, bounds())
    assert record_codec.retained_records_bytes((b,), bounds()) == sys.getsizeof((b,)) + sizes[-1]


@pytest.mark.parametrize('case', ['bytes', 'nodes', 'depth', 'escaped'])
def test_projection_admits_complete_passive_tree_before_output_allocation(monkeypatch, case):
    value = make('SourceCursor', offset={'large': 'x' * 10000})
    budget = replace(bounds(), max_control_bytes=1024)
    if case == 'nodes':
        object.__setattr__(value, 'offset', MappingProxyType({'many': (0,) * 65536}))
        budget = bounds()
    elif case == 'depth':
        object.__setattr__(value, 'offset', MappingProxyType({'nested': ((0,),)}))
        budget = replace(bounds(), max_depth=3)
    elif case == 'escaped':
        value = make('SourceCursor', offset={'large': '\x01' * 200})
    original = wire._Projection.__init__
    def initialize(self, bounds, *, emit):
        assert not emit, 'projection allocated before complete admission'
        original(self, bounds, emit=emit)
    monkeypatch.setattr(wire._Projection, '__init__', initialize)
    with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
        wire._project_payload(value, 'SourceCursor', bounds=budget)


def test_projection_reads_profiles_without_serializer_hooks(monkeypatch):
    value = make('CapabilityReport', required_profiles=(resources.ResourceProfile({'cpu_millis': 1000, 'memory_bytes': 1024}),))
    def forbidden(*args, **kwargs):
        raise AssertionError('profile serializer hook')
    monkeypatch.setattr(resources.ResourceProfile, 'to_dict', forbidden)
    raw = wire.encode_wire(value, type_name='CapabilityReport', bounds=bounds())
    assert json.loads(raw)['payload']['required_profiles']


def test_projection_rejects_hidden_mapping_hooks_and_dto_subclasses():
    value = make('SourceCursor')
    object.__setattr__(value, 'offset', MappingProxyType(HookMapping()))
    with pytest.raises(d.DataflowError, match='builtin mapping'):
        wire._project_payload(value, 'SourceCursor', bounds=bounds())
    class Cursor(d.SourceCursor):
        pass
    subclass = Cursor(**vars(make('SourceCursor')))
    with pytest.raises(d.DataflowError, match='exact registered'):
        wire.encode_wire(subclass, type_name='SourceCursor', bounds=bounds())


@pytest.mark.parametrize('quota', [False, True])
def test_assignment_v10_has_required_request_closure_and_distinct_wire_version(quota):
    bindings = _request_binding_fixture(quota=quota)
    assignment = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v10',
                      chunk_policies={}, request_bindings=bindings, bounds=bounds())
    raw = wire.encode_wire(assignment, type_name='WorkerAssignment', bounds=bounds())
    frame = json.loads(raw)
    assert frame['schema'] == 'demiflow.runtime_wire.v7'
    assert wire.decode_wire(raw, type_name='WorkerAssignment', bounds=bounds()) == assignment
    without = dict(frame['payload'])
    del without['request_bindings']
    with pytest.raises(d.DataflowError):
        wire.validate_dataflow_record(without, type_name='WorkerAssignment', bounds=bounds())
    with pytest.raises(d.DataflowError):
        wire.decode_wire_document(dict(frame, schema='demiflow.runtime_wire.v6'),
                                  type_name='WorkerAssignment', bounds=bounds())
    with pytest.raises(d.DataflowError, match='Historical'):
        replace(assignment, schema='demiflow.dataflow_assignment.v9')
    old = replace(assignment, schema='demiflow.dataflow_assignment.v9', request_bindings=None)
    old_raw = wire.encode_wire(old, type_name='WorkerAssignment', bounds=bounds())
    assert json.loads(old_raw)['schema'] == 'demiflow.runtime_wire.v6'
    assert 'request_bindings' not in json.loads(old_raw)['payload']
    assert wire.decode_wire(old_raw, type_name='WorkerAssignment', bounds=bounds()).request_bindings is None
    with pytest.raises(d.DataflowError, match='explicit original request bindings'):
        replace(old, schema='demiflow.dataflow_assignment.v10')


@pytest.mark.parametrize('quota', [False, True])
def test_runtime_request_binding_views_keep_original_physical_sender(quota):
    bindings = _request_binding_fixture(quota=quota)
    lease = make('WorkerLease')
    stage = make('StageSpec', stage_id=lease.stage_id, partitions=lease.partition_ids)
    assignment = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v10',
        chunk_policies={}, request_bindings=bindings, bounds=bounds(), lease=lease, stages=(stage,))
    sender = object() if quota else None
    services = make('RuntimeServices', assignment=assignment, bounds=assignment.bounds,
                    request_bindings=bindings, request_control=sender,
                    host_source_domains=('original_domain',))
    work = make('PartitionWork', stage_id=lease.stage_id, partition_id=lease.partition_ids[0],
        work_id=wire.compute_whole_work_id(assignment.action_id, assignment.plan_revision,
                                          lease.stage_id, lease.partition_ids[0]))
    view = services.with_work(work, assignment_epoch=1, journal=object(), store=object())
    for clone in (view, services.with_source_snapshots({}), view.with_journal(object())):
        assert clone.request_bindings is bindings
        assert clone.request_control is sender
        assert clone.host_source_domains is services.host_source_domains
    with pytest.raises(d.DataflowError, match='retain the assignment'):
        replace(services, request_bindings=wire.RequestBindings({}, {}, {}))
    if not quota:
        with pytest.raises(d.DataflowError, match='without quotas'):
            replace(services, request_control=object())
    with pytest.raises(d.DataflowError, match='Historical runtime'):
        replace(services, assignment=replace(assignment,
            schema='demiflow.dataflow_assignment.v9', request_bindings=None))


def test_wire_artifact_roots_ignore_business_json_reference_lookalikes():
    from dataclasses import asdict
    from test_runtime_v3_c import aref
    actual = aref()
    fake = replace(actual, key='untrusted', digest='f' * 64)
    source = make('SourceSnapshot', immutable_identity=asdict(fake), manifest_ref=actual)
    physical = make('PhysicalDataflow', sources=(source,), constants_ref=actual)
    frame = json.loads(wire.encode_wire(physical, type_name='PhysicalDataflow', bounds=bounds()))
    assert wire.wire_artifact_roots(frame, type_name='PhysicalDataflow', bounds=bounds()) == (actual,)
    with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
        wire.wire_artifact_roots(frame, type_name='PhysicalDataflow', bounds=bounds(max_control_bytes=128))
    frame['payload']['sources'][0]['manifest_ref']['size_bytes'] += 1
    with pytest.raises(d.DataflowError, match='conflicting original identities'):
        wire.wire_artifact_roots(frame, type_name='PhysicalDataflow', bounds=bounds())


def test_wire_artifact_roots_share_original_history_digest_validation(monkeypatch):
    from test_runtime_v3_c import aref
    physical = make('PhysicalDataflow', schema='demiflow.physical_dataflow.v3')
    payload = wire._project_payload(physical, 'PhysicalDataflow', bounds=bounds(),
                                    wire_schema=wire.WIRE_SCHEMA)
    projection = wire._physical_history_identity(payload, 'PhysicalDataflow', wire.WIRE_SCHEMA)
    del projection['plan_id']
    payload['plan_id'] = wire._canonical_sha(['dataflow-physical-v3', projection])
    frame = dict(schema=wire.WIRE_SCHEMA, type='PhysicalDataflow', payload=payload)
    def forbidden(*args, **kwargs):
        raise AssertionError('No executable history construction')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    assert wire.wire_artifact_roots(frame, type_name='PhysicalDataflow', bounds=bounds()) == (aref(),)
    old = wire.decode_physical_history_projection(json.dumps(frame).encode(), bounds=bounds())
    assert old['physical_digest'] == payload['plan_id']
    payload['plan_id'] = '0' * 64
    with pytest.raises(d.DataflowError, match='CORRUPT_ARTIFACT'):
        wire.wire_artifact_roots(frame, type_name='PhysicalDataflow', bounds=bounds())


@pytest.mark.parametrize('name', sorted(wire._WIRE_TYPES))
def test_closed_value_validation_never_constructs_wire_dtos(name, monkeypatch):
    value = make(name)
    payload = json.loads(wire.encode_wire(value, type_name=name, bounds=bounds()))['payload']
    def forbidden(*args, **kwargs):
        raise AssertionError('validation reconstructed a DTO')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    wire.validate_dataflow_record(payload, type_name=name, bounds=bounds())


def test_chunk_cut_and_image_validate_original_coverage_without_dto_construction(monkeypatch):
    from test_module_16_fixtures import image
    value = image()
    payload = json.loads(wire.encode_wire(value, type_name='RecoveryImage', bounds=bounds()))['payload']
    def forbidden(*args, **kwargs):
        raise AssertionError('recovery validation reconstructed a DTO')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    wire.validate_dataflow_record(payload, type_name='RecoveryImage', bounds=bounds())
    payload['resume_work_ids'] = []
    with pytest.raises(d.DataflowError, match='resumable work coverage'):
        wire.validate_dataflow_record(payload, type_name='RecoveryImage', bounds=bounds())


def test_assignment_validate_only_checks_original_chunk_domain_membership():
    from test_module_16_fixtures import assignment
    value, policy = assignment()
    payload = json.loads(wire.encode_wire(value, type_name='WorkerAssignment', bounds=bounds()))['payload']
    payload['chunk_policies'][policy.domain_id]['occurrences'] = ['f' * 64]
    with pytest.raises(d.DataflowError, match='original typed domain'):
        wire.validate_dataflow_record(payload, type_name='WorkerAssignment', bounds=bounds())


def test_native_layout_validation_uses_metadata_fields_without_dto_or_encoder(monkeypatch):
    from test_runtime_v3_c import sha
    from demiflow.execution.contracts import buffer_layout as native, record_codec
    row = {'bytes': b'native original bytes'}
    record = d.Record(sha('pure_layout'), {}, None, row,
        record_codec.row_bytes(row, max_bytes=bounds().max_row_bytes), 0, material_refs=(_external_material(),))
    block = native.describe_buffer_block((record,), bounds=bounds())
    def forbidden(*args, **kwargs):
        raise AssertionError('native metadata validation constructed or encoded')
    monkeypatch.setattr(native, '_record_metadata', forbidden)
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    monkeypatch.setattr(json, 'dumps', forbidden)
    native.validate_buffer_layout(block.layout, block.buffers, bounds=bounds())


def test_online_domain_shape_and_original_digest_validate_without_encoding(monkeypatch):
    from demiflow.execution.contracts.recovery_contract import identity
    root = {'unicode': '中文😀', 'quote': '\\"\n\x01', 'numbers': [0, -5, 1.25, 1e20, -0.0, None, True]}
    value = make('DomainProof', durable=True, online_reclamation=True,
        reclamation_protocol='test_protocol', root_identity=root,
        capability_digest=identity(['test_protocol', root]))
    payload = json.loads(wire.encode_wire(value, type_name='DomainProof', bounds=bounds()))['payload']
    def forbidden(*args, **kwargs):
        raise AssertionError('domain validation constructed or encoded')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    monkeypatch.setattr(json, 'dumps', forbidden)
    wire.validate_dataflow_record(payload, type_name='DomainProof', bounds=bounds())
    payload['root_identity']['unicode'] = 'changed'
    with pytest.raises(d.DataflowError, match='capability digest differs'):
        wire.validate_dataflow_record(payload, type_name='DomainProof', bounds=bounds())


def test_worker_host_reference_retains_original_object_without_wire_authority():
    binding = ('run', 1, 'fence', 'a' * 64)
    control = object()
    host = d.WorkerHostRef('local', None, binding, control)
    other = d.WorkerHostRef('local', None, binding, control)
    assert host.execution_binding is binding and host.control is control
    assert host != other
    request = make('ActionRequest', worker_host_ref=host)
    assert request.worker_host_ref is host
    assert 'provider' not in d.ActionRequest.__dataclass_fields__
    assert 'worker_host_ref' not in d.ActionExecutionInputs.__dataclass_fields__
    with pytest.raises(d.DataflowError, match='unknown wire type'):
        wire.encode_wire(host, type_name='WorkerHostRef', bounds=bounds())
    with pytest.raises(d.DataflowError, match='admitted WorkerHostRef'):
        replace(request, worker_host_ref='local')
    with pytest.raises(d.DataflowError, match='control object'):
        replace(host, control='local')
    with pytest.raises(d.DataflowError):
        replace(host, execution_binding=('run', True, 'fence', 'a' * 64))


def test_outer_wire_version_cannot_admit_newer_nested_capabilities():
    stage = make('StageSpec', instance_resident_bytes=0, work_buffer_bytes=0, output_distributions={})
    value = make('PhysicalDataflow', schema='demiflow.physical_dataflow.v8', stages=(stage,))
    frame = json.loads(wire.encode_wire(value, type_name='PhysicalDataflow', bounds=bounds()))
    assert wire.decode_wire_document(frame, type_name='PhysicalDataflow', bounds=bounds()) == value
    frame['schema'] = 'demiflow.runtime_wire.v5'
    frame['payload']['schema'] = 'demiflow.physical_dataflow.v5'
    del frame['payload']['checkpoint_storage_bytes']
    for read in (
        lambda: wire.decode_wire_document(frame, type_name='PhysicalDataflow', bounds=bounds()),
        lambda: wire.decode_wire(json.dumps(frame).encode(), type_name='PhysicalDataflow', bounds=bounds()),
        lambda: wire.validate_dataflow_record(frame['payload'], type_name='PhysicalDataflow', bounds=bounds()),
    ):
        with pytest.raises(d.DataflowError, match='newer explicit runtime wire'):
            read()


def test_recovery_root_projection_accepts_frozen_json_without_reconstructing_image(monkeypatch):
    from test_module_16_fixtures import image
    value = image()
    payload = wire._project_payload(value, 'RecoveryImage', bounds=bounds())
    frozen = d._freeze_json(payload, 'test frozen image')
    def forbidden(*args, **kwargs):
        raise AssertionError('root projection reconstructed recovery DTO')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    expected = value.material_roots, value.evidence_refs
    assert wire.recovery_image_roots(payload, bounds=bounds()) == expected
    assert wire.recovery_image_roots(frozen, bounds=bounds()) == expected
    assert wire.recovery_image_roots(value, bounds=bounds()) == expected
    with pytest.raises(d.DataflowError, match='builtin mapping'):
        wire.recovery_image_roots(MappingProxyType(HookMapping()), bounds=bounds())


@pytest.mark.parametrize('domains', [None, [], ['domain'], ('z', 'a'), ('a', 'a'), (True,)])
def test_host_source_domains_require_explicit_canonical_original_facts(domains):
    with pytest.raises(d.DataflowError):
        make('RuntimeServices', host_source_domains=domains)
    assert make('RuntimeServices', host_source_domains=()).host_source_domains == ()


def test_host_source_domains_obey_original_node_bound():
    with pytest.raises(d.DataflowError, match='bounded tuple'):
        make('RuntimeServices', bounds=bounds(max_nodes=1), host_source_domains=('a', 'b'))


def test_cancel_requires_original_remaining_deadline_in_explicit_worker_v2():
    from demiflow.execution.contracts import worker, envelope
    from demiflow.execution.contracts.errors import ProtocolError
    message = dict(protocol_version=dict(envelope.WORKER_PROTOCOL_VERSION), kind='Cancel',
        scope_id='scope', run_id='run', operation_id='outer', controller_epoch=1,
        authority_ref='authority', allocation_id='allocation', boot_id='boot',
        payload=dict(operation_id='inner', reason='stop', deadline_ms=17))
    assert worker.validate_message(message) is message
    assert message['protocol_version'] == {'major': 2, 'minor': 0}
    for invalid in (None, False, 0, -1, 2**63):
        bad = dict(message, payload=dict(message['payload'], deadline_ms=invalid))
        with pytest.raises(ProtocolError, match='deadline_ms'):
            worker.validate_message(bad)
    legacy = dict(message, protocol_version={'major': 1, 'minor': 0},
        payload=dict(operation_id='inner', reason='stop'))
    # The historical envelope remains a document, never a new executable command.
    assert envelope.validate_envelope(legacy, kinds=worker.MESSAGE_KINDS) is legacy
    with pytest.raises(ProtocolError, match='PROTOCOL_VERSION_UNSUPPORTED'):
        worker.validate_message(legacy)
    with pytest.raises(ProtocolError, match='payload key set'):
        worker.validate_message(dict(legacy, protocol_version=message['protocol_version']))


def test_completed_boundary_reuses_original_facts_without_synthetic_cut(monkeypatch):
    from demiflow.execution.contracts import local_boundary as local
    from test_module_16_fixtures import input_, zero_output
    item = input_(states=())
    output = zero_output(item)
    original = dict(schema=local.COMPLETED_BOUNDARY_SCHEMA, work_id='a' * 64,
        inputs=[item], outputs=[output], pending_inputs=[], gaps=[], state_ids=[],
        prefix=dict(inputs=[], outputs=[], output_positions=[]))
    # The common v2 grammar requires the original explicit output position,
    # including zero-output terminal positions.
    original['prefix']['output_positions'] = [dict(occurrence_id='filter',
        partition_id='downstream', output_port='main', end_output=0)]
    def forbidden(*args, **kwargs):
        raise AssertionError('constructed a synthetic cut boundary')
    monkeypatch.setattr(local, '_boundary', forbidden)
    value = local.decode_completed_boundary(original, bounds=bounds())
    assert set(value) == set(original)
    assert value['outputs'][0]['rows'] == 0
    assert local.completed_boundary_roots(value, bounds=bounds()) == ()
    with pytest.raises(TypeError):
        value['work_id'] = 'b' * 64
    with pytest.raises(d.DataflowError, match='unexpected or missing'):
        local.decode_completed_boundary(dict(original, cut_id='b' * 64), bounds=bounds())
    from test_module_16_fixtures import coverage, material
    pending = {key: item[key] for key in ('input_id', 'port', 'stream', 'coverage')}
    pending.update(coverage=coverage(rows=((0, 1),)), materials=[material()])
    with pytest.raises(d.DataflowError, match='natural completion still has pending'):
        local.decode_completed_boundary(dict(original, pending_inputs=[pending]), bounds=bounds())


def test_completed_boundary_projects_only_original_material_fields():
    from demiflow.execution.contracts import local_boundary as local
    from test_module_16_fixtures import input_, source, ref
    item = input_(source(), covered=dict(kind='source', through=1, complete=[]))
    item['cursor']['lease_ref'] = ref('original_lease')
    item['cursor']['offset'] = ref('opaque_offset_not_material')
    original = dict(schema=local.COMPLETED_BOUNDARY_SCHEMA, work_id='a' * 64,
        inputs=[item], outputs=[], pending_inputs=[], gaps=[], state_ids=['kernel'],
        prefix=dict(inputs=[], outputs=[], output_positions=[]))
    assert local.completed_boundary_roots(original, bounds=bounds()) == (d.ArtifactRef(**ref('original_lease')),)


def test_boundary_copy_preflights_total_bytes_and_proxy_backing():
    from demiflow.execution.contracts.local_boundary import _Budget
    with pytest.raises(d.DataflowError, match='builtin mapping'):
        _Budget(bounds()).copy(MappingProxyType(HookMapping()))
    with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
        _Budget(bounds(max_control_bytes=1024)).copy(['x' * 700, 'y' * 700])


def test_execution_slots_shape_never_invokes_dynamic_port_hooks():
    class Slots:
        def try_begin(self, occurrence_id):
            raise AssertionError('shape validation cannot admit work')
        def finish(self, permit_id):
            raise AssertionError('shape validation cannot release work')
        def callbacks_idle(self, occurrence_id):
            raise AssertionError('shape validation cannot observe execution')
    slots = Slots()
    services = make('RuntimeServices', execution_slots=slots)
    assert services.execution_slots is slots
    assert services.with_journal(object()).execution_slots is slots
    class Dynamic:
        def __getattr__(self, name):
            raise AssertionError('dynamic lookup executed')
        @property
        def try_begin(self):
            raise AssertionError('property executed')
    for value in (False, object(), Dynamic()):
        with pytest.raises(d.DataflowError, match='declared callable ports'):
            make('RuntimeServices', execution_slots=value)


def test_chunk_representation_uses_original_union_and_mode_without_new_byte_authority():
    from demiflow.execution.contracts.chunk_work import validate_chunk_representation, validate_chunk_work
    from test_module_16_fixtures import chunk, policy, work
    from test_transport_contracts import peer
    original_bounds = bounds(max_spill_bytes=4096)
    memory = policy(max_input_bytes=1024)
    saved = chunk(encoded_bytes=2048)
    # Saved memory frame bytes have their own original descriptor ceiling;
    # actual candidate P and decoded logical source totals remain owner checks.
    validate_chunk_representation(saved, policy=memory, bounds=original_bounds)
    assert saved.schema == 'demiflow.work_chunk.v1'
    assert 'source_encoded_bytes' not in saved.__dataclass_fields__
    with pytest.raises(d.DataflowError, match='descriptor ceiling'):
        validate_chunk_representation(saved, policy=memory, bounds=bounds(max_spill_bytes=1024))
    durable = replace(memory, handoff_mode='durable_incremental', max_chunk_spill_bytes=4096)
    with pytest.raises(d.DataflowError, match='descriptor ceiling'):
        validate_chunk_representation(saved, policy=durable, bounds=original_bounds)
    live_ref = d.TransferBlock('demiflow.transfer_block.v1', 'c' * 64, saved.row_count,
        saved.encoded_bytes, None, peer(None, format='record_frames'))
    live = replace(saved, input_ref=live_ref)
    with pytest.raises(d.DataflowError, match='descriptor ceiling'):
        validate_chunk_representation(live, policy=memory, bounds=original_bounds)
    with pytest.raises(d.DataflowError, match='handoff mode'):
        validate_chunk_representation(live, policy=durable, bounds=original_bounds)
    with pytest.raises(d.DataflowError, match='original Bounds'):
        validate_chunk_representation(saved, policy=memory, bounds=None)
    logical_work = replace(work(saved), source_split_ids=())
    stage = make('StageSpec', stage_id=logical_work.stage_id,
        partitions=(logical_work.partition_id,), occurrences=memory.occurrences)
    assert validate_chunk_work(logical_work, action_id='action-1', plan_revision=0,
        stages=(stage,), splits=(), policies={memory.domain_id: memory}, bounds=original_bounds) is memory


def test_memory_completed_capture_has_explicit_version_and_original_digest_only(monkeypatch):
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_completed
    payload = dict(cut_id='a' * 64, capture_id='b' * 64, completion_digest='c' * 64)
    event = make('WorkerEvent', schema='demiflow.dataflow_event.v6', kind='checkpoint_completed',
        work_id='d' * 64, assignment_epoch=2, payload_ref=None, payload=payload)
    assert decode_checkpoint_completed(event, bounds=bounds()) == payload['completion_digest']
    raw = wire.encode_wire(event, type_name='WorkerEvent', bounds=bounds())
    frame = json.loads(raw)
    assert frame['schema'] == 'demiflow.runtime_wire.v8'
    assert wire.decode_wire(raw, type_name='WorkerEvent', bounds=bounds()) == event
    for malformed in (None, False, [], 'payload'):
        with pytest.raises(d.DataflowError, match='payload must be a closed object'):
            wire.decode_wire_document(dict(frame, payload=malformed), type_name='WorkerEvent', bounds=bounds())
    for older in ('demiflow.runtime_wire.v7', 'demiflow.runtime_wire.v6', 'demiflow.runtime_wire.v5'):
        with pytest.raises(d.DataflowError):
            wire.decode_wire_document(dict(frame, schema=older), type_name='WorkerEvent', bounds=bounds())
    for changes in (dict(schema='demiflow.dataflow_event.v4'), dict(kind='checkpoint_saved'),
                    dict(work_id=None), dict(assignment_epoch=0), dict(payload=dict(payload, completion_ref={})),
                    dict(payload=dict(payload, completion_digest='not-a-digest'))):
        with pytest.raises(d.DataflowError):
            replace(event, **changes)
    old_ref = make('ArtifactRef', media_type=d.WORK_COMPLETION_MEDIA)
    old = replace(event, schema='demiflow.dataflow_event.v4',
        payload=dict(cut_id=payload['cut_id'], capture_id=payload['capture_id'],
                     completion_ref=wire.artifact_reference_fields(old_ref)))
    assert decode_checkpoint_completed(old, bounds=bounds()) == old_ref
    assert json.loads(wire.encode_wire(old, type_name='WorkerEvent', bounds=bounds()))['schema'] == 'demiflow.runtime_wire.v5'
    def no_construct(*args, **kwargs):
        raise AssertionError('validation reconstructed a completion or event')
    monkeypatch.setattr(wire, '_construct_payload', no_construct)
    wire.validate_dataflow_record(frame['payload'], type_name='WorkerEvent', bounds=bounds())


def test_natural_whole_completion_versions_keep_original_history_and_material_roles(monkeypatch):
    from test_module_16_fixtures import completion, cut_for
    from test_runtime_v3_c import sha
    from demiflow.execution.contracts import local_boundary as local
    def ref(name, media='application/json'):
        return d.ArtifactRef(sha(name), 1, 'store', sha(name), media)
    old = completion()
    old_wire = wire.encode_wire(old, type_name='WorkCompletion', bounds=bounds())
    assert json.loads(old_wire)['schema'] == 'demiflow.runtime_wire.v5'
    assert 'boundary_ref' not in json.loads(old_wire)['payload']
    original_boundary = ref('natural', local.COMPLETED_BOUNDARY_MEDIA)
    state = ref('kernel')
    value = replace(old, schema=d.WORK_COMPLETION_SCHEMA_V2, boundary_ref=original_boundary,
                    operator_states={'kernel': state})
    cut = cut_for(value)
    completion_ref = ref('completion', d.WORK_COMPLETION_MEDIA)
    local_ref = ref('local', local.LOCAL_BOUNDARY_MEDIA_V4)
    contribution = d.CutContribution(cut.cut_id, value.participant_id, value.boot_id,
        (), {'kernel': state}, {}, (), (), {}, True, schema=d.CUT_CONTRIBUTION_SCHEMA_V7,
        work_id=value.work_id, allocation_id=value.allocation_id, assignment_epoch=value.assignment_epoch,
        completion_ref=completion_ref, local_boundary_ref=local_ref)
    image_value = d.RecoveryImage(sha('commit'), cut, (contribution,), {}, (),
        schema=d.RECOVERY_IMAGE_SCHEMA_V7, completed_work={value.work_id: completion_ref},
        material_roots=(local_ref, state), evidence_refs=(completion_ref,))
    frames = []
    for obj in (value, contribution, image_value):
        name = type(obj).__name__
        raw = wire.encode_wire(obj, type_name=name, bounds=bounds())
        frame = json.loads(raw)
        assert frame['schema'] == 'demiflow.runtime_wire.v8'
        assert wire.decode_wire(raw, type_name=name, bounds=bounds()) == obj
        with pytest.raises(d.DataflowError):
            wire.decode_wire_document(dict(frame, schema='demiflow.runtime_wire.v7'), type_name=name, bounds=bounds())
        frames.append((name, frame['payload']))
    assert wire.recovery_image_roots(image_value, bounds=bounds()) == (image_value.material_roots, image_value.evidence_refs)
    # An active neighbour retains its own v5 boundary and remains resumable.
    active_id = wire.compute_whole_work_id(value.action_id, 0, value.stage_id, 'partition-2')
    active = replace(cut.work_specs[value.work_id], work_id=active_id, partition_id='partition-2')
    participant = wire.compute_participant_id(active.stage_id, active.partition_id)
    mixed_cut = replace(cut, participants=tuple(sorted((*cut.participants, participant))),
        work_specs={**cut.work_specs, active_id: active},
        work_assignments={**cut.work_assignments, active_id: ('allocation-2', 'boot-2', 1)})
    active_ref = ref('active-local', local.LOCAL_BOUNDARY_MEDIA_V2)
    active_contribution = replace(contribution, schema='demiflow.dataflow_cut_contribution.v5',
        participant_id=participant, work_id=active_id, allocation_id='allocation-2', boot_id='boot-2',
        assignment_epoch=1, operator_states={}, completion_ref=None, local_boundary_ref=active_ref)
    mixed = replace(image_value, cut=mixed_cut, contributions=(contribution, active_contribution),
        resume_work_ids=(active_id,), material_roots=(local_ref, state, active_ref))
    mixed_raw = wire.encode_wire(mixed, type_name='RecoveryImage', bounds=bounds())
    assert wire.decode_wire(mixed_raw, type_name='RecoveryImage', bounds=bounds()) == mixed
    frames.append(('RecoveryImage', json.loads(mixed_raw)['payload']))
    with pytest.raises(d.DataflowError, match='coverage'):
        replace(mixed, resume_work_ids=())
    for operation in (
        lambda: replace(value, schema='demiflow.work_completion.v1'),
        lambda: replace(value, boundary_ref=None),
        lambda: replace(contribution, schema='demiflow.dataflow_cut_contribution.v5'),
        lambda: replace(contribution, completion_ref=None),
        lambda: replace(image_value, schema=d.RECOVERY_IMAGE_SCHEMA),
        lambda: replace(image_value, material_roots=(local_ref,)),
    ):
        with pytest.raises(d.DataflowError):
            operation()
    # Original v1 can still be read and retains its exact original frame bytes.
    assert wire.encode_wire(wire.decode_wire(old_wire, type_name='WorkCompletion', bounds=bounds()),
                            type_name='WorkCompletion', bounds=bounds()) == old_wire
    def forbidden(*args, **kwargs):
        raise AssertionError('pure completion validation constructed DTOs')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    for name, payload in frames:
        wire.validate_dataflow_record(payload, type_name=name, bounds=bounds())


@pytest.mark.parametrize('chunk_mode', [False, True])
def test_source_window_completion_requires_explicit_usage_and_preserves_original_history(chunk_mode, monkeypatch):
    from test_module_16_fixtures import completion
    from test_module_16_fixtures import done, frontier
    from test_module_16_fixtures import cut
    from test_module_16_fixtures import event
    from demiflow.execution.contracts.execution_shares import SourceWindowGrant, SourceWindowUsage
    from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
    old = done() if chunk_mode else completion()
    old_raw = wire.encode_wire(old, type_name='WorkCompletion', bounds=bounds())
    usage = (SourceWindowUsage(SourceWindowGrant('1', 4, 1024), 2, 512),
             SourceWindowUsage(SourceWindowGrant('2', 4, 1024), 0, 0))
    value = replace(old, schema=d.WORK_COMPLETION_SCHEMA_V3, source_window_usage=usage,
                    boundary_ref=None if chunk_mode else make('ArtifactRef', media_type=COMPLETED_BOUNDARY_MEDIA))
    values = [value]
    if chunk_mode:
        values.extend((cut(handoff_completions={value.work_id: value}),
                       frontier(completed={value.work_id: value}), event('work_finished', value=value)))
    frames = []
    for item in values:
        name = type(item).__name__
        raw = wire.encode_wire(item, type_name=name, bounds=bounds())
        frame = json.loads(raw)
        assert frame['schema'] == 'demiflow.runtime_wire.v9'
        assert wire.decode_wire(raw, type_name=name, bounds=bounds()) == item
        for version in (6, 8):
            with pytest.raises(d.DataflowError):
                wire.decode_wire_document(dict(frame, schema=f'demiflow.runtime_wire.v{version}'),
                                          type_name=name, bounds=bounds())
        with pytest.raises(d.DataflowError, match='pending-event'):
            wire.decode_wire(raw, type_name=name, bounds=bounds(max_pending_events=1))
        frames.append((name, frame['payload']))
    missing = dict(frames[0][1])
    del missing['source_window_usage']
    with pytest.raises(d.DataflowError):
        wire.validate_dataflow_record(missing, type_name='WorkCompletion', bounds=bounds())
    for changes in ({'source_window_usage': None}, {'source_window_usage': usage + usage},
                    {'schema': old.schema}):
        with pytest.raises(d.DataflowError):
            replace(value, **changes)
    restored_old = wire.decode_wire(old_raw, type_name='WorkCompletion', bounds=bounds())
    assert restored_old.source_window_usage is None
    assert wire.encode_wire(restored_old, type_name='WorkCompletion', bounds=bounds()) == old_raw
    def forbidden(*args, **kwargs):
        raise AssertionError('source usage validation must not construct DTOs')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    monkeypatch.setattr(d.WorkCompletion, '__init__', forbidden)
    monkeypatch.setattr(SourceWindowGrant, '__init__', forbidden)
    for name, payload in frames:
        wire.validate_dataflow_record(payload, type_name=name, bounds=bounds())


def test_captured_source_stop_use_notice_is_versioned_before_durable_ack(monkeypatch):
    from demiflow.execution.contracts.checkpoint_control import (
        SOURCE_WINDOW_CAPTURED_EVENT_SCHEMA, decode_checkpoint_captured)
    from demiflow.execution.contracts.execution_shares import (
        SourceWindowGrant, SourceWindowUsage, encode_source_window_usage)
    usage = (SourceWindowUsage(SourceWindowGrant('1', 4, 1024), 2, 512),
             SourceWindowUsage(SourceWindowGrant('2', 4, 1024), 0, 0))
    payload = dict(cut_id='a' * 64, capture_id='b' * 64, boundary_digest='c' * 64,
        output_frontier={'work_id': 'd' * 64, 'outputs': []},
        source_window_usage=encode_source_window_usage(usage, bounds=bounds()))
    event = make('WorkerEvent', schema=SOURCE_WINDOW_CAPTURED_EVENT_SCHEMA,
        kind='checkpoint_captured', work_id='d' * 64, assignment_epoch=3, payload=payload)
    raw = wire.encode_wire(event, type_name='WorkerEvent', bounds=bounds())
    frame = json.loads(raw)
    assert frame['schema'] == 'demiflow.runtime_wire.v9'
    decoded = wire.decode_wire(raw, type_name='WorkerEvent', bounds=bounds())
    facts = decode_checkpoint_captured(decoded, bounds=bounds())
    assert facts['source_window_usage'] == usage
    assert facts['output_frontier']['work_id'] == event.work_id
    assert not {'commit_id', 'ack', 'refund'} & set(facts)
    with pytest.raises(d.DataflowError, match='pending-event'):
        wire.decode_wire(raw, type_name='WorkerEvent', bounds=bounds(max_pending_events=1))
    for changes in ({'kind': 'checkpoint_saved'}, {'schema': 'demiflow.dataflow_event.v4'},
                    {'work_id': None}, {'payload': {k: v for k, v in payload.items() if k != 'source_window_usage'}}):
        with pytest.raises(d.DataflowError):
            replace(event, **changes)
    for old_version in (6, 8):
        with pytest.raises(d.DataflowError):
            wire.decode_wire_document(dict(frame, schema=f'demiflow.runtime_wire.v{old_version}'),
                                      type_name='WorkerEvent', bounds=bounds())
    old = replace(event, schema='demiflow.dataflow_event.v4',
                  payload={k: v for k, v in payload.items() if k != 'source_window_usage'})
    assert 'source_window_usage' not in decode_checkpoint_captured(old, bounds=bounds())
    def forbidden(*args, **kwargs):
        raise AssertionError('capture shape validation must not construct source grants')
    monkeypatch.setattr(SourceWindowGrant, '__init__', forbidden)
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    wire.validate_dataflow_record(frame['payload'], type_name='WorkerEvent', bounds=bounds())


def test_worker_frontier_v7_usage_is_explicit_and_old_absence_remains_unknown():
    from test_module_16_fixtures import worker_frontier as frontier
    from demiflow.execution.contracts.worker_frontier import (
        worker_frontier_roots, worker_frontier_source_window_usage, WORKER_FRONTIER_V7)
    from demiflow.execution.contracts.execution_shares import (
        SourceWindowGrant, SourceWindowUsage, encode_source_window_usage)
    old = frontier()
    assert worker_frontier_roots(old, bounds=bounds()) == ()
    with pytest.raises(d.DataflowError, match='INCOMPATIBLE_HISTORY'):
        worker_frontier_source_window_usage(old, bounds=bounds())
    usage = (SourceWindowUsage(SourceWindowGrant('3', 2, 128), 1, 64),)
    current = dict(old, schema=WORKER_FRONTIER_V7, metrics={'node': {'rows_output': 1}},
                   source_window_usage=encode_source_window_usage(usage, bounds=bounds()))
    assert worker_frontier_roots(current, bounds=bounds()) == ()
    assert worker_frontier_source_window_usage(current, bounds=bounds()) == usage
    assert worker_frontier_source_window_usage(dict(current, source_window_usage=[]), bounds=bounds()) == ()
    for malformed in (dict(current, schema=old['schema']), dict(current, metrics=old['metrics']),
                      {key: value for key, value in current.items() if key != 'source_window_usage'},
                      dict(current, source_window_usage=current['source_window_usage'] * 2)):
        with pytest.raises(d.DataflowError):
            worker_frontier_roots(malformed, bounds=bounds())


def test_current_chunk_metadata_bound_accounts_for_stopped_usage_in_original_w_roles():
    from test_module_16_fixtures import done, frontier, policy
    from demiflow.execution.contracts.chunk_bounds import chunk_metadata_bounds
    from demiflow.execution.contracts.execution_shares import SourceWindowGrant, SourceWindowUsage
    from demiflow.execution.contracts.record_codec import metadata_structure_bound
    b = bounds()
    arguments = dict(source_cursor_bytes=4096, transfer_bytes=8192, input_refs=1,
                     channels=1, buffers=1, effects=0, sinks=1, bounds=b)
    zero = chunk_metadata_bounds(policy(max_pending_chunks=2), **arguments)
    one = chunk_metadata_bounds(policy(max_pending_chunks=2), source_window_grants=1, **arguments)
    assert one['work_completion'] > zero['work_completion']
    assert one['chunk_frontier_memory'] > zero['chunk_frontier_memory']
    for count, proof in ((0, zero), (1, one)):
        maximum = d.CONTROL_INT_MAX
        usage = () if not count else (SourceWindowUsage(
            SourceWindowGrant(str(maximum), maximum, maximum), maximum, maximum),)
        completion = replace(done(), schema=d.WORK_COMPLETION_SCHEMA_V3, source_window_usage=usage)
        for value, role in ((completion, 'work_completion'),
                            (frontier(completed={completion.work_id: completion}), 'chunk_frontier')):
            raw = wire.encode_wire(value, type_name=type(value).__name__, bounds=b)
            assert len(raw) <= proof[role]
            assert metadata_structure_bound(json.loads(raw)) <= proof[role + '_memory']
    assert chunk_metadata_bounds(policy(), source_window_grants=b.max_pending_events + 1, **arguments) is None


def test_durable_chunk_event_validation_does_not_construct_material_values(monkeypatch):
    from test_module_16_fixtures import event
    from demiflow.execution.contracts.chunk_control import validate_chunk_event_shape, decode_source_chunk_command
    completion_ref = make('ArtifactRef', media_type=d.WORK_COMPLETION_MEDIA)
    chunk_ref = replace(completion_ref, media_type=d.WORK_CHUNK_MEDIA)
    finished = event('work_finished', ref=completion_ref)
    released = replace(finished, kind='work_released', payload_ref=None,
        payload={'completion_ref': wire.artifact_reference_fields(completion_ref), 'completion_digest': None})
    captured_completion = replace(finished, schema='demiflow.dataflow_event.v4',
        kind='checkpoint_completed', payload_ref=None, payload=dict(cut_id='a'*64, capture_id='b'*64,
            completion_ref=wire.artifact_reference_fields(completion_ref)))
    frames = [json.loads(wire.encode_wire(value, type_name='WorkerEvent', bounds=bounds()))
              for value in (captured_completion, event('chunk_ready', ref=chunk_ref), finished, released)]
    def forbidden(*args, **kwargs):
        raise AssertionError('shape validation constructed a material reference')
    monkeypatch.setattr(d.ArtifactRef, '__init__', forbidden)
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    for frame in frames:
        wire.validate_dataflow_record(frame['payload'], type_name='WorkerEvent', bounds=bounds())
    payload = dict(frames[-1]['payload'])
    for change in ({'size_bytes': True}, {'digest': 'unknown'}, {'permission': True}):
        changed = dict(payload['payload'], completion_ref={**payload['payload']['completion_ref'], **change})
        with pytest.raises(d.DataflowError):
            wire.validate_dataflow_record(dict(payload, payload=changed), type_name='WorkerEvent', bounds=bounds())
    with pytest.raises(d.DataflowError):
        validate_chunk_event_shape('demiflow.dataflow_event.v5', 'work_released',
                                   MappingProxyType(HookMapping()), None)
    with pytest.raises(d.DataflowError):
        decode_source_chunk_command(MappingProxyType(HookMapping()), bounds=bounds())
    with pytest.raises(d.DataflowError):
        replace(captured_completion, payload=MappingProxyType(HookMapping()))


def test_completed_local_boundary_digest_binds_original_completion_without_changing_v2():
    from demiflow.execution.contracts import local_boundary as local
    value = dict(schema=local.LOCAL_BOUNDARY_SCHEMA_V4, cut_id='a' * 64, work_id='b' * 64,
        plan_revision=1, inputs=[], outputs=[], pending_inputs=[], gaps=[], state_ids=[],
        prefix=dict(inputs=[], outputs=[], output_positions=[]), completed_digest='c' * 64)
    raw = local.encode_local_boundary(value, bounds=bounds())
    assert d.thaw_json(local.decode_local_boundary(raw, bounds=bounds())) == value
    args = {key: value[key] for key in ('cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs', 'prefix')}
    args.update(state_digests={}, bounds=bounds())
    legacy = local.local_boundary_digest(**args)
    current = local.local_boundary_digest(**args, completed_digest=value['completed_digest'])
    assert current != legacy
    assert current != local.local_boundary_digest(**args, completed_digest='d' * 64)
    assert local.local_boundary_digest(**args) == legacy
    with pytest.raises(d.DataflowError, match='unexpected or missing'):
        local.encode_local_boundary(dict(value, schema=local.LOCAL_BOUNDARY_SCHEMA_V2), bounds=bounds())


@pytest.mark.parametrize('chunk_bytes', [1, 7, 1024])
def test_dependency_stream_accepts_original_nonfinite_business_numbers_without_decoding(chunk_bytes, monkeypatch):
    from test_runtime_v3_c import sha
    from demiflow.execution.contracts import record_codec
    material = _external_material()
    row = {'values': [float('nan'), float('inf'), -float('inf'), -1, 1.25e-4],
           'opaque_business_ref': wire.artifact_reference_fields(make('ArtifactRef'))}
    value = d.Record(sha('nonfinite-business'), {}, None, row,
        record_codec.row_bytes(row, max_bytes=bounds().max_row_bytes), 0, material_refs=(material,))
    frame = record_codec.encode_frame(value, bounds())
    assert b'NaN' in frame and b'Infinity' in frame and b'-Infinity' in frame
    ended = []
    def chunks():
        yield from (frame[i:i + chunk_bytes] for i in range(0, len(frame), chunk_bytes))
        ended.append(True)
    def forbidden(*args, **kwargs):
        raise AssertionError('dependency scanning reconstructed the business payload')
    monkeypatch.setattr(record_codec, '_decode_value', forbidden)
    assert list(record_codec.iter_record_dependencies(chunks(), bounds(), max_bytes=len(frame), max_rows=1)) == [
        ((), (material,), None, True)]
    assert ended == [True]
    # The control/config grammar has its separate finite-number rule.
    with pytest.raises(d.DataflowError):
        wire._json_config({'control': float('nan')})


@pytest.mark.parametrize('replacement', [b'Na', b'NaN0', b'NaNx', b'-NaN', b'+Infinity', b'Infinityx'])
def test_dependency_stream_rejects_malformed_nonfinite_tokens_and_incomplete_eof(replacement):
    from test_runtime_v3_c import sha
    from demiflow.execution.contracts import record_codec
    row = [float('nan')]
    value = d.Record(sha('malformed-number'), {}, None, row,
        record_codec.row_bytes(row, max_bytes=bounds().max_row_bytes), 0)
    frame = record_codec.encode_frame(value, bounds())
    for raw in (frame.replace(b'NaN', replacement), frame[:-1], frame + b'NaN\n'):
        with pytest.raises(d.DataflowError, match='CORRUPT_ARTIFACT'):
            list(record_codec.iter_record_dependencies((raw[i:i + 1] for i in range(len(raw))),
                bounds(), max_bytes=len(raw), max_rows=2))


@pytest.mark.parametrize('kind', ['take', 'take_all', 'iter_rows', 'iter_batches', 'materialize', 'run'])
def test_current_terminal_results_only_accept_consumer_facts(kind, monkeypatch):
    value = make('TerminalResult', kind=kind)
    raw = wire.encode_wire(value, type_name='TerminalResult', bounds=bounds())
    assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v5'
    assert type(wire.decode_wire(raw, type_name='TerminalResult', bounds=bounds())) is d.TerminalResult
    payload = json.loads(raw)['payload']
    for retired in ('count', 'schema', 'columns', 'write', 'unknown'):
        with pytest.raises(d.DataflowError):
            replace(value, kind=retired)
        with pytest.raises(d.DataflowError):
            wire.validate_dataflow_record(dict(payload, kind=retired), type_name='TerminalResult', bounds=bounds())
    for field, invalid in (('scalar', 1), ('write_result', d.WriteResult(1, 0, 1, 'target', {}))):
        with pytest.raises(d.DataflowError):
            replace(value, **{field: invalid})
    def forbidden(*args, **kwargs):
        raise AssertionError('pure result validation constructed a DTO')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    wire.validate_dataflow_record(payload, type_name='TerminalResult', bounds=bounds())


@pytest.mark.parametrize('kind,scalar,write_result,complete,completion', [
    ('count', 7, None, True, 'source_exhausted'),
    ('schema', {'fields': ['a', 'b']}, None, True, 'source_exhausted'),
    ('write', None, dict(written_rows=3, failed_rows=0, blocks_written=1, target='old-target', metadata={}),
     True, 'source_exhausted'),
    ('count', None, None, False, 'incomplete'),
    ('take', None, None, False, 'cancelled'),
])
def test_historical_terminal_results_stay_readonly_and_cannot_be_reencoded(kind, scalar, write_result, complete, completion):
    from dataclasses import FrozenInstanceError
    payload = dict(kind=kind, rows=None, scalar=scalar, result_ref=None,
                   write_result=write_result, complete=complete, completion=completion)
    frame = dict(schema='demiflow.runtime_wire.v3', type='TerminalResult', payload=payload)
    raw = json.dumps(frame, sort_keys=True, separators=(',', ':')).encode()
    saved = bytes(raw)
    old = wire.decode_wire(raw, type_name='TerminalResult', bounds=bounds())
    assert isinstance(old, d.TerminalResult) and type(old) is not d.TerminalResult
    assert (old.kind, old.rows, old.complete, old.completion) == (kind, None, complete, completion)
    assert d.thaw_json(old.scalar) == scalar
    if write_result is not None:
        assert old.write_result.target == write_result['target']
        assert old.write_result.written_rows == write_result['written_rows']
    assert not old.write_receipts
    with pytest.raises(FrozenInstanceError):
        old.completion = 'source_exhausted'
    with pytest.raises(TypeError):
        old.write_receipts['new'] = {}
    for operation in (wire.encode_wire, wire.validate_dataflow_record):
        with pytest.raises(d.DataflowError, match='exact registered frozen DTO'):
            operation(old, type_name='TerminalResult', bounds=bounds())
    with pytest.raises(d.DataflowError, match='requires write_receipts'):
        wire.validate_dataflow_record(payload, type_name='TerminalResult', bounds=bounds())
    assert wire.decode_wire_document(frame, type_name='TerminalResult', bounds=bounds()) == old
    assert raw == saved and json.loads(raw) == frame


def test_worker_capture_route_waits_only_for_original_active_work_without_rewriting_cut():
    from demiflow.execution.contracts.checkpoint_control import (
        checkpoint_capture_command, decode_checkpoint_capture_command, checkpoint_bundle_members)
    from test_module_16_fixtures import chunk, work, done
    from test_module_16_fixtures import cut
    active, completed = work(), work(chunk(1))
    completion = done(completed.chunk, assignment_epoch=4)
    request = cut(active, completed,
        work_assignments={active.work_id: ('allocation', 'boot', 3),
                          completed.work_id: ('allocation', 'boot', 4)},
        handoff_completions={completed.work_id: completion})
    original = wire.encode_wire(request, type_name='CutRequest', bounds=bounds())
    raw = checkpoint_capture_command(request, capture_id='a' * 64, role='business',
        work_id=active.work_id, assignment_epoch=3, deadline_ms=1000, gap_binding=None, bounds=bounds())
    command = decode_checkpoint_capture_command(raw, bounds=bounds())
    assert checkpoint_bundle_members(command, bounds=bounds()) == {active.work_id: 3}
    assert wire.encode_wire(command.cut, type_name='CutRequest', bounds=bounds()) == original
    assert command.cut.handoff_completions[completed.work_id] == completion
    with pytest.raises(d.DataflowError, match='Driver saver'):
        checkpoint_bundle_members(replace(command, work_id=completed.work_id, assignment_epoch=4), bounds=bounds())
    with pytest.raises(d.DataflowError, match='original work assignment'):
        checkpoint_bundle_members(replace(command, assignment_epoch=4), bounds=bounds())
    with pytest.raises(d.DataflowError, match='original decoded command'):
        checkpoint_bundle_members(command, bounds=None)


@pytest.mark.parametrize('kind', ['effect', 'native_request', 'read_action', 'reserve', 'progress', 'cut', 'terminal'])
def test_business_event_cannot_drop_its_original_work_binding(kind):
    payload = {'operation_id': 'request'}
    if kind == 'terminal':
        ref = wire.artifact_reference_fields(make('ArtifactRef'))
        payload = dict(delivery_id='a' * 64, producer_partition='partition',
                       result_batch=ref, rows=1, sequence=0, schema_ref=ref)
    value = make('WorkerEvent', schema='demiflow.dataflow_event.v4', kind=kind,
        work_id='b' * 64, assignment_epoch=1, payload=payload)
    raw = wire.encode_wire(value, type_name='WorkerEvent', bounds=bounds())
    assert wire.decode_wire(raw, type_name='WorkerEvent', bounds=bounds()) == value
    with pytest.raises(d.DataflowError, match='original work'):
        replace(value, schema='demiflow.dataflow_event.v3', work_id=None,
                assignment_epoch=None, payload=payload)
    payload = json.loads(raw)['payload']
    payload.pop('work_id')
    payload.pop('assignment_epoch')
    payload['schema'] = 'demiflow.dataflow_event.v3'
    with pytest.raises(d.DataflowError, match='original work'):
        wire.validate_dataflow_record(payload, type_name='WorkerEvent', bounds=bounds())


@pytest.mark.parametrize('kind', ['ready', 'closed'])
def test_physical_event_keeps_no_invented_work(kind):
    value = make('WorkerEvent', kind=kind)
    assert wire.decode_wire(wire.encode_wire(value, type_name='WorkerEvent', bounds=bounds()),
        type_name='WorkerEvent', bounds=bounds()) == value
    with pytest.raises(d.DataflowError, match='Physical WorkerEvent'):
        replace(value, schema='demiflow.dataflow_event.v4', work_id='b' * 64, assignment_epoch=1)


def test_actual_runner_idle_emitter_keeps_frozen_work_through_wire_after_executor_rebind():
    import threading
    from types import SimpleNamespace
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner

    executor = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    executor.assignment = make('WorkerAssignment', attempt=1)
    executor._event_sequence = 0
    executor._control_lock = threading.RLock()
    original = make('PartitionWork', work_id='b' * 64)
    replacement = replace(original, work_id='c' * 64)
    executor._work_binding = (replacement, 2)
    received = []
    def deliver(event):
        raw = wire.encode_wire(event, type_name='WorkerEvent', bounds=bounds())
        received.append(wire.decode_wire(raw, type_name='WorkerEvent', bounds=bounds()))
    executor._mailbox = SimpleNamespace(send=deliver)
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.e, runner._work_binding = executor, (original, 1)
    # Exercise the real producer helper, including its explicit frozen binding.
    payload = {'done': False, 'activity_generation': 3, 'source_done': False}
    runner._send('idle', payload)
    assert len(received) == 1
    event = received[0]
    assert (event.schema, event.work_id, event.assignment_epoch) == (
        'demiflow.dataflow_event.v4', original.work_id, 1)
    assert dict(event.payload) == payload
    assert executor._work_binding == (replacement, 2)
    from demiflow.execution.hosts.endpoints import _EndpointBase
    endpoint = _EndpointBase.__new__(_EndpointBase)
    endpoint._assignment = executor.assignment
    endpoint._allocation_id = event.allocation_id
    endpoint._boot_id, endpoint._scope_id = event.boot_id, event.scope_id
    endpoint._last_released_work = None
    endpoint._work_binding = (original.work_id, 1)
    endpoint._check_event_identity(event)
    endpoint._work_binding = (replacement.work_id, 2)
    with pytest.raises(d.DataflowError, match='dispatched work'):
        endpoint._check_event_identity(event)
    # Historical physical idle remains readable without inventing work. The
    # current 09 producer requires business events to carry their original
    # work; construct the historical DTO here instead of asking it to emit one.
    physical = make('WorkerEvent', kind='idle', payload=payload)
    deliver(physical)
    assert received[-1].work_id is None and received[-1].assignment_epoch is None


def test_physical_artifact_validate_only_keeps_original_fields_without_constructing_dtos(monkeypatch):
    command = make('ArtifactCommand', kind='inspect')
    payload = {key: value for key, value in
        wire._project_payload(command, 'ArtifactCommand', bounds=bounds()).items()
        if key in {'operation_id', 'kind', 'ref', 'owner', 'size_bytes'}}
    event = make('WorkerEvent', kind='artifact', payload=payload)
    frame = json.loads(wire.encode_wire(event, type_name='WorkerEvent', bounds=bounds()))['payload']
    def forbidden(*args, **kwargs):
        raise AssertionError('validate-only must not construct artifact DTOs')
    monkeypatch.setattr(wire, 'decode_artifact_command', forbidden)
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    monkeypatch.setattr(d.ArtifactCommand, '__init__', forbidden)
    monkeypatch.setattr(d.ArtifactRef, '__init__', forbidden)
    wire.validate_dataflow_record(frame, type_name='WorkerEvent', bounds=bounds())
    original = json.loads(json.dumps(frame))
    del frame['payload']['ref']
    del frame['payload']['size_bytes']
    wire.validate_dataflow_record(frame, type_name='WorkerEvent', bounds=bounds())
    assert set(frame['payload']) == {'operation_id', 'kind', 'owner'}
    for changes in ({'size_bytes': True}, {'operation_id': 'not-a-digest'},
                    {'allocation_scope_id': 'a' * 64}):
        invalid = {**original, 'payload': {**original['payload'], **changes}}
        with pytest.raises(d.DataflowError):
            wire.validate_dataflow_record(invalid, type_name='WorkerEvent', bounds=bounds())


def test_original_physical_journal_subset_and_startup_failure_remain_readable():
    assert not hasattr(d.WorkerJournalPort, 'read_configuration')
    assert 'read_configuration' not in d.JOURNAL_EVENT_KINDS
    for kind in ('check_grant', 'failure'):
        value = make('WorkerEvent', kind=kind, payload={})
        for event in (value, replace(value, schema='demiflow.dataflow_event.v4',
                                    work_id='b' * 64, assignment_epoch=1,
                                    payload={'operation_id': 'request'})):
            assert wire.decode_wire(wire.encode_wire(event, type_name='WorkerEvent', bounds=bounds()),
                type_name='WorkerEvent', bounds=bounds()) == event
    with pytest.raises(d.DataflowError, match='inner operation ID'):
        wire.encode_wire(make('WorkerEvent', kind='check_grant',
            schema='demiflow.dataflow_event.v4', work_id='b' * 64,
            assignment_epoch=1, payload={}), type_name='WorkerEvent', bounds=bounds())
    for kind in ('begin_staging', 'grow_staging', 'inspect', 'release_staging'):
        command = make('ArtifactCommand', kind=kind)
        payload = {key: value for key, value in
            wire._project_payload(command, 'ArtifactCommand', bounds=bounds()).items()
            if key in {'operation_id', 'kind', 'ref', 'owner', 'size_bytes'}}
        event = make('WorkerEvent', kind='artifact', payload=payload)
        assert wire.decode_wire(wire.encode_wire(event, type_name='WorkerEvent', bounds=bounds()),
            type_name='WorkerEvent', bounds=bounds()) == event
        with pytest.raises(d.DataflowError, match='fields are not closed'):
            wire.encode_wire(replace(event, payload={**payload, 'allocation_scope_id': 'scope'}),
                type_name='WorkerEvent', bounds=bounds())
    for kind in ('prepare_staging', 'settle_staging', 'pin', 'unpin', 'retain_closure', 'retire_scope'):
        with pytest.raises(d.DataflowError, match='original work'):
            make('WorkerEvent', kind='artifact', payload={'kind': kind})
    with pytest.raises(d.DataflowError):
        make('WorkerEvent', kind='read_configuration')


@pytest.mark.parametrize('value', [{'x' * 4096: 1}, {'value': '\x01' * 1024},
                                 {'value': '中' * 1024}, {'value': 1 << 10000}])
def test_recovery_metadata_rejects_oversize_before_any_json_encoder(value, monkeypatch):
    from demiflow.execution.contracts import recovery_contract as recovery
    def forbidden(*args, **kwargs):
        raise AssertionError('encoded metadata allocated before its complete byte admission')
    monkeypatch.setattr(recovery.json, 'dumps', forbidden)
    monkeypatch.setattr(recovery.json.JSONEncoder, 'iterencode', forbidden)
    with pytest.raises(recovery.RecoveryContractError, match='budget'):
        recovery.document(value, maximum=1024)


@pytest.mark.parametrize('value', [None, False, 1, -100, 1.25, -0.0,
    {'中文': ['🙂', '\x01\n"\\', 10**100]}, {'z': (), 'a': {'v': [1, None, True]}}])
def test_recovery_metadata_keeps_exact_canonical_bytes_at_the_original_limit(value):
    from demiflow.execution.contracts import recovery_contract as recovery
    expected = json.dumps(value, sort_keys=True, separators=(',', ':'),
                          ensure_ascii=False, allow_nan=False).encode('utf-8')
    assert recovery.document(value, maximum=len(expected)) == expected
    if len(expected) > 1:
        with pytest.raises(recovery.RecoveryContractError, match='budget'):
            recovery.document(value, maximum=len(expected) - 1)


@pytest.mark.parametrize('value', [{'x': '\ud800'}, {'\ud800': 1}, {'x': float('nan')}])
def test_recovery_metadata_invalid_text_and_numbers_keep_contract_error(value):
    from demiflow.execution.contracts import recovery_contract as recovery
    with pytest.raises(recovery.RecoveryContractError):
        recovery.document(value)


def _history_declaration(**changes):
    from demiflow.execution.contracts.driver_operators import DriverHistoryDeclaration
    fields = dict(declaration_id='history', occurrence_id='node', path='/tmp/history',
                  max_requests=10, timeout_s=1.0, read_only=False,
                  throughput=None, components={'requests': 10})
    return DriverHistoryDeclaration(**dict(fields, **changes))


def test_history_declaration_detaches_all_accepted_metadata():
    throughput = {'batch_size': 4, 'nested': {'values': [1, 2]}}
    value = _history_declaration(throughput=throughput)
    throughput['nested']['values'].append(3)
    assert value.throughput['nested']['values'] == (1, 2)
    with pytest.raises(TypeError):
        value.throughput['nested']['changed'] = True
    assert replace(value) == value


@pytest.mark.parametrize('field', ['throughput', 'components'])
def test_history_declaration_rejects_proxy_hooks_before_traversal(field):
    with pytest.raises(ValueError):
        _history_declaration(**{field: MappingProxyType(HookMapping())})


@pytest.mark.parametrize('changes', [{'max_requests': 2**63}, {'timeout_s': 2**10000},
                                   {'throughput': {'x': float('inf')}}])
def test_history_declaration_rejects_nonfinite_control_values(changes):
    with pytest.raises(ValueError):
        _history_declaration(**changes)


@pytest.mark.parametrize('kind', ['training', 'builtin'])
@pytest.mark.parametrize('grouped', [False, True])
def test_unknown_effect_cannot_be_restored_as_a_definite_known_failure(kind, grouped):
    from demiflow.execution.contracts.dataflow_failures import failure_code, failure_payload, restore_failure
    from demiflow.execution.contracts.training import FitConflict
    from demiflow.execution.contracts.dataflow_errors import DataflowUnresolvedCommit
    error = (FitConflict if kind == 'training' else ValueError)('original outcome is unknown')
    error.code = 'UNKNOWN_EFFECT'
    if grouped:
        error = ExceptionGroup('cleanup', [ValueError('known rejection'), error])
    for worker in (False, True):
        payload = failure_payload(error, builtin_base=worker)
        error = restore_failure(json.loads(json.dumps(payload)))
        assert failure_code(error) == payload['code'] == 'UNKNOWN_EFFECT'
        leaf = error.exceptions[1] if grouped else error
        assert type(leaf) is DataflowUnresolvedCommit


@pytest.mark.parametrize('changes', [{'code': []}, {'error_type': {}}, {'code': True}])
def test_failure_projection_rejects_bad_vocabulary_types_as_contract_errors(changes):
    from demiflow.execution.contracts.dataflow_failures import restore_failure
    payload = dict(code='INTERNAL_PROTOCOL', error_type=None, message='failure', traceback='')
    with pytest.raises(d.DataflowError, match='INVALID_CONTRACT'):
        restore_failure(dict(payload, **changes))


@pytest.mark.parametrize('body', [
    ['value', {'t': 'null', 'unknown': 1}],
    ['value', {'t': 'int', 'v': 1}, 'ignored'],
    ['list', [['value', {'t': 'int', 'v': 1}]], 'ignored'],
    ['dict', [[['value', {'t': 'str', 'v': 'key'}], ['value', {'t': 'int', 'v': 1}]],
              [['value', {'t': 'str', 'v': 'key'}], ['value', {'t': 'int', 'v': 2}]]]],
])
def test_kernel_state_rejects_extra_fields_and_duplicate_state_keys(body):
    from demiflow.execution.contracts import state_codec
    raw = json.dumps(['demiflow.kernel-state.v3', body]).encode()
    with pytest.raises(d.DataflowError, match='CORRUPT_ARTIFACT'):
        state_codec.loads(raw, max_bytes=65536)


@pytest.mark.parametrize('raw', [b'[]', b'null', b'\xff', b'{',
    b'["demiflow.kernel-state.v3",["value",{"t":"null"}],"ignored"]',
    b'["demiflow.kernel-state.v3",["value",{"t":"int","v":1,"v":2}]]'])
def test_kernel_state_malformed_original_carrier_is_a_corrupt_artifact(raw):
    from demiflow.execution.contracts import state_codec
    with pytest.raises(d.DataflowError, match='CORRUPT_ARTIFACT'):
        state_codec.loads(raw, max_bytes=65536)


def test_kernel_state_byte_limit_precedes_encoding_without_a_resident_callback(monkeypatch):
    from demiflow.execution.contracts import state_codec
    def forbidden(*args, **kwargs):
        raise AssertionError('kernel state encoded before its complete byte admission')
    monkeypatch.setattr(state_codec.json, 'dumps', forbidden)
    with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
        state_codec.dumps({'text': '\x00' * 20000}, max_bytes=65536)


def test_kernel_state_keeps_original_container_and_reference_values():
    from demiflow.execution.contracts import state_codec
    value = {1: (b'bytes', [None, True, 2.5]), 'ref': make('ArtifactRef')}
    raw = state_codec.dumps(value, max_bytes=65536)
    restored = state_codec.loads(raw, max_bytes=65536)
    assert restored == value and state_codec.dumps(restored, max_bytes=len(raw)) == raw


def test_legacy_aggregate_state_reads_its_original_nested_artifact_reference():
    from demiflow.execution.contracts import state_codec
    value = make('AggregateState')
    raw = state_codec.dumps(value, max_bytes=65536)
    assert state_codec.loads(raw, max_bytes=65536) == value
