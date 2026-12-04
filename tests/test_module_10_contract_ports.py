"""Original image/state/instance semantics across the public M10 boundary."""
import asyncio
from dataclasses import asdict
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, DomainProof, ExternalContent, InputPort
from demiflow.execution.contracts.dataflow_codec import encode_record_material_reference
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.operator_bindings.dataflow_images import RemoteImageStore
from demiflow.execution.operator_bindings.material_result import invoke_material_result
from demiflow.execution.operator_bindings.state import freeze_state, restore_state
from demiflow.execution.operator_bindings.work import resolve_operator_adapter
from test_runtime_v3_k import spec
from test_module_10_shared_state_fixture import bound_group


@pytest.mark.parametrize('external', [False, True])
def test_image_reply_preserves_value_and_original_material(external):
    artifact = ArtifactRef('a' * 64, 3, 'images', 'a' * 64, 'application/octet-stream')
    ref = ExternalContent('external_content', 'local_sha256_v1', 'images',
        {'uri': 'file:///original.png', 'sha256': 'a' * 64}, 3,
        DomainProof('host', 'images', 'b' * 64, 'c' * 64, True), 'engine_owned') if external else artifact
    value = {'image': {'uri': 'file:///original.png', 'sha256': 'a' * 64}}
    commands = []
    def command(kind, payload):
        commands.append((kind, payload))
        return payload
    writer = RemoteImageStore(SimpleNamespace(_command=command,
        _rpc=lambda _: {'value': value, 'material_ref': encode_record_material_reference(ref)}),
        SimpleNamespace(put=lambda chunks, **kw: artifact), {})
    result = invoke_material_result(lambda instance, raw: instance.store_image(raw), writer, b'raw')
    assert result.value == value and result.material_refs == (ref,)
    assert commands == [('stage_image', {'image_ref': asdict(artifact)})]
    with pytest.raises(DataflowError, match='original invocation'):
        writer.store_image(b'raw')


def test_image_reply_rejects_unknown_material_fields_before_attachment():
    artifact = ArtifactRef('a' * 64, 1, 'images', 'original', 'application/octet-stream')
    writer = RemoteImageStore(SimpleNamespace(_command=lambda *args: args,
        _rpc=lambda _: {'value': 'unchanged', 'material_ref': {**asdict(artifact), 'grant': True}}),
        SimpleNamespace(put=lambda chunks, **kw: artifact), {})
    with pytest.raises(DataflowError):
        invoke_material_result(lambda instance, raw: instance.store_image(raw), writer, b'x')


def test_shared_public_state_retains_v1_image_and_single_owner(tmp_path):
    adapter, actor, first, second = bound_group(tmp_path)
    actor.calls, first.count, second.count = 11, 5, 7
    ports = dict(max_bytes=65536, resolve=asyncio.run,
                 function_slots=lambda: (_ for _ in ()).throw(AssertionError()),
                 shared_adapter=adapter, shared_binding=adapter.binding)
    alias = freeze_state(actor, occurrence='a', mark_restriction=pytest.fail, **ports)
    image = freeze_state(actor, occurrence='b', mark_restriction=pytest.fail, **ports)
    assert alias == {'mode': 'shared_owner', 'owner': 'b'}
    assert image['mode'] == 'hooks'
    assert image['value']['schema'] == 'demiflow.shared_operator_state.v1'
    assert len(image['value']['frontiers']) == 2
    actor.calls = first.count = second.count = 0
    restore_state(actor, alias, occurrence='a', **ports)
    assert actor.calls == 0
    restore_state(actor, image, occurrence='b', **ports)
    assert (actor.calls, first.count, second.count) == (11, 5, 7)
    assert first.restores == second.restores == 1
    with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY'):
        restore_state(actor, image, occurrence='a', **ports)
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        freeze_state(actor, occurrence='foreign', mark_restriction=pytest.fail, **ports)


@pytest.mark.parametrize('kind,config,needed,key', [
    ('MapOp', {'program': 'callback'}, True, 'callback'),
    ('MapBatchesOp', {'program': 'batch'}, True, 'batch'),
    ('LimitOp', {'program': 'irrelevant'}, False, None),
    ('WriteOp', {}, False, None),
    ('WriteOp', {'write_selection': True, 'program': 'predicate'}, True, 'predicate'),
    ('MapOp', {}, True, None),
])
def test_instance_need_is_semantic_and_not_program_presence(kind, config, needed, key):
    adapter = resolve_operator_adapter(spec(kind, config, inputs=(InputPort('main', 'incremental', 'none', None),)))
    assert adapter.requires_instance is needed
    assert adapter.program_key == key
