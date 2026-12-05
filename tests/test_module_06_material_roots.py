"""Sealed dependencies come from original fields, never business JSON."""
from copy import deepcopy
from dataclasses import replace
import json

import pytest

from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow import ProgramDeclaration
from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity, document
from demiflow.execution.seal import plan as seal
from demiflow.execution.seal.loading import manifest_loading
from demiflow.execution.seal import program_codec as codec
from test_runtime_v3_artifact_accounting import store_fixture


def test_real_program_staging_projects_only_its_payload(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        declaration = ProgramDeclaration(identity('occurrence'), CallableSpec.create(lambda row: row),
                                         None, None, {})
        root = seal._stage_one_program(declaration, store=store, bounds=store._bounds, sources={})
        value = json.loads(b''.join(store.read(root, max_bytes=store._bounds.max_control_bytes)))
        payload = seal.artifact_reference_from_fields(value['payload_ref'])
        assert store.inspect(payload)
        # The root parser must not read payloads, mount/import code or unpickle.
        monkeypatch.setattr(store, 'read', lambda *a, **k: pytest.fail('projection performed I/O'))
        assert seal.sealed_material_refs(value, media_type=root.media_type, bounds=store._bounds) == (payload,)


def test_source_identity_and_shared_payload_are_checked_without_guessing(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        raw, retained, peak = codec.encode({'sealed': True}, maximum=store._bounds.max_resident_bytes)
        proof = dict(decoder_profile=codec.PROFILE, retained_bytes=retained, decode_peak_bytes=peak)
        payload = store.put([raw], max_bytes=len(raw), media_type=seal.PAYLOAD_MEDIA)
        source = store.put(iter([b'x=1']), max_bytes=3, media_type='text/x-python')
        refs = {'business_module': artifact_reference_fields(source)}
        imports = {'business_module': {'sha256': source.digest, 'bytes': source.size_bytes, 'package': False}}
        value = dict(schema=seal.PROGRAM_SCHEMA, occurrence_id=identity('original'), kind='callable',
                     payload_ref=artifact_reference_fields(payload), code_identity={'imports': imports},
                     business_sources=refs, shared_actor={'owner': identity('original'),
                         'members': [identity('original'), identity('second')], 'state_owner': identity('second')},
                     shared_sources={'refs': refs, 'imports': imports})
        value['loading'] = manifest_loading(value, proof)
        assert set(seal.sealed_material_refs(value, media_type=seal.PROGRAM_MEDIA,
                                            bounds=store._bounds)) == {payload, source}
        corrupt = deepcopy(value)
        corrupt['business_sources']['business_module']['digest'] = identity('different bytes')
        with pytest.raises(DataflowError, match='differs from the program pin'):
            seal.sealed_material_refs(corrupt, media_type=seal.PROGRAM_MEDIA, bounds=store._bounds)
        corrupt = deepcopy(value)
        del corrupt['shared_sources']
        with pytest.raises(DataflowError, match='complete source bundle'):
            seal.sealed_material_refs(corrupt, media_type=seal.PROGRAM_MEDIA, bounds=store._bounds)


@pytest.mark.parametrize('media', [seal.CODE_PIN_MEDIA, seal.CONSTANTS_MEDIA])
def test_business_reference_lookalike_never_becomes_material(tmp_path, media):
    with store_fixture(tmp_path) as (_, store, _):
        unrelated = store.put(iter([b'user value']), max_bytes=10, media_type='application/octet-stream')
        lookalike = artifact_reference_fields(unrelated)
        if media == seal.CODE_PIN_MEDIA:
            value = dict(schema=seal.CODE_PIN_SCHEMA, action_id='action', platform_revision='original',
                         programs={identity('occurrence'): {'business': lookalike}})
        else:
            value = dict(schema=seal.CONSTANTS_SCHEMA, action_id='action', dag_id=identity('graph'),
                         constants={identity('occurrence'): {'business': lookalike}})
        assert seal.sealed_material_refs(value, media_type=media, bounds=store._bounds) == ()
        value['payload_ref'] = lookalike
        with pytest.raises(DataflowError):
            seal.sealed_material_refs(value, media_type=media, bounds=store._bounds)


def test_source_tamper_is_rejected_by_original_loader_before_unpickle(tmp_path, monkeypatch):
    import cloudpickle
    with store_fixture(tmp_path) as (_, store, _):
        raw, retained, peak = codec.encode({'sealed': True}, maximum=store._bounds.max_resident_bytes)
        proof = dict(decoder_profile=codec.PROFILE, retained_bytes=retained, decode_peak_bytes=peak)
        payload = store.put([raw], max_bytes=len(raw), media_type=seal.PAYLOAD_MEDIA)
        source = store.put(iter([b'x=1']), max_bytes=3, media_type='text/x-python')
        pin = {'imports': {'business_module': {'sha256': identity('other'), 'bytes': 3, 'package': False}}}
        manifest = dict(schema=seal.PROGRAM_SCHEMA, occurrence_id=identity('original'), kind='callable',
                        code_identity=pin, payload_ref=artifact_reference_fields(payload),
                        business_sources={'business_module': artifact_reference_fields(source)})
        manifest['loading'] = manifest_loading(manifest, proof)
        raw = document(manifest)
        root = store.put(iter([raw]), max_bytes=len(raw), media_type=seal.PROGRAM_MEDIA)
        monkeypatch.setattr(codec, 'decode', lambda *a, **k: pytest.fail('tampered source reached reconstruction'))
        with pytest.raises(DataflowError, match='differs from the program pin'):
            seal.program_load_scratch_bytes(root, expected_pin=pin, store=store, bounds=store._bounds)


def test_live_attempt_retains_sources_but_cannot_claim_a_pickle(tmp_path):
    from demiflow.execution.seal.thread_programs import marker
    with store_fixture(tmp_path) as (_, store, _):
        pin, occurrence = {}, identity('live')
        value = dict(schema=seal.PROGRAM_SCHEMA, occurrence_id=occurrence, kind='callable',
                     code_identity=pin, thread_attempt=marker(occurrence, pin))
        value['loading'] = manifest_loading(value, {})
        assert seal.sealed_material_refs(value, media_type=seal.PROGRAM_MEDIA, bounds=store._bounds) == ()
        value['payload_ref'] = {}
        with pytest.raises(DataflowError, match='cannot also claim'):
            seal.sealed_material_refs(value, media_type=seal.PROGRAM_MEDIA, bounds=store._bounds)


def test_bridge_is_validated_without_material_permissions(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        value = dict(schema='demiflow.identity_bridge_unavailable.v3', action_id='action',
                     dag_id=identity('graph'), plan_id=identity('plan'), available=False,
                     reason='checked_report_binding_missing')
        assert seal.sealed_material_refs(value, media_type=seal.BRIDGE_MEDIA, bounds=store._bounds) == ()
        value['available'] = True
        with pytest.raises(DataflowError):
            seal.sealed_material_refs(value, media_type=seal.BRIDGE_MEDIA, bounds=store._bounds)


def test_projection_bounds_before_copy_or_custom_mapping(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        value = dict(schema=seal.CODE_PIN_SCHEMA, action_id='action', platform_revision='original',
                     programs={identity('occurrence'): {'value': 'x' * 1024}})
        with pytest.raises(DataflowError, match='byte budget'):
            seal.sealed_material_refs(value, media_type=seal.CODE_PIN_MEDIA,
                                      bounds=replace(store._bounds, max_control_bytes=128))
        class Hostile(dict):
            def items(self):
                pytest.fail('projection executed a custom mapping')
        with pytest.raises(DataflowError):
            seal.sealed_material_refs(Hostile(value), media_type=seal.CODE_PIN_MEDIA, bounds=store._bounds)
