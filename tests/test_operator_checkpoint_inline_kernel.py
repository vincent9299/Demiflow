"""Small drained kernel state shares one durable head without losing identity."""
from dataclasses import asdict, replace
import hashlib
import time
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts import state_codec
from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import (
    KERNEL_MANIFEST_MEDIA, MANIFEST_MEDIA,
    decode_operator_manifest, encode_operator_manifest, operator_manifest_roots, operator_unit_id,
)
from demiflow.execution.contracts.operator_kernel_image import PURE_SCHEMA
from demiflow.execution.storage.streams import read_kernel_image
from demiflow.execution.worker.operator_snapshot import OperatorSnapshotHandle
from test_operator_checkpoint_contract import manifest
from test_operator_checkpoint_compact import runtime
from test_runtime_v3_x import make_bounds


class Store:
    def __init__(self):
        self.saved = []

    def put(self, chunks, *, max_bytes, media_type):
        raw = b''.join(chunks)
        assert len(raw) <= max_bytes
        digest = hashlib.sha256(raw).hexdigest()
        ref = ArtifactRef(store_id='store', key=digest, digest=digest, size_bytes=len(raw), media_type=media_type)
        self.saved.append((ref, raw))
        return ref

    def read(self, reference, **kwargs):
        yield next(raw for ref, raw in self.saved if ref == reference)


def save(bounds, *, facts=None):
    value = manifest(output=(), represented=())
    value['inputs'] = value['outputs'] = []
    candidate = value['candidate']
    image = dict(schema_version=PURE_SCHEMA, kind='MapOp',
        occurrence_id=candidate['unit']['occurrence_id'], partition_id=candidate['unit']['partition_id'],
        native_work_id=candidate['origin']['work_id'], config_digest='f'*64,
        output_cursor=0, batch_ordinal=0, call_ordinal=7, operator_inputs=dict(version=1, batch=[]))
    raw = state_codec.dumps(image, max_bytes=bounds.max_state_bytes)
    store = Store()
    output = SimpleNamespace(unit_id=operator_unit_id(candidate['unit'], bounds=bounds), persist=lambda **kwargs: ())
    handle = OperatorSnapshotHandle(candidate, (), runtime() if facts is None else facts, raw, None, output,
        (), (), (), None, store, bounds, 65536, time.monotonic()+10)
    reference = handle.persist()
    return store, reference, image


def test_single_publication_reconstructs_every_original_kernel_counter_and_binding():
    bounds = make_bounds()
    store, reference, image = save(bounds)
    assert len(store.saved) == 1 and reference.media_type == KERNEL_MANIFEST_MEDIA
    head = decode_operator_manifest(store.saved[0][1], bounds=bounds)
    assert thaw_json(head['kernel']) == image and 'kernel' not in head['state_refs']
    assert operator_manifest_roots(head, bounds=bounds, media_type=KERNEL_MANIFEST_MEDIA) == ()
    raw = read_kernel_image(store, reference, bounds, occurrence=image['occurrence_id'], partition=image['partition_id'])
    assert state_codec.loads(raw, max_bytes=bounds.max_state_bytes) == image
    with pytest.raises(DataflowError, match='another original'):
        read_kernel_image(store, reference, bounds, occurrence='foreign', partition=image['partition_id'])


def test_bound_inline_kernel_reuses_authenticated_head_without_storage_or_codec_roundtrip(monkeypatch):
    from demiflow.execution.contracts.operator_checkpoint import (
        UNIT_SCHEMA, CANDIDATE_SCHEMA, KERNEL_MANIFEST_SCHEMA)
    from test_module_09_restore_authorization import pure_kernel
    from test_module_09_kernel_work_binding import bound_services
    from demiflow.execution.kernels.operator_image_budget import operator_image_memory
    from demiflow.execution.contracts.operator_runtime import compact_operator_runtime
    svc = bound_services()
    source, target = pure_kernel(svc), pure_kernel(svc)
    for kernel in (source, target):
        kernel.bind_operator_inputs()
    source.start()
    try:
        image = state_codec.loads(source.snapshot(), max_bytes=svc.bounds.max_state_bytes)
        unit = dict(schema=UNIT_SCHEMA, run_id='run', action_id='action', plan_revision=1,
            occurrence_id=target._occurrence, partition_id='p0', scope_kind='partition', scope_id='p0')
        candidate = dict(schema=CANDIDATE_SCHEMA, unit=unit, version=1, expected_version=0,
            origin=dict(attempt=1, fence='fence', work_id=svc.work.work_id,
                allocation_id='worker', boot_id='boot', assignment_epoch=1))
        value = dict(schema=KERNEL_MANIFEST_SCHEMA, candidate=candidate, inputs=[], outputs=[],
            state_refs={}, source_cursor=None, completion=None, kernel=image,
            runtime=compact_operator_runtime(runtime(), finished=False, bounds=svc.bounds))
        raw = encode_operator_manifest(value, bounds=svc.bounds)
        ref = svc.store.put(iter((raw,)), max_bytes=len(raw), media_type=KERNEL_MANIFEST_MEDIA)
        memory = operator_image_memory(target.spec, occurrence_id=target._occurrence, partition_id='p0',
            bounds=svc.bounds, record_bytes=4096, record_memory_bytes=8192, format_capacity_bytes=1 << 20)
        target.bind_operator_inputs(state_workspace_bytes=memory.workspace_bytes)
        target._bind_operator_restore(ref, unit=unit, manifest=value, manifest_ref=ref)
        def forbidden(*args, **kwargs):
            pytest.fail('Authenticated inline image reread or recoded its original head')
        from demiflow.execution.storage import streams
        monkeypatch.setattr(streams, 'read_kernel_image', forbidden)
        monkeypatch.setattr(state_codec, 'dumps', forbidden)
        monkeypatch.setattr(state_codec, 'loads', forbidden)
        target.restore(ref)
        assert target._restored and target._emitted == image['output_cursor']
        with pytest.raises(DataflowError, match='authenticated work'):
            target.restore(replace(ref, digest='0' * 64))
    finally:
        source.close()
        target.close()


@pytest.mark.parametrize('change', ['state', 'foreign', 'duplicate', 'pending'])
def test_inline_kernel_cannot_hide_materials_or_replace_a_different_state(change):
    bounds = make_bounds()
    store, _, _ = save(bounds)
    value = thaw_json(decode_operator_manifest(store.saved[0][1], bounds=bounds))
    if change == 'state':
        value['kernel']['state'] = dict(reference=asdict(store.saved[0][0]))
    elif change == 'foreign':
        value['kernel']['native_work_id'] = '0'*64
    elif change == 'duplicate':
        value['state_refs']['kernel'] = asdict(store.saved[0][0])
    else:
        value['kernel']['operator_inputs']['batch'] = [['0'*64, 1]]
    with pytest.raises(DataflowError):
        encode_operator_manifest(value, bounds=bounds)


def test_large_combined_head_falls_back_without_reducing_image_or_runtime_limits():
    bounds = replace(make_bounds(), max_state_bytes=2048, max_control_bytes=2048)
    facts = runtime()
    facts['output_positions'] = {str(i)+'p'*95: 1 for i in range(14)}
    store, reference, image = save(bounds, facts=facts)
    assert reference.media_type == MANIFEST_MEDIA and len(store.saved) == 3
    head = decode_operator_manifest(store.saved[-1][1], bounds=bounds)
    assert set(head['state_refs']) == {'kernel', 'runtime'} and 'kernel' not in head
    kernel_ref = ArtifactRef(**head['state_refs']['kernel'])
    raw = read_kernel_image(store, kernel_ref, bounds, occurrence=image['occurrence_id'], partition=image['partition_id'])
    assert state_codec.loads(raw, max_bytes=bounds.max_state_bytes) == image
