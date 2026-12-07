"""Compact saves preserve exact recovery facts and the original size limits."""
from copy import deepcopy
from dataclasses import asdict, replace
from types import SimpleNamespace
import hashlib
import time

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import (
    INLINE_MANIFEST_SCHEMA, INLINE_MANIFEST_MEDIA, MANIFEST_SCHEMA, MANIFEST_MEDIA,
    decode_operator_manifest, encode_operator_manifest, inline_operator_runtime,
    operator_manifest_roots, operator_unit_id, validate_operator_transition,
)
from demiflow.execution.contracts.operator_runtime import (
    SCHEMA, MEDIA, compact_operator_runtime, decode_operator_runtime,
)
from demiflow.execution.checkpoint.operator_validation import _runtime
from demiflow.execution.worker.operator_snapshot import OperatorSnapshotHandle
from test_operator_checkpoint_contract import manifest
from test_runtime_v3_x import make_bounds


def runtime(**extra):
    return dict(schema=SCHEMA, output_positions={'main':80},
        metrics=dict(rows_input=80, rows_output=80), finished=False,
        closed_inputs=[], closed_outputs=[], emitted_eoi=[], finished_ports=[],
        input_eoi=[], input_drained=[], **extra)


def test_compact_manifest_keeps_holes_and_derives_only_explicit_defaults():
    bounds = make_bounds()
    old = manifest(represented=((0,80),(81,82)), completed=((0,80),), pending=((81,82),))
    facts = runtime()
    facts['input_eoi'] = [['in','p0']]
    new = deepcopy(old)
    new.update(schema=INLINE_MANIFEST_SCHEMA,
        runtime=compact_operator_runtime(facts, finished=False, bounds=bounds))
    raw = encode_operator_manifest(new, bounds=bounds)
    checked = decode_operator_manifest(raw, bounds=bounds)
    assert 'finished' not in checked['runtime'] and 'closed_inputs' not in checked['runtime']
    assert checked['inputs'] == decode_operator_manifest(old, bounds=bounds)['inputs']
    assert inline_operator_runtime(checked, bounds=bounds) == decode_operator_runtime(facts, bounds=bounds)
    assert encode_operator_manifest(checked, bounds=bounds) == raw
    assert operator_manifest_roots(checked, bounds=bounds, media_type=INLINE_MANIFEST_MEDIA) == ()
    with pytest.raises(DataflowError, match='storage type'):
        operator_manifest_roots(checked, bounds=bounds, media_type=MANIFEST_MEDIA)
    # An existing v1 head can advance to this representation with identical
    # original progress. The storage format does not change logical versions.
    following = thaw_json(checked)
    following['candidate'].update(version=2, expected_version=1)
    following['outputs'][0]['segments'] = []
    assert validate_operator_transition(old, following, bounds=bounds)


@pytest.mark.parametrize('change', ['counts','unknown','duplicate','completion'])
def test_compaction_cannot_hide_missing_counts_or_invent_another_state(change):
    bounds = make_bounds()
    value = manifest()
    value.update(schema=INLINE_MANIFEST_SCHEMA,
        runtime=thaw_json(compact_operator_runtime(runtime(), finished=False, bounds=bounds)))
    if change == 'counts':
        del value['runtime']['metrics']
    elif change == 'unknown':
        value['runtime']['finished'] = True
    elif change == 'duplicate':
        value['state_refs']['runtime'] = dict(store_id='store', key='a'*64, digest='a'*64,
                                             size_bytes=5, media_type=MEDIA)
    else:
        with pytest.raises(DataflowError, match='completion'):
            compact_operator_runtime(runtime(), finished=True, bounds=bounds)
        return
    with pytest.raises(DataflowError):
        decode_operator_manifest(value, bounds=bounds)


def test_inline_read_has_no_storage_io_and_old_reference_still_reads_exact_bytes():
    bounds = make_bounds()
    value = manifest()
    value.update(schema=INLINE_MANIFEST_SCHEMA,
        runtime=compact_operator_runtime(runtime(), finished=False, bounds=bounds))
    checked = decode_operator_manifest(value, bounds=bounds)
    class Store:
        def read(self, *args, **kwargs):
            raise AssertionError('Inline runtime must not create a second read')
    assert _runtime(checked, store=Store(), bounds=bounds)['metrics']['rows_output'] == 80
    assert inline_operator_runtime(decode_operator_manifest(manifest(), bounds=bounds), bounds=bounds) is None
    from demiflow.execution.contracts.recovery_contract import document
    raw = document(runtime())
    digest = hashlib.sha256(raw).hexdigest()
    reference = ArtifactRef(store_id='store', key=digest, digest=digest,
        size_bytes=len(raw), media_type=MEDIA)
    old = manifest()
    old['state_refs']['runtime'] = asdict(reference)
    class OldStore:
        def read(self, ref, **kwargs):
            assert ref == reference
            yield raw
    assert _runtime(decode_operator_manifest(old, bounds=bounds), store=OldStore(), bounds=bounds) == (
        _runtime(checked, store=Store(), bounds=bounds))
    # Source grant presence is meaningful even for an empty grant window.
    compact = compact_operator_runtime(runtime(source_window_usage=[]), finished=False, bounds=bounds)
    assert 'source_window_usage' in compact


def test_large_runtime_uses_original_separate_format_without_reducing_limits():
    bounds = replace(make_bounds(), max_state_bytes=2048, max_control_bytes=2048)
    value = manifest(output=(), represented=())
    value['inputs'] = []
    value['outputs'] = []
    facts = runtime()
    facts['output_positions'] = {str(i)+'p'*95:1 for i in range(14)}
    compact = dict(value, schema=INLINE_MANIFEST_SCHEMA,
        runtime=compact_operator_runtime(facts, finished=False, bounds=bounds))
    with pytest.raises(DataflowError) as failure:
        encode_operator_manifest(compact, bounds=bounds)
    assert failure.value.code == 'BUDGET_EXCEEDED'
    saved = []
    class Store:
        def put(self, chunks, *, max_bytes, media_type):
            raw = b''.join(chunks)
            assert len(raw) <= max_bytes
            ref = ArtifactRef(store_id='store', key=hashlib.sha256(raw).hexdigest(),
                digest=hashlib.sha256(raw).hexdigest(), size_bytes=len(raw), media_type=media_type)
            saved.append((ref,raw))
            return ref
    output = SimpleNamespace(unit_id=operator_unit_id(value['candidate']['unit'], bounds=bounds),
                             persist=lambda **kwargs:())
    handle = OperatorSnapshotHandle(value['candidate'], (), facts, None, None, output,
        (), (), (), None, Store(), bounds, 65536, time.monotonic()+10)
    ref = handle.persist()
    assert ref.media_type == MANIFEST_MEDIA
    assert [item[0].media_type for item in saved] == [MEDIA, MANIFEST_MEDIA]
    restored = decode_operator_manifest(saved[-1][1], bounds=bounds)
    assert restored['schema'] == MANIFEST_SCHEMA
    assert decode_operator_runtime(saved[0][1], bounds=bounds)['output_positions'] == facts['output_positions']
