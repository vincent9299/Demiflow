"""Published old bytes remain queryable without becoming new execution plans."""
import hashlib
import json
import sqlite3
from dataclasses import replace

import pytest

from demiflow.execution.contracts import dataflow_codec as codec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.seal.sealed_plans import load_execution_plan, load_sealed_plan, sealed_read_bounds
from test_runtime_v3_sealed_version_selection import write_published_native_seal


@pytest.fixture
def original(tmp_path, legacy_seal_writer):
    root, action = write_published_native_seal(legacy_seal_writer, tmp_path / 'run', also_v3=True)
    with sqlite3.connect(root / 'run.sqlite') as db:
        marker = json.loads(db.execute('SELECT document FROM runtime_sources WHERE action_id=?',
                            (action + '-dataflow-sealed',)).fetchone()[0])
    ref = marker['physical_ref']
    raw = (root / '.dataflow-store' / ref['store_id'] / 'objects' / ref['digest']).read_bytes()
    return root, action, marker, raw


def test_original_digest_and_queries_do_not_construct_execution_dtos(original, monkeypatch):
    root, action, marker, raw = original
    original_constructor = codec._construct_payload

    def no_execution(payload, name, *, wire_schema=None):
        assert name not in {'StageSpec', 'PhysicalDataflow'}
        return original_constructor(payload, name, wire_schema=wire_schema)

    monkeypatch.setattr(codec, '_construct_payload', no_execution)
    # No old user module, payload import or current compiler is needed.
    from demiflow.execution.seal import plan
    monkeypatch.setattr(plan, 'verify_dataflow_program', lambda *a, **k: pytest.fail('business code read'))
    before = hashlib.sha256((root / 'run.sqlite').read_bytes()).hexdigest()
    projection = codec.decode_physical_history_projection(raw, bounds=sealed_read_bounds())
    assert set(projection) == {'schema', 'dag_id', 'plan_id', 'plan_revision', 'bounds',
                               'constants_ref', 'source_refs', 'physical_digest'}
    assert projection['physical_digest'] == marker['physical_digest'] == marker['plan_id']
    with pytest.raises(TypeError):
        projection['plan_id'] = '0' * 64
    bundle = load_sealed_plan(root, action)
    assert bundle['physical'] == projection
    from demiflow.execution.seal.history import load_v3_binding
    assert load_v3_binding(marker['run_id'], root, action, marker).compatible
    from demiflow.execution.journal.sealed_plan_facts import read_action_plan
    view = read_action_plan(root, action, max_bytes=4 * 1024**2)
    assert view['plan_id'] == marker['plan_id']
    # Queries keep original resource and exchange display, without old DTOs.
    physical = json.loads(raw)['payload']
    stages = view['plan_view']['physical']['stages']
    assert set(stages) == {o for stage in physical['stages'] for o in stage['occurrences']}
    assert all(stages[o]['resident_bytes'] == stage['resident_bytes']
               for stage in physical['stages'] for o in stage['occurrences'])
    assert hashlib.sha256((root / 'run.sqlite').read_bytes()).hexdigest() == before
    with pytest.raises(DataflowError, match='read-only') as error:
        load_execution_plan(root, action)
    assert error.value.code == 'INCOMPATIBLE_HISTORY'


@pytest.mark.parametrize('damage', ['unknown_nested', 'bool_integer', 'replicas', 'wrong_digest',
                                  'new_field', 'schema_pair', 'duplicate_key', 'not_utf8', 'value_port'])
def test_full_original_closed_structure_is_checked(original, damage):
    raw = original[3]
    frame = json.loads(raw)
    p = frame['payload']
    if damage == 'unknown_nested':
        p['stages'][0]['invisible_to_projection'] = True
    elif damage == 'bool_integer':
        p['stages'][0]['resident_bytes'] = True
    elif damage == 'replicas':
        p['stages'][0]['replica_min'] = p['stages'][0]['replica_max'] + 1
    elif damage == 'wrong_digest':
        p['plan_id'] = '0' * 64
    elif damage == 'new_field':
        p['chunk_policies'] = {}
    elif damage == 'schema_pair':
        frame['schema'] = 'demiflow.runtime_wire.v4'
    elif damage == 'value_port':
        p['policy']['worker_mode'] = 'thread'
        p['policy']['provider'] = 'ray'
    raw = json.dumps(frame).encode()
    if damage == 'duplicate_key':
        raw = raw.replace(b'"payload":', b'"schema":"demiflow.runtime_wire.v3","payload":', 1)
    elif damage == 'not_utf8':
        raw = b'\xff' + raw
    with pytest.raises(DataflowError) as error:
        codec.decode_physical_history_projection(raw, bounds=sealed_read_bounds())
    assert error.value.code == 'CORRUPT_ARTIFACT'


def test_read_budgets_and_explicit_version_are_not_relaxed(original):
    raw = original[3]
    with pytest.raises(DataflowError) as error:
        codec.decode_physical_history_projection(raw, bounds=replace(sealed_read_bounds(), max_control_bytes=16))
    assert error.value.code == 'BUDGET_EXCEEDED'
    frame = json.loads(raw)
    frame['schema'] = 'demiflow.runtime_wire.v99'
    with pytest.raises(DataflowError) as error:
        codec.decode_physical_history_projection(json.dumps(frame).encode(), bounds=sealed_read_bounds())
    assert error.value.code == 'INCOMPATIBLE_HISTORY'


def test_original_optional_omissions_and_artifact_relocation_preserve_identity(original):
    frame = json.loads(original[3])
    p = frame['payload']
    expected = p['plan_id']
    for name in ('max_active_workers', 'native_limits', 'worker_mode'):
        if p['policy'].get(name) is None:
            p['policy'].pop(name, None)
    for stage in p['stages']:
        if stage.get('kernel_memory_bytes') is None:
            stage.pop('kernel_memory_bytes', None)
        for ref in stage['kernel_refs']:
            ref.update(store_id='relocated', key='archive/' + ref['digest'])
    p['constants_ref'].update(store_id='relocated', key='archive/' + p['constants_ref']['digest'])
    projected = codec.decode_physical_history_projection(json.dumps(frame).encode(), bounds=sealed_read_bounds())
    assert projected['physical_digest'] == expected
    assert projected['constants_ref'].store_id == 'relocated'


def test_v4_digest_uses_original_writer_and_does_not_rewrite_business_json(original, legacy_seal_writer, tmp_path):
    import os
    import subprocess
    import sys
    raw_path = tmp_path / 'original-physical.json'
    raw_path.write_bytes(original[3])
    # Generate with the published codec in a different interpreter/import root.
    # This is independent of the new projection's implementation and digest.
    script = '''
import sys
from pathlib import Path
from dataclasses import replace
from demiflow.execution.contracts.dataflow import FitJobStage, ValueEdge
from demiflow.execution.contracts.dataflow_codec import decode_wire, encode_wire, compute_physical_digest
import json
from demiflow.execution.contracts.dataflow import Bounds
bounds = replace(Bounds(**json.loads(Path(sys.argv[1]).read_bytes())['payload']['bounds']), max_control_bytes=4*1024**2)
old = decode_wire(Path(sys.argv[1]).read_bytes(), type_name='PhysicalDataflow', bounds=bounds)
source = replace(old.sources[0], immutable_identity={'business': {
    'digest': 'a'*64, 'size_bytes': 10, 'store_id': 'business', 'key': 'not-a-ref', 'media_type': 'json'}})
new = replace(old, schema='demiflow.physical_dataflow.v4', sources=(source, *old.sources[1:]),
    jobs=(FitJobStage('fit-stage', 'f'*64),),
    value_edges=(ValueEdge(old.stages[0].stage_id, 'dataset', 'fit-stage', 'training', 'fixed_dataset'),))
new = replace(new, plan_id=compute_physical_digest(new))
sys.stdout.buffer.write(encode_wire(new, type_name='PhysicalDataflow', bounds=bounds))
'''
    result = subprocess.run([sys.executable, '-B', '-c', script, str(raw_path)], cwd=tmp_path,
                            env=dict(os.environ, PYTHONPATH=str(legacy_seal_writer)),
                            capture_output=True, timeout=30)
    assert result.returncode == 0, result.stderr.decode()
    projection = codec.decode_physical_history_projection(result.stdout, bounds=sealed_read_bounds())
    frame = json.loads(result.stdout)
    assert projection['schema'] == 'demiflow.physical_dataflow.v4'
    assert projection['physical_digest'] == frame['payload']['plan_id']
    frame['payload']['sources'][0]['immutable_identity']['business']['store_id'] = 'changed'
    with pytest.raises(DataflowError) as error:
        codec.decode_physical_history_projection(json.dumps(frame).encode(), bounds=sealed_read_bounds())
    assert error.value.code == 'CORRUPT_ARTIFACT'


@pytest.mark.parametrize('damage', ['run_id', 'revision', 'programs', 'source_refs'])
def test_marker_and_membership_cannot_authorize_different_history(original, damage):
    root, action, marker, _ = original
    if damage == 'run_id':
        marker['run_id'] = 'another-run'
    elif damage == 'revision':
        marker['plan_revision'] += 1
    elif damage == 'programs':
        marker['programs'] = []
    else:
        marker['source_refs'] = [marker['constants_ref']]
    with sqlite3.connect(root / 'run.sqlite') as db:
        db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?',
                    (json.dumps(marker), action + '-dataflow-sealed'))
    with pytest.raises(DataflowError) as error:
        load_sealed_plan(root, action)
    assert error.value.code == 'CORRUPT_ARTIFACT'
