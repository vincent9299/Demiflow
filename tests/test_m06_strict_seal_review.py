"""Failures at the seal boundary must not acquire execution authority."""
from dataclasses import replace
import pickle
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document
from demiflow.execution.seal import plan as seal
from demiflow.execution.seal import program_pickle
from demiflow.resources.contracts import ResourceError
from test_program_seal_membership import prepared, replace_document
from test_m06_program_seal_contracts import sealed_action
from test_runtime_v3_d import ACTION, env, compile_programs, current_program_bounds, _stage_graph
from test_runtime_v3_artifact_accounting import store_fixture


def test_staging_rejects_other_action_before_writing_any_program(env, monkeypatch):
    bounds = current_program_bounds(env.action)
    compiled = compile_programs(env.action, bounds=bounds)
    compiled = replace(compiled, graph=replace(compiled.graph, action_id='other-action'))
    monkeypatch.setattr(env.store, 'put', lambda *a, **k: pytest.fail('staged a foreign action'))
    with pytest.raises(DataflowError, match='action'):
        _stage_graph(env.action, compiled, env.store, bounds=bounds)


@pytest.mark.parametrize('entry', ['restage', 'seal', 'assignment'])
@pytest.mark.parametrize('damage', ['missing_payload', 'unknown_field', 'wrong_payload_media'])
def test_incomplete_program_cannot_cross_seal_boundary(env, entry, damage):
    graph, physical, bounds = prepared(env)
    node = next(n for n in graph.nodes if n.kind == 'transform')
    original = seal.seal_dataflow(env.action, graph, physical, store=env.store) if entry == 'assignment' else None

    def change(value):
        if damage == 'missing_payload':
            del value['payload_ref']
        elif damage == 'unknown_field':
            value['unrecognized_authority'] = True
        else:
            value['payload_ref']['media_type'] = seal.PROGRAM_MEDIA

    ref = replace_document(env.store, node.program_ref, bounds, change)
    altered = replace(graph, nodes=tuple(replace(n, program_ref=ref) if n is node else n for n in graph.nodes))
    with pytest.raises(DataflowError) as failure:
        if entry == 'restage':
            compiled = compile_programs(env.action, bounds=bounds)
            _stage_graph(env.action, replace(compiled, graph=altered, declarations=()), env.store, bounds=bounds)
        elif entry == 'seal':
            seal.seal_dataflow(env.action, altered, physical, store=env.store)
        else:
            logical = env.store.put([seal.encode_wire(altered, type_name='DataflowGraph', bounds=bounds)],
                max_bytes=bounds.max_control_bytes, media_type=seal.GRAPH_MEDIA)
            forged = replace(original, logical_ref=logical,
                programs=tuple(ref if member == node.program_ref else member for member in original.programs))
            seal.load_sealed_dataflow(forged, action_id=ACTION, store=env.store, bounds=bounds)
    assert failure.value.code == 'CORRUPT_ARTIFACT'
    if original is None:
        assert env.run.journal.source_binding(ACTION + '-dataflow-sealed') is None


def foreign_bridge(graph):
    return dict(schema='demiflow.identity_bridge.v1', action_id=ACTION, dag_id=graph.dag_id,
        report_digest='checked-report', entries=[dict(report_node_id='report-node',
            report_occurrence='report-instance', logical_node_id='f' * 64,
            occurrence_id='e' * 64, mode='execute')])


def test_invalid_bridge_cannot_publish_even_its_sidecar_fact(env):
    graph, physical, _ = prepared(env)
    with pytest.raises(DataflowError, match='bridge'):
        seal.seal_dataflow(env.action, graph, physical, store=env.store, identity_bridge=foreign_bridge(graph))
    assert env.run.journal.source_binding(ACTION + '-identity-bridge') is None
    assert env.run.journal.source_binding(ACTION + '-dataflow-sealed') is None


@pytest.mark.parametrize('damage', ['foreign_bridge', 'wrong_plan', 'pin_array', 'pin_extra'])
def test_worker_checks_complete_bridge_and_pin_without_loading_programs(env, monkeypatch, damage):
    graph, physical, bounds = prepared(env)
    sealed = seal.seal_dataflow(env.action, graph, physical, store=env.store)
    if damage == 'foreign_bridge':
        raw = document(foreign_bridge(graph))
        ref = env.store.put([raw], max_bytes=len(raw), media_type=seal.BRIDGE_MEDIA)
        sealed = replace(sealed, identity_bridge_ref=ref)
    elif damage == 'wrong_plan':
        ref = replace_document(env.store, sealed.identity_bridge_ref, bounds,
                               lambda value: value.update(plan_id='f' * 64))
        sealed = replace(sealed, identity_bridge_ref=ref)
    elif damage == 'pin_array':
        ref = env.store.put([b'[]'], max_bytes=2, media_type=seal.CODE_PIN_MEDIA)
        sealed = replace(sealed, code_pin_ref=ref)
    else:
        ref = replace_document(env.store, sealed.code_pin_ref, bounds,
                               lambda value: value.update(unrecognized_authority=True))
        sealed = replace(sealed, code_pin_ref=ref)
    monkeypatch.setattr(program_pickle, 'load_payload', lambda *a, **k: pytest.fail('executed program'))
    with pytest.raises(DataflowError):
        seal.load_sealed_dataflow(sealed, action_id=ACTION, store=env.store, bounds=bounds)


@pytest.mark.parametrize('private', [False, True])
@pytest.mark.parametrize('failure', [DataflowError('CANCELLED', 'original cancel'),
    DataflowError('FENCED', 'original authority'), ResourceError('QUOTA_EXCEEDED', 'original resource failure'),
    ResourceError('FENCED', 'original resource authority'),
    MemoryError('original memory failure'), OSError('original I/O failure'),
    RecoveryContractError('original recovery authority')])
def test_decoder_preserves_resource_and_authority_failures(tmp_path, monkeypatch, private, failure):
    raw = pickle.dumps({'original': 'program'})
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put([raw], max_bytes=len(raw), media_type=seal.PAYLOAD_MEDIA)
        def fail(_):
            raise failure
        monkeypatch.setattr(program_pickle.cloudpickle, 'loads' if private else 'load', fail)
        with pytest.raises(Exception) as result:
            if private:
                program_pickle.load_private_payload(store, ref)
            else:
                program_pickle.load_payload(store.read(ref, max_bytes=ref.size_bytes),
                    store=store, payload_ref=ref, bounds=store._bounds)
        if not private and isinstance(failure, ResourceError) and failure.code == 'QUOTA_EXCEEDED':
            assert isinstance(result.value, DataflowError)
            assert result.value.code == 'RESOURCE_INFEASIBLE'
            assert result.value.__cause__ is failure
        else:
            assert result.value is failure
        assert not list((store.root / store.store_id / 'staging').iterdir())


@pytest.mark.parametrize('private', [False, True])
def test_actual_pickle_corruption_remains_corruption(tmp_path, private):
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put([b'not a pickle'], max_bytes=12, media_type=seal.PAYLOAD_MEDIA)
        with pytest.raises(DataflowError) as failure:
            if private:
                program_pickle.load_private_payload(store, ref)
            else:
                program_pickle.load_payload(store.read(ref, max_bytes=ref.size_bytes),
                    store=store, payload_ref=ref, bounds=store._bounds)
        assert failure.value.code == 'CORRUPT_ARTIFACT'


@pytest.mark.parametrize('entry', ['execution', 'history'])
def test_journal_cancellation_stops_before_reading_recovery_identity(env, monkeypatch, entry):
    bounds, _, _, _ = sealed_action(env)
    stopped = False
    def source_binding(key):
        nonlocal stopped
        result = env.run.journal.source_binding(key)
        stopped = True
        return result
    def check_read():
        if stopped:
            raise DataflowError('CANCELLED', 'original journal cancelled')
    reader = SimpleNamespace(path=env.run.journal.path, source_binding=source_binding,
        check_read=check_read, recovery_identity=lambda: pytest.fail('read again after cancellation'))
    read = seal.load_dataflow if entry == 'execution' else seal.read_sealed_projection
    with pytest.raises(DataflowError, match='original journal cancelled'):
        read(env.run_dir, ACTION, store=env.store, bounds=bounds, _reader=reader)


def test_legacy_execution_refusal_does_not_read_old_material(env, monkeypatch):
    from demiflow.execution.seal import history
    monkeypatch.setattr(history, 'load_native_binding',
        lambda *a, **k: pytest.fail('read legacy material merely to refuse execution'))
    reader = SimpleNamespace(path=env.run.journal.path,
        source_binding=lambda key: {'schema': 'demiflow.sealed_plan_facts.v1'} if key.endswith('-sealed-plan') else None,
        recovery_identity=lambda: pytest.fail('unnecessary legacy identity read'))
    with pytest.raises(DataflowError) as failure:
        seal.load_dataflow(env.run_dir, ACTION, store=env.store,
                          bounds=current_program_bounds(env.action), _reader=reader)
    assert failure.value.code == 'INCOMPATIBLE_HISTORY'
