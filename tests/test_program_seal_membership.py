"""Sealing and loading authenticate every original metadata relationship."""
from dataclasses import replace
from types import SimpleNamespace
import json

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.seal import plan as seal
from test_runtime_v3_d import ACTION, env, compile_programs, current_program_bounds, _stage_graph
from test_work_completion_contract import make_physical


def prepared(env):
    bounds=current_program_bounds(env.action)
    compiled=compile_programs(env.action,bounds=bounds)
    physical=make_physical(ACTION,compiled.graph,env.store,bounds=bounds)
    graph=_stage_graph(env.action,compiled,env.store,bounds=bounds)
    return graph,physical,bounds


def replace_document(store,ref,bounds,change):
    value=json.loads(b''.join(store.read(ref,max_bytes=bounds.max_control_bytes)))
    change(value)
    return store.put([document(value,bounds.max_control_bytes)],
        max_bytes=bounds.max_control_bytes,media_type=ref.media_type)


@pytest.mark.parametrize('field',['occurrence_id','kind'])
def test_seal_refuses_foreign_program_metadata_before_publishing_fact(env,field):
    graph,physical,bounds=prepared(env)
    node=next(n for n in graph.nodes if n.kind=='transform')
    ref=replace_document(env.store,node.program_ref,bounds,
        lambda value:value.update({field:'f'*64 if field=='occurrence_id' else 'source'}))
    altered=replace(graph,nodes=tuple(replace(n,program_ref=ref) if n is node else n for n in graph.nodes))
    with pytest.raises(DataflowError,match='occurrence'):
        seal.seal_dataflow(env.action,altered,physical,store=env.store)
    assert env.run.journal.source_binding(ACTION+'-dataflow-sealed') is None


@pytest.mark.parametrize('field',['run_id','plan_revision'])
def test_execution_load_checks_original_run_and_revision(env,field):
    graph,physical,bounds=prepared(env)
    seal.seal_dataflow(env.action,graph,physical,store=env.store)
    marker=dict(env.run.journal.source_binding(ACTION+'-dataflow-sealed'))
    marker[field]='other-run' if field=='run_id' else marker[field]+1
    reader=SimpleNamespace(path=env.run.journal.path,
        source_binding=lambda key:marker,recovery_identity=env.run.journal.recovery_identity)
    with pytest.raises(DataflowError,match='run differs|revision differs'):
        seal.load_dataflow(env.run_dir,ACTION,store=env.store,bounds=bounds,_reader=reader)
    # The original immutable journal and ordinary original references remain usable.
    assert seal.load_dataflow(env.run_dir,ACTION,store=env.store,bounds=bounds)[:2]==(graph,physical)


def test_assignment_root_checks_program_pin_without_unpickling(env,monkeypatch):
    graph,physical,bounds=prepared(env)
    sealed=seal.seal_dataflow(env.action,graph,physical,store=env.store)
    occurrence=next(n.occurrence_id for n in graph.nodes if n.program_ref is not None)
    ref=replace_document(env.store,sealed.code_pin_ref,bounds,
        lambda value:value['programs'].__setitem__(occurrence,{'foreign':'pin'}))
    from demiflow.execution.seal import program_pickle
    monkeypatch.setattr(program_pickle,'load_payload',lambda *a,**k:pytest.fail('metadata check loaded business code'))
    with pytest.raises(DataflowError,match='code pin'):
        seal.load_sealed_dataflow(replace(sealed,code_pin_ref=ref),action_id=ACTION,
            store=env.store,bounds=bounds)


def test_seal_refuses_constants_from_another_action(env):
    graph,physical,bounds=prepared(env)
    ref=replace_document(env.store,physical.constants_ref,bounds,
        lambda value:value.update(action_id='another-action'))
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    altered=replace(physical,constants_ref=ref)
    altered=replace(altered,plan_id=compute_physical_digest(altered))
    with pytest.raises(DataflowError,match='constants|Constants'):
        seal.seal_dataflow(env.action,graph,altered,store=env.store)
    assert env.run.journal.source_binding(ACTION+'-dataflow-sealed') is None


@pytest.mark.parametrize('damage', [None, 'sink', 'wrong_adapter', 'missing_when', 'call_args', 'ordinary_write', 'malformed_operation'])
def test_selected_write_manifest_requires_original_predicate_adapter(damage):
    from demiflow.data.plan import CallableSpec
    from demiflow.execution.operator_bindings.write_selection import WriteSelection
    occurrence = 'a' * 64
    value = CallableSpec.create(WriteSelection,
        fn_constructor_kwargs={'when': lambda row: False, 'target': None})
    pin = seal._code_identity_from_value('callable', value)
    manifest = dict(schema=seal.PROGRAM_SCHEMA, occurrence_id=occurrence, kind='callable', code_identity=pin)
    node = SimpleNamespace(occurrence_id=occurrence, kind='transform',
                           kernel=SimpleNamespace(kind='WriteOp', configuration={'write_selection': True}))
    arguments = pin['operations'][0]['fields']['callable']['fields']
    if damage == 'sink': manifest['kind'] = 'sink'
    if damage == 'wrong_adapter': arguments['target']['name'] = 'OtherSelection'
    if damage == 'missing_when': del arguments['constructor_kwargs']['when']
    if damage == 'call_args': arguments['call_args'] = [1]
    if damage == 'ordinary_write': node.kernel.configuration['write_selection'] = False
    if damage == 'malformed_operation': pin['operations'] = [1]
    if damage is None:
        seal._verify_node_program_manifest(node, manifest, expected_pin=pin)
    else:
        with pytest.raises(DataflowError, match='kind|adapter'):
            seal._verify_node_program_manifest(node, manifest, expected_pin=pin)
