"""Sealing and loading authenticate every original metadata relationship."""
from dataclasses import replace
from types import SimpleNamespace
import json

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.seal import plan as seal
from test_runtime_v3_d import ACTION, env, compile_programs, current_program_bounds, _stage_graph
from test_work_completion_contract import make_physical
from demiflow.data.datasink import Datasink


class DeclarationSink(Datasink):
    """Pure declaration fixture: membership checking cannot execute a writer."""
    def __init__(self, path):
        self.path = str(path)

    def recovery_identity(self):
        return {'path': self.path}

    def write(self, blocks, context):
        raise AssertionError('membership checking executed a writer')


class DeclarationCounter:
    """Shared actor declaration, independent of retired execution test helpers."""
    def __init__(self, log):
        self.log, self.count = str(log), 0

    async def __call__(self, row):
        raise AssertionError('membership checking executed an actor')

    def snapshot_state(self):
        return {'count': self.count}

    def restore_state(self, value):
        self.count = value['count']


def prepared(env):
    bounds=current_program_bounds(env.action)
    compiled=compile_programs(env.action,bounds=bounds)
    physical=make_physical(ACTION,compiled.graph,env.store,bounds=bounds)
    graph=_stage_graph(env.action,compiled,env.store,bounds=bounds)
    return graph,physical,bounds


def test_staging_refuses_missing_compiled_user_program(env):
    bounds = current_program_bounds(env.action)
    compiled = compile_programs(env.action, bounds=bounds)
    node = next(n for n in compiled.graph.nodes if n.kind == 'transform')
    assert node.kernel.configuration['program'] == node.occurrence_id
    incomplete = replace(compiled, declarations=tuple(
        d for d in compiled.declarations if d.occurrence_id != node.occurrence_id))
    with pytest.raises(DataflowError, match='program declaration'):
        _stage_graph(env.action, incomplete, env.store, bounds=bounds)


@pytest.mark.parametrize('damage', ['missing', 'foreign', 'duplicate', 'wrong_kind', 'builtin'])
def test_declaration_membership_is_closed_before_any_payload_staging(env, monkeypatch, damage):
    bounds = current_program_bounds(env.action)
    compiled = compile_programs(env.action, bounds=bounds)
    source, program = compiled.declarations
    if damage == 'missing':
        declarations = (source,)
    elif damage == 'foreign':
        declarations = (*compiled.declarations, replace(program, occurrence_id='f' * 64,
                                                        code_identity=thaw_json(program.code_identity)))
    elif damage == 'duplicate':
        declarations = (*compiled.declarations, program)
    elif damage == 'wrong_kind':
        declarations = (source, replace(source, occurrence_id=program.occurrence_id))
    else:
        from demiflow.data.plan import SelectColumnsOp
        target = next(n for n in compiled.graph.nodes if n.kind == 'transform')
        from demiflow.planning.dataflow_compile import compile_kernel_spec
        kernel = compile_kernel_spec(SelectColumnsOp(('x',)), program_ref=None, bounds=bounds)
        altered = replace(target, kernel=kernel)
        compiled = replace(compiled, graph=replace(compiled.graph,
            nodes=tuple(altered if n is target else n for n in compiled.graph.nodes)))
        declarations = compiled.declarations
    monkeypatch.setattr(seal, '_stage_one_program', lambda *a, **k: pytest.fail('staged before membership validation'))
    from demiflow.execution.seal import program_pickle
    monkeypatch.setattr(program_pickle, 'stage_payload', lambda *a, **k: pytest.fail('serialized before membership validation'))
    with pytest.raises(DataflowError) as failure:
        _stage_graph(env.action, replace(compiled, declarations=declarations), env.store, bounds=bounds)
    assert failure.value.code == 'INVALID_CONTRACT'


def _compile_declaration_case(env, variant):
    from demiflow import data
    from demiflow.data.aggregate import Count
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
    from demiflow.planning.dataflow_compile import lower_action
    from test_training_dataflow_plan import recipe
    from demiflow.lance.model import LanceWriteSpec
    import pyarrow as pa
    ds = data.from_items([{'x': 'sample'}])
    if variant == 'map_batches':
        ds = ds.map_batches(_identity_batch, batch_size=1)
    elif variant == 'aggregate':
        ds = ds.aggregate(Count())
    elif variant == 'reduce':
        ds = ds.reduce_by_key('x', _reduce_row)
    elif variant == 'datasink':
        ds = ds.write(DeclarationSink(env.run_dir / 'never-written'), mode='append')
    elif variant in ('native_write', 'selected_write'):
        ds = ds.write(LanceWriteSpec(str(env.run_dir / 'never-created.lance'),
            mode='create', schema=pa.schema([('x', pa.string())])), mode='create',
            when=_select_row if variant == 'selected_write' else None)
    elif variant == 'training':
        ds = ds.map_batches(ds.fit(recipe=recipe()).select(steps=[2]))
    elif variant == 'builtin':
        ds = ds.select_columns(['x']).limit(1)
    elif variant == 'shared':
        actor = DeclarationCounter(env.run_dir / 'never-started')
        ds = ds.map(actor).map(actor)
    bounds = current_program_bounds(env.action)
    request = CompileAction(kind='take', source=ds._source, plan=ds._plan,
                            arguments={'limit': 1}, action_id=env.action.action_id)
    return lower_action(request, bounds=bounds, inputs=CompileInputs()), bounds


def _identity_batch(batch):
    return batch


def _reduce_row(state, row):
    return row


def _select_row(row):
    return True


@pytest.mark.parametrize('variant', ['map_batches', 'aggregate', 'reduce', 'datasink',
                                    'selected_write', 'training', 'native_write', 'builtin', 'source', 'shared'])
def test_actual_compiled_program_requirements_and_builtin_exceptions(env, monkeypatch, variant):
    compiled, bounds = _compile_declaration_case(env, variant)
    # Every emitted declaration is necessary, including sources and trainers;
    # no user factory, reducer or writer is executed while checking membership.
    with monkeypatch.context() as guard:
        guard.setattr(seal, '_stage_one_program', lambda *a, **k: pytest.fail('staged incomplete declaration set'))
        for removed in compiled.declarations:
            incomplete = replace(compiled, declarations=tuple(d for d in compiled.declarations if d is not removed))
            with pytest.raises(DataflowError, match='program declaration'):
                _stage_graph(env.action, incomplete, env.store, bounds=bounds)
    staged = _stage_graph(env.action, compiled, env.store, bounds=bounds)
    assert {n.occurrence_id for n in (*staged.nodes, *staged.jobs) if n.program_ref is not None} == {
        d.occurrence_id for d in compiled.declarations}
    # Restaging already authenticated artifacts preserves exact references and
    # also works with no process-local declarations (including fit jobs).
    assert _stage_graph(env.action, replace(compiled, graph=staged), env.store, bounds=bounds) == staged
    assert _stage_graph(env.action, replace(compiled, graph=staged, declarations=()), env.store, bounds=bounds) == staged
    assert not (env.run_dir / 'never-written').exists()
    assert not (env.run_dir / 'never-created.lance').exists()


def test_staged_program_cannot_silently_discard_a_conflicting_declaration(env):
    from demiflow.data.plan import CallableSpec
    bounds = current_program_bounds(env.action)
    compiled = compile_programs(env.action, bounds=bounds)
    staged = _stage_graph(env.action, compiled, env.store, bounds=bounds)
    declarations = tuple(replace(d, callable_spec=CallableSpec.create(_select_row), code_identity=thaw_json(d.code_identity))
                         if d.callable_spec is not None else d for d in compiled.declarations)
    with pytest.raises(DataflowError, match='original artifact') as failure:
        _stage_graph(env.action, replace(compiled, graph=staged, declarations=declarations), env.store, bounds=bounds)
    assert failure.value.code == 'CODE_MISMATCH'


def test_missing_dynamic_program_is_refused_by_seal_and_assignment_load(env, monkeypatch):
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    graph, physical, bounds = prepared(env)
    sealed = seal.seal_dataflow(env.action, graph, physical, store=env.store)
    removed = next(n for n in graph.nodes if n.kind == 'transform')
    altered = replace(graph, nodes=tuple(replace(n, program_ref=None) if n is removed else n for n in graph.nodes))
    with monkeypatch.context() as guard:
        guard.setattr(env.store, 'put', lambda *a, **k: pytest.fail('wrote incomplete plan'))
        with pytest.raises(DataflowError, match='program artifact'):
            seal.seal_dataflow(env.action, altered, physical, store=env.store)
    logical_ref = env.store.put([encode_wire(altered, type_name='DataflowGraph', bounds=bounds)],
        max_bytes=bounds.max_control_bytes, media_type=seal.GRAPH_MEDIA)
    pin_ref = replace_document(env.store, sealed.code_pin_ref, bounds,
        lambda value: value['programs'].pop(removed.occurrence_id))
    forged = replace(sealed, logical_ref=logical_ref, code_pin_ref=pin_ref,
                     programs=tuple(ref for ref in sealed.programs if ref != removed.program_ref))
    from demiflow.execution.seal import program_pickle
    monkeypatch.setattr(program_pickle, 'load_payload', lambda *a, **k: pytest.fail('loaded incomplete program set'))
    with pytest.raises(DataflowError, match='sealed program'):
        seal.load_sealed_dataflow(forged, action_id=ACTION, store=env.store, bounds=bounds)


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
