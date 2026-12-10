"""M06 consumes the unified history-purpose and model-cache decisions."""
from dataclasses import replace
import subprocess
import time
import types

import pytest

from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import ItemsSource
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.seal.business_sources import plan_code_pin
from demiflow.execution.seal.program_identity import operation_identity, plan_identity
from demiflow.execution.seal.sealed_plans import load_execution_plan, sealed_read_bounds
from test_runtime_v3_d import ACTION, make_bounds
from test_training_dataflow_plan import recipe


@pytest.fixture
def env(tmp_path):
    # Keep the original D fixture's run, budget, store and action; declare the
    # default configuration at run creation so the compiler receives that
    # same persisted object rather than synthesizing one during compilation.
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from demiflow.execution.pipeline.run_context import RunAction, RunContext
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import DriverArtifactPort

    run_dir = tmp_path / 'run'
    with RunContext.start(run_dir, execution=ExecutionConfig()) as run:
        declaration = {'kind': 'dataflow', 'source': {'source_id': 'fixed'}}
        run.journal.bind_execution_action(run.fence, ACTION, declaration)
        action = RunAction(run, ACTION, declaration)
        bounds = make_bounds()
        store = RunArtifactStore(root=run_dir / '.dataflow-store', store_id='test',
            journal=DriverArtifactPort(action, bounds=bounds), bounds=bounds)
        try:
            yield types.SimpleNamespace(run=run, action=action, store=store, run_dir=run_dir)
        finally:
            store.close()
            with run.journal._connection() as db:
                pending = [row[0] for row in db.execute(
                    'SELECT action_id FROM runtime_actions WHERE result IS NULL').fetchall()]
            for action_id in pending:
                run.journal.complete_execution_action(run.fence, action_id, {'kind': 'test-complete'})


def cache_condition(batch):
    raise AssertionError('passive identity executed the cache condition')


def changed_condition(batch):
    raise AssertionError('a different condition must have different code identity')


def prediction(cache=None):
    owner = object()
    rows = Dataset(ItemsSource(({'x': 'one'},)), LogicalPlan(), owner)
    declared = recipe()
    declared = replace(declared, predictor=replace(declared.predictor,
        output_cardinality='one_to_one', batch_size=3))
    return rows.map(rows.fit(recipe=declared).select(steps=[2]), cache=cache)


def test_no_cache_retains_original_action_and_operation_bytes():
    # Compare against the actual previously delivered implementation, rather
    # than recreating its field list in the expectation.
    source = subprocess.check_output(['git', 'show',
        '914040907:demiflow/execution/seal/program_identity.py'], text=True)
    original = types.ModuleType('original_m06_identity')
    exec(compile(source, __file__, 'exec'), original.__dict__)
    rows = prediction()
    operation = rows._plan.operations[-1]
    assert document(operation_identity(operation)) == document(original.operation_identity(operation))
    assert document(plan_identity('take', rows._source, rows._plan)) == document(
        original.plan_identity('take', rows._source, rows._plan))
    assert 'cache' not in operation_identity(operation)['prediction']


@pytest.mark.parametrize('change', [
    {'version': 'v2'}, {'namespace': 'other'}, {'max_entries': 100},
    {'max_cache_bytes': 16 << 20}, {'max_result_bytes': 4096},
    {'when': changed_condition}, {'cache_when': changed_condition},
])
def test_cache_configuration_and_predicate_code_bind_action_and_pin(tmp_path, change):
    cache = dict(cache_dir=str(tmp_path / 'cache'), version='v1', when=cache_condition)
    original, changed = prediction(cache), prediction({**cache, **change})
    assert document(plan_identity('take', original._source, original._plan)) != document(
        plan_identity('take', changed._source, changed._plan))
    assert document(plan_code_pin(original._plan, sources={})) != document(
        plan_code_pin(changed._plan, sources={}))
    assert not (tmp_path / 'cache').exists()


def test_cache_normalization_and_operator_facts_share_identity(tmp_path):
    from demiflow.data.result_cache import normalize_cache_configuration
    from demiflow.execution.seal.plan_facts import operation_facts
    from test_training_dataflow_plan import capture
    cache = dict(cache_dir=str(tmp_path / 'cache'), version='v1', when=cache_condition)
    rows = prediction(cache)
    normalized = prediction(normalize_cache_configuration(cache))
    op, same = rows._plan.operations[-1], normalized._plan.operations[-1]
    identity = operation_identity(op)['prediction']['cache']
    assert identity == operation_identity(same)['prediction']['cache']
    assert identity == operation_facts(op)['arguments']['cache']
    first = capture(rows)
    changed = capture(prediction({**cache, 'version': 'v2'}))
    assert first.graph.dag_id != changed.graph.dag_id
    assert not (tmp_path / 'cache').exists()


def test_cached_predictor_seals_and_reloads_the_original_condition_code(env, tmp_path):
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
    from demiflow.execution.seal import plan as seal
    from demiflow.execution.seal.program_identity import describe
    from demiflow.planning.dataflow_compile import lower_action
    from test_runtime_v3_d import current_program_bounds
    rows = prediction(dict(cache_dir=str(tmp_path / 'cache'), version='v1', when=cache_condition))
    bounds = current_program_bounds(env.action)
    compiled = lower_action(CompileAction(kind='take', source=rows._source, plan=rows._plan,
        arguments={'limit': 1}, action_id=ACTION), bounds=bounds, inputs=CompileInputs())
    graph = seal.stage_dataflow_programs(compiled, action=env.action, store=env.store, bounds=bounds)
    node, = (node for node in graph.nodes if 'predict_step' in node.kernel.configuration)
    manifest = seal._read_json(env.store, node.program_ref, max_bytes=bounds.max_control_bytes,
                              media_type=seal.PROGRAM_MEDIA)
    assert describe(cache_condition)['code'].encode() in document(manifest['code_identity'])
    loaded = seal.verify_dataflow_program(node.program_ref, expected_pin=manifest['code_identity'],
                                         store=env.store, bounds=bounds, loading_bytes=(bounds).max_resident_bytes, deadline=time.monotonic() + (bounds).timeout_ms / 1000)
    assert loaded.kind == 'callable' and loaded.value.is_class
    assert not (tmp_path / 'cache').exists()


@pytest.mark.parametrize('purpose', [None, '', 'history', 'EXECUTE', True, [], {}])
def test_invalid_purpose_rejects_before_any_journal_io(tmp_path, monkeypatch, purpose):
    import demiflow.execution.journal.run_reader as readers
    monkeypatch.setattr(readers, '_ReadonlyJournal', lambda *a, **k: pytest.fail('journal opened'))
    with pytest.raises(DataflowError, match='purpose'):
        load_execution_plan(tmp_path, ACTION, purpose=purpose)


def prepared_plan(env, *, historical=False, compiled=None, seal_plan=True):
    """Seal an actual compiler plan; never retrofit a published old identity."""
    from demiflow import data
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
    from demiflow.execution.contracts.dataflow import HostDescriptor
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits
    from demiflow.execution.seal import plan as seal
    from demiflow.planning.dataflow_compile import lower_action
    from demiflow.planning.dataflow_place import compile_physical_dataflow
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    policy, bounds = resolve_runtime_policy({}, env.action.context.limits, provider='local')
    if compiled is None:
        source = data.range(3)._source
        compiled = lower_action(CompileAction(kind='take', source=source, plan=LogicalPlan(),
            arguments={'limit': 1}, action_id=ACTION), bounds=bounds, inputs=CompileInputs())
    graph = seal.stage_dataflow_programs(compiled, action=env.action, store=env.store, bounds=bounds)
    snapshots, splits = [], []
    for declaration in compiled.declarations:
        if declaration.source_spec is None:
            continue
        snapshot = snapshot_source(declaration.source_spec, action=env.action, store=env.store,
            bounds=bounds, source_id=declaration.occurrence_id, policy=policy)
        snapshots.append(snapshot)
        splits.extend(plan_source_splits(snapshot, declaration.source_spec, bounds=bounds,
            target_partitions=1, required_domain='local'))
    constants = seal.resolve_execution_constants(graph, action=env.action, store=env.store,
                                                bounds=bounds, policy=policy)
    host = HostDescriptor('node', 'local', 'test', (policy.store_id,),
        {'cpu': 64, 'memory_bytes': 1 << 46}, (), source_domains=('local',))
    physical = compile_physical_dataflow(graph, tuple(snapshots), tuple(splits),
        policy=policy, hosts=(host,), bounds=bounds, constants_ref=constants,
        source_domains={source: 'local' for source in graph.sources},
        execution=env.run.execution, _operator_checkpoints=not historical)
    if historical:
        # Build the entire unpublished historical carrier consistently. v5
        # loading facts did not exist in this fixture's original tiny budget.
        nodes = []
        for node in graph.nodes:
            if node.program_ref is None:
                nodes.append(node)
                continue
            manifest = seal._read_json(env.store, node.program_ref,
                max_bytes=bounds.max_control_bytes, media_type=seal.PROGRAM_MEDIA)
            manifest.pop('loading')
            manifest['schema'] = seal.LEGACY_PROGRAM_SCHEMA
            raw = document(manifest)
            ref = env.store.put(iter([raw]), max_bytes=len(raw), media_type=seal.LEGACY_PROGRAM_MEDIA)
            nodes.append(replace(node, program_ref=ref))
        graph = replace(graph, schema='demiflow.dataflow_graph.v3', nodes=tuple(nodes), program_loads=None)
        # This is an unpublished historical-format fixture. New v9 control
        # layouts/compositions cannot be retrofitted into its original budget.
        physical = replace(physical, schema='demiflow.physical_dataflow.v8',
            control_layout=None, physical_compositions=None, native_call_schema=None,
            residency=replace(physical.residency, checkpoint_workspace_bytes=None))
        physical = replace(physical, plan_id=compute_physical_digest(physical))
    sealed = seal.seal_dataflow(env.action, graph, physical, store=env.store) if seal_plan else None
    return graph, physical, sealed


def test_confirmed_results_authenticate_without_resource_admission_or_business_code(env, monkeypatch):
    import cloudpickle
    from demiflow.execution.seal import plan as seal
    import demiflow.execution.scheduler.dataflow_publication_budget as publication
    graph, physical, sealed = prepared_plan(env, historical=True)
    marker = env.run.journal.source_binding(ACTION + seal._SEAL_KEY)
    monkeypatch.setattr(publication, 'PublicationReservation',
        lambda *a, **k: pytest.fail('confirmed-result reading performed resource admission'))
    monkeypatch.setattr(cloudpickle, 'load', lambda *a, **k: pytest.fail('business pickle loaded'))
    monkeypatch.setattr(cloudpickle, 'loads', lambda *a, **k: pytest.fail('business pickle loaded'))
    result = load_execution_plan(env.run_dir, ACTION, purpose='confirmed_results',
        bounds=sealed_read_bounds(), deadline=time.monotonic() + 30)
    assert set(result) == {'facts', 'graph', 'physical', 'sealed'}
    assert (result['graph'], result['physical'], result['sealed']) == (graph, physical, sealed)
    assert result['physical'].native_call_schema is None
    assert result['physical'].residency.checkpoint_workspace_bytes is None
    assert env.run.journal.source_binding(ACTION + seal._SEAL_KEY) == marker
    # Readability is not permission to resume native calls, even with no
    # kernel image. Only the original version marker can establish that fact.
    from demiflow.execution.contracts.dataflow_kinds import require_native_work_identity
    with pytest.raises(DataflowError, match='start a new run'):
        require_native_work_identity(result['physical'])


def test_new_execution_roundtrip_keeps_native_marker_and_original_digest(env):
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    from demiflow.execution.contracts.dataflow_kinds import require_native_work_identity
    graph, physical, sealed = prepared_plan(env)
    require_native_work_identity(physical)
    initial = load_execution_plan(env.run_dir, ACTION, bounds=sealed_read_bounds())
    replay = load_execution_plan(env.run_dir, ACTION, bounds=sealed_read_bounds(), purpose='execute')
    assert initial == replay
    assert (replay['graph'], replay['physical'], replay['sealed']) == (graph, physical, sealed)
    assert compute_physical_digest(replay['physical']) == physical.plan_id
    require_native_work_identity(replay['physical'])


def test_readable_history_still_needs_strict_execution_admission(env):
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    from demiflow.execution.seal.plan import seal_dataflow
    graph, physical, _ = prepared_plan(env, historical=True, seal_plan=False)
    # Freeze this test's original historical budget before publishing its seal.
    # The typed structure remains valid; current execution cannot fit in it.
    physical = replace(physical, bounds=replace(physical.bounds, max_resident_bytes=1))
    physical = replace(physical, plan_id=compute_physical_digest(physical))
    seal_dataflow(env.action, graph, physical, store=env.store)
    readable = load_execution_plan(env.run_dir, ACTION, purpose='confirmed_results')
    assert readable['physical'] == physical
    with pytest.raises(DataflowError):
        load_execution_plan(env.run_dir, ACTION, purpose='execute')
    assert load_execution_plan(env.run_dir, ACTION,
                               purpose='confirmed_results')['physical'] == physical


def test_confirmed_results_keeps_budget_and_deadline_failures_then_retries(env):
    prepared_plan(env, historical=True)
    deadline = time.monotonic() + 30
    with pytest.raises(Exception) as caught:
        load_execution_plan(env.run_dir, ACTION, purpose='confirmed_results',
            bounds=replace(sealed_read_bounds(), max_resident_bytes=512), deadline=deadline)
    assert getattr(caught.value, 'code', None) in {'resource_limit', 'BUDGET_EXCEEDED'}
    with pytest.raises(DataflowError, match='deadline'):
        load_execution_plan(env.run_dir, ACTION, purpose='confirmed_results',
            bounds=sealed_read_bounds(), deadline=time.monotonic() - 1)
    value = load_execution_plan(env.run_dir, ACTION, purpose='confirmed_results',
                               bounds=sealed_read_bounds(), deadline=deadline)
    assert value['facts']['action_id'] == ACTION


def test_confirmed_reader_separates_declared_heap_from_carrier_file_limit(env, monkeypatch):
    from demiflow.execution.seal.read_budget import SealReadBudget
    prepared_plan(env, historical=True)
    validate = SealReadBudget.validate
    def nested_workspace(budget, callback, *args, **kwargs):
        if callback.__name__ == '_verify_node_program_manifest':
            # A bounded nested validator can need more heap than the encoded
            # file cap. The caller owns this temporary memory, not the file.
            budget.check(5 * 1024**2)
        return validate(budget, callback, *args, **kwargs)
    monkeypatch.setattr(SealReadBudget, 'validate', nested_workspace)
    original = sealed_read_bounds()
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        load_execution_plan(env.run_dir, ACTION, purpose='confirmed_results', bounds=original)
    value = load_execution_plan(env.run_dir, ACTION, purpose='confirmed_results',
        bounds=replace(original, max_resident_bytes=8 * 1024**2))
    assert value['facts']['action_id'] == ACTION
    assert sealed_read_bounds() == original


def test_confirmed_results_rejects_corrupt_tail_then_retries_original_seal(env):
    _, physical, sealed = prepared_plan(env, historical=True)
    raw = b''.join(env.store.read(sealed.physical_ref, max_bytes=sealed.physical_ref.size_bytes))
    # Damage only this test's private original object, before the real store
    # authenticates it. Altering bytes after store.read would fake its proof.
    objects = [path for path in env.store.root.rglob('*')
               if path.is_file() and path.stat().st_size == len(raw) and path.read_bytes() == raw]
    assert len(objects) == 1
    path, = objects
    deadline = time.monotonic() + 30
    path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
    try:
        with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
            load_execution_plan(env.run_dir, ACTION, purpose='confirmed_results',
                                bounds=sealed_read_bounds(), deadline=deadline)
    finally:
        path.write_bytes(raw)
    result = load_execution_plan(env.run_dir, ACTION, purpose='confirmed_results',
                                 bounds=sealed_read_bounds(), deadline=deadline)
    assert result['physical'] == physical


@pytest.mark.parametrize('historical,assigned', [(False, True), (False, False), (True, True)])
def test_worker_load_requires_the_same_original_native_version(env, historical, assigned):
    from demiflow.execution.contracts.dataflow_kinds import NATIVE_WORK_SCOPE_SCHEMA
    from demiflow.execution.seal import plan as seal
    from test_runtime_v3_c import make
    _, physical, sealed = prepared_plan(env, historical=historical)
    stage = physical.stages[0]
    lease = make('WorkerLease', stage_id=stage.stage_id, partition_ids=stage.partitions)
    assignment = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v9',
        action_id=ACTION, plan_id=physical.plan_id, plan_revision=physical.plan_revision,
        sealed=sealed, stages=(stage,), lease=lease,
        source_splits=physical.splits, inputs=(), outputs=(), bounds=physical.bounds,
        chunk_policies=physical.chunk_policies,
        native_call_schema=NATIVE_WORK_SCOPE_SCHEMA if assigned else None)
    if historical or not assigned:
        with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY|FENCED'):
            seal.load_worker_programs(assignment, store=env.store, bounds=physical.bounds, loading_bytes=(physical.bounds).max_resident_bytes, deadline=time.monotonic() + (physical.bounds).timeout_ms / 1000)
    else:
        programs = seal.load_worker_programs(assignment, store=env.store, bounds=physical.bounds, loading_bytes=(physical.bounds).max_resident_bytes, deadline=time.monotonic() + (physical.bounds).timeout_ms / 1000)
        assert programs.native_limits == physical.policy.native_limits
