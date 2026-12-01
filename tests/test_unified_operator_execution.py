"""Passive capabilities from normal Dataset declarations and their original seal."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.collect import FetchPolicy, HttpSource
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_codec import decode_wire, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.dataflow_compile import compile_kernel_spec
from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS


def _kernel(dataset):
    operation = dataset._plan.operations[-1]
    return compile_kernel_spec(operation, program_ref=None, bounds=PREFLIGHT_BOUNDS)


def _fetch(rows):
    return rows.map_fetch(policy=FetchPolicy(http=HttpSource(allow_private=True)), concurrency=1)


def _identity(row):
    return row


class UnstartedActor:
    def __init__(self):
        pytest.fail('passive compilation instantiated the actor')

    def __call__(self, row):
        return row


class UnverifiedProperty:
    @property
    def snapshot_state(self):
        pytest.fail('passive compilation executed a state descriptor')


def test_passive_compiler_uses_known_facts_and_does_not_build_adapters(tmp_path, monkeypatch):
    from demiflow.execution.compiler_support.dataflow_native import describe_operator
    from demiflow.execution.compiler_support.operator_policy import classify_operator_state
    from demiflow.collect.fetch_declaration import FetchFactory

    plain = data.from_items([{'request': 'http://127.0.0.1/file'}])
    actor = plain.map(UnstartedActor)
    facts = describe_operator(actor._plan.operations[-1], bounds=PREFLIGHT_BOUNDS)
    assert facts['state'] == 'auto_json'
    assert classify_operator_state(UnverifiedProperty(), phase='declaration').mode == 'unsupported'
    locked = _kernel(actor).configuration['execution_contract']
    assert locked['row_local'] is False and locked['state_ownership'] == 'semantic_owner'
    pure = _kernel(plain.map(_identity))
    assert pure.effect == 'pure' and pure.state == 'none'
    assert pure.configuration['execution_contract']['replay_equivalence'] == 'unproven'
    project = _kernel(plain.select_columns(['request']))
    assert project.configuration['execution_contract']['field_lineage'] == {'request': 'request'}
    assert project.configuration['ordered_output'] is False
    fetch = _fetch(plain)
    # The declaration still names the exact factory, while any actual call
    # to the constructor would fail this test.
    assert fetch._plan.operations[-1].callable.target is FetchFactory
    monkeypatch.setattr(FetchFactory, '__new__', lambda *args: pytest.fail('compiler instantiated Fetch'))
    passive = _kernel(fetch)
    claim = passive.configuration['execution_contract']
    assert passive.effect == 'replayable_external'
    # The original ordinary streaming-map declaration seals this conservative
    # bound before the Fetch adapter executes its row contract.
    assert claim['row_local'] and claim['output_cardinality'] == 'at_most_one'
    assert claim['snapshot_mode'] == 'none' and claim['replay_equivalence'] == 'unproven'
    assert passive == decode_wire(encode_wire(passive, type_name='KernelSpec', bounds=PREFLIGHT_BOUNDS),
                                  type_name='KernelSpec', bounds=PREFLIGHT_BOUNDS)


def test_invalid_ownership_batch_and_effect_combinations_fail_in_kernel_spec():
    spec = _kernel(_fetch(data.from_items([{'request': 'http://127.0.0.1/none'}])))
    for change in (dict(batch_membership='fixed'), dict(state_ownership='semantic_owner'),
                   dict(replay_equivalence='exact'), dict(instance_scope='instance')):
        configuration = thaw_json(spec.configuration)
        configuration['execution_contract'].update(change)
        with pytest.raises(DataflowError, match='Invalid sealed operator execution contract'):
            replace(spec, configuration=configuration)
    with pytest.raises(DataflowError, match='historical effect'):
        replace(spec, effect='journaled', configuration=thaw_json(spec.configuration))
    plain = _kernel(data.range(1).map(_identity))
    configuration = thaw_json(plain.configuration)
    configuration['execution_contract']['row_local'] = True
    with pytest.raises(DataflowError, match='no corresponding registered capability'):
        replace(plain, configuration=configuration)
    legacy = replace(spec, effect='journaled', configuration={})
    assert legacy == decode_wire(encode_wire(legacy, type_name='KernelSpec', bounds=PREFLIGHT_BOUNDS),
                                 type_name='KernelSpec', bounds=PREFLIGHT_BOUNDS)


def test_open_real_sealed_graph_retains_the_one_contract_and_replica_bounds(tmp_path):
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from demiflow.execution.seal.sealed_plans import load_execution_plan

    memory = 512*1024**2
    execution = ExecutionConfig(workers=4, partitions=2, worker_mode='thread', memory_bytes=memory)
    with RunContext.start(tmp_path / 'run', execution=execution, limits={'memory_bytes': memory}) as run:
        rows = data.range(4).map(_identity).select_columns(['id']).take_all(max_rows=4, max_bytes=65536)
        assert sorted(row['id'] for row in rows) == list(range(4))
        bundle = load_execution_plan(run.directory, 'action-1')
    graph, physical = bundle['graph'], bundle['physical']
    assert physical.policy.default_partitions == 2
    map_node = next(node for node in graph.nodes if node.kernel.kind == 'MapOp')
    assert map_node.kernel.configuration['execution_contract']['row_local'] is False
    owner = next(stage for stage in physical.stages if map_node.occurrence_id in stage.occurrences)
    assert owner.replica_min == owner.replica_target == owner.replica_max == 1
    project = next(node for node in graph.nodes if node.kernel.kind == 'SelectColumnsOp')
    assert project.kernel.configuration['execution_contract']['row_local'] is True


def test_cached_and_paid_model_declarations_keep_independent_owners(tmp_path):
    from compile_contract_corpus import Context

    fixtures = Context(tmp_path)
    mutable = []

    def captured_state(row):
        mutable.append(row['x'])
        return row

    captured = _kernel(fixtures.rows().map(captured_state))
    assert captured.state == 'adapter'
    assert captured.configuration['execution_contract']['state_ownership'] == 'semantic_owner'
    assert captured.configuration['execution_contract']['snapshot_mode'] == 'quiescent'
    cache = tmp_path / 'not-opened-cache'
    cached = _kernel(fixtures.rows().map(_identity, cache={'cache_dir': cache, 'version': 'v1'}))
    assert not cache.exists()
    assert cached.configuration['execution_contract']['replay_equivalence'] == 'unproven'
    model = _kernel(fixtures.rows().map_prompt('enrich', config=fixtures.pack,
                                             inputs={'payload': 'item'}, output='answer'))
    assert model.effect == 'replayable_external'
    assert model.configuration['execution_contract']['row_local'] is True
    assert model.configuration['execution_contract']['instance_scope'] == 'instance'
    assert model.configuration['execution_contract']['replay_equivalence'] == 'unproven'


def test_one_fetch_occurrence_runs_two_real_sender_processes_on_the_original_ledger(tmp_path):
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from test_raw_fetch import BODY, origin_server

    memory = 1024**3
    configuration = ExecutionConfig(workers=4, partitions=2, worker_mode='process', memory_bytes=memory)
    with origin_server() as (url, calls), RunContext.start(tmp_path / 'run',
            limits={'memory_bytes': memory}, execution=configuration) as run, _local_execution(
                workers=4, partitions=2, worker_mode='process', memory_bytes=memory):
        rows = data.from_items([{'id': i, 'request': f'{url}/body/{i}'} for i in range(8)])
        result = rows.map_fetch(policy=FetchPolicy(max_object_bytes=128*1024,
            http=HttpSource(allow_private=True)), concurrency=1).take_all(max_rows=8, max_bytes=1024**2)
        assert sorted(row['id'] for row in result) == list(range(8))
        assert all(row['result']['status'] == 'ok' for row in result)
        assert calls == {f'/body/{i}': 1 for i in range(8)}
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*),count(DISTINCT owner) FROM runtime_raw_scopes').fetchone() == (8, 2)
        assert run.journal.budget_consumed('requests') == 8
        assert run.journal.budget_consumed('raw_wire_bytes') == 8*len(BODY)
        bundle = load_execution_plan(run.directory, 'action-1')
        fetch, = (node for node in bundle['graph'].nodes if node.kernel.configuration.get('material_output'))
        stage, = (stage for stage in bundle['physical'].stages if fetch.occurrence_id in stage.occurrences)
        assert stage.replica_target == len(stage.partitions) == 2
