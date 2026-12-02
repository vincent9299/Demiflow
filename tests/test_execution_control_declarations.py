"""D12 uses original SDK declarations and sealed topology, never callback I/O."""
from dataclasses import dataclass, replace
import json

import pytest

from demiflow import data
from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs, compile_inputs
from demiflow.execution.contracts.dataflow_codec import encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.execution_shares import ExecutionLimits
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.seal.program_identity import describe, operation_identity
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_configuration import _SCHEMA_ONLY, configuration_findings
from test_dataflow_compile_inputs import BOUNDS, _request


def never_called(row):
    raise AssertionError('compilation must not invoke business code')


def _controlled(compiled):
    return [(index, node) for index, node in enumerate(compiled.graph.nodes)
            if 'control_declaration_id' in node.kernel.configuration]


def _replay(compiled):
    return tuple((index, node.kernel.configuration['control_declaration_id'],
                  ExecutionLimits(node.kernel.configuration['concurrency'],
                                  node.kernel.configuration.get('node_concurrency'),
                                  node.kernel.configuration.get('concurrency_group')))
                 for index, node in _controlled(compiled))


@pytest.mark.parametrize('method', ['map', 'filter', 'flat_map', 'map_batches'])
def test_public_callback_entries_compile_one_shared_declaration_without_execution(method):
    ds = getattr(data.range(3), method)(never_called, concurrency=2,
                                      node_concurrency=3, concurrency_group='models')
    compiled = lower_action(_request(ds), bounds=BOUNDS, inputs=CompileInputs(node_groups={'models': 4}))
    [(index, node)] = _controlled(compiled)
    config = node.kernel.configuration
    assert (config['concurrency'], config['node_concurrency'], config['concurrency_group']) == (2, 3, 'models')
    assert config['control_declaration_id'] == identity(['execution-node-v1', 'inputs', index])
    token = ds._plan.operations[-1]._execution_token
    assert dict(compiled.control_bindings) == {token: config['control_declaration_id']}
    assert token.encode() not in encode_wire(compiled.graph, type_name='DataflowGraph', bounds=BOUNDS)
    assert not configuration_findings(compiled.graph)


def test_unrestricted_and_replica_only_declarations_allocate_no_shared_identity():
    for ds in (data.range(2).map(never_called), data.range(2).map(never_called, concurrency=2)):
        assert ds._plan.operations[-1]._execution_token is None
        result = lower_action(_request(ds), bounds=BOUNDS)
        assert not result.control_bindings and not _controlled(result)


def test_same_sdk_declaration_keeps_control_id_across_actions_and_copies():
    ds = data.range(2).map(never_called, node_concurrency=1)
    first = lower_action(_request(ds, action_id='first'), bounds=BOUNDS)
    copied = Dataset(ds._source, LogicalPlan((replace(ds._plan.operations[0]),)), ds._executor, ds._stages)
    second = lower_action(_request(copied, action_id='second'), bounds=BOUNDS,
                          inputs=CompileInputs(control_declarations=first.control_bindings))
    assert _replay(first)[0][1] == _replay(second)[0][1]
    assert not second.control_bindings
    independently_declared = data.range(2).map(never_called, node_concurrency=1)
    third = lower_action(_request(independently_declared, action_id='third'), bounds=BOUNDS,
                         inputs=CompileInputs(control_declarations=first.control_bindings))
    assert _replay(third)[0][1] != _replay(first)[0][1]


def test_rebuilt_sdk_declaration_replays_same_graph_without_persisting_random_token():
    first_ds = data.range(2).map(never_called, node_concurrency=1)
    second_ds = data.range(2).map(never_called, node_concurrency=1)
    assert first_ds._plan.operations[0]._execution_token != second_ds._plan.operations[0]._execution_token
    first = lower_action(_request(first_ds), bounds=BOUNDS)
    second = lower_action(_request(second_ds), bounds=BOUNDS,
                          inputs=CompileInputs(control_replay=_replay(first)))
    assert first.graph == second.graph
    assert operation_identity(first_ds._plan.operations[0]) == operation_identity(second_ds._plan.operations[0])
    assert dict(second.control_bindings) == {second_ds._plan.operations[0]._execution_token: _replay(first)[0][1]}


def _branched(*, shared):
    first = data.from_items([{'x': 1}]).map(never_called, node_concurrency=2)
    second = data.from_items([{'x': 2}]).map(never_called, node_concurrency=2)
    if shared:
        second = Dataset(second._source, first._plan, second._executor, second._stages)
    return first.union(second)


@pytest.mark.parametrize('original_shared', [False, True])
def test_restore_rejects_merging_or_splitting_declaration_sharing(original_shared):
    original = lower_action(_request(_branched(shared=original_shared)), bounds=BOUNDS)
    assert len(_controlled(original)) == 2
    with pytest.raises(DataflowError, match='sharing') as failed:
        lower_action(_request(_branched(shared=not original_shared)), bounds=BOUNDS,
                     inputs=CompileInputs(control_replay=_replay(original)))
    assert failed.value.code == 'INCOMPATIBLE_HISTORY'


def test_restore_rejects_changed_limit_and_missing_replay_member():
    original = lower_action(_request(data.range(2).map(never_called, node_concurrency=1)), bounds=BOUNDS)
    with pytest.raises(DataflowError) as changed:
        lower_action(_request(data.range(2).map(never_called, node_concurrency=2)), bounds=BOUNDS,
                     inputs=CompileInputs(control_replay=_replay(original)))
    assert changed.value.code == 'INCOMPATIBLE_HISTORY'
    with pytest.raises(DataflowError) as missing:
        lower_action(_request(data.range(2).map(never_called, node_concurrency=1)), bounds=BOUNDS,
                     inputs=CompileInputs(control_replay=()))
    assert missing.value.code == 'INCOMPATIBLE_HISTORY'


def test_schema_only_checks_declaration_but_allocates_no_id_or_binding():
    ds = data.range(2).map(never_called, node_concurrency=1)
    result = lower_action(None, bounds=BOUNDS, source=ds._source, plan=ds._plan, inputs=CompileInputs(),
                          _configuration_purpose=_SCHEMA_ONLY)
    assert not result.control_bindings and not _controlled(result)


@pytest.mark.parametrize('value', [False, 0, -1, 1.5])
def test_explicit_node_limit_is_strictly_positive_integer(value):
    with pytest.raises(DataflowError):
        data.range(1).map(never_called, node_concurrency=value)


def test_group_table_is_explicit_and_frozen_before_compile():
    groups = {'models': 2}
    ds = data.range(2).map(never_called, concurrency_group='models')
    inputs = compile_inputs(_request(ds), node_groups=groups)
    groups['models'] = 20
    assert inputs.node_groups['models'] == 2
    lower_action(_request(ds), bounds=BOUNDS, inputs=inputs)
    with pytest.raises(DataflowError, match='group'):
        lower_action(_request(ds), bounds=BOUNDS)


def test_private_token_exclusion_does_not_hide_a_business_dataclass_field():
    @dataclass
    class Payload:
        _execution_token: str
    assert describe(Payload('a')) != describe(Payload('b'))


def test_fetch_shared_limits_lower_through_original_operator_adapter():
    ds = data.from_items([]).map_fetch(node_concurrency=2, concurrency_group='io')
    compiled = lower_action(_request(ds), bounds=BOUNDS, inputs=CompileInputs(node_groups={'io': 3}))
    [(_, node)] = _controlled(compiled)
    assert node.kernel.configuration['node_concurrency'] == 2
    assert node.kernel.configuration['material_output'] is True


def test_native_prompt_shared_fields_survive_its_registered_lowering():
    from test_native_prompt_residency import _prompt
    ds = _prompt(node_concurrency=2, concurrency_group='models')
    compiled = lower_action(_request(ds), bounds=BOUNDS, inputs=CompileInputs(node_groups={'models': 2}))
    [(_, node)] = _controlled(compiled)
    assert node.kernel.kind == 'prompt'
    assert node.kernel.configuration['concurrency'] == 1
    assert node.kernel.configuration['node_concurrency'] == 2


def test_agent_shared_fields_reach_its_original_prompt_declaration():
    from demiflow.agent import AgentConfig
    from demiflow.environment import OperatorEnvironment
    from demiflow.operator_llm.parser import parse_prompt_pack
    from compile_contract_corpus import PACK
    config = AgentConfig(parse_prompt_pack(PACK), OperatorEnvironment(resources='resources'), {}, 1000)
    ds = data.from_items([]).map_agent('enrich', config=config, inputs={'payload': 'item'},
        output='answer', node_concurrency=2, concurrency_group='models')
    compiled = lower_action(_request(ds), bounds=BOUNDS, inputs=CompileInputs(node_groups={'models': 2}))
    [(_, node)] = _controlled(compiled)
    assert node.kernel.kind == 'agent'
    assert node.kernel.configuration['concurrency'] == 1
    assert node.kernel.configuration['node_concurrency'] == 2
    assert node.kernel.configuration['concurrency_group'] == 'models'


def test_stream_limits_are_validated_before_legacy_integer_coercion():
    class Actor:
        concurrency = True
        async def __call__(self, row):
            return row
    with pytest.raises(DataflowError):
        data.range(1).map(Actor(), node_concurrency=2)
    with pytest.raises(DataflowError):
        data.range(1).map_batches(never_called, batch_size=2, concurrency=1.5, node_concurrency=2, batch_format='rows')


def test_actual_staged_prompt_program_contains_no_build_token(tmp_path):
    from demiflow.execution.seal.plan import _stage_one_program
    from test_runtime_v3_artifact_accounting import store_fixture
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.operator_llm.parser import parse_prompt_pack
    from compile_contract_corpus import PACK

    ds = data.from_items([]).map_prompt('enrich', config=parse_prompt_pack(PACK),
        inputs={'payload': 'item'}, output='answer', concurrency=2, node_concurrency=3)
    token = ds._plan.operations[0]._execution_token
    compiled = lower_action(_request(ds), bounds=BOUNDS)
    occurrence = _controlled(compiled)[0][1].occurrence_id
    declaration = next(item for item in compiled.declarations if item.occurrence_id == occurrence)
    operation, settings = declaration.callable_spec.constructor_args
    assert operation._execution_token is None and operation.node_concurrency is None
    assert operation.concurrency_group is None and settings['concurrency'] == 2
    with store_fixture(tmp_path) as (_, store, _):
        try:
            ref = _stage_one_program(declaration, store=store, bounds=BOUNDS)
            raw = b''.join(store.read(ref, max_bytes=BOUNDS.max_control_bytes))
            manifest = json.loads(raw)
            payload = ArtifactRef(**manifest['payload_ref'])
            body = b''.join(store.read(payload, max_bytes=BOUNDS.max_state_bytes))
            assert token.encode() not in raw and token.encode() not in body
        finally:
            store.close()


def test_embedding_prefetch_expands_preparation_slots_but_not_http_gate():
    from demiflow.embeddings import EmbeddingModel
    model = EmbeddingModel('fixture', 'fixed-revision', 3, 'http://127.0.0.1:1/v1')
    ds = data.from_items([]).map_embeddings(model=model, inputs={'text': 'text'},
        concurrency=2, prefetch_batches=2, node_concurrency=3)
    assert ds._plan.operations[-1].concurrency == 4
    assert ds._plan.operations[-1].node_concurrency == 3
    assert ds._stages[-1].concurrency == 2
    assert ds._stages[-1].request_gate.concurrency == 2
    compiled = lower_action(_request(ds), bounds=BOUNDS)
    [(_, node)] = _controlled(compiled)
    assert node.kernel.configuration['concurrency'] == 4
    declaration = next(item for item in compiled.declarations if item.occurrence_id == node.occurrence_id)
    assert declaration.callable_spec.constructor_args[0]['concurrency'] == 2


def _physical(dataset, *, group_limit):
    from demiflow.execution.contracts.dataflow import SourceSnapshot
    from demiflow.planning.dataflow_place import compile_physical_dataflow
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from test_runtime_v3_p import _constants, _host
    policy, bounds = resolve_runtime_policy({}, {'memory_bytes': 512 * 1024**2}, provider='local')
    groups = {'chain': group_limit}
    compiled = lower_action(_request(dataset), bounds=bounds, inputs=CompileInputs(node_groups=groups))
    graph = compiled.graph
    snapshots = tuple(SourceSnapshot(occurrence, 'items', {}, True, 'seek', None) for occurrence in graph.sources)
    # The driver plans at least one split per source; compile with those facts.
    splits = tuple(__import__('demiflow.execution.sources.snapshots', fromlist=['_split'])._split(
        snapshot.source_id, {'partition': 0, 'start': 0, 'end': 0}, {'index': 0}, estimated_bytes=None,
        required_domain='local') for snapshot in snapshots)
    plan = compile_physical_dataflow(graph, snapshots, splits, policy=policy, bounds=bounds,
                                    hosts=(_host(),), constants_ref=_constants(), node_groups=groups)
    return compiled, plan


def test_scalar_chain_with_group_one_needs_no_fixed_live_callback_reservation():
    ds = data.range(3).map(never_called, concurrency_group='chain').map(never_called, concurrency_group='chain')
    _, physical = _physical(ds, group_limit=1)
    assert physical.schema == 'demiflow.physical_dataflow.v5'
    assert not physical.residency.execution_progress
    assert not physical.residency.execution_group_progress


def test_generator_and_alternating_scalars_require_group_two_not_three():
    ds = (data.range(3).flat_map(never_called, concurrency_group='chain')
          .map(never_called, concurrency_group='chain').map(never_called, concurrency_group='chain'))
    compiled, physical = _physical(ds, group_limit=2)
    wanted = {node.kernel.configuration['control_declaration_id'] for _, node in _controlled(compiled)}
    assert len(physical.residency.execution_progress) == 1
    [minimums] = physical.residency.execution_progress.values()
    assert dict(minimums) == dict.fromkeys(wanted, 1)
    assert list(physical.residency.execution_group_progress.values()) == [{'chain': 2}]
    with pytest.raises(DataflowError, match='execution group') as failed:
        _physical(ds, group_limit=1)
    assert failed.value.code == 'RESOURCE_INFEASIBLE'


def test_two_nested_generators_keep_both_slots_until_the_downstream_callback():
    ds = (data.range(3).flat_map(never_called, concurrency_group='chain')
          .flat_map(never_called, concurrency_group='chain').map(never_called, concurrency_group='chain'))
    _, physical = _physical(ds, group_limit=3)
    assert list(physical.residency.execution_group_progress.values()) == [{'chain': 3}]
    with pytest.raises(DataflowError, match='execution group'):
        _physical(ds, group_limit=2)


def test_unknown_multi_input_generator_progress_is_refused_before_execution():
    left = data.range(3).flat_map(never_called, concurrency_group='chain')
    right = data.range(2).map(never_called, concurrency_group='chain')
    with pytest.raises(DataflowError, match='branching input') as failed:
        _physical(left.union(right), group_limit=4)
    assert failed.value.code == 'RESOURCE_INFEASIBLE'
