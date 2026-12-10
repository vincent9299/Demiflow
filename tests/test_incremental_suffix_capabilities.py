"""Co-location consumes common operator facts, never domain implementation names."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_kinds import binding_adapter_for
from demiflow.planning.dataflow_budget import minimum_workspace_graph
from demiflow.planning.dataflow_place import partition_stages
from test_runtime_v3_default_suffix_fusion import compiled, fused


def identity(row):
    return row


def candidate(tmp_path):
    dataset = (data.from_items([{'id': 'a', 'key': 'k'}])
        .deduplicate('key', path=tmp_path / 'keys', key='id').map(identity).map(identity))
    graph, _, policy, bounds = compiled(dataset=dataset)
    graph = minimum_workspace_graph(graph, bounds, allow_measured_terminal=True)
    owner = next(node for node in graph.nodes if node.kernel.effect == 'committing')
    assert owner.kernel.state == 'nonrecoverable'
    return graph, owner, policy, bounds


def as_common_call(graph, owner, **changes):
    config = thaw_json(owner.kernel.configuration)
    config['binding_adapter'] = binding_adapter_for('MapOp')
    config.update(changes.pop('configuration', {}))
    kernel = replace(owner.kernel, kind='MapOp', configuration=config, **changes)
    node = replace(owner, kernel=kernel)
    return replace(graph, nodes=tuple(node if n is owner else n for n in graph.nodes)), node


def test_same_commit_and_state_proof_has_same_layout_under_common_call_name(tmp_path):
    graph, owner, policy, bounds = candidate(tmp_path)
    common, common_owner = as_common_call(graph, owner)
    layouts = []
    for value, original in ((graph, owner), (common, common_owner)):
        stages = partition_stages(value, policy=policy, bounds=bounds)
        result = fused(value, stages, policy, bounds)
        assert len(result) == 2
        source = next(stage for stage in result if value.sources[0] in stage.occurrences)
        assert source.occurrences == value.sources
        suffix = next(stage for stage in result if original.occurrence_id in stage.occurrences)
        assert len(suffix.occurrences) > 1
        assert suffix.state_bytes == sum(stage.state_bytes for stage in stages if stage is not source)
        assert suffix.profile.requests['cpu_millis'] == sum(
            stage.profile.requests['cpu_millis'] for stage in stages if stage is not source)
        assert original.kernel.effect == 'committing'
        assert original.kernel.configuration['execution_contract']['snapshot_mode'] == 'unsupported'
        layouts.append(result)
    assert layouts[0] == layouts[1]
    assert not (tmp_path / 'keys').exists()  # Passive planning never constructs the domain owner.


@pytest.mark.parametrize('boundary', ['fixed_batch', 'finite_input', 'unknown_effect', 'io_owner'])
def test_unproved_common_call_boundary_remains_an_independent_owner(tmp_path, boundary):
    graph, owner, policy, bounds = candidate(tmp_path)
    changes = {}
    if boundary == 'fixed_batch':
        contract = thaw_json(owner.kernel.configuration['execution_contract'])
        changes['configuration'] = {'execution_contract': {**contract, 'batch_membership': 'fixed'}}
    elif boundary == 'finite_input':
        changes['inputs'] = tuple(replace(port, requirement='finite_complete') for port in owner.kernel.inputs)
    elif boundary == 'unknown_effect':
        changes['effect'] = 'unknown_replay_forbidden'
    else:
        changes['resource_role'] = 'io'
    graph, owner = as_common_call(graph, owner, **changes)
    stages = partition_stages(graph, policy=policy, bounds=bounds)
    result = fused(graph, stages, policy, bounds)
    original = next(stage for stage in stages if owner.occurrence_id in stage.occurrences)
    assert original in result
    assert all(not set(original.occurrences) & set(stage.occurrences)
               for stage in result if stage != original)
    assert not (tmp_path / 'keys').exists()
