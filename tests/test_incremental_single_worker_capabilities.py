"""One live Worker can keep ordinary external/state owners without replaying them."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.planning.dataflow_budget import minimum_workspace_graph
from demiflow.planning.dataflow_place import partition_stages
from demiflow.planning.dataflow_single_worker import fuse_single_worker_dag
from demiflow.resources.contracts import ResourceProfile
from test_runtime_v3_default_suffix_fusion import HOSTS, compiled


def candidate(state='none', **changes):
    graph, _, policy, bounds = compiled(workers=1, mode='thread',
        dataset=data.range(3).map(lambda row: row))
    original = next(node for node in graph.nodes if node.kind == 'transform')
    config = thaw_json(original.kernel.configuration)
    contract = config['execution_contract']
    # A semantic owner can be nonrecoverable and non-row-local. Co-location
    # retains it live; it is not a claim that it can be parked or reconstructed.
    contract.update(row_local=False, batch_membership='row',
        state_ownership='none' if state == 'none' else 'semantic_owner',
        snapshot_mode='none' if state == 'none' else 'unsupported',
        instance_scope='work' if state == 'none' else 'shared_owner')
    config.update(changes.pop('configuration', {}))
    kernel = replace(original.kernel, effect=changes.pop('effect', 'replayable_external'),
                     state=state, configuration=config, **changes)
    owner = replace(original, kernel=kernel)
    graph = replace(graph, nodes=tuple(owner if node is original else node for node in graph.nodes))
    graph = minimum_workspace_graph(graph, bounds, allow_measured_terminal=True)
    stages = partition_stages(graph, policy=policy, bounds=bounds)
    return graph, owner, stages, policy, bounds


def fuse(graph, stages, policy, bounds, **kwargs):
    return fuse_single_worker_dag(graph, stages, policy=policy, bounds=bounds,
                                 hosts=kwargs.pop('hosts', HOSTS), **kwargs)


@pytest.mark.parametrize('state', ['none', 'nonrecoverable'])
def test_common_external_call_retains_all_live_owners_and_full_resources(state):
    graph, owner, stages, policy, bounds = candidate(state)
    result = fuse(graph, stages, policy, bounds)
    assert len(result) == 1 and len(stages) == 3
    stage, = result
    assert stage.occurrences == tuple(occ for value in stages for occ in value.occurrences)
    assert stage.kernel_refs == tuple(dict.fromkeys(ref for value in stages for ref in value.kernel_refs))
    assert stage.state_bytes == sum(value.state_bytes for value in stages)
    assert stage.resident_bytes == stage.profile.requests['memory_bytes'] == sum(
        max(value.resident_bytes, value.profile.requests['memory_bytes']) for value in stages)
    assert stage.profile.requests['cpu_millis'] == sum(value.profile.requests['cpu_millis'] for value in stages)
    assert owner.kernel.effect == 'replayable_external' and owner.kernel.state == state
    if state == 'nonrecoverable':
        assert owner.kernel.configuration['execution_contract']['snapshot_mode'] == 'unsupported'


@pytest.mark.parametrize('boundary', ['fixed_batch', 'finite_input', 'unknown', 'commit'])
def test_unsupported_external_call_boundary_is_not_coalesced(boundary):
    graph, owner, stages, policy, bounds = candidate('nonrecoverable')
    config = thaw_json(owner.kernel.configuration)
    if boundary == 'fixed_batch':
        config['execution_contract']['batch_membership'] = 'fixed'
        kernel = replace(owner.kernel, configuration=config)
    elif boundary == 'finite_input':
        kernel = replace(owner.kernel, configuration=config,
                         inputs=tuple(replace(port, requirement='finite_complete')
                                                   for port in owner.kernel.inputs))
    else:
        kernel = replace(owner.kernel, configuration=config,
                         effect='committing' if boundary == 'commit' else 'unknown_replay_forbidden')
    graph = replace(graph, nodes=tuple(replace(node, kernel=kernel)
        if node.occurrence_id == owner.occurrence_id else node for node in graph.nodes))
    assert fuse(graph, stages, policy, bounds) == stages


def test_candidate_cannot_hide_host_capacity_source_access_or_explicit_grants():
    graph, _, stages, policy, bounds = candidate('nonrecoverable')
    assert len(fuse(graph, stages, policy, bounds)) == 1
    # Each individual CPU declaration fits; their simultaneous sum does not.
    host = replace(HOSTS[0], logical_resources={'cpu_millis': 2000, 'memory_bytes': 2**30})
    assert fuse(graph, stages, policy, bounds, hosts=(host,)) == stages
    assert fuse(graph, stages, policy, replace(bounds, max_resident_bytes=2**20)) == stages
    assert fuse(graph, stages, policy, bounds,
                source_domains={graph.sources[0]: 'not-on-this-host'}) == stages
    protected = tuple(replace(stage, profile=ResourceProfile(requests=dict(stage.profile.requests),
        requirements={'isolation': 'process'})) if index == 1 else stage
        for index, stage in enumerate(stages))
    assert fuse(graph, protected, policy, bounds) == protected
