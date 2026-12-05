"""Whole input bounds retain every original range split and Record owner."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.data.plan import CallableSpec, LogicalPlan, MapOp, RepartitionOp
from demiflow.data.sources import RangeSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.sources.snapshots import plan_source_splits, snapshot_source
from demiflow.execution.sources.chunk_metadata import source_inline_payload_bound
from demiflow.execution.kernels.operator import finite_spool_record_bound
from demiflow.execution.worker.checkpoint_budget import _closed_row_sizes
from demiflow.planning.dataflow_budget import complete_input_bounds
from test_module_04_contract_fixtures import lower_staged_action as lower_action
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def inputs(*, count=16, opaque=False):
    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    source = RangeSource(count)
    prefix = (MapOp(CallableSpec(lambda row: row)),) if opaque else ()
    request = CompileAction(kind='run', source=source, action_id='finite-input',
        plan=LogicalPlan((*prefix, RepartitionOp(num_blocks=8))), arguments={})
    graph = lower_action(request, bounds=bounds, inputs=CompileInputs()).graph
    snapshot = snapshot_source(source, action=SimpleNamespace(action_id=request.action_id),
                               store=None, bounds=bounds, source_id=graph.sources[0], policy=policy)
    splits = plan_source_splits(snapshot, source, target_partitions=4, bounds=bounds,
                               required_domain='local')
    occurrence, = (n.occurrence_id for n in graph.nodes if n.kernel.kind == 'RepartitionOp')
    return graph, occurrence, (snapshot,), splits, bounds, policy


def proof(values):
    graph, occurrence, snapshots, splits, bounds, policy = values
    return complete_input_bounds(graph, occurrence, snapshots, splits, bounds=bounds, policy=policy)


def test_complete_input_keeps_full_count_and_original_record_codec_bound():
    values = inputs()
    result = proof(values)
    assert set(result) == {'main'}
    payload = source_inline_payload_bound(values[2][0], bounds=values[-2])
    _, body, codec, _ = _closed_row_sizes(bounds=replace(values[-2], max_row_bytes=payload),
                                          policy=values[-1], material_refs=0)
    record = finite_spool_record_bound(bounds=values[-2], policy=values[-1], payload_bytes=payload)
    assert result['main'] == {'rows': 16, 'record_bytes': record,
                              'material_bytes': body + codec, 'payload_bytes': payload}
    assert payload < body + codec < values[-2].max_row_bytes
    # The hard range fact changes only this proof, never runtime row bounds.
    assert values[-2].max_row_bytes == 16 * 1024 * 1024
    # Eight target buckets never imply two rows per resident input.
    assert result['main']['rows'] > 16 // 8
    assert proof((*values[:3], tuple(reversed(values[3])), *values[4:])) == result
    with pytest.raises(TypeError):
        result['main']['rows'] = 2


def test_full_fragment_must_fit_the_original_batch_window():
    values = inputs(count=1)
    facts = proof(values)['main']
    assert facts['payload_bytes'] < facts['record_bytes']
    bounds = replace(values[-2], max_batch_bytes=facts['record_bytes'] - 1)
    assert proof((*values[:-2], bounds, values[-1])) is None


@pytest.mark.parametrize('corruption', ['missing', 'duplicate', 'overlap', 'resume'])
def test_split_membership_and_original_start_cursor_must_be_complete(corruption):
    values = inputs()
    parts = values[3]
    if corruption == 'missing':
        parts = parts[:-1]
    elif corruption == 'duplicate':
        parts = (*parts, parts[0])
    elif corruption == 'overlap':
        parts = (parts[0], replace(parts[1], locator={'partition': 1, 'start': 3, 'end': 8}), *parts[2:])
    else:
        parts = (replace(parts[0], start_cursor={'next': 1}), *parts[1:])
    assert proof((*values[:3], parts, *values[4:])) is None


def test_empty_range_retains_original_empty_split_and_unknown_shapes_have_no_proof():
    assert proof(inputs(count=0))['main']['rows'] == 0
    assert proof(inputs(opaque=True)) is None
    values = inputs()
    snapshot, = values[2]
    for changed in (replace(snapshot, kind='materialized'), replace(snapshot, replay='attempt_only'),
                    replace(snapshot, immutable_identity={'count': 8})):
        assert proof((*values[:2], (changed,), *values[3:])) is None
