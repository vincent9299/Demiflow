"""Local CPU segments share execution, keeping every original checkpoint and handoff."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from dataset_run_fixture import identity_row
from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.action_driver import dataflow
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning import dataflow_control, dataflow_fusion as fusion, dataflow_place as place
from test_module_04_layouts import compiled, dataset
from test_operator_checkpoint_execution import operator_store_capability
from test_runtime_v3_default_suffix_fusion import HOSTS


def project(ds):
    return ds.select_columns(['id']).rename_columns({'id': 'k'})


def sandwich(ds):
    return (project(ds).map(identity_row, concurrency=2)
            .select_columns(['k']).rename_columns({'k': 'out'}))


def layout(ds, width=1):
    graph, policy, bounds, stages = compiled(ds, default_partitions=width, max_replicas=4)
    _, edges = place.plan_exchanges(graph, stages, policy=policy, bounds=bounds)
    return graph, SimpleNamespace(stages=stages, exchanges=edges, chunk_policies={}, operator_checkpoint=True)


def segments(graph, plan, domains=None):
    return fusion.local_segments(graph, plan, hosts=HOSTS, source_domains=domains)


def test_segments_are_disjoint_and_follow_edges_not_enumeration_order():
    graph, plan = layout(sandwich(data.range(4)), 2)
    left, right = segments(graph, plan)
    assert (left, right) == segments(replace(graph, edges=graph.edges[::-1]), plan)
    assert left == tuple(n.occurrence_id for n in graph.nodes[1:3])
    assert right == tuple(n.occurrence_id for n in graph.nodes[4:6])
    assert segments(graph, plan, {left[0]: 'inaccessible'}) == (right,)
    assert segments(graph, plan, {right[1]: 'inaccessible'}) == (left,)


@pytest.mark.parametrize('change', ['durable', 'rebalance', 'adaptive', 'already_grouped', 'ordered'])
def test_existing_boundaries_are_not_absorbed(change):
    graph, plan = layout(sandwich(data.range(4)), 2)
    left, right = segments(graph, plan)
    channel = next(e.edge_id for e in graph.edges if e.producer == left[0])
    if change == 'already_grouped':
        # A specialized owner elsewhere cannot prevent grouping the right segment.
        plan.stages = fusion.group_local_stages(graph, plan.stages, (left,), hosts=HOSTS, source_domains=None)
        assert segments(graph, plan) == (right,)
        stages = fusion.group_local_stages(graph, plan.stages, (right,), hosts=HOSTS, source_domains=None, partial=True)
        assert stages[1] is plan.stages[1] and stages[3].occurrences == right
        return
    if change == 'ordered':
        assert not segments(*layout(sandwich(data.range(4)).limit(2)))
        return
    values = {'mode': 'durable_incremental', 'storage_bytes': 1 << 20} if change == 'durable' else {'routing': change}
    if change == 'adaptive':
        spec = next(e for e in plan.exchanges if e.edge_id == channel)
        values['distribution'] = replace(spec.distribution, order='none')
    plan.exchanges = tuple(replace(e, **values) if e.edge_id == channel else e for e in plan.exchanges)
    assert segments(graph, plan) == (right,)


def test_callback_shapes_respect_task_ownership_and_independent_concurrency():
    def keep(row):
        return True

    ds = dataset().map(identity_row)
    assert len(segments(*layout(ds.map(identity_row)))[0]) == 2
    graph, plan = layout(ds.map(identity_row).filter(keep).map(identity_row))
    assert segments(graph, plan) == (tuple(n.occurrence_id for n in graph.nodes[1:5]),)
    assert len(segments(*layout(ds.filter(keep).map(identity_row).select_columns(['k'])))[0]) == 4
    assert not segments(*layout(ds.map(identity_row, concurrency=2)))
    assert not segments(*layout(ds.map(identity_row, queue_depth=1)))
    assert not segments(*layout(ds.map(identity_row, catch=(ValueError,))))
    # The complete task can share a Work. A relay cannot be sliced out of it.
    graph, plan = layout(dataset().filter(keep).filter(keep).select_columns(['k']))
    assert segments(graph, plan) == (tuple(n.occurrence_id for n in graph.nodes[1:-1]),)
    edge = graph.edges[1]
    plan.exchanges = tuple(replace(e, routing='rebalance') if e.edge_id == edge.edge_id else e
                           for e in plan.exchanges)
    assert not segments(graph, plan)


def test_mixed_stream_and_three_maps_share_the_original_single_stream():
    ds = data.from_items([{'k': 1}]).select_columns(['k']).map(identity_row).map(identity_row).map(identity_row)
    graph, plan = layout(ds.rename_columns({'k': 'out'}))
    assert segments(graph, plan) == (tuple(n.occurrence_id for n in graph.nodes[1:-1]),)
    graph, plan = layout(ds, 2)
    assert segments(graph, plan) == (tuple(n.occurrence_id for n in graph.nodes[2:-1]),)


def config(width=2):
    return ExecutionConfig(workers=20, partitions=width, worker_mode='process', memory_bytes=4 << 30,
                           native_resources={'max_row_bytes': 8192})


LIMITS = dict(memory_bytes=4 << 30, max_control_bytes=192 << 20, max_batch_bytes=524288, max_row_bytes=8192)


@pytest.mark.parametrize('refusal', ['RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED', 'FENCED', 'credit', 'replicas'])
def test_trial_refusal_reuses_exact_plan_without_recursive_search(tmp_path, monkeypatch, refusal):
    class Planned(Exception):
        pass

    attempts = []
    original = dataflow_control.seal_execution_proofs

    def seal(graph, candidate, **kwargs):
        if not kwargs['full_width']:
            base = original(graph, candidate, **kwargs)
            attempts.append(base)
            return base
        assert len(attempts) == 1
        attempts.append(candidate)
        if refusal == 'credit':
            first, *rest = candidate.exchanges
            return replace(candidate, exchanges=(replace(first, credit_rows=1), *rest))
        if refusal == 'replicas':
            first, *rest = candidate.stages
            return replace(candidate, stages=(replace(first, replica_target=1), *rest))
        raise DataflowError(refusal, 'refuse local candidate', context={'resource_scope': 'driver_control_layout'})

    def start(owner):
        assert owner._physical.plan_id == attempts[0].plan_id
        raise Planned()

    monkeypatch.setattr(dataflow_control, 'seal_execution_proofs', seal)
    monkeypatch.setattr(dataflow.DataflowExecution, 'start', start)
    expected = DataflowError if refusal == 'FENCED' else Planned
    with pytest.raises(expected) as info, RunContext.start(tmp_path / 'run', execution=config(), limits=LIMITS):
        sandwich(data.range(9)).run()
    if refusal == 'FENCED':
        assert info.value.code == 'FENCED'
    assert [len(p.stages) for p in attempts] == [7, 5]


@pytest.mark.parametrize('kind', ['join', 'batch', 'repartition', 'write'])
def test_projection_segments_keep_external_owners_and_results(tmp_path, monkeypatch, operator_store_capability, kind):
    import pyarrow.parquet as pq

    plans = []
    original = dataflow_control.seal_execution_proofs

    def observe(*args, **kwargs):
        plans.append(original(*args, **kwargs))
        return plans[-1]

    monkeypatch.setattr(dataflow_control, 'seal_execution_proofs', observe)
    with RunContext.start(tmp_path / 'run', execution=config(), limits=LIMITS) as run:
        left = project(data.from_items([{'id': i, 'a': i} for i in range(18)]))
        if kind == 'join':
            right = project(data.from_items([{'id': i, 'b': i} for i in range(18)]))
            ds = left.join(right, on='k')
        elif kind == 'batch':
            ds = left.map_batches(identity_row, batch_size=4, batch_format='rows')
        elif kind == 'repartition':
            ds = left.repartition(2, shuffle=True, keys=['k'])
        else:
            ds = left.write_parquet(str(tmp_path / 'target.parquet'), mode='create')
        if kind != 'write':
            ds = ds.select_columns(['k']).rename_columns({'k': 'id'})

        rows = ds.take_all(max_rows=32, max_bytes=1 << 20)
        from demiflow.execution.seal.sealed_plans import load_execution_plan
        selected = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
    before, after = plans
    assert selected.plan_id == after.plan_id
    assert sorted(r['k' if kind == 'write' else 'id'] for r in rows) == list(range(18))
    if kind == 'write':
        assert sorted(pq.read_table(tmp_path / 'target.parquet')['k'].to_pylist()) == list(range(18))
    expected = {'join': 4, 'batch': 2, 'repartition': 2, 'write': 1}[kind]
    assert len(before.stages) - len(after.stages) == expected
    sizes = [len(s.occurrences) for s in after.stages if len(s.occurrences) > 1]
    assert sizes == ([2, 2, 3] if kind == 'join' else [2] * expected)
    assert len(before.exchanges) == len(after.exchanges)
    assert before.operator_checkpoint['units'].keys() == after.operator_checkpoint['units'].keys()
    for key, previous in before.operator_checkpoint['units'].items():
        current = after.operator_checkpoint['units'][key]
        for field in ('scope_kind', 'state_adapter', 'inputs', 'outputs'):
            assert previous[field] == current[field]
        for field in ('output_rows', 'format_capacity_bytes'):
            assert previous['limits'].get(field) == current['limits'].get(field)
    for old, new in zip(before.exchanges, after.exchanges):
        assert (old.edge_id, old.routing, old.keys, old.mode, old.storage_bytes) == (
            new.edge_id, new.routing, new.keys, new.mode, new.storage_bytes)
    if kind == 'join':
        assert sum(e.routing == 'hash' and e.mode == 'finite_sealed' for e in after.exchanges) == 2


@pytest.mark.parametrize('trial_error', [None, 'RESOURCE_INFEASIBLE', 'FENCED', 'DEADLINE_EXCEEDED'])
def test_driver_control_refusal_only_returns_a_proved_plan(tmp_path, monkeypatch, trial_error):
    class Planned(Exception):
        pass

    attempts, accepted = [], []
    original = dataflow_control.seal_execution_proofs

    def seal(graph, candidate, **kw):
        local = kw['full_width']
        attempts.append(local)
        if len(attempts) == 1 or local and trial_error:
            code = trial_error if local else 'RESOURCE_INFEASIBLE'
            raise DataflowError(code, 'control refusal', context={'resource_scope': 'driver_control_layout'})
        accepted.append(original(graph, candidate, **kw))
        return accepted[-1]

    def start(owner):
        assert owner._physical.plan_id == accepted[-1].plan_id
        assert owner._physical.policy.max_active_workers == (20 if trial_error is None else 10)
        raise Planned()

    monkeypatch.setattr(dataflow_control, 'seal_execution_proofs', seal)
    monkeypatch.setattr(dataflow.DataflowExecution, 'start', start)
    fatal = trial_error in ('FENCED', 'DEADLINE_EXCEEDED')
    with pytest.raises(DataflowError if fatal else Planned) as info, RunContext.start(
            tmp_path / 'run', execution=config(), limits=LIMITS):
        sandwich(data.range(9)).run()
    if fatal:
        assert info.value.code == trial_error and not accepted
    assert attempts == [False, True] + ([False] if trial_error == 'RESOURCE_INFEASIBLE' else [])


def test_only_adjacent_fields_can_join_an_intact_producer():
    source = data.from_items([{'id': 1, 'v': 2}])
    other = data.from_items([{'id': 1, 'y': 3}])
    for ds in (source.join(other, on='id'), source.join(other, on='id', how='left'),
               source.map_batches(identity_row, batch_size=4, batch_format='pyarrow'),
               source.repartition(2, shuffle=True, keys=['id']),
               source.map_batches(identity_row, batch_size=4, batch_format='rows')):
        graph, plan = layout(ds.select_columns(['id']))
        assert segments(graph, plan) == (tuple(n.occurrence_id for n in graph.nodes[-3:-1]),)
    for ds in (source.map_batches(identity_row, batch_size=4, batch_format='pyarrow', zero_copy_batch=True),
               source.repartition(2, shuffle=True, keys=['id'], sort=True),
               source.map_batches(identity_row, batch_size=4, batch_format='rows', concurrency=2)):
        assert not segments(*layout(ds.select_columns(['id'])))
    graph, plan = layout(source.join(other, on='id').map(identity_row).select_columns(['id']))
    assert all(graph.nodes[-4].occurrence_id not in group for group in segments(graph, plan))
