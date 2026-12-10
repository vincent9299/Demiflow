"""All original sources and whole stages survive plural-domain queries."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.checkpoint_budget import (
    checkpoint_work_windows, work_snapshot_bounds, chunk_snapshot_overhead,
)
from test_module_09_chunk_input_proof import prepared, candidate, identity_row


def distinct_component(graph, plan, index):
    """Rename only passive fixture coordinates; never seal or execute this graph."""
    from demiflow.execution.contracts.dataflow_codec import identity
    old = {n.occurrence_id for n in graph.nodes}
    old.update(e.edge_id for e in graph.edges)
    old.update(s.stage_id for s in plan.stages)
    old.update(p for s in plan.stages for p in s.partitions)
    old.update(s.split_id for s in plan.splits)
    ids = {key: identity(['domain-query-fixture', index, key]) for key in old}
    from demiflow.execution.contracts.dataflow import thaw_json
    ids.update((split.split_id, identity([ids[split.source_id], thaw_json(split.locator)]))
               for split in plan.splits)
    g = NS(nodes=tuple(replace(n, occurrence_id=ids[n.occurrence_id]) for n in graph.nodes),
        edges=tuple(replace(e, edge_id=ids[e.edge_id], producer=ids[e.producer], consumer=ids[e.consumer])
                    for e in graph.edges), sources=tuple(ids[s] for s in graph.sources),
        jobs=(), value_edges=(), action_id=graph.action_id)
    p = NS(stages=tuple(replace(s, stage_id=ids[s.stage_id],
        occurrences=tuple(ids[o] for o in s.occurrences), partitions=tuple(ids[v] for v in s.partitions),
        kernel_memory_bytes={ids[k]: v for k, v in (s.kernel_memory_bytes or {}).items()} or None,
        output_distributions={ids[k]: replace(v, partitions=tuple(ids[p] for p in v.partitions))
                              for k, v in s.output_distributions.items()})
        for s in plan.stages),
        exchanges=tuple(replace(e, edge_id=ids[e.edge_id],
            producer_partitions=tuple(ids[v] for v in e.producer_partitions),
            consumer_partitions=tuple(ids[v] for v in e.consumer_partitions),
            distribution=replace(e.distribution, partitions=tuple(ids[v] for v in e.consumer_partitions))
                if e.distribution is not None else None) for e in plan.exchanges),
        sources=tuple(replace(s, source_id=ids[s.source_id]) for s in plan.sources),
        splits=tuple(replace(s, split_id=ids[s.split_id], source_id=ids[s.source_id]) for s in plan.splits),
        policy=plan.policy, bounds=plan.bounds, plan_revision=plan.plan_revision)
    return NS(_graph=g, _physical=p)


def test_two_independent_domains_keep_distinct_windows_and_whole_members(tmp_path):
    # These are original SDK-produced components, joined as passive facts only.
    # This does not claim compiler admission or a newly sealed multi-action DAG.
    executions = []
    for i in range(3):
        with prepared(tmp_path / str(i), data.range(8 + i).map(identity_row),
                limits={'memory_bytes': 1024**3, 'max_scratch_bytes': 512*1024**2, 'max_row_bytes': 128},
                options={'max_active_workers': 3, 'default_partitions': 1}) as execution:
            executions.append(distinct_component(execution._graph, execution._physical, i))
    graphs, plans = [e._graph for e in executions], [e._physical for e in executions]
    graph = NS(nodes=tuple(n for g in graphs for n in g.nodes),
        edges=tuple(e for g in graphs for e in g.edges), jobs=(), value_edges=(),
        sources=tuple(s for g in graphs for s in g.sources))
    stages = tuple(s for p in plans for s in p.stages)
    assert len({n.occurrence_id for n in graph.nodes}) == len(graph.nodes)
    args = dict(exchanges=tuple(s for p in plans for s in p.exchanges),
        sources=tuple(s for p in plans for s in p.sources),
        splits=tuple(s for p in plans for s in p.splits),
        policy=plans[0].policy, bounds=plans[0].bounds)
    a = replace(candidate(executions[0], rows=2), max_pending_chunks=2)
    b = replace(candidate(executions[1], rows=3), max_pending_chunks=5)
    policies = {a.domain_id: a, b.domain_id: b}
    windows = checkpoint_work_windows(graph, stages, chunk_policies=policies, **args)
    assert windows is not None and set(windows) == {s.stage_id for s in stages}
    for p, expected in zip(plans, (2, 3, 2 * plans[0].policy.checkpoint_rows)):
        assert {windows[s.stage_id].admission_units for s in p.stages} == {expected}
    proofs = work_snapshot_bounds(graph, stages, chunk_policies=policies, **args)
    assert proofs is not None and set(proofs) == set(windows)
    assert all(proof.memory.additional_bytes > 0 for proof in proofs.values())
    for query in (checkpoint_work_windows, work_snapshot_bounds, chunk_snapshot_overhead):
        with pytest.raises(DataflowError, match='either chunk_policy or chunk_policies'):
            query(graph, stages, chunk_policy=a, chunk_policies=policies, **args)
    # Missing source proof rejects the complete query, including domain-outside whole.
    assert checkpoint_work_windows(graph, stages, chunk_policies=policies,
        **dict(args, sources=args['sources'][:-1])) is None
    bad = replace(b, source_split_ids=a.source_split_ids)
    assert checkpoint_work_windows(graph, stages,
        chunk_policies={a.domain_id: a, bad.domain_id: bad}, **args) is None
    wrong = replace(b, occurrences=a.occurrences)
    assert checkpoint_work_windows(graph, stages,
        chunk_policies={a.domain_id: a, wrong.domain_id: wrong}, **args) is None
    # Measured row proofs admit these windows within the original bounds.
    # Smaller distinct windows must still reduce the actual snapshot peak.
    larger = chunk_snapshot_overhead(graph, stages, chunk_policies=policies, **args)
    assert larger is not None
    a, b = replace(a, max_rows=1, max_pending_chunks=1), replace(b, max_rows=1, max_pending_chunks=2)
    policies = {a.domain_id: a, b.domain_id: b}
    overhead = chunk_snapshot_overhead(graph, stages, chunk_policies=policies, **args)
    assert overhead is not None
    assert overhead.memory.additional_bytes < larger.memory.additional_bytes
    assert set(overhead.domains) == set(policies)
    assert set(overhead.whole_units) == {stage.stage_id for stage in plans[2].stages}
    assert set(dict(overhead.stage_capture_memory)) == set(windows)
    assert overhead.material_bytes == sum(value.material_bytes for value in overhead.domains.values())
    assert overhead.local_bytes > sum(value.local_bytes for value in overhead.domains.values())
    # A second domain changes the common context, but does not enlarge the
    # first domain's source permission, body, storage or independent W.
    changed = replace(b, max_pending_chunks=1)
    smaller = chunk_snapshot_overhead(graph, stages,
        chunk_policies={a.domain_id: a, b.domain_id: changed}, **args)
    assert smaller is not None and smaller.memory.capture_bytes < overhead.memory.capture_bytes
    for name in ('input_bytes', 'chunk_resident_bytes', 'chunk_spill_bytes', 'material_bytes'):
        assert getattr(smaller.domains[a.domain_id], name) == getattr(overhead.domains[a.domain_id], name)
    assert chunk_snapshot_overhead(graph, stages, chunk_policies=policies,
        **dict(args, bounds=replace(args['bounds'], max_spill_bytes=4096))) is None
    assert chunk_snapshot_overhead(graph, stages, chunk_policies=policies,
        **dict(args, bounds=replace(args['bounds'], max_state_bytes=overhead.local_bytes-1))) is None
    assert chunk_snapshot_overhead(graph, stages, chunk_policies=policies,
        **dict(args, sources=args['sources'][:-1])) is None
    one = dict(exchanges=plans[0].exchanges, sources=plans[0].sources, splits=plans[0].splits,
        policy=plans[0].policy, bounds=plans[0].bounds)
    for query in (checkpoint_work_windows, work_snapshot_bounds, chunk_snapshot_overhead):
        assert query(graphs[0], plans[0].stages, chunk_policy=a, **one) == query(
            graphs[0], plans[0].stages, chunk_policies={a.domain_id: a}, **one)
