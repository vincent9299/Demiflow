"""Physical co-location preserves the original row graph and independent owners."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning import dataflow_place as place
from demiflow.planning.dataflow_fusion import group_local_stages, local_chain
from test_module_04_layouts import compiled, dataset
from test_runtime_v3_default_suffix_fusion import HOSTS


def fields():
    return dataset().select_columns(['k', 'v']).drop_columns(['v']).select_columns(['k'])


@pytest.mark.parametrize('width', [1, 2, 4])
def test_field_chain_preserves_every_partition_and_workspace(width):
    graph, _, _, stages = compiled(fields(), default_partitions=width, max_replicas=8)
    chain = local_chain(replace(graph, edges=graph.edges[::-1]), None)
    assert chain == tuple(n.occurrence_id for n in graph.nodes if n.kind == 'transform')
    source, group, sink = group_local_stages(graph, stages, (chain,), hosts=HOSTS, source_domains=None)
    assert (source, sink) == (stages[0], stages[-1])
    assert group.occurrences == chain and group.partitions == stages[1].partitions
    assert group.replica_max == group.replica_target == width
    members = stages[1:-1]
    assert group.profile.requests['cpu_millis'] == max(m.profile.requests['cpu_millis'] for m in members)
    assert group.resident_bytes == group.profile.requests['memory_bytes'] == sum(
        max(m.resident_bytes, m.profile.requests['memory_bytes']) for m in members)
    assert all(len(s.occurrences) == 1 for s in stages)


def test_no_pooling_grants_across_hosts_or_buckets():
    graph, _, _, stages = compiled(fields(), default_partitions=2, max_replicas=4)
    chain = local_chain(graph, None)
    hosts = tuple(replace(HOSTS[0], host_id=str(i),
        logical_resources={'memory_bytes': 200 << 20, 'cpu_millis': 4000}) for i in range(4))
    assert group_local_stages(graph, stages, (chain,), hosts=hosts, source_domains=None) is None
    assert group_local_stages(graph, stages, (chain,), hosts=HOSTS, source_domains={chain[1]: 'private'}) is None
    middle = stages[2]
    for incompatible in (replace(middle, partitions=middle.partitions[:1], replica_target=1),
                         replace(middle, profile=replace(middle.profile, limits=middle.profile.requests))):
        assert group_local_stages(graph, (*stages[:2], incompatible, *stages[3:]), (chain,),
                                  hosts=HOSTS, source_domains=None) is None


def test_field_chain_refuses_order_distribution_and_instance_boundaries():
    graph, _, _, _ = compiled(fields())
    member = graph.nodes[2]
    for key in ('ordered_output', 'fixed_worker_min_bytes', 'concurrency_group', 'hash', 'shared_actor'):
        config = thaw_json(member.kernel.configuration)
        if key == 'hash':
            config['execution_contract']['input_distribution']['main'].update(
                kind='hash', keys=['k'], key_encoding_version='v1', partition_function='hash')
        else:
            config[key] = True
        changed = replace(member, kernel=replace(member.kernel, configuration=config))
        assert not local_chain(replace(graph, nodes=(*graph.nodes[:2], changed, *graph.nodes[3:])), None)
    source = fields()
    for other in (fields().limit(1), fields().map(lambda row: row, concurrency=2),
                  source.join(source, on='k')):
        assert not local_chain(compiled(other)[0], None)


def test_process_field_chain_keeps_logical_streams_and_checkpoint_heads(tmp_path, monkeypatch):
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    original, attempts = place._compile_whole_physical, []

    def observed(*args, **kwargs):
        attempts.append(kwargs.get('_local_groups'))
        return original(*args, **kwargs)

    monkeypatch.setattr(place, '_compile_whole_physical', observed)
    config = ExecutionConfig(workers=10, partitions=2, worker_mode='process', memory_bytes=2 << 30)
    with RunContext.start(tmp_path / 'run', execution=config, limits={'memory_bytes': 2 << 30}) as run:
        rows = (data.range(31).select_columns(['id']).rename_columns({'id': 'x'}).select_columns(['x'])
                .take_all(max_rows=31, max_bytes=1 << 20))
        assert sorted(row['x'] for row in rows) == list(range(31))
        p = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        assert attempts == [(p.stages[1].occurrences,)]
        assert [(len(s.partitions), len(s.occurrences)) for s in p.stages] == [(2, 1), (2, 3), (1, 1)]
        assert len(p.exchanges) == 4 and all(e.mode == 'memory_incremental' for e in p.exchanges)
        internal = [e for e in p.exchanges if e.producer_partitions == e.consumer_partitions]
        assert len(internal) == 2 and all(e.routing == 'forward' for e in internal)
        assert len(p.operator_checkpoint['units']) == 5
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*), count(head) FROM runtime_operator_checkpoints').fetchone() == (9, 9)


@pytest.mark.parametrize('code', ['RESOURCE_INFEASIBLE', 'UNSUPPORTED_CAPABILITY', 'FENCED'])
def test_only_optional_capacity_failures_retry_original_selection(tmp_path, monkeypatch, code):
    from demiflow.planning import dataflow_control
    old, attempts = dataflow_control.seal_execution_proofs, []

    def refuse(graph, p, **kwargs):
        attempts.append((kwargs.get('full_width'), len(p.stages)))
        if kwargs.get('full_width'):
            raise DataflowError(code, 'cannot prove this grouping',
                context={'resource_scope': 'operator_checkpoint_layout'})
        return old(graph, p, **kwargs)

    monkeypatch.setattr(dataflow_control, 'seal_execution_proofs', refuse)
    config = ExecutionConfig(workers=8, partitions=1, memory_bytes=2 << 30, worker_mode='thread')
    def execute():
        with RunContext.start(tmp_path / 'run', execution=config, limits={'memory_bytes': 2 << 30}):
            return data.range(1).select_columns(['id']).select_columns(['id']).take_all(
                max_rows=1, max_bytes=1 << 20)

    if code == 'FENCED':
        with pytest.raises(DataflowError, match='cannot prove this grouping'):
            execute()
        assert attempts == [(True, 3)]
    else:
        assert execute() == [{'id': 0}]
        assert attempts == [(True, 3), (False, 4)]


def test_run_with_many_deliveries_preserves_control_admission(tmp_path, monkeypatch):
    """A smaller row must not opt run into a larger delivery frontier."""
    from demiflow.execution.action_driver.dataflow import DataflowExecution

    class Planned(Exception):
        pass

    def inspect(owner):
        p = owner._physical
        assert [len(s.occurrences) for s in p.stages] == [1, 3, 1]
        assert len(p.stages[1].partitions) == 2
        for unit in p.operator_checkpoint['units'].values():
            limits = unit['limits']
            assert 0 < limits['row_payload_bytes'] < 65536
            assert limits['format_capacity_bytes'] > 0
        raise Planned()

    monkeypatch.setattr(DataflowExecution, 'start', inspect)
    config = ExecutionConfig(workers=10, partitions=2, memory_bytes=2 << 30, worker_mode='process')
    limits = {'memory_bytes': 2 << 30, 'max_row_bytes': 65536, 'max_batch_bytes': 524288}
    with pytest.raises(Planned), RunContext.start(tmp_path / 'run', execution=config, limits=limits):
        data.range(2048).select_columns(['id']).rename_columns({'id': 'x'}).select_columns(['x']).run()


def plus_one(row):
    return {'id': row['id'] + 1}


def even(row):
    return row['id'] % 2 == 0


@pytest.mark.parametrize(('kind', 'mode'), [
    ('filter', 'process'), ('filters', 'process'), ('maps', 'process'), ('maps', 'thread'),
    ('pair', 'process'), ('segment', 'process')])
def test_single_stream_callbacks_resume_after_partial_progress(tmp_path, monkeypatch, kind, mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.hosts.capacity import local_capacity_domain
    from test_host_domain_proofs import declaration

    def pipeline():
        ds = data.range(17)
        if kind == 'filters':
            return ds.filter(even).select_columns(['id']).filter(even)
        if kind == 'filter':
            return ds.select_columns(['id']).filter(even).select_columns(['id'])
        if kind == 'pair':
            return ds.map(plus_one).map(plus_one)
        chain = ds.map(plus_one).filter(even).map(plus_one)
        return chain.select_columns(['id']) if kind == 'segment' else chain

    pump = dataflow.DataflowExecution._pump_once
    plans = []

    def interrupt(owner, **kw):
        result = pump(owner, **kw)
        with owner._action.context.journal._connection() as db:
            saved = db.execute("SELECT 1 FROM runtime_operator_checkpoints WHERE "
                "head IS NOT NULL AND json_extract(head,'$.source_cursor.next_sequence') >= 2 LIMIT 1").fetchone()
        if saved and not plans:
            plans.append(owner._physical)
            raise RuntimeError('stop mid-stream')
        return result

    def forbidden(*args, **kwargs):
        raise AssertionError('unexpected recompile or global checkpoint')

    config = ExecutionConfig(workers=6, partitions=1, worker_mode=mode, memory_bytes=2 << 30)
    limits = {'memory_bytes': 2 << 30, 'max_row_bytes': 65536, 'max_batch_bytes': 524288,
              'checkpoint_unconfirmed_rows': 2}
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=declaration(tmp_path)):
        with monkeypatch.context() as fault:
            fault.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
            with pytest.raises(RuntimeError, match='stop mid-stream'):
                with RunContext.start(tmp_path / 'run', execution=config, limits=limits) as run:
                    ref = run.ref
                    pipeline().take_all(max_rows=17, max_bytes=1 << 20)
        plan, = plans
        # Thread mode already co-locates the complete asynchronous suffix.
        shape = [1, 4] if mode == 'thread' else [1, 3, 1]
        if kind == 'pair':
            shape = [1, 2, 1]
        if kind == 'segment':
            shape = [1, 4, 1]
        assert [len(s.occurrences) for s in plan.stages] == shape
        assert len(plan.operator_checkpoint['units']) == sum(shape)
        if mode == 'process':
            cpu = {'filter': 1000, 'filters': 1000, 'pair': 2000, 'segment': 4000}.get(kind, 3000)
            assert plan.stages[1].profile.requests['cpu_millis'] == cpu
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
        with RunContext.resume(ref, execution=config):
            rows = pipeline().take_all(max_rows=17, max_bytes=1 << 20)
        expected = {'filter': range(0, 17, 2), 'filters': range(0, 17, 2), 'pair': range(2, 19)}.get(kind, range(3, 19, 2))
        assert rows == [{'id': i} for i in expected]
