"""Physical placement never absorbs a whole-file commit or changes a task owner."""
from dataclasses import replace

import pytest

from dataset_run_fixture import identity_row
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.contracts.dataflow import thaw_json
from test_local_segments import config, layout, LIMITS, project, segments
from test_operator_checkpoint_execution import operator_store_capability


def written(path, kind, *, pair=True):
    first = data.from_items([{'id': 1}]).map(identity_row)
    ds = project(first.map(identity_row) if pair else first)
    if kind == 'lance':
        return ds.write_lance(str(path), mode='create')
    if kind == 'csv':
        return ds.write_csv(str(path))
    return ds.write_parquet(str(path))


@pytest.mark.parametrize('kind', ['parquet', 'lance', 'csv'])
def test_write_stays_finite_and_only_ordinary_whole_targets_extend_the_prefix(tmp_path, kind):
    graph, plan = layout(written(tmp_path / 'out', kind), 2)
    writer = graph.nodes[-2]
    assert writer.kernel.kind == 'WriteOp'
    groups = segments(graph, plan)
    assert all(writer.occurrence_id not in group for group in groups)
    maps = tuple(n.occurrence_id for n in graph.nodes[1:3])
    assert (maps in groups) == (kind != 'csv')
    for change in (dict(commit_scope='batch'), dict(write_selection=True), dict(mode='merge'),
                   dict(output_ref='extra'), dict(request_policy='independent')):
        config = dict(thaw_json(writer.kernel.configuration), **change)
        changed = replace(writer, kernel=replace(writer.kernel, configuration=config))
        other = replace(graph, nodes=(*graph.nodes[:-2], changed, graph.nodes[-1]))
        assert maps not in segments(other, plan)


def test_writer_cannot_make_an_independent_callback_mergeable(tmp_path):
    ds = (data.from_items([{'id': 1}]).map(identity_row, concurrency=2)
          .map(identity_row).write_parquet(str(tmp_path / 'out')))
    assert not segments(*layout(ds))


@pytest.mark.parametrize('fields', [project, lambda ds: ds.select_columns(['id']), lambda ds: ds.drop_columns(['aux'])])
def test_split_count_is_not_worker_width(tmp_path, monkeypatch, fields):
    import lance
    import pyarrow as pa
    from demiflow.execution.action_driver.dataflow import DataflowExecution

    src = lance.write_dataset(pa.table({'id': range(8), 'aux': range(8)}), tmp_path / 'input')
    plans = []

    class Planned(Exception):
        pass

    def plan(owner):
        plans.append(owner._physical)
        raise Planned()

    monkeypatch.setattr(DataflowExecution, 'start', plan)
    for parts, terminal, memory in ((1, 'run', 4096), (1, 'take_all', 4096),
                                    (1, 'run', 256), (2, 'run', 4096)):
        if parts == 2:
            src = lance.write_dataset(pa.table({'id': range(8), 'aux': range(8)}), tmp_path / 'multi',
                                      max_rows_per_file=4, max_rows_per_group=4)
        cfg = replace(config(), memory_bytes=memory << 20)
        with pytest.raises(Planned), RunContext.start(tmp_path / f'{parts}-{terminal}-{memory}',
                                                       execution=cfg, limits={'memory_bytes': memory << 20}):
            x = fields(data.read_lance(src.uri, version=1))
            if terminal == 'run':
                x.run()
            else:
                x.take_all(max_rows=8, max_bytes=1 << 20)
    one, visible, tight, two = plans
    assert [len(stage.partitions) for stage in one.stages] == [1, 1, 1]
    assert all(e.routing == 'forward' and e.mode == 'memory_incremental' for e in one.exchanges)
    assert len(one.operator_checkpoint['units']) == (4 if fields is project else 3)
    assert len(visible.stages[1].partitions) == 2
    assert len(tight.stages[1].partitions) == 2
    assert len(two.splits) == 2 and len(two.stages[1].partitions) == 2


def test_filter_group_needs_the_original_complete_task():
    def even(row):
        return row['id'] % 2 == 0
    ds = data.from_items([{'id': 0}]).filter(even).select_columns(['id']).filter(even)
    graph, plan = layout(ds)
    from demiflow.planning.dataflow_fusion import local_chain
    assert local_chain(graph, None) == tuple(n.occurrence_id for n in graph.nodes[1:-1])
    assert not segments(*layout(ds, 2))
    last = graph.nodes[-2]
    for update in (dict(task_origin=True), dict(task_batch_rows=last.kernel.configuration['task_batch_rows'] + 1)):
        c = dict(thaw_json(last.kernel.configuration), **update)
        bad = replace(last, kernel=replace(last.kernel, configuration=c))
        changed = replace(graph, nodes=(*graph.nodes[:-2], bad, graph.nodes[-1]))
        assert not local_chain(changed, None)
        assert not segments(changed, plan)


@pytest.mark.parametrize('kind', ['parquet', 'lance'])
@pytest.mark.parametrize('pair', [False, True])
def test_public_resume_after_fused_prefix_keeps_the_original_commit(
        tmp_path, monkeypatch, operator_store_capability, kind, pair):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint import commit
    from demiflow.execution.journal.run_journal import RunJournal
    from test_professional_write_api import persisted

    directory, target = tmp_path / 'run', tmp_path / ('out.' + kind)
    calls = []
    def flow():
        first = data.from_items([{'id': i, 'aux': i} for i in range(7)]).map(identity_row)
        ds = project(first.map(identity_row) if pair else first)
        return getattr(ds, 'write_' + kind)(str(target), mode='create')

    def interrupt(point, commit_id):
        if point == 'after_sink_commit_before_receipt':
            fact = RunJournal(directory).execution_commit(commit_id)
            if fact is not None and fact['action_id'] != 'action-1':
                calls.append(commit_id)
                raise RuntimeError('lost output receipt')

    original = dataflow.compile_physical_dataflow
    def inspect(*args, **kwargs):
        plan = original(*args, **kwargs)
        assert [len(s.occurrences) for s in plan.stages] == [1, 2, 2 if pair else 1, 1, 1]
        assert sum(e.routing == 'rebalance' for e in plan.exchanges) == 3
        assert len(plan.operator_checkpoint['units']) == (7 if pair else 6)
        return plan

    with monkeypatch.context() as patch:
        patch.setattr(dataflow, 'compile_physical_dataflow', inspect)
        patch.setattr(commit, 'fault_point', interrupt)
        with pytest.raises(RuntimeError, match='lost output receipt'):
            with RunContext.start(directory, limits=LIMITS, execution=config()) as run:
                reference = run.ref
                flow().run()
    assert len(calls) == 1
    before = persisted(kind, target)
    assert sorted(r['k'] for r in before) == list(range(7))

    def forbidden(*args, **kwargs):
        pytest.fail('A published write cannot recompile or republish')

    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.execution.outputs.file_sink import FileSink
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(LanceSink if kind == 'lance' else FileSink, 'commit', forbidden)
    result = flow().run(resume=reference)
    receipt, = result.write_receipts.values()
    assert receipt['commit_id'] == calls[0]
    assert persisted(kind, target) == before


def test_arrow_projection_keeps_tail_batch_members(tmp_path, operator_store_capability):

    def sliced(batch):
        return batch.slice(1)

    with RunContext.start(tmp_path / 'run', execution=config(1), limits=LIMITS):
        ds = data.range(10).map_batches(sliced, batch_size=4, batch_format='pyarrow')
        rows = project(ds).take_all(max_rows=10, max_bytes=65536)
    assert rows == [{'k': i} for i in (1, 2, 3, 5, 6, 7, 9)]


def test_two_explicit_shuffles_retain_both_operations():
    ds = (data.from_items([{'id': 1, 'k': 2}])
          .repartition(2, shuffle=True, keys=['id']).repartition(2, shuffle=True, keys=['id']))
    graph, plan = layout(ds, 2)
    assert [n.kernel.kind for n in graph.nodes[1:-1]] == ['RepartitionOp'] * 2
    middle, = [e for e in graph.edges if e.producer == graph.nodes[1].occurrence_id]
    edge, = [e for e in plan.exchanges if e.edge_id == middle.edge_id]
    assert edge.routing == 'forward' and not segments(graph, plan)


def test_left_projection_recovers_partial_results_with_both_input_ports(
        tmp_path, monkeypatch, operator_store_capability):
    import json
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.worker import operator_plan

    def read():
        left = data.from_items([{'id': i, 'a': i} for i in range(16)])
        right = data.from_items([{'id': i % 4, 'b': i} for i in range(12)])
        return project(left.join(right, on='id', how='left')).take_all(max_rows=32, max_bytes=1 << 20)

    original_limits = operator_plan.operator_checkpoint_limits
    def small_window(*args, **kwargs):
        return original_limits(*args, **dict(kwargs, output_rows=4))

    pump = dataflow.DataflowExecution._pump_once
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        occurrence, = [n.occurrence_id for n in owner._graph.nodes if n.kernel.kind == 'join']
        stage, = [s for s in owner._physical.stages if occurrence in s.occurrences]
        assert len(stage.occurrences) == 3
        with owner._action.context.journal._connection() as db:
            for raw, in db.execute('SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL'):
                head = json.loads(raw)
                if head['candidate']['unit']['occurrence_id'] != occurrence:
                    continue
                emitted = sum(b - a for out in head['outputs'] for a, b in out['coverage'])
                if head['completion'] is None and 0 < emitted < 24:
                    assert {item['input_port'] for item in head['inputs']} == {'left', 'right'}
                    raise RuntimeError('partial left output')
        return result

    cfg = config(2)
    monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', small_window)
    with monkeypatch.context() as patch:
        patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
        with pytest.raises(RuntimeError, match='partial left output'):
            with RunContext.start(tmp_path / 'run', limits=dict(LIMITS, checkpoint_unconfirmed_rows=2,
                                                               timeout_s=100), execution=cfg) as run:
                ref = run.ref
                read()
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', lambda *a, **k: pytest.fail('recompiled'))
    with RunContext.resume(ref, execution=cfg):
        assert sorted(row['k'] for row in read()) == sorted([*range(16), *range(4), *range(4)])


def test_shift_preserves_bucket_rank_and_rejects_changed_routes(tmp_path):
    from demiflow.planning.dataflow_fusion import _bucket_order, _write_projection_shift
    from demiflow.planning.dataflow_place import _partition_ids

    for width in (1, 2, 3, 12):
        order = _bucket_order(_partition_ids('a', width))
        assert order == _bucket_order(_partition_ids('other', width))
        if width == 12:
            assert order[:5] == (0, 1, 10, 11, 2)
    assert _write_projection_shift(*layout(written(tmp_path / 'pair', 'parquet'), 2)) is None
    graph, plan = layout(written(tmp_path / 'out', 'parquet', pair=False), 2)
    shift = _write_projection_shift(graph, plan)
    for edge_id, changed in ((shift.before, {'routing': 'forward'}), (shift.after, {'routing': 'rebalance'})):
        old = plan.exchanges
        plan.exchanges = tuple(replace(e, **changed) if e.edge_id == edge_id else e for e in old)
        assert _write_projection_shift(graph, plan) is None
        plan.exchanges = old
    graph, plan = layout(written(tmp_path / 'one', 'parquet', pair=False), 1)
    assert _write_projection_shift(graph, plan) is None


@pytest.mark.parametrize('kind', ['parquet', 'lance'])
def test_single_map_projection_keeps_real_writer_order(tmp_path, kind, monkeypatch, operator_store_capability):
    import lance
    import pyarrow as pa
    from demiflow.execution.action_driver import dataflow
    from test_professional_write_api import persisted

    target = tmp_path / ('out.' + kind)
    src = lance.write_dataset(pa.table({'id': range(13), 'aux': range(13)}), tmp_path / 'input')
    original = dataflow.compile_physical_dataflow
    def inspect(*args, **kwargs):
        plan = original(*args, **kwargs)
        assert [len(s.occurrences) for s in plan.stages] == [1, 2, 1, 1, 1]
        assert [len(s.partitions) for s in plan.stages] == [1, 1, 3, 1, 1]
        return plan

    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', inspect)
    with RunContext.start(tmp_path / 'run', limits=dict(LIMITS, max_scratch_bytes=16 << 30), execution=config(3)):
        ds = project(data.read_lance(src.uri, version=1).map(identity_row))
        result = getattr(ds, 'write_' + kind)(str(target), mode='create').run()
        assert result.committed_output_rows == 13
    assert persisted(kind, target) == [{'k': i} for p in range(3) for i in range(p, 13, 3)]
