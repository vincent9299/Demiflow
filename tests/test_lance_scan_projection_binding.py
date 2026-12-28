"""Sealed Lance scan projection keeps original positions, errors and consumers."""
import json
from dataclasses import replace

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.execution.compiler_support.dataflow_native import fixed_scan_projection
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import fixed_row_upper, row_upper
from demiflow.execution.contracts.record_schema import KEY, decode
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.execution.seal.sealed_plans import load_execution_plan
from demiflow.lance import read
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_file_sources import limits


def test_fixed_row_proof_uses_original_codec_including_escaped_names_and_nulls():
    from demiflow.execution.contracts.record_codec import _encode_payload
    batch = pa.record_batch([
        pa.array([-(2**63), None]), pa.array([2**64 - 1, None], type=pa.uint64()),
        pa.array([False, None]), pa.array([b'abc', None], type=pa.binary(3)),
    ], names=['q"\n', '主键', 'flag', 'body'])
    bound = fixed_row_upper(batch.schema)
    for i, row in enumerate(batch.to_pylist()):
        assert len(_encode_payload(row, max_bytes=65536)) <= row_upper(batch, i) <= bound
    assert fixed_row_upper(batch.schema.with_metadata({b'custom': b'format'})) is None
    assert fixed_row_upper(pa.schema([pa.field('a', pa.int32(), metadata={b'custom': b'format'})])) is None
    for kind in (pa.float64(), pa.string(), pa.binary(), pa.list_(pa.int32()), pa.timestamp('us')):
        assert fixed_row_upper(pa.schema([('a', kind)])) is None


def test_scan_proof_requires_original_version_shape_columns_and_budgets(tmp_path):
    from demiflow.data.sources import LanceSource
    from demiflow.lance.model import LanceScanSpec
    from test_module_05_native_followthrough import fixture

    src = lance.write_dataset(pa.table({'id': [1], 'other': [2]}), tmp_path / 'source')
    query = LanceScanSpec(src.uri, version=1)
    snapshot, _, services = fixture(LanceSource(query))
    bounds = services.bounds
    assert fixed_scan_projection(snapshot, ['id'], bounds=bounds) == ['id']
    for names in ([], ['id', 'id'], ['id', 'other'], ['absent']):
        assert fixed_scan_projection(snapshot, names, bounds=bounds) is None
    for change in (dict(max_nodes=64), dict(max_control_bytes=1024), dict(max_state_bytes=256)):
        assert fixed_scan_projection(snapshot, ['id'], bounds=replace(bounds, **change)) is None
    for change in (dict(version=None), dict(filter='other > 1'), dict(limit=1),
                   dict(columns=('id', 'other')), dict(projection={'id': 'id', 'other': 'other + 1'})):
        altered, _, _ = fixture(LanceSource(replace(query, **change)))
        assert fixed_scan_projection(altered, ['id'], bounds=bounds) is None


def observe_scans(monkeypatch):
    batches = []
    original = read._iter_scan

    def observed(query, **options):
        for batch in original(query, **options):
            batches.append((query.version, batch.schema.names, batch.nbytes))
            yield batch

    monkeypatch.setattr(read, '_iter_scan', observed)
    return batches


def test_narrow_scan_retains_original_snapshot_and_select_order(tmp_path, monkeypatch, operator_store_capability):
    table = pa.table({'id': range(32), 'unused': pa.array([b'x' * 1024] * 32, type=pa.binary(1024)),
                      'keep': [None, False, True, False] * 8})
    src = lance.write_dataset(table, tmp_path / 'source')
    scans = observe_scans(monkeypatch)
    config = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    with RunContext.start(tmp_path / 'run', limits=limits(), execution=config) as run:
        rows = list(data.read_lance(src.uri, version=1).select_columns(['keep', 'id']).iter_rows())
        plan = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')
    assert rows == table.select(['keep', 'id']).to_pylist()
    assert all(list(row) == ['keep', 'id'] for row in rows)
    assert scans and all(version == 1 and names == ['id', 'keep'] for version, names, _ in scans)
    assert sum(size for _, _, size in scans) < table.nbytes // 50
    physical = plan['physical']
    snapshot, = physical.sources
    assert not snapshot.immutable_identity['query']['columns']
    assert decode(snapshot.immutable_identity[KEY], bounds=physical.bounds).equals(table.schema)
    assert [n.kernel.kind for n in plan['graph'].nodes] == ['lance', 'SelectColumnsOp', 'iter_rows']


@pytest.mark.parametrize('legacy', [False, True])
@pytest.mark.parametrize('method', ['select', 'drop'])
def test_narrow_scan_cold_resume_uses_original_binding(tmp_path, monkeypatch, operator_store_capability, legacy, method):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.planning import dataflow_relational_regions

    table = pa.table({'key': range(64), 'aux': range(64)})
    src = lance.write_dataset(table, tmp_path / 'source')
    config = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    pump = DataflowExecution._pump_once

    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            for head, in db.execute('SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL'):
                cursor = json.loads(head)['source_cursor']
                if cursor and 0 < cursor['next_sequence'] < len(table):
                    raise RuntimeError('interrupt after confirmed Lance rows')
        return result

    def pipeline():
        ds = data.read_lance(src.uri, version=1, batch_size=4)
        projected = ds.drop_columns(['aux']) if method == 'drop' else ds.select_columns(['key'])
        return projected.take_all(max_rows=64, max_bytes=65536)

    scans = observe_scans(monkeypatch)
    expected = ['key', 'aux'] if legacy else ['key']
    with monkeypatch.context() as patch:
        if legacy:
            patch.setattr(dataflow_relational_regions, 'source_read_bindings', lambda *a, **k: {})
        patch.setattr(DataflowExecution, '_pump_once', interrupt)
        with pytest.raises(RuntimeError, match='interrupt after confirmed Lance rows'):
            with RunContext.start(tmp_path / 'run', limits=limits(), execution=config) as run:
                ref = run.ref
                pipeline()
    assert scans and all(names == expected for _, names, _ in scans)
    scans.clear()
    lance.write_dataset(pa.table({'key': [111], 'aux': [112]}), src.uri, mode='overwrite')
    def forbidden(*args, **kwargs):
        pytest.fail('A sealed scan cannot recompute its projection during recovery')
    monkeypatch.setattr(dataflow_relational_regions, 'source_read_bindings', forbidden)
    with RunContext.resume(ref, execution=config):
        assert pipeline() == table.select(['key']).to_pylist()
    assert scans and all(version == 1 and names == expected for version, names, _ in scans)


def test_shared_source_callback_retains_full_input(tmp_path, monkeypatch, operator_store_capability):
    src = lance.write_dataset(pa.table({'id': [1, 2], 'other': [3, 4]}), tmp_path / 'source')
    scans = observe_scans(monkeypatch)
    config = ExecutionConfig(workers=3, partitions=1, worker_mode='thread')
    with RunContext.start(tmp_path / 'run', limits=limits(), execution=config):
        source = data.read_lance(src.uri, version=1)
        rows = list(source.select_columns(['id']).union(source.map(lambda row: {'id': row['other']})).iter_rows())
    assert sorted(row['id'] for row in rows) == [1, 2, 3, 4]
    assert scans and all(names == ['id', 'other'] for _, names, _ in scans)


def test_exclusion_keeps_its_original_key_only_binding(tmp_path):
    from types import SimpleNamespace
    from compile_contract_corpus import Context, lower_case
    from demiflow.execution.sources.snapshots import snapshot_source
    from demiflow.planning.dataflow_relational_regions import source_read_bindings
    from test_runtime_v3_s import FakeStore, source_policy

    compiled, bounds, _, _ = lower_case('exclude_keys', Context(tmp_path))
    graph = compiled.graph
    snapshots = [snapshot_source(d.source_spec, action=SimpleNamespace(action_id=graph.action_id),
                     source_id=d.occurrence_id, store=FakeStore(), bounds=bounds, policy=source_policy())
                 for d in compiled.declarations if d.source_spec is not None]
    right, = [s for s in snapshots if s.immutable_identity['position_schema'] == 'lance-scan-v1']
    assert source_read_bindings(graph, snapshots, bounds=bounds) == {right.source_id: {'read_columns': ['k']}}


@pytest.mark.parametrize('variable', [False, True])
def test_unused_oversized_column_still_fails(tmp_path, variable, operator_store_capability):
    binary = pa.binary() if variable else pa.binary(4096)
    table = pa.table({'key': [1], 'unused': pa.array([b'x' * 4096], type=binary)})
    src = lance.write_dataset(table, tmp_path / 'source')
    config = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED|byte budget|max_row_bytes'):
        with RunContext.start(tmp_path / 'run', limits=limits(), execution=config):
            list(data.read_lance(src.uri, version=1).select_columns(['key']).iter_rows())


def test_direct_scan_projection_survives_multiple_transforms(tmp_path, monkeypatch, operator_store_capability):
    from dataset_run_fixture import identity_row

    table = pa.table({'id': range(24), 'unused': pa.array([b'x' * 1024] * 24, type=pa.binary(1024))})
    src = lance.write_dataset(table, tmp_path / 'fixed')
    scans = observe_scans(monkeypatch)
    config = ExecutionConfig(workers=8, partitions=1, worker_mode='thread', memory_bytes=4 << 30)
    with RunContext.start(tmp_path / 'run', limits=limits(), execution=config):
        rows = (data.read_lance(src.uri, version=1, batch_size=4)
                .select_columns(['id']).rename_columns({'id': 'x'}).map(identity_row, concurrency=2)
                .take_all(max_rows=24, max_bytes=65536))
    assert sorted(row['x'] for row in rows) == list(range(24))
    assert scans and all(version == 1 and names == ['id'] for version, names, _ in scans)
    assert sum(size for _, _, size in scans) < table.nbytes // 50


@pytest.mark.parametrize('kind', ['drop', 'rename', 'selects', 'shuffle', 'write', 'inner', 'join_chain', 'shuffle_chain', 'collision'])
def test_structural_projection_keeps_original_keys_and_failures(
        tmp_path, monkeypatch, operator_store_capability, kind):
    left = {'id': [1, 2, 3], 'body': pa.array([b'x' * 128] * 3, type=pa.binary(128)), 'k': [4, 5, 6]}
    right = {'id': [1, 1, 2], 'extra': [4, 5, 6], 'label': [7, 8, 9]}
    if kind == 'selects':
        left['other'] = [7, 8, 9]
    if kind == 'collision':
        left['a'] = left['a_right'] = right['a'] = [1, 2, 3]
    src = lance.write_dataset(pa.table(left), tmp_path / 'left')
    if kind in ('inner', 'join_chain', 'collision'):
        other = lance.write_dataset(pa.table(right), tmp_path / 'right')
    scans = observe_scans(monkeypatch)
    config = ExecutionConfig(workers=16 if kind == 'join_chain' else 8, partitions=2,
                             memory_bytes=4 << 30, worker_mode='thread')
    from contextlib import nullcontext
    outcome = (pytest.raises(ValueError, match='join column collision')
               if kind == 'collision' else nullcontext())
    budget = dict(limits(), max_batch_bytes=524288) if kind.startswith('shuffle') else limits()
    if kind == 'join_chain':
        budget = dict(memory_bytes=4 << 30, max_control_bytes=192 << 20, max_batch_bytes=524288, max_row_bytes=8192)
    with outcome, RunContext.start(tmp_path / 'run', limits=budget, execution=config):
        x = data.read_lance(src.uri, version=1)
        if kind == 'drop':
            x = x.drop_columns(['body'])
        elif kind == 'rename':
            x = x.rename_columns(['id', 'skip', 'k']).select_columns(['k', 'id'])
        elif kind == 'selects':
            x = x.select_columns(['body', 'k', 'id']).select_columns(['k', 'id'])
        elif kind == 'join_chain':
            x = (x.join(data.read_lance(other.uri, version=1), on='id')
                 .rename_columns(['key', 'blob', 'val', 'unused', 'label'])
                 .drop_columns(['blob', 'unused', 'key']).select_columns(['label', 'val'])
                 .rename_columns({'val': 'k'}))
        elif kind == 'shuffle_chain':
            x = (x.repartition(2, shuffle=True, keys=['id']).rename_columns({'k': 'value'})
                 .drop_columns(['body']).select_columns(['value']).rename_columns(['k']))
        elif kind == 'shuffle':
            x = x.repartition(2, shuffle=True, keys=['id']).select_columns(['k'])
        elif kind == 'write':
            import pyarrow.parquet as pq
            out = tmp_path / 'output.parquet'
            x.select_columns(['id', 'k']).write_parquet(str(out), mode='create').run()
            rows = pq.read_table(out).to_pylist()
        else:
            x = x.join(data.read_lance(other.uri, version=1), on='id').select_columns(['k', 'label'])
        if kind != 'write':
            rows = x.take_all(max_rows=8, max_bytes=1 << 20)
    columns = {tuple(names) for _, names, _ in scans}
    if kind == 'collision':
        assert columns == {tuple(left), tuple(right)}
    elif kind in ('inner', 'join_chain'):
        if kind == 'join_chain':
            assert all(list(r) == ['label', 'k'] for r in rows)
        assert columns == {('id', 'k'), ('id', 'label')}
        assert sorted((r['k'], r['label']) for r in rows) == [(4, 7), (4, 8), (5, 9)]
    else:
        assert columns == {('id', 'k')}
        assert sorted(r['k'] for r in rows) == [4, 5, 6]
        if kind in ('rename', 'selects'):
            assert all(list(r) == ['k', 'id'] for r in rows)


@pytest.mark.parametrize('rename', [False, True])
def test_join_projection_must_fit_original_combined_row(tmp_path, rename):
    from demiflow.planning.dataflow_relational_regions import source_read_bindings
    from types import SimpleNamespace
    from demiflow.execution.sources.snapshots import snapshot_source
    from test_module_04_layouts import compiled
    from test_runtime_v3_s import FakeStore, source_policy

    def table(name):
        src = lance.write_dataset(pa.table({'id': [1], name: [2]}), tmp_path / name)
        return data.read_lance(src.uri, version=1)

    left, right = table('x'), table('y')
    joined = left.join(right, on='id')
    name = 'discarded_but_large' if rename else 'x'
    if rename:
        joined = joined.rename_columns({'x': name})
    graph, _, bounds, _ = compiled(joined.select_columns(['id']))
    sources = [snapshot_source(ds._source, action=SimpleNamespace(action_id=graph.action_id),
                               source_id=occ, store=FakeStore(), bounds=bounds, policy=source_policy())
               for ds, occ in zip((left, right), graph.sources)]
    merged = fixed_row_upper(pa.schema([(k, pa.int64()) for k in ('id', name, 'y')]))
    expected = {occ: {'read_columns': ['id']} for occ in graph.sources}
    if rename:
        expected[graph.nodes[-3].occurrence_id] = {'column_binding': ['id']}
    assert source_read_bindings(graph, sources, bounds=replace(bounds, max_row_bytes=merged)) == expected
    assert not source_read_bindings(graph, sources, bounds=replace(bounds, max_row_bytes=merged - 1))


def test_join_pruning_obeys_global_collection_budget_and_retires_workers(tmp_path, monkeypatch,
                                                                        operator_store_capability):
    from demiflow.execution.action_driver.dataflow import DataflowExecution

    def source(name):
        table = pa.table({'id': range(24), name: range(24), 'skip_' + name: range(24)})
        src = lance.write_dataset(table, tmp_path / name)
        return data.read_lance(src.uri, version=1)

    scans, active = observe_scans(monkeypatch), []
    start = DataflowExecution.start

    def starting(owner, *args, **kwargs):
        active.append(owner)
        return start(owner, *args, **kwargs)

    monkeypatch.setattr(DataflowExecution, 'start', starting)
    config = ExecutionConfig(workers=16, partitions=2, memory_bytes=4 << 30, worker_mode='thread')
    budget = dict(memory_bytes=4 << 30, max_control_bytes=192 << 20, max_batch_bytes=524288,
                  max_row_bytes=8192, timeout_s=60)
    with pytest.raises(DataflowError, match='effective max_bytes=128') as err, RunContext.start(
            tmp_path / 'run', execution=config, limits=budget):
        ds = (source('x').join(source('y'), on='id')
              .rename_columns({'y': 'label'}).select_columns(['x', 'label']))
        ds.take_all(max_rows=24, max_bytes=128)
    assert err.value.code == 'BUDGET_EXCEEDED'
    assert {tuple(names) for _, names, _ in scans} == {('id', 'x'), ('id', 'y')}
    assert active and all(not owner._active_worker_allocations and not owner._endpoints for owner in active)
