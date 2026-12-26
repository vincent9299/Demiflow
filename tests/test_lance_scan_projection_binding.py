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
def test_narrow_scan_cold_resume_uses_original_binding(tmp_path, monkeypatch, operator_store_capability, legacy):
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
        return data.read_lance(src.uri, version=1, batch_size=4).select_columns(['key']).take_all(
            max_rows=64, max_bytes=65536)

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
