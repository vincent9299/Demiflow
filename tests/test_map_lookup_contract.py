"""The unified lookup keeps backend semantics and one ordinary row contract."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import sqlite3
from dataclasses import replace

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.data.plan import MapOp
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.operator_bindings.dataflow_model_factory import native_model_declaration
from demiflow.kv import SQLiteKV


def rows(dataset):
    return dataset.take_all(max_rows=100, max_bytes=1024**2)


def table(tmp_path):
    uri = str(tmp_path / 'lookup.lance')
    lance.write_dataset(pa.table({'tenant': ['a', 'b', 'a'], 'id': [1, 1, 2],
                                 'value': ['A', 'B', 'C']}), uri)
    return {'uri': uri, 'version': 1}


def test_kv_hit_null_miss_projection_and_when_preserve_rows(tmp_path):
    store = SQLiteKV(tmp_path / 'kv.sqlite', 'lookup')
    store.put_many([('one', {'value': 3, 'extra': 8}), ('null', None)])
    original = [{'key': 'one', 'row': 1}, {'key': 'absent', 'row': 2}, {'key': 'null', 'row': 3}]
    result = rows(data.from_items(original).map_lookup(store, on='key'))
    assert result == [dict(original[0], matches=[{'value': 3, 'extra': 8}]),
                      dict(original[1], matches=[]), dict(original[2], matches=[None])]
    assert rows(data.from_items(original[:1]).map_lookup(store, on='key', columns=['value'])) == [
        dict(original[0], matches=[{'value': 3}])]
    assert rows(data.from_items(original).map_lookup(store, on='key', when=lambda row: False)) == original


def test_kv_errors_are_not_misses_and_do_not_create_storage(tmp_path):
    store = SQLiteKV(tmp_path / 'missing.sqlite', 'lookup')
    with pytest.raises(sqlite3.OperationalError):
        rows(data.from_items([{'key': 'one'}]).map_lookup(store, on='key'))
    assert not (tmp_path / 'missing.sqlite').exists()
    store.put_many([('one', 'x' * 2048)])
    with pytest.raises(ValueError, match='max_value_bytes'):
        rows(data.from_items([{'key': 'one'}]).map_lookup(store, on='key', max_bytes=1024))
    with pytest.raises(ValueError, match='one original string key'):
        data.from_items([]).map_lookup(store, on=['tenant', 'key'])


def test_lance_composite_key_duplicates_miss_projection_and_fixed_version(tmp_path):
    source = table(tmp_path)
    original = [{'tenant': 'a', 'id': 1}, {'tenant': 'b', 'id': 1},
                {'tenant': 'a', 'id': 1}, {'tenant': 'missing', 'id': 1}]
    planned = data.from_items(original).map_lookup(source, on=['tenant', 'id'], columns=['value'],
                                                   concurrency=2, queue_depth=2)
    assert type(planned._plan.operations[-1]) is MapOp
    result = rows(planned)
    assert sorted((r['tenant'], r['id'], str(r['matches'])) for r in result) == sorted([
        ('a', 1, "[{'value': 'A'}]"), ('b', 1, "[{'value': 'B'}]"),
        ('a', 1, "[{'value': 'A'}]"), ('missing', 1, '[]')])
    lance.write_dataset(pa.table({'tenant': ['a'], 'id': [1], 'value': ['new']}),
                        source['uri'], mode='overwrite')
    assert rows(data.from_items(original[:1]).map_lookup(source, on=['tenant', 'id'],
                                                        columns=['value']))[0]['matches'] == [{'value': 'A'}]


def test_lance_ambiguous_result_and_output_collision_are_errors(tmp_path):
    source = table(tmp_path)
    with pytest.raises(ValueError, match='match/byte bound'):
        rows(data.from_items([{'id': 1}]).map_lookup(source, on='id', columns=['value']))
    with pytest.raises(ValueError, match='overwrite'):
        rows(data.from_items([{'id': 2, 'matches': ['original']}]).map_lookup(source, on='id'))


def test_declaration_is_passive_and_rejects_uncontrolled_policy(tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError('declaration opened a table')
    monkeypatch.setattr(lance, 'dataset', forbidden)
    planned = data.from_items([]).map_lookup({'uri': str(tmp_path / 'absent'), 'version': 1},
        on=['tenant', 'id'], when=lambda row: True)
    native = native_model_declaration(planned._plan.operations[-1])
    assert native.constructor_kwargs['on'] == ['tenant', 'id']
    assert not tmp_path.joinpath('absent').exists()
    with pytest.raises(DataflowError, match='internal request attempts'):
        data.from_items([]).map_lookup({'uri': 'absent', 'version': 1}, on='id', request_policy='shared')
    with pytest.raises((ValueError, TypeError)):
        data.from_items([]).map_lookup({'uri': 'absent', 'version': 1}, on='id', request_policy={})
    assert not hasattr(data.Dataset, 'lookup')
    assert not hasattr(data.Dataset, 'lookup_lance')


def test_static_composite_key_proof_preserves_nullable_and_type_rejections():
    from demiflow.lance.flow_contract import analyze_lookup
    from demiflow.operators.lookup_contract import normalize_lookup
    from demiflow.data.flow_contract import field, scalar
    fields = {'tenant': field(scalar('str')), 'id': field(scalar('int'))}
    target = {**fields, 'value': field(scalar('str'))}
    args = normalize_lookup(dict(source={'uri': '/absent', 'version': 1}, on=['tenant', 'id'],
        output='matches', columns=['value'], max_matches=1, max_bytes=1024))
    result = analyze_lookup(args, inputs=[fields], callables={}, resources={'source': {'fields': target}})
    assert result['cardinality'] == 'one' and result['fields']['matches']['type']['kind'] == 'list'
    for invalid in (field(scalar('str')), field(scalar('int', nullable=True))):
        with pytest.raises(ValueError, match='scalar keys'):
            analyze_lookup(args, inputs=[{**fields, 'id': invalid}], callables={}, resources={'source': {'fields': target}})


class AlternatingPredicate:
    def __init__(self, restored):
        self.restored, self.count = str(restored), 0

    def __call__(self, row):
        import time
        time.sleep(.04)
        self.count += 1
        return self.count % 2 == 0

    def snapshot_state(self):
        return {'count': self.count}

    def restore_state(self, value):
        import json
        self.count = value['count']
        with open(self.restored, 'a') as stream:
            stream.write(json.dumps(value) + '\n')


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_lance_when_restores_original_nonfinal_state_and_confirmed_prefix(tmp_path, monkeypatch, worker_mode):
    import json
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.pipeline.run_context import RunContext
    source, saved = table(tmp_path), []
    commit = DataflowCheckpointCoordinator.commit
    def interrupted(coordinator, *args, **kwargs):
        image = commit(coordinator, *args, **kwargs)
        if saved or image.cut.final:
            return image
        for contribution in image.contributions:
            for ref in contribution.operator_states.values():
                if ref.media_type != 'application/x-demiflow-kernel-image-v3':
                    continue
                raw = b''.join(coordinator._store.read(ref, max_bytes=ref.size_bytes))
                state = state_codec.loads(raw, max_bytes=ref.size_bytes).get('state', {})
                value = state.get('value', {})
                if value.get('schema') == 'demiflow.lookup_predicate_state.v1':
                    count = value['value']['count']
                    if 0 < count < 8:
                        saved.append(count)
                        raise RuntimeError('confirmed-lookup-when-crash')
        return image
    def dataset():
        return data.from_items([{'tenant': 'a', 'id': 2, 'row': n} for n in range(8)]).map_lookup(
            source, on=['tenant', 'id'], columns=['value'], when=AlternatingPredicate(tmp_path / 'restores'))
    with pytest.raises(RuntimeError, match='confirmed-lookup-when-crash'):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 1,
                'checkpoint_interval_ms': 1, 'max_row_bytes': 65536, 'max_batch_bytes': 131072}) as run:
            with _local_execution(worker_mode=worker_mode), monkeypatch.context() as patch:
                patch.setattr(DataflowCheckpointCoordinator, 'commit', interrupted)
                dataset().materialize()
    assert len(saved) == 1
    with RunContext.resume(run.ref), _local_execution(worker_mode=worker_mode):
        result = dataset().materialize().take_all(max_rows=8, max_bytes=1024**2)
    assert [row['row'] for row in result if 'matches' in row] == [1, 3, 5, 7]
    assert all(row['matches'] == [{'value': 'C'}] for row in result if 'matches' in row)
    restored = [json.loads(line) for line in (tmp_path / 'restores').read_text().splitlines()]
    assert restored == [{'count': saved[0]}]
