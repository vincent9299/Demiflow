"""Public vector connectors declare the existing bounded per-row search."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.data.plan import MapOp, VectorSearchOp
from demiflow.lance import LanceVectorSource
from demiflow.execution.contracts.dataflow_errors import DataflowError


def table(tmp_path):
    uri = str(tmp_path / 'vectors.lance')
    lance.write_dataset(pa.table({'id': ['a', 'b'], 'vector': pa.array([[1., 0.], [0., 1.]],
                        type=pa.list_(pa.float32(), 2)), 'value': [10, 20]}), uri)
    return uri


def test_new_connector_keeps_candidate_shape_and_single_query_full_projection(tmp_path):
    source = LanceVectorSource(table(tmp_path), 'vector', version=1)
    planned = data.from_items([{'q': [1., 0.]}]).map_search_vectors(source, query='q', output='hits',
        top_k=1, concurrency=1, options={'use_index': False})
    operation = planned._plan.operations[-1]
    assert type(operation) is VectorSearchOp and isinstance(operation, MapOp)
    assert operation.search_spec['uri'] == source.uri and operation.search_spec['version'] == 1
    actual = planned.take_all(max_rows=1, max_bytes=65536)
    assert actual == [{'q': [1., 0.], 'hits': [{'id': 'a', 'vector': [1., 0.], 'value': 10, '_distance': 0.}]}]
    assert not hasattr(data.Dataset, 'search_vectors')
    assert not hasattr(data, 'vector_search_lance')
    from demiflow.data.api import DataAPI
    assert not hasattr(DataAPI, 'vector_search_lance')


def test_passive_validation_never_constructs_actor_or_opens_table(tmp_path, monkeypatch):
    from demiflow.lance import search
    from demiflow.lance.flow_contract import normalize_vector_search, vector_search_resources
    def forbidden(*args, **kwargs):
        raise AssertionError('pure declaration created a native runtime')
    monkeypatch.setattr(search.VectorSearch, '__init__', forbidden)
    monkeypatch.setattr(search, 'open_lance_dataset', forbidden)
    source = LanceVectorSource(str(tmp_path / 'absent'), 'vector', ['id'], version=3)
    args = dict(source=source, query='q', output='hits', top_k=2, options={'use_index': False})
    assert normalize_vector_search(args) == args
    assert vector_search_resources(args)[0]['value'] == {'uri': source.uri, 'version': 3}
    with pytest.raises(DataflowError, match='internal request attempts'):
        normalize_vector_search({**args, 'request_policy': 'named'})
    with pytest.raises(ValueError, match='ef'):
        normalize_vector_search({**args, 'top_k': 10, 'options': {'refine_factor': 3, 'ef': 20}})
    assert not tmp_path.joinpath('absent').exists()


def test_static_fields_preserve_candidates_and_reject_bad_query_binding():
    from demiflow.lance.flow_contract import analyze_vector_search
    from demiflow.data.flow_contract import field, scalar
    vector = {**scalar('list'), 'item': scalar('float')}
    fields = {'q': field(vector), 'marker': field(scalar('str'))}
    table_fields = {'vector': field(vector), 'id': field(scalar('str'))}
    source = LanceVectorSource('/absent', 'vector', ['id'], version=1)
    args = dict(source=source, query='q', output='hits')
    actual = analyze_vector_search(args, inputs=[fields], callables={}, resources={'source': {'fields': table_fields}})
    assert actual['cardinality'] == 'one'
    assert actual['fields']['marker'] == fields['marker']
    assert set(actual['fields']['hits']['type']['item']['fields']) == {'id', '_distance'}
    with pytest.raises(ValueError, match='numeric list'):
        analyze_vector_search(args, inputs=[{**fields, 'q': field(scalar('str'))}], callables={}, resources={'source': {'fields': table_fields}})


def test_output_collision_and_all_column_workspace_bound_fail_without_silent_loss(tmp_path):
    source = LanceVectorSource(table(tmp_path), 'vector', version=1)
    with pytest.raises(ValueError, match='overwrite'):
        data.from_items([{'q': [1., 0.], 'hits': ['original']}]).map_search_vectors(
            source, query='q', output='hits', top_k=1, concurrency=1).run()
    with pytest.raises(MemoryError, match='row containers'):
        data.from_items([{'q': [1., 0.]}]).map_search_vectors(source, query='q', output='hits',
            top_k=2, concurrency=1, options={'max_python_result_bytes': 1000}).run()


def test_native_factory_ownership_is_passive_and_rejects_borrowed_bindings(tmp_path, monkeypatch):
    from collections.abc import Mapping
    from dataclasses import replace
    from demiflow.execution.operator_bindings.dataflow_model_factory import (
        native_model_declaration, owned_operator_factory,
    )
    from demiflow.lance import search
    operation = data.from_items([]).map_search_vectors(
        LanceVectorSource(str(tmp_path / 'absent'), 'vector', ['id']),
        query='q', output='hits')._plan.operations[-1]
    factory = native_model_declaration(operation)
    def forbidden(*args, **kwargs):
        raise AssertionError('passive factory query executed user or native code')
    monkeypatch.setattr(search.VectorSearch, '__init__', forbidden)
    monkeypatch.setattr(search, 'open_lance_dataset', forbidden)
    assert owned_operator_factory(factory)
    assert not owned_operator_factory(operation.callable)
    class Unknown(Mapping):
        __getitem__ = __iter__ = __len__ = forbidden
    with pytest.raises(DataflowError, match='cold keyword'):
        owned_operator_factory(replace(factory, constructor_kwargs=Unknown()))
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with pytest.raises(RecoveryContractError, match='strict JSON'):
        owned_operator_factory(replace(factory, constructor_kwargs={
            **factory.constructor_kwargs, 'options': {'use_index': object()}}))
    assert not tmp_path.joinpath('absent').exists()


def test_native_cache_and_call_workspaces_survive_both_profile_endpoints(tmp_path):
    from demiflow.execution.compiler_support.dataflow_native import (
        collect_fixed_residency, operator_instance_resident_bytes,
    )
    from demiflow.planning.dataflow_budget import default_profile
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    def operation(cache):
        return data.from_items([]).map_search_vectors(LanceVectorSource('/absent', 'v', ['id']),
            query='q', output='hits', concurrency=2, options={
                'index_cache_size_bytes': cache, 'metadata_cache_size_bytes': 2**20})._plan.operations[-1]
    smaller, larger = operation(2**20), operation(3 * 2**20)
    assert operator_instance_resident_bytes(smaller) == 2 * 2**20
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    kernel = compile_kernel_spec(smaller, program_ref=None, bounds=bounds)
    assert kernel.configuration['instance_resident_bytes'] == 2 * 2**20
    options = smaller.search_spec['options']
    calls = 2 * (options['io_buffer_size'] + options['max_result_bytes']
        + options['max_python_result_bytes'] + 8 * options['max_query_dimensions'])
    assert collect_fixed_residency(smaller, concurrency=2) == 2 * 2**20 + calls
    for codec in (False, True):
        a = default_profile(smaller, bounds=bounds, state='adapter', codec_workspace=codec)
        b = default_profile(larger, bounds=bounds, state='adapter', codec_workspace=codec)
        assert b.requests['memory_bytes'] - a.requests['memory_bytes'] == 2 * 2**20
        assert a.requests['memory_bytes'] > collect_fixed_residency(smaller, concurrency=2)


def test_explicit_native_cache_is_not_silently_reduced_and_refuses_before_business(tmp_path, monkeypatch):
    from demiflow.lance import search
    source = LanceVectorSource(table(tmp_path), 'vector', ['id'], version=1)
    planned = data.from_items([{'q': [1., 0.]}]).map_search_vectors(source, query='q', output='hits',
        options={'index_cache_size_bytes': 512 * 2**20})
    assert planned._plan.operations[-1].search_spec['options']['index_cache_size_bytes'] == 512 * 2**20
    def forbidden(*args, **kwargs):
        raise AssertionError('infeasible query opened its source')
    monkeypatch.setattr(search, 'open_lance_dataset', forbidden)
    from demiflow.execution.contracts.dataflow_errors import DataflowRecoveryError
    with pytest.raises(DataflowRecoveryError, match='RESOURCE_INFEASIBLE'):
        planned.run()


def test_default_four_query_slots_fit_the_existing_run_budget(tmp_path):
    source = LanceVectorSource(table(tmp_path), 'vector', ['id'], version=1)
    actual = data.from_items([{'q': [1., 0.], 'id': n} for n in range(8)]).map_search_vectors(
        source, query='q', output='hits', top_k=1).take_all(max_rows=8, max_bytes=65536)
    assert sorted(row['id'] for row in actual) == list(range(8))
    assert all(row['hits'] == [{'id': 'a', '_distance': 0.}] for row in actual)


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_nonfinal_checkpoint_restores_lazy_version_after_the_table_head_moves(tmp_path, monkeypatch, worker_mode):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.pipeline.run_context import RunContext
    source, saved = LanceVectorSource(table(tmp_path), 'vector', ['id']), []
    commit = DataflowCheckpointCoordinator.commit
    count = 128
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
                if value.get('version') == 1 and 0 < value.get('queries', 0) < count:
                    saved.append(value['queries'])
                    raise RuntimeError('confirmed-vector-pin-crash')
        return image
    def dataset():
        return data.from_items([{'q': [.5, .5], 'row': n} for n in range(count)]).map_search_vectors(
            source, query='q', output='hits', top_k=1, concurrency=1, options={'use_index': False})
    with pytest.raises(RuntimeError, match='confirmed-vector-pin-crash'):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 1,
                'checkpoint_interval_ms': 1, 'max_row_bytes': 65536, 'max_batch_bytes': 131072}) as run:
            with _local_execution(worker_mode=worker_mode), monkeypatch.context() as patch:
                patch.setattr(DataflowCheckpointCoordinator, 'commit', interrupted)
                dataset().materialize()
    assert len(saved) == 1
    lance.write_dataset(pa.table({'id': ['closer'], 'vector': pa.array([[.5, .5]],
        type=pa.list_(pa.float32(), 2)), 'value': [100]}), source.uri, mode='append')
    assert lance.dataset(source.uri).version == 2
    with RunContext.resume(run.ref), _local_execution(worker_mode=worker_mode):
        result = dataset().materialize().take_all(max_rows=count, max_bytes=1024**2)
    assert sorted(row['row'] for row in result) == list(range(count))
    assert all(row['hits'][0]['id'] != 'closer' for row in result)
