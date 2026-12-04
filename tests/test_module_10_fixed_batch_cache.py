"""A fixed predictor caches one whole ordered batch, never a miss sub-batch."""
import asyncio
from dataclasses import replace

import numpy as np
import pytest

from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.operator_bindings.dataflow_model_factory import prediction_cache_declaration, instantiate_operator_adapter
from test_runtime_v3_k import spec


class Predictor:
    constructed = 0
    def __init__(self, *, model, inputs, parameters):
        type(self).constructed += 1
        self.calls = []
        self.parameters = parameters
        self.started = self.closed = 0
    def start(self):
        self.started += 1
    def close(self):
        self.closed += 1
    def __call__(self, batch):
        self.calls.append(tuple(batch['x']))
        # Deliberately depends on the complete batch: miss-only inference would
        # change every answer, despite one-to-one output cardinality.
        return {'y': np.asarray(batch['x']) + sum(batch['x']) + self.parameters['offset']}
    def snapshot_state(self):
        return {'calls': [list(row) for row in self.calls]}
    def restore_state(self, value):
        self.calls = [tuple(row) for row in value['calls']]


def adapter(path, *, offset=0, manifest='a', step=1):
    declaration, config = prediction_cache_declaration(CallableSpec.create(Predictor),
        {'cache_dir': path, 'version': 'v1'})
    value = spec('MapBatchesOp', {**config, 'batch_size': 3, 'batch_semantics': 'batch_dependent',
        'predict_step': step, 'predict_output_schema': {'y': 'int64'}})
    value = replace(value, configuration={**thaw_json(value.configuration),
        'execution_contract': {**thaw_json(value.configuration['execution_contract']),
                               'output_cardinality': 'one', 'batch_membership': 'fixed'}})
    declaration = replace(declaration, constructor_kwargs={
        'model': {'step': step}, 'inputs': {'x': 'x'}, 'parameters': {'offset': offset}})
    call = instantiate_operator_adapter(declaration, value)
    call.bind_checkpoint_cache('e' * 64, snapshot_function=None, restore_function=None,
        snapshot_instance=None, restore_instance=None, program_digest='b' * 64,
        model_identity={'manifest_digest': manifest * 64, 'step': step, 'predictor_digest': 'b' * 64})
    return call


@pytest.mark.asyncio
async def test_whole_hit_tail_order_model_and_parameters(tmp_path):
    call = adapter(tmp_path)
    prepared, attached = [], []
    prepare, attach = call.prepare, call.attach
    def preparing(batch):
        prepared.append(tuple(batch['x']))
        return prepare(batch)
    def attaching(batch, raw):
        attached.append(tuple(batch['x']))
        return attach(batch, raw)
    call.prepare, call.attach = preparing, attaching
    await call.astart()
    try:
        for values in ([1, 2, 3], [1, 2, 3], [3, 2, 1], [4], [4]):
            out = await call({'x': np.array(values)})
            assert list(out['y']) == [x + sum(values) for x in values]
        assert call.fn.calls == [(1, 2, 3), (3, 2, 1), (4,)]
        assert prepared == attached == [(1, 2, 3), (1, 2, 3), (3, 2, 1), (4,), (4,)]
        assert call.fn.started == 1
    finally:
        await call.aclose()
    assert call.fn.closed == 1
    for parameters in ({'offset': 10}, {'manifest': 'c'}, {'step': 2}):
        other = adapter(tmp_path, **parameters)
        await other({'x': np.array([1, 2, 3])})
        assert other.fn.calls == [(1, 2, 3)]


@pytest.mark.asyncio
async def test_invalid_prediction_is_never_cached(tmp_path):
    call = adapter(tmp_path)
    original = call.fn
    class Invalid:
        def __call__(self, batch):
            return {'y': np.array([1])}
    call.fn = Invalid()
    with pytest.raises(ValueError, match='cardinality'):
        await call({'x': np.array([1, 2, 3])})
    call.fn = original
    assert list((await call({'x': np.array([1, 2, 3])}))['y']) == [7, 8, 9]
    assert original.calls == [(1, 2, 3)]


def test_predicates_stay_in_original_class_program_and_not_json(tmp_path):
    def allowed(batch):
        return True
    declaration, fields = prediction_cache_declaration(CallableSpec.create(Predictor),
        {'cache_dir': tmp_path, 'version': 'v1', 'when': allowed})
    assert declaration.target is Predictor
    assert list(declaration.call_kwargs.values()) == [{'when': allowed}]
    assert fields['prediction_cache']['predicates'] == ['when']
    assert 'when' not in fields['prediction_cache']['options']


@pytest.mark.asyncio
async def test_batch_cache_keeps_authenticated_frontier_for_state_replay(tmp_path):
    first = adapter(tmp_path)
    await first({'x': np.array([1, 2, 3])})
    checkpoint = await first.snapshot_state()
    await first({'x': np.array([4])})
    resumed = adapter(tmp_path)
    await resumed.restore_state(checkpoint)
    await resumed({'x': np.array([1, 2, 3])})
    assert resumed.fn.calls == [(1, 2, 3)]
    await resumed({'x': np.array([4])})
    await resumed({'x': np.array([4])})
    assert resumed.fn.calls == [(1, 2, 3), (4,)]


@pytest.mark.asyncio
async def test_false_when_preserves_original_no_call_semantics(tmp_path):
    call = adapter(tmp_path)
    call.when = lambda batch: False
    batch = {'x': np.array([1, 2, 3])}
    assert await call(batch) is batch and call.fn.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize('format', ['pyarrow', 'pandas'])
async def test_raw_native_batches_and_lazy_schemas_survive_hit(tmp_path, format):
    import pyarrow as pa
    call = adapter(tmp_path)
    call.batch_format = format
    call.cache_when = lambda raw: sum(len(chunk) for chunk in raw) == 3
    counts = []
    class Native:
        def __call__(self, batch):
            counts.append(1)
            yield pa.table({'y': pa.array([1, 2], type=pa.int64())}) if format == 'pyarrow' else \
                pa.table({'y': pa.array([1, 2], type=pa.int64())}).to_pandas()
            yield pa.table({'y': pa.array([3], type=pa.int64())}) if format == 'pyarrow' else \
                pa.table({'y': pa.array([3], type=pa.int64())}).to_pandas()
    call.fn = Native()
    batch = pa.table({'x': [1, 2, 3]})
    if format == 'pandas':
        batch = batch.to_pandas()
    for _ in range(2):
        result = list(await call(batch))
        assert len(result) == 2
        if format == 'pyarrow':
            assert all(chunk.schema == pa.schema([('y', pa.int64())]) for chunk in result)
        else:
            assert all(str(chunk['y'].dtype) == 'int64' for chunk in result)
    assert counts == [1]


@pytest.mark.asyncio
async def test_cache_codec_uses_original_work_grant_before_prediction(tmp_path):
    from dataclasses import replace
    from test_runtime_v3_c import make
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    call = adapter(tmp_path)
    call.bind_runtime_window(replace(make('Bounds'), max_resident_bytes=1024), 1024)
    with pytest.raises(DataflowError, match='resident budget'):
        await call({'x': np.array([1, 2, 3])})
    assert call.fn.calls == []


def test_actual_worker_loop_verifies_deferred_cache_lifecycle_once(tmp_path):
    from types import SimpleNamespace
    from demiflow.execution.kernels.async_instance import AsyncInstance
    from demiflow.execution.compiler_support.operator_policy import operator_lifecycle_facts
    call = adapter(tmp_path)
    worker = AsyncInstance(call, SimpleNamespace(bounds=SimpleNamespace(timeout_ms=2000), check_stop=lambda: None))
    worker.bind_lifecycle(operator_lifecycle_facts(Predictor, after_construct=True))
    try:
        worker.start()
        assert list(worker({'x': np.array([1, 2, 3])})['y']) == [7, 8, 9]
        assert list(worker({'x': np.array([1, 2, 3])})['y']) == [7, 8, 9]
        assert call.fn.started == 1 and call.fn.calls == [(1, 2, 3)]
    finally:
        worker.close()
    assert call.fn.closed == 1 and not worker.thread.is_alive()


@pytest.mark.asyncio
async def test_empty_record_batch_chunk_keeps_type_and_schema_on_cache_hit(tmp_path):
    import pyarrow as pa
    call = adapter(tmp_path)
    call.batch_format = 'pyarrow'
    calls = []
    class PredictorChunks:
        def __call__(self, batch):
            calls.append(1)
            yield pa.record_batch({'y': pa.array([], type=pa.int64())})
            yield pa.record_batch({'y': pa.array([1, 2, 3], type=pa.int64())})
    call.fn = PredictorChunks()
    for _ in range(2):
        chunks = list(await call(pa.table({'x': [1, 2, 3]})))
        assert [chunk.num_rows for chunk in chunks] == [0, 3]
        assert all(type(chunk) is pa.RecordBatch and chunk.schema == pa.schema([('y', pa.int64())])
                   for chunk in chunks)
    assert calls == [1]


@pytest.mark.asyncio
async def test_rows_iterator_keeps_original_row_members_and_closes_on_failure(tmp_path):
    call = adapter(tmp_path)
    call.batch_format = 'rows'
    calls, closed = [], []
    invalid = False
    def rows(batch):
        calls.append(1)
        try:
            for row in batch:
                yield {'y': row['x']}
            if invalid:
                yield {'y': 0}
        finally:
            closed.append(1)
    call.fn = rows
    for _ in range(2):
        assert list(await call([{'x': 1}, {'x': 2}])) == [{'y': 1}, {'y': 2}]
    assert calls == closed == [1]
    invalid = True
    with pytest.raises(ValueError, match='cardinality'):
        await call([{'x': 3}])
    invalid = False
    assert list(await call([{'x': 3}])) == [{'y': 3}]
    assert len(calls) == len(closed) == 3


def test_chunk_encoding_never_rescans_the_retained_prefix(tmp_path, monkeypatch):
    from demiflow.data.result_cache import _FixedBatchChunks
    from demiflow.execution.contracts import record_codec
    call = adapter(tmp_path)
    original = record_codec.json_copy_workspace
    def measured(value):
        # Measuring one final payload is linear; measuring its growing prefix
        # on each iteration would visit N*(N-1)/2 retained chunks.
        assert not (type(value) is list and value and type(value[0]) is dict and 'kind' in value[0])
        return original(value)
    monkeypatch.setattr(record_codec, 'json_copy_workspace', measured)
    packed = call._pack(_FixedBatchChunks([{'y': np.array([i])} for i in range(64)]), 65536)
    assert len(call._unpack(packed).chunks) == 64


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['missing_ids', 'reordered_ids', 'empty_schema'])
async def test_unconfirmed_correspondence_or_empty_schema_never_enters_cache(tmp_path, failure):
    import pyarrow as pa
    from demiflow.data.training_schema import PREDICTION_ROW_ID as key
    call = adapter(tmp_path)
    call.batch_format = 'pyarrow'
    bad, calls = [True], []
    class Native:
        def __call__(self, batch):
            calls.append(1)
            if bad[0] and failure == 'empty_schema':
                yield pa.table({'wrong': pa.array([], type=pa.int64()), key: pa.array([], type=pa.string())})
            values = {'y': [1, 2, 3], key: ['a', 'b', 'c']}
            if bad[0] and failure == 'missing_ids': values.pop(key)
            if bad[0] and failure == 'reordered_ids': values[key].reverse()
            yield pa.table(values)
    call.fn = Native()
    batch = pa.table({'x': [1, 2, 3], key: ['a', 'b', 'c']})
    with pytest.raises((ValueError, DataflowError)):
        await call(batch)
    bad[0] = False
    for _ in range(2):
        chunks = list(await call(batch))
        assert chunks[0][key].to_pylist() == ['a', 'b', 'c']
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_native_schema_is_checked_without_reinferring_python_scalar_types(tmp_path):
    import pyarrow as pa
    call = adapter(tmp_path)
    call.batch_format = 'pyarrow'
    call.prediction_output_schema = {'y': 'int32'}
    calls = []
    def predict(batch):
        calls.append(1)
        return pa.table({'y': pa.array([1, 2, 3], type=pa.int32())})
    call.fn = predict
    for _ in range(2):
        result = await call(pa.table({'x': [1, 2, 3]}))
        assert result.schema == pa.schema([('y', pa.int32())])
    assert calls == [1]


def test_original_worker_model_binding_and_batch_projection_keep_cache_and_row_identity(tmp_path):
    """Real 09 binding/instance and 10 invocation; store/services are explicit fixtures."""
    from demiflow.data.training_schema import PREDICTION_ROW_ID as key
    from demiflow.execution.contracts.dataflow import LoadedProgram
    from demiflow.execution.worker.runtime import _bind_prediction_program
    from demiflow.execution.kernels.operator import _resolve_instance
    from demiflow.execution.kernels.async_instance import AsyncInstance
    from demiflow.execution.kernels.dataflow import invoke_batch
    from demiflow.execution.operator_bindings.work import bind_work, resolve_operator_adapter, OperatorStateBinding
    from test_runtime_v3_k import services, rec
    class Echo:
        made = 0
        def __init__(self, *, model, inputs, parameters):
            type(self).made += 1
            assert model['step'] == 1 and inputs == {'x': 'x'} and parameters == {'offset': 10}
            self.calls = 0
        def __call__(self, batch):
            self.calls += 1
            return {'y': batch['x'] + sum(batch['x']) + 10, key: batch[key]}
        def snapshot_state(self): return {'calls': self.calls}
        def restore_state(self, state): self.calls = state['calls']
    declaration, fields = prediction_cache_declaration(CallableSpec.create(Echo),
        {'cache_dir': tmp_path, 'version': 'v1'})
    kernel = spec('MapBatchesOp', {**fields, 'program': 'prediction', 'batch_size': 3,
        'batch_semantics': 'batch_dependent', 'predict_step': 1,
        'predict_input_schema': {'x': 'int64'}, 'predict_output_schema': {'y': 'int64'},
        'predict_inputs': {'x': 'x'}, 'predict_parameters': {'offset': 10}})
    kernel = replace(kernel, configuration={**thaw_json(kernel.configuration),
        'execution_contract': {**thaw_json(kernel.configuration['execution_contract']),
                               'output_cardinality': 'one', 'batch_membership': 'fixed'}})
    occurrence = kernel.configuration['occurrence_id']
    model = {'manifest_digest': 'a'*64, 'step': 1, 'predictor_digest': 'b'*64}
    program = _bind_prediction_program(LoadedProgram('callable', declaration, 'b'*64), model, kernel.configuration)
    svc = services(programs={'prediction': program})
    svc.assignment.model_bindings = {occurrence: model}
    original = _resolve_instance(kernel, svc)
    state = OperatorStateBinding(('run', 'action', occurrence), 1, lambda reason: None,
        None, None, None, None)
    call = bind_work(original, kernel, occurrence=occurrence, services=svc,
        state_binding=lambda: state, adapter=resolve_operator_adapter(kernel))
    worker = AsyncInstance(call, svc)
    try:
        worker.start()
        for values in ([1, 2, 3], [1, 2, 3], [4], [4]):
            records = tuple(rec({'x': x}, sequence=i) for i, x in enumerate(values))
            result = list(invoke_batch(kernel, records, instance=worker, services=svc, ordinal=0))
            assert [dict(r.inline) for r in result] == [{'y': x+sum(values)+10} for x in values]
            assert [r.record_id for r in result] == [r.record_id for r in records]
        assert call.fn.calls == 2 and Echo.made == 1
    finally:
        worker.close()
    assert not worker.thread.is_alive()
