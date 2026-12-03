"""A fixed predictor caches one whole ordered batch, never a miss sub-batch."""
import asyncio
from dataclasses import replace

import numpy as np
import pytest

from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow import thaw_json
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
