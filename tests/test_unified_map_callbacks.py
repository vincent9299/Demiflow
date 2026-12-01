"""Ordinary map uses one scalar contract for sync, async and awaitable results."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import asyncio
import json

import pytest
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.contracts.dataflow_errors import DataflowError


def sync_callback(row):
    return {'value': row['id'] + 1}


async def async_callback(row):
    await asyncio.sleep(0)
    return sync_callback(row)


def awaitable_callback(row):
    return async_callback(row)


@pytest.mark.parametrize('callback', [sync_callback, async_callback, awaitable_callback])
@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_one_default_map_contract_on_real_worker(tmp_path, callback, mode):
    dataset = data.range(4).map(callback)
    opts = dataset._plan.operations[-1].stream_options
    assert opts.row_result == 'mapping' and opts.concurrency == 1 and opts.callable_scope == 'stage'
    with RunContext.start(tmp_path / 'run'), _local_execution(worker_mode=mode, workers=1):
        assert dataset.take_all(max_rows=4, max_bytes=65536) == [{'value': n + 1} for n in range(4)]


def test_bound_dynamic_awaitable_has_one_input_binding_and_result_projection(tmp_path):
    def compute(value, scale):
        async def result():
            return value * scale
        return result()
    with RunContext.start(tmp_path / 'run'):
        assert data.from_items([{'value': 3, 'keep': 7}]).map(compute, inputs=['value'],
            fn_kwargs={'scale': 2}, output='answer').take_all(max_rows=1, max_bytes=65536) == [
                {'value': 3, 'keep': 7, 'answer': 6}]


@pytest.mark.parametrize('result', [None, []])
@pytest.mark.parametrize('awaitable', [False, True])
def test_map_rejects_non_mapping_instead_of_implicit_drop_or_flatmap(tmp_path, result, awaitable):
    def callback(row):
        if not awaitable:
            return result
        async def value():
            return result
        return value()
    with pytest.raises(DataflowError, match='mapping row'):
        with RunContext.start(tmp_path / 'run'):
            data.range(1).map(callback).take_all(max_rows=1, max_bytes=65536)


def test_default_map_preserves_business_exception_and_explicit_catch(tmp_path):
    def fail(row):
        raise LookupError('original-business-error')
    with pytest.raises(LookupError, match='original-business-error'):
        with RunContext.start(tmp_path / 'error'):
            data.range(1).map(fail).take_all(max_rows=1, max_bytes=65536)
    with RunContext.start(tmp_path / 'catch'):
        assert data.range(1).map(fail, catch=(LookupError,)).take_all(max_rows=1, max_bytes=65536) == []


class SyncStage:
    def __init__(self, events):
        self.events = str(events)
        self.count = 0

    def __call__(self, row):
        self.count += 1
        return dict(row, call=self.count)

    def snapshot_state(self):
        return {'count': self.count}

    def restore_state(self, image):
        self.count = image['count']

    def aclose(self):
        with open(self.events, 'a') as stream:
            stream.write(json.dumps({'count': self.count}) + '\n')


def test_sync_stage_owner_is_not_recreated_at_transport_batch_boundaries(tmp_path):
    with RunContext.start(tmp_path / 'run'), _local_execution(batch_rows=2, workers=1):
        rows = data.range(6).map(SyncStage(tmp_path / 'events')).take_all(max_rows=6, max_bytes=65536)
    assert rows == [{'id': n, 'call': n + 1} for n in range(6)]
    assert (tmp_path / 'events').read_text().splitlines() == ['{"count": 6}']


@pytest.mark.parametrize('kind', ['async_map', 'batch_map', 'run_stream'])
def test_retired_execution_kind_is_not_an_alternate_action(kind):
    from demiflow.execution.compiler_support.capabilities import check_action, require_action
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    assert check_action(kind)['supported'] is False
    with pytest.raises(RecoveryContractError, match='retired'):
        require_action(kind)


@pytest.mark.parametrize('kind', ['async_map', 'batch_map'])
def test_retired_callable_metadata_only_survives_explicit_historical_read(kind):
    from demiflow.data.flow_contract import flow_api, validate_semantics
    @flow_api(kind, datasets=('self',), callable='fn', execution='stream')
    def legacy(self, fn):
        raise AssertionError('historical declaration must not execute')
    value = legacy.__demiflow_flow__
    parameters = [{'name': 'self'}, {'name': 'fn'}]
    with pytest.raises(ValueError, match='Retired callable declaration'):
        validate_semantics(value, parameters)
    assert validate_semantics(value, parameters, historical=True) == value
