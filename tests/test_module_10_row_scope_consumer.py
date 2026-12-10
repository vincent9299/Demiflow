"""The actual lazy kernel consumer binds only next/close, preserving caller scope."""
import asyncio
from types import SimpleNamespace as NS
import pytest
from demiflow.execution.worker.row_scope import RowScope, current_row_scope, set_row_scope
from demiflow.execution.kernels.dataflow import _ScopedIterator


def test_lazy_next_failure_and_close_restore_original_caller_scope():
    caller = RowScope('outer', record_ids=('outer-record',), ordinal=4)
    inner = RowScope('inner', record_ids=('a', 'b'), ordinal=9)
    observed = []
    def values():
        try:
            observed.append(current_row_scope())
            yield 1
            observed.append(current_row_scope())
            raise ValueError('business failure')
        finally:
            observed.append(current_row_scope())
    with set_row_scope(caller):
        wrapped = _ScopedIterator(values(), inner)
        assert current_row_scope() is caller
        assert next(wrapped) == 1 and current_row_scope() is caller
        with pytest.raises(ValueError, match='business failure'):
            next(wrapped)
        assert current_row_scope() is caller
        assert observed == [inner, inner, inner]
        observed.clear()
        early = _ScopedIterator(values(), inner)
        next(early)
        early.close()
        assert observed == [inner, inner] and current_row_scope() is caller
    assert current_row_scope() is None


@pytest.mark.asyncio
async def test_search_queue_cancellation_drains_original_row_and_restores_service_scope():
    from demiflow.execution.operator_bindings.dataflow_search_runtime import SearchRuntime
    entered, finish = asyncio.Event(), asyncio.Event()
    seen, owners, closed = [], [], []
    class Effects:
        async def apply(self, actor, row):
            seen.append(current_row_scope())
            entered.set()
            await finish.wait()
            seen.append(current_row_scope())
            return row
        async def close(self):
            closed.append(current_row_scope())
    class Actor:
        started = False
        def bind_search_effects(self, effects): self.effects = effects
        async def astart(self):
            self.started = True
            owners.append(asyncio.current_task())
        async def aclose(self):
            owners.append(asyncio.current_task())
            await self.effects.close()
    runtime = SearchRuntime(Actor(), Effects(), maximum=1, create_task=asyncio.create_task)
    await runtime.start()
    outer = RowScope('caller')
    row = RowScope('query', record_ids=('a', 'b'), ordinal=7, material_refs=())
    try:
        with set_row_scope(outer):
            with set_row_scope(row):
                waiter = asyncio.create_task(runtime.call({'id': 1}))
            assert current_row_scope() is outer
            await asyncio.wait_for(entered.wait(), 2)
            waiter.cancel()
            await asyncio.sleep(0)
            assert not waiter.done() and not runtime.task.done()
            finish.set()
            with pytest.raises(asyncio.CancelledError): await waiter
            assert current_row_scope() is outer
        await runtime.close()
    finally:
        finish.set()
        await runtime.close()
    assert seen == [row, row] and closed == [None]
    assert owners == [runtime.task, runtime.task] and current_row_scope() is None


@pytest.mark.asyncio
@pytest.mark.parametrize('failed', [False, True])
async def test_llm_settlement_uses_member_scope_then_restores_caller(monkeypatch, failed):
    import demiflow.operator_llm.client as module
    row = RowScope('member', record_ids=('a',), ordinal=9)
    outer = RowScope('caller')
    seen = []
    def inspect_scope(*args):
        seen.append(current_row_scope())
        assert current_row_scope() is row
        return False
    async def record(*args):
        inspect_scope()
        await asyncio.sleep(0)
        inspect_scope()
        return {}
    monkeypatch.setattr(module, 'records_enabled', inspect_scope)
    monkeypatch.setattr(module, 'record_response', record)
    client = object.__new__(module.AsyncOperatorLLMClient)
    client.journal, client.model = None, NS(name='test-model')
    client._journal_pool = NS(run=None)
    error = ValueError('original failure') if failed else None
    response = NS(status_code=200, raise_for_status=inspect_scope)
    with set_row_scope(outer):
        if failed:
            with pytest.raises(ValueError) as caught:
                await client._settle_batch_member({}, None, error, scope=row, request_started=False)
            assert caught.value is error and error.call['batch_cancelled_before_dispatch']
        else:
            result, refs = await client._settle_batch_member({}, (response, {}, {}), None,
                scope=row, request_started=True)
            assert result['status_code'] == 200 and refs == {}
        assert current_row_scope() is outer
    assert seen and all(scope is row for scope in seen) and current_row_scope() is None
