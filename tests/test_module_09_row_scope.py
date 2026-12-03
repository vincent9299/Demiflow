"""Invocation nesting, cancellation and service copies preserve original identity."""
import asyncio
from contextvars import copy_context
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.worker.row_scope import (
    RowScope, current_row_scope, set_row_scope, clear_service_row_scope,
)
from demiflow.execution.kernels.async_instance import AsyncInstance


def test_nested_error_restores_exact_parent_token():
    parent, child = RowScope('parent'), RowScope('child')
    assert current_row_scope() is None
    with set_row_scope(parent):
        with pytest.raises(ValueError):
            with set_row_scope(child):
                assert current_row_scope() is child
                raise ValueError()
        assert current_row_scope() is parent
    assert current_row_scope() is None


def test_copied_service_context_is_cleared_without_changing_the_caller():
    parent = RowScope('parent')
    with set_row_scope(parent):
        context = copy_context()
        context.run(clear_service_row_scope)
        assert context.run(current_row_scope) is None
        assert current_row_scope() is parent


def test_cancelled_scope_restores_before_owner_finally():
    async def run():
        parent, child = RowScope('parent'), RowScope('child')
        entered = asyncio.Event()
        async def callback():
            with set_row_scope(parent):
                try:
                    with set_row_scope(child):
                        entered.set()
                        await asyncio.Event().wait()
                finally:
                    assert current_row_scope() is parent
        task = asyncio.create_task(callback())
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert current_row_scope() is None
    asyncio.run(run())


def test_actual_service_task_has_no_row_identity_and_preserves_callback_scope():
    original = RowScope('original', record_ids=('a' * 64,), ordinal=3)
    async def service():
        await asyncio.sleep(0)
        assert current_row_scope() is None
        return 17
    async def callback(value):
        with set_row_scope(original):
            result = await instance.create_service_task(service())
            assert current_row_scope() is original
        assert current_row_scope() is None
        return result
    instance = AsyncInstance(callback, NS(bounds=NS(timeout_ms=2000), check_stop=lambda: None))
    instance.start()
    try:
        assert instance(None) == 17
    finally:
        instance.close()
