"""Search transforms records under the ordinary worker and original budget port."""
import asyncio

import pytest

from demiflow import data
from demiflow.collect import SearchConfig
from demiflow.collect.session import WebSession
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.worker.row_scope import RowScope, current_row_scope, set_row_scope
from test_native_search_runtime import engines, server
from test_module_08_guarded_process import original


def session(tmp_path, engines):
    return WebSession(cache_path=tmp_path / 'search.sqlite', object_directory=tmp_path / 'objects',
        search=SearchConfig(engines=({**engines[0], 'module': 'tests.native_search_fixtures.adapter'},), language='en', host_interval_s=0,
                           workers=1, max_bytes=65536, max_results=8))


def dataset(value, queries=('oak',)):
    return data.from_items([{'queries': [{'query': query} for query in queries]}]).map_search_web(
        requests='queries', output='found', session=value, query_concurrency=1,
        concurrency=1, queue_depth=1)


def test_real_search_uses_ordinary_output_and_original_request_budget(tmp_path, engines, server):
    with RunContext.start(tmp_path / 'run') as run:
        rows = dataset(session(tmp_path, engines)).take_all(max_rows=8, max_bytes=1024**2)
        assert len(rows) == 1 and rows[0]['found'][0]['status'] == 'ok'
        assert rows[0]['found'][0]['candidates']
        assert len(server[1]) == 1
        with run.journal._connection() as db:
            assert db.execute("SELECT count(*) FROM runtime_receipts WHERE sink_id='search'").fetchone() == (0,)
            attempts = db.execute('SELECT requests,used,finalized,disk_bytes,disk_closed FROM runtime_raw_attempts').fetchall()
            assert len(attempts) == 1
            requests, used, finalized, disk_bytes, disk_closed = attempts[0]
            assert requests == finalized == disk_closed == 1
            assert used > 0 and disk_bytes == 0
            assert run.journal.budget_consumed('requests') == 1
            assert run.journal.budget_consumed('raw_wire_bytes') == used
            assert run.journal.budget_consumed('raw_disk_bytes') == 0


def test_each_redirect_has_actual_http_usage_without_storage(tmp_path, engines, server):
    with RunContext.start(tmp_path / 'run') as run:
        rows = dataset(session(tmp_path, engines), ('redirect',)).take_all(max_rows=8, max_bytes=1024**2)
        assert rows[0]['found'][0]['status'] == 'ok'
        assert len(server[1]) == 2
        with run.journal._connection() as db:
            attempts = db.execute('SELECT requests,used,finalized,disk_bytes FROM runtime_raw_attempts').fetchall()
        assert len(attempts) == 2
        assert all(requests == finalized == 1 and used > 0 and disk == 0 for requests, used, finalized, disk in attempts)
        assert run.journal.budget_consumed('requests') == 2
        assert run.journal.budget_consumed('raw_wire_bytes') == sum(row[1] for row in attempts)


@pytest.mark.asyncio
async def test_cancelled_queue_waiter_retains_actual_task_and_original_row_scope():
    from demiflow.execution.operator_bindings.dataflow_search_runtime import SearchRuntime
    entered, finish = asyncio.Event(), asyncio.Event()
    owners, rows = [], []

    class Effects:
        async def apply(self, actor, row):
            rows.append(current_row_scope())
            entered.set()
            await finish.wait()
            return row
        async def close(self):
            pass

    class Actor:
        started = False
        def bind_search_effects(self, effects):
            self.effects = effects
        async def astart(self):
            self.started = True
            owners.append(asyncio.current_task())
        async def aclose(self):
            owners.append(asyncio.current_task())
            self.started = False
            await self.effects.close()

    runtime = SearchRuntime(Actor(), Effects(), maximum=1, create_task=asyncio.create_task)
    await runtime.start()
    scope = RowScope('original-input')
    with set_row_scope(scope):
        try:
            waiter = asyncio.create_task(runtime.call({'id': 1}))
            await entered.wait()
            waiter.cancel()
            await asyncio.sleep(0)
            assert not waiter.done()
            assert not runtime.task.done()
            finish.set()
            with pytest.raises(asyncio.CancelledError):
                await waiter
            await runtime.close()
            assert rows == [scope]
            assert len(owners) == 2 and owners[0] is owners[1]
        finally:
            finish.set()
            await runtime.close()


@pytest.mark.asyncio
async def test_lost_child_retains_unknown_usage_in_original_budget(tmp_path, engines, server, original):
    from types import SimpleNamespace
    from demiflow.collect import FetchPolicy
    from demiflow.collect.operators import SearchWeb
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.journal.resource_budget import ResourceBudgetDeclaration
    from demiflow.execution.operator_bindings.dataflow_search import NativeSearchCall, budget_projection
    from test_module_10_search_budget_fixture import engine, ACTION, NODE
    from test_runtime_v3_native_rpc_replay import interrupted_run

    actor = SearchWeb('queries', 'found', session(tmp_path, engines), None, 5, 1)
    projection = budget_projection(actor, None)
    declaration = ResourceBudgetDeclaration(**projection)
    with interrupted_run(tmp_path / 'run') as run, engine(run, FetchPolicy(), declaration=declaration) as setup:
        _, client, _, _, _, bounds, _ = setup
        # The cumulative budget is the original real15 ledger. Physical-child
        # authentication is an explicit fixture; 08 still owns the real tree.
        class Journal:
            bind_child_request_scope = original.journal.bind_child_request_scope
            def __getattr__(self, name): return getattr(client, name)
        original.journal.drained = True
        from demiflow.execution.contracts.request_shares import RequestBindings
        services = SimpleNamespace(assignment=SimpleNamespace(action_id=ACTION, run_id=run.ref.run_id, stages=()),
            journal=Journal(), check_stop=run.check_stop, bounds=bounds, request_control=None,
            request_bindings=RequestBindings({}, {}, {}),
            processes=SimpleNamespace(operator=lambda occurrence: original.control))
        call = NativeSearchCall(actor)
        actor = call.actor
        call.bind(services, NODE, projection, request_policy_ref=None)
        call.bind_tasks(asyncio.create_task)
        await call.astart()
        with set_row_scope(RowScope('lost-child-input')):
            try:
                pending = asyncio.create_task(call({'queries': [{'query': 'hang'}]}))
                async with asyncio.timeout(10):
                    while not server[1]:
                        if pending.done():
                            await pending
                        await asyncio.sleep(0.01)
                process = actor.session.native.workers[0].process
                import os, signal
                assert process.pid == process.birth.command['pid']
                os.kill(process.pid, signal.SIGKILL)
                with pytest.raises(DataflowError, match='without confirmed actual usage'):
                    await pending
                assert process.returncode is not None
                assert len(server[1]) == 1
                with run.journal._connection() as db:
                    attempt, = db.execute('SELECT requests,granted,finalized,disk_bytes,disk_closed FROM runtime_raw_attempts').fetchall()
                assert attempt == (1, projection['max_transfer_bytes'], 0, 0, 1)
                assert run.journal.budget_consumed('requests') == 1
                assert run.journal.budget_consumed('raw_wire_bytes') == projection['max_transfer_bytes']
            finally:
                if not pending.done():
                    pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)
                await call.astop()
                await call.aclose()
        assert actor.session.native is None


def test_runtime_policy_must_match_the_sealed_declaration(tmp_path, engines):
    from demiflow.collect.operators import SearchWeb
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.operator_bindings.dataflow_search import NativeSearchCall
    actor = SearchWeb('queries', 'found', session(tmp_path, engines), None, 5, 1)
    with pytest.raises(DataflowError) as caught:
        NativeSearchCall(actor).bind(None, 'node', {}, request_policy_ref='declared-policy')
    assert caught.value.code == 'FENCED'
    assert not actor.started
    assert actor.session.native is None


def test_search_declares_mutable_predicate_semantic_state(tmp_path, engines):
    from demiflow.collect.operators import SearchWeb
    from demiflow.execution.operator_bindings.search_state import semantic_state
    seen = []
    def predicate(row):
        seen.append(row)
        return True
    actor = SearchWeb('queries', 'found', session(tmp_path, engines), predicate, 5, 1)
    assert semantic_state(actor) == 'adapter'
    assert seen == []
    assert actor.session.native is None


@pytest.mark.asyncio
@pytest.mark.parametrize('chain', [None, '__cause__', '__context__'])
async def test_row_failure_traceback_cleanup_cannot_close_the_live_service_task(chain):
    import traceback
    from demiflow.execution.operator_bindings.dataflow_search_runtime import SearchRuntime
    closed = []
    class Effects:
        async def apply(self, actor, row):
            error = ValueError('row-failure')
            if chain is not None:
                from types import TracebackType
                cause = RuntimeError('retained-source-failure')
                frame = asyncio.current_task().get_coro().cr_frame
                cause.__traceback__ = TracebackType(None, frame, frame.f_lasti, frame.f_lineno)
                setattr(error, chain, cause)
            raise error
        async def close(self):
            closed.append(asyncio.current_task())
    class Actor:
        started = False
        def bind_search_effects(self, effects):
            self.effects = effects
        async def astart(self):
            self.started = True
        async def aclose(self):
            self.started = False
            await self.effects.close()
    runtime = SearchRuntime(Actor(), Effects(), maximum=1, create_task=asyncio.create_task)
    await runtime.start()
    with set_row_scope(RowScope('failed-input')):
        try:
            try:
                await runtime.call({})
            except ValueError as error:
                traceback.clear_frames(error.__traceback__)
                if chain is not None:
                    cause = getattr(error, chain)
                    assert str(cause) == 'retained-source-failure'
                    traceback.clear_frames(cause.__traceback__)
            else:
                pytest.fail('missing row failure')
            assert runtime.started and (not runtime.task.done())
            async with asyncio.timeout(2):
                await runtime.close()
            assert closed == [runtime.task] and runtime.task.done()
        finally:
            await runtime.close()
