"""Cooperative effect drain uses original admission and lifecycle authorities."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
import threading
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import _thaw_json
from demiflow.execution.contracts.dataflow_codec import encode_artifact_reference as _ref_to_json
from demiflow.execution.contracts.dataflow_failures import failure_payload, restore_failure
from demiflow.execution.operator_bindings.dataflow_model_journal import _rpc_operation_id
from demiflow.execution.kernels.async_instance import AsyncInstance
from demiflow.services.request_limits import COOPERATIVE_FAILURE_STOP_REASON, COOPERATIVE_STOP_REASON, COOPERATIVE_RUN_STOP_REASON, ServiceStopped, drain_on_service_stop
from test_runtime_v3_private_embedding_journal import (
    interrupted_run, private_graph, private_event, charged)
from driver_operator_test_support import private_service
from test_embeddings import server


@pytest.mark.parametrize('reason,settled', [(COOPERATIVE_STOP_REASON, True), (COOPERATIVE_RUN_STOP_REASON, True),
                                          (COOPERATIVE_FAILURE_STOP_REASON, True), ('cancel', False),
                                          ('cooperative:other', False), (None, False)])
def test_async_owner_drains_only_fixed_service_reason(reason, settled):
    entered, finished, cancelled = threading.Event(), threading.Event(), threading.Event()
    async def exchange():
        entered.set()
        try:
            await asyncio.sleep(.15)
            finished.set()
        except asyncio.CancelledError:
            cancelled.set()
            raise
    async def invoke(_):
        await drain_on_service_stop(exchange(), enabled=True)
    services = SimpleNamespace(bounds=SimpleNamespace(timeout_ms=1000), check_stop=lambda: None)
    instance = AsyncInstance(invoke, services)
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(instance, None)
        assert entered.wait(2)
        instance.request_stop(reason)
        with pytest.raises((DataflowError, asyncio.CancelledError)):
            future.result(2)
        instance.close()
    assert finished.is_set() == settled
    assert cancelled.is_set() != settled
    assert not instance.thread.is_alive()


@pytest.mark.parametrize('private', [False, True])
@pytest.mark.parametrize('reason', [COOPERATIVE_STOP_REASON, COOPERATIVE_RUN_STOP_REASON, COOPERATIVE_FAILURE_STOP_REASON])
def test_stop_closes_fresh_driver_reserve_but_allows_original_receipt_and_response(tmp_path, private, reason):
    if not private:
        from test_native_request_budget import _command, _declarations
        from test_release_work_authority import _bound_worker
        with _bound_worker(tmp_path, configure=_declarations) as (_, authority, _, _, client, _):
            request = _command(authority)
            original = client.native_request(request)
            authority.stop_model_admission(reason)
            assert client.native_request(request) == original
            with pytest.raises(ServiceStopped, match='operator_stop_file|run_cancelled|action_failed'):
                client.native_request(_command(authority, 'second'))
            assert authority._journal.budget_consumed('requests') == 1
        return
    with interrupted_run(tmp_path/'run') as run, private_service(run, private_graph(tmp_path/'calls.sqlite')) as (authority, store, _):
        request = private_event(run, store, 'a')
        original = authority.dispatch(request)
        assert original.status == 'ok'
        authority.stop_model_admission(reason)
        assert authority.dispatch(request) == original
        with pytest.raises(ServiceStopped, match='operator_stop_file|run_cancelled|action_failed'):
            authority.dispatch(private_event(run, store, 'b'))
        value = b'{"output":"confirmed"}'
        ref = store.put(iter([value]), max_bytes=len(value), media_type='application/json')
        assert authority.dispatch(private_event(run, store, operation='response', value_ref=ref)).status == 'ok'
        assert charged(run) == 1


def test_service_stop_exception_remains_fixed_known_type():
    value = restore_failure(failure_payload(ServiceStopped('operator_stop_file')))
    assert type(value) is ServiceStopped and str(value) == 'operator_stop_file'


@pytest.mark.parametrize('mode', ['process', 'thread'])
@pytest.mark.parametrize('private', [False, True])
def test_real_native_and_private_admitted_responses_survive_cooperative_stop(tmp_path, server, mode, private):
    import sqlite3
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    stop = tmp_path/'STOP'
    server['delay'] = .2
    def on_request():
        if len(server['bodies']) == 2:
            stop.touch()
    server['on_request'] = on_request
    path = tmp_path/'private.sqlite'
    options = {'sqlite_journal': {'path': str(path)}} if private else {}
    with pytest.raises(ServiceStopped, match='operator_stop_file'):
        with RunContext.start(tmp_path/'run', limits={'max_requests': 2}) as run, \
                _local_execution(workers=4, worker_mode=mode):
            data.from_items([{'text': str(i)} for i in range(10)]).map_embeddings(
                model=server['model'], inputs={'text': 'text'}, batch_size=1, concurrency=2,
                options=options).run(stop_file=stop)
    assert len(server['bodies']) == 2
    assert run.journal.budget_consumed('requests') == 2
    if private:
        with sqlite3.connect(path) as connection:
            assert connection.execute('SELECT count(*) FROM calls WHERE response_json IS NOT NULL').fetchone()[0] == 2
            assert connection.execute('SELECT count(*) FROM calls WHERE error_json IS NOT NULL').fetchone()[0] == 0
    else:
        with run.journal._connection() as connection:
            assert connection.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None


def test_cooperative_drain_remains_bounded_by_original_instance_deadline():
    entered, ended = threading.Event(), threading.Event()
    async def exchange():
        entered.set()
        try:
            await asyncio.sleep(10)
        finally:
            ended.set()
    async def invoke(_):
        await drain_on_service_stop(exchange(), enabled=True)
    instance = AsyncInstance(invoke, SimpleNamespace(bounds=SimpleNamespace(timeout_ms=100), check_stop=lambda: None))
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(instance, None)
        assert entered.wait(1)
        instance.request_stop(COOPERATIVE_STOP_REASON)
        with pytest.raises((DataflowError, asyncio.CancelledError)):
            future.result(1)
        with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
            instance.close()
        assert ended.wait(1)
        instance.close()
    assert not instance.thread.is_alive()


def test_native_paid_stop_without_cut_cannot_invent_recovery(tmp_path, server):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.journal.run_journal import RunJournal
    stop = tmp_path/'STOP'
    server['delay'] = .2
    def on_request():
        if len(server['bodies']) == 2:
            stop.touch()
    server['on_request'] = on_request
    def flow():
        return data.from_items([{'text': str(i)} for i in range(10)]).map_embeddings(
            model=server['model'], inputs={'text': 'text'}, batch_size=1, concurrency=2)
    with pytest.raises(ServiceStopped, match='operator_stop_file'):
        with RunContext.start(tmp_path/'run', limits={'max_requests': 2}) as run:
            reference = run.ref
            flow().run(stop_file=stop)
    assert len(server['bodies']) == 2
    assert not RunJournal(tmp_path/'run').execution_commits('action-1')
    stop.unlink()
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with pytest.raises(DataflowError, match='No committed cut with journal proof'):
        with RunContext.resume(reference):
            flow().run(stop_file=stop)
    assert len(server['bodies']) == 2
    with RunJournal(tmp_path/'run')._connection() as db:
        assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None
        assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()[0] == 2


def test_handle_requires_original_run_cancel_fact_to_drain(tmp_path):
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.outputs.dataflow_handles import RuntimeActionHandle
    class EndInspection(Exception):pass
    with pytest.raises(EndInspection):
        with RunContext.start(tmp_path/'run') as run:
            reasons=[]
            def handle():
                execution=SimpleNamespace(request=SimpleNamespace(action=SimpleNamespace(context=run)),
                    subscribe_terminal=lambda:SimpleNamespace(close=lambda:None),
                    cancel=reasons.append,close=lambda:None)
                return RuntimeActionHandle(execution,bounds=SimpleNamespace(timeout_ms=1000))
            handle().close()
            assert reasons==['terminal handle closed before completion']
            deadline=handle()
            with pytest.raises(DataflowError,match='time budget'):
                deadline._raise_deadline()
            assert reasons[-1]=='terminal deadline exceeded'
            deadline.close()
            RunContext.cancel(run.ref)
            assert run.journal.execution_status()['status']=='stopping'
            handle().close()
            assert reasons[-1]==COOPERATIVE_RUN_STOP_REASON
            raise EndInspection()


@pytest.mark.parametrize('state,given,sent', [
    ('failed', 'terminal handle closed before completion', COOPERATIVE_FAILURE_STOP_REASON),
    ('failed', COOPERATIVE_RUN_STOP_REASON, COOPERATIVE_RUN_STOP_REASON),
    ('running', 'terminal handle closed before completion', 'terminal handle closed before completion'),
    ('running', 'terminal deadline exceeded', 'terminal deadline exceeded')])
def test_only_a_failed_stage_turns_an_ordinary_cancel_into_a_bounded_drain(state, given, sent):
    """The execution that recorded its own stage failure lets the other stages finish what
    they already sent. A caller closing early or a deadline still aborts at once."""
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    seen = []
    execution = SimpleNamespace(
        _cancelled=False, _closed=False, _state=state, _fit=None, _cut=None,
        _services=SimpleNamespace(execution_shares=None,journal_service=SimpleNamespace(
            stop_model_admission=lambda reason: seen.append(('admission', reason)))),
        _settle_polled_controls=lambda: None, _drain_publication=lambda: None, _cleanup_grace_ms=lambda: 1000,
        _progress_cleanup_controls=lambda *args: None,
        _endpoint_drain_order=lambda: [SimpleNamespace(cancel=lambda reason, deadline_ms, progress: seen.append(('endpoint', reason)))])
    DataflowExecution.cancel(execution, given)
    assert seen == [('admission', sent), ('endpoint', sent)] and execution._state == 'cancelled'


@pytest.mark.parametrize('reason', [COOPERATIVE_RUN_STOP_REASON, COOPERATIVE_STOP_REASON, COOPERATIVE_FAILURE_STOP_REASON,
                                    'terminal handle closed before completion', 'terminal deadline exceeded'])
def test_original_worker_cancel_reason_survives_cleanup_drain(reason):
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.services.request_limits import cooperative_stop_error
    services=SimpleNamespace(bounds=SimpleNamespace(timeout_ms=1000,max_pending_events=8,
        max_row_bytes=1024,max_batch_bytes=4096,max_resident_bytes=8192),
        store=SimpleNamespace(),assignment=None,check_stop=lambda:None)
    executor=DataflowWorkerExecutor(services=services,mailbox=SimpleNamespace())
    instance=AsyncInstance(lambda value:value,services)
    executor._kernels={'owner':instance}
    executor.cancel(reason,deadline_ms=1000)
    executor.cancel('execution_close',deadline_ms=1000)
    executor.cancel(COOPERATIVE_RUN_STOP_REASON,deadline_ms=1000)
    assert executor._cancel_reason==reason
    expected=cooperative_stop_error(reason)
    actual=instance._cancellation_reason()
    assert (None if actual is None else str(actual))==(None if expected is None else str(expected))
    instance.close()
