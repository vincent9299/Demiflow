"""Original async service replies remain deliverable during K3 worker cleanup."""
from dataclasses import fields, replace
import select
import threading
import time
from concurrent.futures import Future
import pytest
from types import SimpleNamespace

from demiflow.execution.hosts.endpoints import LocalHostEndpoint
from demiflow.execution.contracts.dataflow_codec import _thaw_json
from test_release_work_authority import _bound_worker
from test_native_request_budget import _command, _declarations
from demiflow.execution.worker.runtime import WorkerJournalClient


def _configure(authority):
    original = authority._bounds
    _declarations(authority)
    authority._bounds = original


def event(authority, client, reservation):
    command = _command(authority, reservation)
    payload = {field.name: _thaw_json(getattr(command, field.name)) for field in fields(command)}
    return client._event("native_request", command.operation_id, payload)


def charged(authority):
    journal = authority._journal
    with journal._connection() as db:
        count = db.execute("SELECT count(*) FROM runtime_reservations WHERE name=?", ("requests",)).fetchone()[0]
        assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None
    return journal.budget_consumed("requests"), count


@pytest.mark.parametrize('transport',['direct','thread'])
def test_late_reply_drain_preserves_other_worker_boot_and_original_notify(tmp_path,monkeypatch,transport):
    with _bound_worker(tmp_path/'run', configure=_configure) as (_,authority,lease,work,client,store):
        other=replace(lease,allocation_id='worker-2',boot_id='boot-2')
        authority.register_worker(other,('occurrence',),work=work,assignment_epoch=4)
        other_root=WorkerJournalClient(transport=client._root._transport,lease=other,
            bounds=authority._bounds,action_id=authority._action.action_id)
        other_root._grant_doc=dict(client._root._grant_doc)
        other_client=other_root.bind_work(work,assignment_epoch=4)
        first=event(authority,client,'own')
        second=event(authority,other_client,'other')
        entered,release=threading.Event(),threading.Event()
        dispatch=authority.dispatch
        def delayed(request):
            if request==first:
                entered.set()
                assert release.wait(5)
            return dispatch(request)
        monkeypatch.setattr(authority,'dispatch',delayed)
        assert authority.submit(first) and entered.wait(2)
        assert authority.submit(second)
        def await_replies(count):
            deadline=time.monotonic()+3
            while time.monotonic()<deadline:
                with authority._lock:
                    if len(authority._completed)==count:return
                time.sleep(.005)
            raise AssertionError('Original service reply did not finish')
        try:
            await_replies(1)
            with authority._lock:original=tuple(authority._completed)
            assert authority.poll_worker_replies(max_replies=4,allocation_id=lease.allocation_id,boot_id=lease.boot_id)==()
            release.set()
            await_replies(2)
            assert authority.poll_worker_replies(max_replies=4,allocation_id=lease.allocation_id,boot_id='stale-boot')==()
            assert select.select([authority.reply_waitable()],[],[],0)[0]
            from demiflow.execution.hosts.thread import ThreadHostEndpoint
            host=ThreadHostEndpoint if transport=='thread' else LocalHostEndpoint
            endpoint=host.__new__(host)
            endpoint._transport_endpoint = None
            endpoint._control_residency = endpoint._frame_admission = None
            endpoint._allocation_id,endpoint._boot_id=lease.allocation_id,lease.boot_id
            endpoint._services=SimpleNamespace(journal_service=authority,bounds=authority._bounds,
                policy=SimpleNamespace(control_timeout_ms=1000))
            delivered=[];endpoint.deliver_reply=delivered.append
            if transport=='thread':
                completion=Future()
                endpoint._connector=SimpleNamespace(units={lease.allocation_id:SimpleNamespace(
                    submit=lambda *args:completion)},pull=lambda *a,**kw:())
                endpoint._k3_envelope=lambda kind,payload:{}
                endpoint._accept_final_observations=lambda result:None
                def deliver(reply):
                    delivered.append(reply)
                    completion.set_result({'receipt':{'status':'ok'}})
                endpoint.deliver_reply=deliver
                assert endpoint._send_k3('Cancel',{'reason':'cooperative:run_cancelled'})=={'status':'ok'}
                assert endpoint._cleanup_completed
            else:
                endpoint.deliver_pending_journal_replies()
            assert len(delivered)==1 and delivered[0].operation_id==first.operation_id
            assert delivered[0].status=='ok'
            with authority._lock:
                assert tuple(authority._completed)==original
                assert second.operation_id in authority._pending_payloads
                assert first.operation_id not in authority._pending_payloads
            assert select.select([authority.reply_waitable()],[],[],0)[0]
            remaining=authority.poll_replies(max_replies=4)
            assert remaining==original and remaining[0].allocation_id=='worker-2'
            authority.acknowledge_reply(remaining[0])
            assert not select.select([authority.reply_waitable()],[],[],0)[0]
            endpoint.deliver_pending_journal_replies()
            assert len(delivered)==1 and charged(authority)==(2,2)
        finally:release.set()


@pytest.mark.parametrize('reason',['cooperative:operator_stop_file','cooperative:run_cancelled','cooperative:action_failed'])
def test_early_stopped_reserve_returns_original_error_reply_and_releases_waiter(tmp_path,reason):
    from concurrent.futures import ThreadPoolExecutor
    from demiflow.execution.worker.mailbox import ControlMailbox
    from demiflow.execution.contracts.dataflow_failures import restore_failure
    from demiflow.services.request_limits import ServiceStopped
    with _bound_worker(tmp_path/'run', configure=_configure) as (_,authority,lease,work,client,store):
        admitted=event(authority,client,'admitted')
        assert authority.dispatch(admitted).status=='ok'
        authority.stop_model_admission(reason)
        stopped=event(authority,client,'stopped')
        mailbox=ControlMailbox(bounds=authority._bounds,check_stop=lambda:None)
        endpoint=LocalHostEndpoint.__new__(LocalHostEndpoint)
        endpoint._allocation_id,endpoint._boot_id=lease.allocation_id,lease.boot_id
        endpoint._assignment=stopped
        endpoint._work_binding=(work.work_id,3)
        endpoint._services=SimpleNamespace(journal_service=authority,bounds=authority._bounds)
        endpoint.deliver_reply=mailbox.deliver
        with ThreadPoolExecutor(1) as pool:
            waiter=pool.submit(mailbox.request,stopped,deadline_ms=2000)
            try:
                until=time.monotonic()+1
                events=()
                while not events and time.monotonic()<until:
                    events=mailbox.drain(max_events=1)
                    if not events:time.sleep(.001)
                assert events==(stopped,)
                endpoint._early_event(stopped)
                reply=waiter.result(1)
                assert reply.status=='error' and reply.operation_id==stopped.operation_id
                error=restore_failure(dict(reply.payload))
                assert type(error) is ServiceStopped and str(error)==reason.split(':',1)[1]
                assert charged(authority)==(1,1)
                assert not mailbox._pending
            finally:
                mailbox.cancel_pending()
                mailbox.close()


def test_rpc_after_failed_event_in_same_poll_still_receives_its_reply():
    from collections import deque
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow_errors import DataflowError

    driver = DataflowExecution.__new__(DataflowExecution)
    failed = SimpleNamespace(kind='failure', allocation_id='worker')
    rpc = SimpleNamespace(kind='artifact', allocation_id='worker')
    worker_eoi = SimpleNamespace(kind='eoi', allocation_id='worker', payload={'scope': 'worker'})
    edge_eoi = SimpleNamespace(kind='eoi', allocation_id='worker', payload={'scope': 'edge'})
    finished = SimpleNamespace(kind='work_finished', allocation_id='worker')
    released = SimpleNamespace(kind='work_released', allocation_id='worker')
    returned = []
    release_attempts = []
    driver._polled_events = deque()
    driver._control_residency = None
    driver._bounds = SimpleNamespace(max_pending_events=4)
    driver._services = SimpleNamespace(execution_shares=None, journal_service=SimpleNamespace(
        poll_replies=lambda **kwargs: (), dispatch_reply=lambda event: ('reply', event),
        control_account_bound=lambda: False, acknowledge_inline_reply=lambda event: None))
    driver._endpoints = {'worker': SimpleNamespace(
        poll=lambda **kwargs: [failed, worker_eoi, edge_eoi, finished, released, rpc],
        deliver_reply=returned.append)}
    driver._validate_event = lambda event: None
    driver._update_checkpoint_wait_clock = lambda: None

    def fail(event):
        if event is failed:
            raise ValueError('stage failed')
        release_attempts.append(event)
        if event is released and not returned:
            raise DataflowError('CAPACITY_PENDING', 'Original RPC remains owned', retryable=True)

    driver._handle_event = fail
    with pytest.raises(ValueError, match='stage failed'):
        driver._poll_control(time.monotonic() + 1)
    assert driver._settle_polled_controls() is None
    assert list(driver._polled_events) == [released]
    assert release_attempts == [worker_eoi, finished, released]
    assert driver._settle_polled_controls() is None
    assert release_attempts == [worker_eoi, finished, released, released]
    assert returned == [('reply', rpc)] and not driver._polled_events
