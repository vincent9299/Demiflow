"""D12 real callback lifetime is independent of output buffers and waiters."""
import asyncio
from dataclasses import replace
import threading
import time
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.execution_shares import (
    ExecutionGrant, ExecutionLimits, ExecutionShareReclaim, ExecutionShareWakeup,
)
from demiflow.execution.contracts.request_shares import ShareWait
from demiflow.execution.kernels.async_instance import AsyncInstance
from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls, INVOCATION_SCOPE, invoke_callback
from demiflow.execution.worker.execution_slots import _ExecutionSlots
from test_runtime_v3_c import bounds
from test_runtime_v3_inflight_calls import row


OCCURRENCE = 'a' * 64
HOLDER = ('allocation', 'boot')


def wait_until(condition):
    deadline = time.monotonic() + 3
    while not condition():
        if time.monotonic() >= deadline:
            pytest.fail('actual callback/control transition did not complete')
        time.sleep(.005)


def slots(*, shared=False, replica=1, group=None):
    owner = _ExecutionSlots(limits={OCCURRENCE: ExecutionLimits(replica, replica if shared else None, group)},
        declaration_ids={OCCURRENCE: 'declaration'} if shared else {}, bounds=bounds(),
        holder=HOLDER, quota_epoch=3, wake=lambda: None)
    work = SimpleNamespace(work_id='b' * 64)
    owner.bind_work(work, assignment_epoch=11)
    return owner, work


def request(owner):
    while (pending := owner.next_control()) is not None:
        if pending[0] == 'execution_demand':
            owner.accept_reply(pending, None)
        else:
            return pending


def grant(owner, pending, *, number='1', count=None):
    assert pending[0] == 'execution_share_request'
    command = pending[2]
    value = ExecutionGrant(number, 3, HOLDER, command.declaration_id,
                           command.desired if count is None else count)
    owner.accept_reply(pending, value)
    return value


def calls(owner, *, count=1, ordered=False):
    return ConcurrentCalls(count, check_stop=lambda: None, execution_slots=owner,
                           occurrence_id=OCCURRENCE, ordered=ordered)


def test_work_rebind_keeps_original_physical_permits_and_old_finish_is_exact():
    owner, first = slots()
    old = owner.try_begin(OCCURRENCE)
    owner.close_work(first, assignment_epoch=11)
    second = SimpleNamespace(work_id='c' * 64)
    owner.bind_work(second, assignment_epoch=12)
    assert owner.try_begin(OCCURRENCE) is None
    owner.finish(old)
    current = owner.try_begin(OCCURRENCE)
    owner.finish(old)
    assert owner.try_begin(OCCURRENCE) is None
    with pytest.raises(DataflowError, match='Unknown execution permit'):
        owner.finish(current.rsplit('.', 1)[0] + '.999')
    owner.finish(current)


def test_reclaim_returns_only_disabled_idle_slots_then_real_active_completion():
    owner, work = slots(shared=True, replica=2)
    assert owner.try_begin(OCCURRENCE) is None
    value = grant(owner, request(owner))
    permit = owner.try_begin(OCCURRENCE)
    owner.receive_reclaim(ExecutionShareReclaim(3, value.grant_id),
                          work_key=(work.work_id, 11), occurrence_id=OCCURRENCE)
    pending = request(owner)
    assert pending[0] == 'execution_share_return' and pending[2].idle_slots == 1
    assert owner.try_begin(OCCURRENCE) is None
    owner.accept_reply(pending, None)
    owner.finish(permit)
    pending = request(owner)
    assert pending[0] == 'execution_share_return' and pending[2].idle_slots == 1
    owner.accept_reply(pending, None)
    owner.receive_reclaim(ExecutionShareReclaim(3, value.grant_id),
                          work_key=(work.work_id, 11), occurrence_id=OCCURRENCE)
    owner.finish(permit)
    assert not owner._grants


def test_disabled_active_grant_still_reduces_the_next_physical_request():
    owner, work = slots(shared=True, replica=2)
    owner.try_begin(OCCURRENCE)
    value = grant(owner, request(owner))
    active = owner.try_begin(OCCURRENCE)
    owner.receive_reclaim(ExecutionShareReclaim(3, value.grant_id),
                          work_key=(work.work_id, 11), occurrence_id=OCCURRENCE)
    returned = request(owner)
    assert returned[2].idle_slots == 1
    owner.accept_reply(returned, None)
    assert owner.try_begin(OCCURRENCE) is None
    replacement = request(owner)
    assert replacement[0] == 'execution_share_request' and replacement[2].desired == 1
    grant(owner, replacement, number='2')
    second = owner.try_begin(OCCURRENCE)
    assert second is not None and owner.try_begin(OCCURRENCE) is None
    owner.finish(active)
    returned = request(owner)
    assert returned[2].grant_id == value.grant_id and returned[2].idle_slots == 1
    owner.accept_reply(returned, None)
    owner.finish(second)


def test_full_reusable_grant_keeps_local_callbacks_off_the_control_stream():
    owner, work = slots(shared=True)
    owner.try_begin(OCCURRENCE)
    original = grant(owner, request(owner))
    for _ in range(100):
        owner.set_demand(OCCURRENCE, reason='ready', desired=1)
        permit = owner.try_begin(OCCURRENCE)
        assert permit is not None
        owner.finish(permit)
        owner.set_demand(OCCURRENCE, reason='input_wait', desired=0)
        assert owner.next_control() is None
    owner.set_demand(OCCURRENCE, reason='output_blocked', desired=0)
    pending = owner.next_control()
    assert pending[0] == 'execution_demand' and pending[2].reason == 'output_blocked'
    owner.accept_reply(pending, None)
    assert owner.try_begin(OCCURRENCE) is None
    owner.set_demand(OCCURRENCE, reason='ready', desired=1)
    pending = owner.next_control()
    assert pending[0] == 'execution_demand' and pending[2].reason == 'ready'
    owner.accept_reply(pending, None)
    permit = owner.try_begin(OCCURRENCE)
    owner.receive_reclaim(ExecutionShareReclaim(3, original.grant_id),
        work_key=(work.work_id, 11), occurrence_id=OCCURRENCE)
    assert owner.next_control() is None  # The callback still owns the whole grant.
    owner.finish(permit)
    returned = owner.next_control()
    assert returned[0] == 'execution_share_return' and returned[2].idle_slots == 1
    owner.accept_reply(returned, None)


def test_group_input_idle_is_published_without_refunding_its_original_grant():
    owner, _ = slots(shared=True, group='chain')
    owner.try_begin(OCCURRENCE)
    original = grant(owner, request(owner))
    permit = owner.try_begin(OCCURRENCE)
    owner.finish(permit)
    owner.set_demand(OCCURRENCE, reason='input_wait', desired=0)
    pending = owner.next_control()
    assert pending[0] == 'execution_demand' and pending[2].reason == 'input_wait'
    owner.accept_reply(pending, None)
    assert owner.next_control() is None
    assert owner._grants[original.grant_id].remaining == original.slots


def test_local_demand_coalescing_preserves_an_already_sent_transition():
    owner, _ = slots(shared=True, replica=2)
    owner.try_begin(OCCURRENCE)
    grant(owner, request(owner), count=1)  # A partial grant still reports demand.
    owner.set_demand(OCCURRENCE, reason='ready', desired=2)
    first = owner.next_control()
    owner.accept_reply(first, None)
    owner.set_demand(OCCURRENCE, reason='input_wait', desired=0)
    owner.set_demand(OCCURRENCE, reason='ready', desired=2)
    assert owner.next_control()[0] == 'execution_share_request'  # No redundant ready message.
    owner.accept_reply(owner._pending, ShareWait('capacity'))
    owner.set_demand(OCCURRENCE, reason='input_wait', desired=0)
    sent = owner.next_control()
    assert sent[0] == 'execution_demand' and sent[2].reason == 'input_wait'
    owner.set_demand(OCCURRENCE, reason='ready', desired=2)
    owner.accept_reply(sent, None)
    latest = owner.next_control()
    assert latest[0] == 'execution_demand' and latest[2].reason == 'ready'
    assert latest[2].revision > sent[2].revision
    owner.accept_reply(latest, None)


def test_share_wait_needs_exact_original_wakeup_and_a_new_control_sequence():
    owner, work = slots(shared=True)
    owner.try_begin(OCCURRENCE)
    pending = request(owner)
    owner.accept_reply(pending, ShareWait('capacity'))
    assert request(owner) is None
    owner.receive_wakeup(ExecutionShareWakeup(3, pending[2].operation_id),
                         work_key=('d' * 64, 12), occurrence_id=OCCURRENCE)
    assert request(owner) is None
    owner.receive_wakeup(ExecutionShareWakeup(3, pending[2].operation_id),
                         work_key=(work.work_id, 11), occurrence_id=OCCURRENCE)
    retry = request(owner)
    assert int(retry[2].operation_id) > int(pending[2].operation_id)
    grant(owner, retry)
    permit = owner.try_begin(OCCURRENCE)
    assert permit is not None
    owner.finish(permit)


@pytest.mark.parametrize('early', ['exact', 'old_operation', 'old_work'])
def test_wakeup_before_wait_reply_is_kept_only_for_the_original_pending_request(early):
    owner, work = slots(shared=True)
    owner.try_begin(OCCURRENCE)
    first = request(owner)
    owner.accept_reply(first, ShareWait('capacity'))
    owner.receive_wakeup(ExecutionShareWakeup(3, first[2].operation_id),
        work_key=(work.work_id, 11), occurrence_id=OCCURRENCE)
    pending = request(owner)
    operation = first[2].operation_id if early == 'old_operation' else pending[2].operation_id
    key = ('c' * 64, 10) if early == 'old_work' else (work.work_id, 11)
    # The IO thread can deliver this notice before _serve_work consumes the
    # already-resolved RPC Future and installs its ShareWait reply.
    owner.receive_wakeup(ExecutionShareWakeup(3, operation), work_key=key, occurrence_id=OCCURRENCE)
    owner.accept_reply(pending, ShareWait('capacity'))
    retry = request(owner)
    if early == 'exact':
        assert retry is not None and int(retry[2].operation_id) > int(pending[2].operation_id)
    else:
        assert retry is None


def test_additional_grants_reuse_physical_capacity_but_keep_original_reclaim_owner():
    owner, first = slots(shared=True, replica=2)
    owner.try_begin(OCCURRENCE)
    initial = grant(owner, request(owner), count=1)
    first_permit = owner.try_begin(OCCURRENCE)
    assert owner.try_begin(OCCURRENCE) is None
    additional = request(owner)
    assert additional[2].desired == 1
    grant(owner, additional, number='2')
    owner.close_work(first, assignment_epoch=11)
    second = SimpleNamespace(work_id='c' * 64)
    owner.bind_work(second, assignment_epoch=12)
    second_permit = owner.try_begin(OCCURRENCE)
    assert second_permit is not None and owner.try_begin(OCCURRENCE) is None
    with pytest.raises(DataflowError, match='original grant owner'):
        owner.receive_reclaim(ExecutionShareReclaim(3, initial.grant_id),
                              work_key=(second.work_id, 12), occurrence_id=OCCURRENCE)
    owner.receive_reclaim(ExecutionShareReclaim(3, initial.grant_id),
                          work_key=(first.work_id, 11), occurrence_id=OCCURRENCE)
    assert owner.next_control() is None  # No idle slot was falsely returned.
    owner.finish(first_permit)
    pending = owner.next_control()
    assert pending[0] == 'execution_share_return' and pending[3] == (first, 11)
    owner.accept_reply(pending, None)
    owner.finish(second_permit)


def test_scalar_returns_permit_before_the_original_output_queue_drains():
    owner, _ = slots()
    queue = calls(owner)
    returned = threading.Event()
    def compute(slot):
        value = invoke_callback(lambda _: row(1), None)
        returned.set()
        yield value
    try:
        list(queue.submit(compute, scope=lambda _: 'd' * 64, input=row(0)))
        assert returned.wait(2)
        permit = owner.try_begin(OCCURRENCE)
        assert permit is not None  # _END may still be behind an unconsumed row.
        assert queue.pending
        owner.finish(permit)
    finally:
        queue.close(timeout=2)


def test_finished_scalar_reuses_local_idle_and_reclaims_without_business_poll():
    owner, work = slots(shared=True)
    owner.try_begin(OCCURRENCE)
    original = grant(owner, request(owner))
    queue = calls(owner)
    entered, release, returned = threading.Event(), threading.Event(), threading.Event()
    def callback(_):
        entered.set()
        assert release.wait(2)
        return row(1)
    def compute(slot):
        value = invoke_callback(callback, None)
        returned.set()
        yield value
    try:
        assert list(queue.submit(compute, scope=lambda _: 'd' * 64, input=row(0))) == []
        assert entered.wait(2)
        assert owner._demand[OCCURRENCE].desired == 1
        release.set()
        assert returned.wait(2)
        # No poll/finish: the same business thread could be blocked in C while
        # B's unconsumed scalar result remains in its original bounded queue.
        assert queue.pending and owner._demand[OCCURRENCE].desired == 0
        assert owner.next_control() is None
        owner.receive_reclaim(ExecutionShareReclaim(3, original.grant_id),
            work_key=(work.work_id, 11), occurrence_id=OCCURRENCE)
        pending = owner.next_control()
        assert pending[0] == 'execution_share_return' and pending[2].idle_slots == 1
        owner.accept_reply(pending, None)
    finally:
        release.set()
        queue.close(timeout=2)


@pytest.mark.parametrize('callback_error', [False, True])
def test_callback_or_result_conversion_failure_returns_exactly_one_permit(callback_error):
    owner, _ = slots()
    queue = calls(owner)
    def callback(_):
        if callback_error:
            raise ValueError('business failed')
        return object()
    def compute(slot):
        invoke_callback(callback, None)
        raise ValueError('invalid output')
        yield  # Keep the original executor generator shape.
    try:
        with pytest.raises(ValueError, match='business failed|invalid output'):
            list(queue.submit(compute, scope=lambda _: 'd' * 64, input=row(0)))
            list(queue.finish())
        permit = owner.try_begin(OCCURRENCE)
        assert permit is not None and owner._active[OCCURRENCE] == 1
        owner.finish(permit)
    finally:
        queue.close(timeout=2)


def test_generator_holds_one_permit_across_yields_until_actual_close():
    owner, _ = slots()
    queue = calls(owner)
    started, closed = threading.Event(), threading.Event()
    def generator(_):
        try:
            started.set()
            yield row(1)
            yield row(2)
            yield row(3)
        finally:
            closed.set()
    def compute(slot):
        yield from invoke_callback(generator, None)
    try:
        list(queue.submit(compute, scope=lambda _: 'd' * 64, input=row(0)))
        assert started.wait(2)
        assert owner.try_begin(OCCURRENCE) is None
        queue.close(timeout=2)
        assert closed.is_set()
        permit = owner.try_begin(OCCURRENCE)
        assert permit is not None
        owner.finish(permit)
    finally:
        queue.close(timeout=2)


def test_controlled_restored_jobs_wait_without_resubmitting_threads_or_changing_paid_scope():
    owner, _ = slots(shared=True, replica=2)
    queue = calls(owner, count=2, ordered=True)
    attempts, started = [], []
    original = owner.try_begin
    def begin(occurrence):
        attempts.append(occurrence)
        return original(occurrence)
    owner.try_begin = begin
    images = [{'slot': index, 'input': row(index), 'scope': str(index + 1) * 64, 'emitted': 0}
              for index in range(2)]
    def compute(slot, input):
        def callback(_):
            started.append((slot, INVOCATION_SCOPE.get()))
            return input
        yield invoke_callback(callback, input)
    try:
        queue.restore(images, slots=[], compute=compute)
        wait_until(lambda: len(attempts) == 1)
        for _ in range(20):
            assert not queue.poll_ready()
            assert list(queue.poll()) == []
        assert len(attempts) == 1 and not started
        assert queue.snapshot() == images
        grant(owner, request(owner))
        assert queue.poll_ready()
        assert list(queue.finish()) == [row(0), row(1)]
        assert started == [(0, '1' * 64), (1, '2' * 64)]
    finally:
        queue.close(timeout=2)


@pytest.mark.parametrize('cancel', [False, True])
def test_async_owned_to_thread_keeps_permit_after_root_return_or_waiter_cancel(cancel):
    owner, _ = slots()
    queue = calls(owner)
    started, release, stop = threading.Event(), threading.Event(), threading.Event()
    def blocking():
        started.set()
        assert release.wait(3)
    async def callback(value):
        asyncio.create_task(asyncio.to_thread(blocking))
        return value
    def check_stop():
        if stop.is_set():
            raise DataflowError('CANCELLED', 'controlled test cancellation')
    services = SimpleNamespace(bounds=SimpleNamespace(timeout_ms=2000), check_stop=check_stop)
    instance = AsyncInstance(callback, services)
    def compute(slot):
        yield invoke_callback(instance, row(1))
    try:
        list(queue.submit(compute, scope=lambda _: 'e' * 64, input=row(0)))
        assert started.wait(2)
        if cancel:
            stop.set()
            wait_until(lambda: queue.jobs[0][1].qsize() > 0)
        assert owner.try_begin(OCCURRENCE) is None
        assert not owner.callbacks_idle(OCCURRENCE)
        release.set()
        wait_until(lambda: owner._active[OCCURRENCE] == 0)
        assert owner.callbacks_idle(OCCURRENCE)
        if cancel:
            with pytest.raises(DataflowError):
                list(queue.finish())
        else:
            assert list(queue.finish()) == [row(1)]
    finally:
        release.set()
        queue.close(timeout=2)
        instance.close()


def test_shared_service_task_is_not_owned_or_cancelled_by_the_first_row():
    owner, _ = slots()
    queue = calls(owner)
    live, closed = threading.Event(), threading.Event()
    async def service():
        live.set()
        try:
            await asyncio.Event().wait()
        finally:
            closed.set()
    async def callback(value):
        instance.create_service_task(service())
        await asyncio.sleep(0)
        return value
    instance = AsyncInstance(callback, SimpleNamespace(bounds=SimpleNamespace(timeout_ms=2000), check_stop=lambda: None))
    instance.start()
    def compute(slot):
        yield invoke_callback(instance, row(1))
    try:
        list(queue.submit(compute, scope=lambda _: 'f' * 64, input=row(0)))
        assert list(queue.finish()) == [row(1)]
        assert live.is_set() and not closed.is_set()
        assert owner._active[OCCURRENCE] == 0
    finally:
        queue.close(timeout=2)
        instance.close()
    assert closed.is_set()


def test_cancel_waiting_share_retires_the_original_job_without_a_callback():
    owner, _ = slots(shared=True)
    queue, started = calls(owner), []
    list(queue.submit(lambda _: started.append(True), scope=lambda _: 'a' * 64, input=row(0)))
    wait_until(lambda: owner.next_control() is not None)
    queue.close(timeout=.1)
    assert started == [] and not queue.jobs and owner._active[OCCURRENCE] == 0


@pytest.mark.parametrize('kind', ['MapOp', 'MapBatchesOp'])
def test_real_kernel_controlled_one_slot_waits_and_fixed_batch_uses_one_permit(kind):
    from test_runtime_v3_k import spec, program, rec, rows_of
    from test_module_09_kernel_work_binding import bound_services as services
    from demiflow.execution.contracts.dataflow import InputPort
    from demiflow.execution.kernels.operator import OperatorKernel

    owner, _ = slots(shared=True)
    observed = []
    def callback(value):
        observed.append(owner._active[OCCURRENCE])
        return value
    svc = services(programs={'fn': replace(program(callback), load_private=lambda: callback)})
    svc.execution_slots = owner
    config = dict(program='fn', occurrence_id=OCCURRENCE, concurrency=1,
                  control_declaration_id='declaration', node_concurrency=1)
    if kind == 'MapBatchesOp':
        config.update(batch_size=2)
    kernel = OperatorKernel(spec(kind, config, inputs=[InputPort('input', 'incremental', 'none', None)]),
                            services=svc, partition_id='p0')
    try:
        kernel.start()
        assert kernel._calls is not None
        assert list(kernel.push('input', rec({'v': 1}))) == []
        if kind == 'MapBatchesOp':
            assert list(kernel.push('input', rec({'v': 2}))) == []
        wait_until(lambda: bool(owner._needs))
        assert observed == []
        grant(owner, request(owner))
        output = list(kernel.finish('input'))
        assert rows_of(output) == ([{'v': 1}, {'v': 2}] if kind == 'MapBatchesOp' else [{'v': 1}])
        assert observed == [1] and owner._active[OCCURRENCE] == 0
    finally:
        kernel.close()


def test_existing_worker_service_pump_is_the_only_execution_rpc_owner():
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from test_runtime_v3_k import services

    worker = DataflowWorkerExecutor(services=services(), mailbox=SimpleNamespace())
    owner, work = slots(shared=True)
    owner._wake = worker._wake_execution_control
    worker._execution_slots = owner
    commands = []
    def execute(kind, command, *, occurrence_id):
        commands.append((kind, threading.current_thread().name))
        if kind == 'execution_share_request':
            return ExecutionGrant('1', 3, HOLDER, command.declaration_id, command.desired)
        return None
    worker._execution_ports[(work.work_id, 11)] = SimpleNamespace(execution_control=execute)
    service = threading.Thread(target=worker._serve_work, name='original-worker-service')
    service.start()
    try:
        assert owner.try_begin(OCCURRENCE) is None
        wait_until(lambda: bool(owner._grants))
        permit = owner.try_begin(OCCURRENCE)
        assert permit is not None
        assert {thread for _, thread in commands} == {'original-worker-service'}
        assert [kind for kind, _ in commands] == ['execution_demand', 'execution_share_request']
        worker.cancel('test cancellation', deadline_ms=1000)
        with pytest.raises(DataflowError, match='closed|active work'):
            owner.try_begin(OCCURRENCE)
        assert owner._active[OCCURRENCE] == 1
        owner.finish(permit)
        assert owner._active[OCCURRENCE] == 0
    finally:
        worker._cancel_event.set()
        # Logical cancellation leaves the original control service available
        # for cleanup/ACKs. This fixture also owns its physical service exit.
        with worker._work_condition:
            worker._service_stop = True
            worker._work_condition.notify_all()
        service.join(2)
        assert not service.is_alive()


def test_original_service_resumes_granted_job_without_business_poll():
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from test_runtime_v3_k import services
    worker = DataflowWorkerExecutor(services=services(), mailbox=SimpleNamespace())
    owner, work = slots(shared=True)
    owner._wake = worker._wake_execution_control
    worker._execution_slots = owner
    queue, ran = calls(owner), threading.Event()
    worker._kernels[(OCCURRENCE, 'p0')] = SimpleNamespace(_calls=queue)
    def execute(kind, command, *, occurrence_id):
        if kind == 'execution_share_request':
            return ExecutionGrant('1', 3, HOLDER, command.declaration_id, command.desired)
        return None
    worker._execution_ports[(work.work_id, 11)] = SimpleNamespace(execution_control=execute)
    def compute(slot):
        def callback(_):
            ran.set()
            return row(1)
        yield invoke_callback(callback, None)
    assert list(queue.submit(compute, scope=lambda _: 'e' * 64, input=row(0))) == []
    wait_until(lambda: bool(owner._needs))
    service = threading.Thread(target=worker._serve_work)
    service.start()
    try:
        # The real business thread can be blocked in upstream A.submit. C must
        # start when its grant arrives, without that thread calling C.poll.
        assert ran.wait(2)
        assert list(queue.finish()) == [row(1)]
    finally:
        worker.cancel('test cancellation', deadline_ms=1000)
        with worker._work_condition:
            worker._service_stop = True
            worker._work_condition.notify_all()
        service.join(2)
        queue.close(timeout=2)
        assert not service.is_alive()


def test_controlled_serial_task_preserves_instance_rotation_and_original_state():
    from test_runtime_v3_k import spec, program, InputPort, rec, rows_of
    from test_module_09_kernel_work_binding import bound_services as services
    class Number:
        def __init__(self): self.count = 0
        def __call__(self, row):
            self.count += 1
            return {**row, 'within_task': self.count}
    from demiflow.data.plan import CallableSpec
    from demiflow.execution.kernels.operator import OperatorKernel

    owner, _ = slots(shared=True)
    owner.try_begin(OCCURRENCE)
    grant(owner, request(owner))
    svc = services(programs={'fn': program(CallableSpec.create(Number))})
    svc.execution_slots = owner
    kernel = OperatorKernel(spec('MapOp', dict(program='fn', task_batch_rows=3,
        occurrence_id=OCCURRENCE, concurrency=1, node_concurrency=1,
        control_declaration_id='declaration'), state='adapter',
        inputs=[InputPort('input', 'incremental')]), services=svc, partition_id='p0')
    try:
        kernel.start()
        result = []
        for index in range(7):
            result.extend(kernel.push('input', rec({'i': index}, sequence=index)))
        result.extend(kernel.finish('input'))
        assert [value['within_task'] for value in rows_of(result)] == [1, 2, 3, 1, 2, 3, 1]
        assert owner._active[OCCURRENCE] == 0
    finally:
        kernel.close()


def test_real_journal_execution_return_preserves_empty_ack_after_original_work_closed():
    from demiflow.execution.worker.runtime import WorkerJournalClient
    from demiflow.execution.contracts.execution_shares import ExecutionShareReturn
    from demiflow.execution.contracts.dataflow import ControlReply, thaw_record_value
    from demiflow.execution.contracts.dataflow_codec import worker_rpc_id

    events = []
    def request_event(event, *, deadline_ms):
        events.append(event)
        return ControlReply(event.operation_id, 'ok', None, None, None)
    transport = SimpleNamespace(request=request_event)
    lease = SimpleNamespace(allocation_id=HOLDER[0], boot_id=HOLDER[1])
    root = WorkerJournalClient(transport=transport, lease=lease, bounds=bounds(), action_id='action')
    root._grant_doc = dict(run_id='run', attempt=3, fence='fence', scope_id='scope')
    binding = ('b' * 64, 11)
    root._active_work = binding
    view = WorkerJournalClient(transport=transport, lease=lease, bounds=root._bounds,
                               action_id='action', work_binding=binding, owner=root)
    view.close_work()
    assert view.execution_control('execution_share_return', ExecutionShareReturn('1', 1, '2', 3)) is None
    event = events[0]
    assert set(event.payload) == {'occurrence_id', 'command'}
    assert event.payload['occurrence_id'] is None
    assert event.work_id == binding[0] and event.assignment_epoch == binding[1]
    assert event.operation_id == worker_rpc_id(run_id='run', action_id='action', attempt=3,
        fence='fence', allocation_id=HOLDER[0], boot_id=HOLDER[1], work_id=binding[0],
        assignment_epoch=binding[1], kind=event.kind, payload=thaw_record_value(event.payload))


def notice_binding(work, epoch):
    from demiflow.execution.contracts.execution_shares import WorkerBinding
    return WorkerBinding('run', 3, 'fence', 'action', *HOLDER, work.work_id, epoch, (OCCURRENCE,))


def notice_worker(owner, work, epoch):
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from test_runtime_v3_k import services
    worker = DataflowWorkerExecutor(services=services(bounds=bounds()), mailbox=SimpleNamespace())
    worker.assignment = SimpleNamespace(run_id='run', attempt=3, fence='fence', action_id='action',
        lease=SimpleNamespace(allocation_id=HOLDER[0], boot_id=HOLDER[1]))
    worker._execution_slots = owner
    worker._work_binding = (work, epoch)
    return worker


@pytest.mark.parametrize('field', ['run_id', 'attempt', 'fence', 'action_id', 'allocation_id', 'boot_id'])
def test_worker_notice_checks_every_original_physical_identity_before_waking(field):
    from demiflow.execution.contracts.execution_shares import encode_worker_execution_share_notice
    owner, work = slots(shared=True)
    worker = notice_worker(owner, work, 11)
    owner.try_begin(OCCURRENCE)
    pending = request(owner)
    owner.accept_reply(pending, ShareWait('capacity'))
    notice = encode_worker_execution_share_notice(notice_binding(work, 11), OCCURRENCE,
        ExecutionShareWakeup(3, pending[2].operation_id), bounds=bounds())
    bad = {**notice, field: 4 if field == 'attempt' else 'different'}
    with pytest.raises(DataflowError, match='physical Worker|epoch'):
        worker.receive(bad)
    assert request(owner) is None
    worker.receive(notice)
    assert int(request(owner)[2].operation_id) > int(pending[2].operation_id)


def test_wire_old_work_wakeup_cannot_retry_new_work_wait():
    from demiflow.execution.contracts.execution_shares import encode_worker_execution_share_notice
    owner, first = slots(shared=True)
    worker = notice_worker(owner, first, 11)
    owner.try_begin(OCCURRENCE)
    old = request(owner)
    owner.accept_reply(old, ShareWait('capacity'))
    old_notice = encode_worker_execution_share_notice(notice_binding(first, 11), OCCURRENCE,
        ExecutionShareWakeup(3, old[2].operation_id), bounds=bounds())
    owner.close_work(first, assignment_epoch=11)
    second = SimpleNamespace(work_id='c' * 64)
    owner.bind_work(second, assignment_epoch=12)
    worker._work_binding = (second, 12)
    owner.try_begin(OCCURRENCE)
    current = request(owner)
    owner.accept_reply(current, ShareWait('capacity'))
    generation = owner.generation
    worker.receive(old_notice)
    assert owner.generation == generation and request(owner) is None
    notice = encode_worker_execution_share_notice(notice_binding(second, 12), OCCURRENCE,
        ExecutionShareWakeup(3, current[2].operation_id), bounds=bounds())
    worker.receive(notice)
    assert int(request(owner)[2].operation_id) > int(current[2].operation_id)


def test_wire_reclaim_keeps_initial_work_and_occurrence_after_physical_reuse():
    from demiflow.execution.contracts.execution_shares import encode_worker_execution_share_notice
    owner, first = slots(shared=True)
    worker = notice_worker(owner, first, 11)
    owner.try_begin(OCCURRENCE)
    value = grant(owner, request(owner))
    owner.close_work(first, assignment_epoch=11)
    second = SimpleNamespace(work_id='c' * 64)
    owner.bind_work(second, assignment_epoch=12)
    worker._work_binding = (second, 12)
    permit = owner.try_begin(OCCURRENCE)
    reclaim = ExecutionShareReclaim(3, value.grant_id)
    incorrect = encode_worker_execution_share_notice(notice_binding(second, 12), OCCURRENCE,
                                                      reclaim, bounds=bounds())
    with pytest.raises(DataflowError, match='original grant owner'):
        worker.receive(incorrect)
    notice = encode_worker_execution_share_notice(notice_binding(first, 11), OCCURRENCE,
                                                   reclaim, bounds=bounds())
    for occurrence in (None, 'd' * 64):
        with pytest.raises(DataflowError, match='original grant owner'):
            worker.receive({**notice, 'occurrence_id': occurrence})
    worker.receive(notice)
    assert owner._grants[value.grant_id].disabled and owner._active[OCCURRENCE] == 1
    assert owner.next_control() is None
    owner.finish(permit)
    pending = owner.next_control()
    assert pending[0] == 'execution_share_return' and pending[3] == (first, 11)
    owner.accept_reply(pending, None)
    worker.receive(notice)  # Retired retransmission cannot remove other capacity.


def test_consuming_output_reopens_demand_without_an_empty_followup_poll():
    owner, _ = slots(shared=True)
    queue = calls(owner)
    release = threading.Event()
    def compute(slot):
        yield row(0)
        assert release.wait(3)
    try:
        assert list(queue.submit(compute, scope=lambda _: 'a' * 64, input=row(0))) == []
        wait_until(lambda: queue._call_states[0]['generation'] is not None)
        grant(owner, request(owner))
        assert queue.poll_ready()
        queue._activate_controlled()
        wait_until(lambda: queue.jobs[0][1].full())
        output = queue.poll()
        assert next(output) == row(0)
        assert owner._demand[OCCURRENCE].reason == 'output_blocked'
        output.close()
        assert owner._demand[OCCURRENCE].reason == 'ready'
        assert queue.pending and not queue.poll_ready()
        release.set()
        assert list(queue.finish()) == []
    finally:
        release.set()
        queue.close(timeout=3)
