"""Active memory batches share the original saver without aligning operators."""
from types import SimpleNamespace
import threading

import pytest

from test_operator_checkpoint_worker import controller, slot, receive


def clock(monkeypatch):
    import demiflow.execution.worker.operator_checkpoints as module
    now = [100.0]
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: now[0]))
    return now


def test_small_updates_coalesce_before_any_registration_and_oldest_deadline_does_not_slide(monkeypatch):
    now = clock(monkeypatch)
    registered, state = [], [0]
    owner, workspace, wake, saved = controller(register=registered.append)
    local = slot('a', flush_delay_seconds=1,
        capture=lambda candidate: SimpleNamespace(value=state[0]))
    owner.add(local)
    before = workspace.query()
    try:
        for n in range(1, 5):
            now[0] = 100 + n / 10
            with local.mutation():
                state[0] = n
            assert not owner.schedule()
            assert not registered and local.current is None
            assert workspace.query() == before
        assert owner.next_wakeup() == 101.1
        now[0] = 101.1
        assert not owner.schedule() and len(registered) == 1
        owner.registered(registered[0])
        assert owner.schedule()
        receive(owner, wake)
        assert saved[0][1] == 4
        owner.confirm(saved[0][0])
        assert local.current is None and not local.dirty and workspace.query() == before
    finally:
        owner.stop(deadline=owner.deadline)


@pytest.mark.parametrize('reason', ['pressure', 'final'])
def test_one_units_pressure_or_finish_flushes_without_advancing_its_neighbor(monkeypatch, reason):
    now = clock(monkeypatch)
    owner, workspace, wake, saved = controller()
    a, b = slot('a', flush_delay_seconds=1), slot('b', flush_delay_seconds=1)
    owner.add(a); owner.add(b)
    try:
        for item in (a, b):
            with item.mutation():
                pass
        if reason == 'pressure':
            a.flush_pressure = lambda: True
        else:
            a.complete()
        assert owner.schedule()
        receive(owner, wake)
        owner.confirm(saved[0][0])
        assert saved[0][1] == 'a' and b.current is None and b.dirty
        assert not owner.schedule()
        now[0] += 1
        assert owner.schedule()
        receive(owner, wake)
        owner.confirm(saved[1][0])
        assert saved[1][1] == 'b'
    finally:
        owner.stop(deadline=owner.deadline)
    assert workspace.query() == workspace.limit


def test_slow_background_write_keeps_one_immutable_batch_and_a_live_bounded_tail(monkeypatch):
    now = clock(monkeypatch)
    entered, release = threading.Event(), threading.Event()
    state, pressure = [1], [True]
    def persist(handle, **kwargs):
        entered.set()
        assert release.wait(3)
        return handle.value
    owner, workspace, wake, saved = controller()
    local = slot('a', flush_delay_seconds=1, persist=persist,
        capture=lambda candidate: SimpleNamespace(value=state[0]))
    local.flush_pressure = lambda: pressure[0]
    owner.add(local)
    try:
        with local.mutation():
            pass
        assert owner.schedule() and entered.wait(1)
        pressure[0] = False
        for n in range(2, 30):
            now[0] = 100.1
            with local.mutation():
                state[0] = n
            assert not owner.schedule()
        release.set()
        receive(owner, wake)
        assert saved[0][1] == 1 and local.version == 0
        owner.confirm(saved[0][0])
        assert not owner.schedule() and local.dirty
        now[0] = 101.1
        assert owner.schedule()
        receive(owner, wake)
        assert saved[1][1] == 29
        owner.confirm(saved[1][0])
    finally:
        release.set()
        owner.stop(deadline=owner.deadline)
    assert workspace.query() == workspace.limit


def test_expired_batch_waits_for_a_real_safe_point_without_busy_wakeup(monkeypatch):
    now = clock(monkeypatch)
    safe = [False]
    owner, workspace, wake, saved = controller()
    local = slot('a', flush_delay_seconds=1, safe=lambda: safe[0])
    owner.add(local)
    try:
        with local.mutation():
            pass
        now[0] = 102
        assert not owner.schedule()
        assert owner.next_wakeup() > now[0]
        with local.mutation():
            safe[0] = True
        assert owner.schedule()
        receive(owner, wake)
        owner.confirm(saved[0][0])
    finally:
        owner.stop(deadline=owner.deadline)


def test_shared_state_batches_only_its_existing_atomic_boundary(monkeypatch):
    now = clock(monkeypatch)
    owner, workspace, wake, saved = controller()
    a, b, other = (slot(name, flush_delay_seconds=1) for name in ('a', 'b', 'other'))
    for item in (a, b, other):
        owner.add(item)
    owner.add_group((a.unit_id, b.unit_id))
    try:
        for item in (a, other):
            with item.mutation():
                pass
        assert not owner.schedule() and all(item.current is None for item in (a, b, other))
        a.flush_pressure = lambda: True
        assert owner.schedule()
        receive(owner, wake)
        assert owner.schedule()
        receive(owner, wake)
        assert {value for _, value in saved} == {'a', 'b'}
        assert {candidate['version'] for candidate, _ in saved} == {1}
        for candidate, _ in saved:
            owner.confirm(candidate)
        assert other.current is None and not owner.schedule()
    finally:
        owner.stop(deadline=owner.deadline)
    assert workspace.query() == workspace.limit


def test_cancellation_before_flush_does_not_publish_the_buffered_progress(monkeypatch):
    clock(monkeypatch)
    registrations = []
    owner, workspace, wake, saved = controller(register=registrations.append)
    local = slot('a', flush_delay_seconds=1)
    owner.add(local)
    with local.mutation():
        pass
    assert not owner.schedule()
    owner.stop(deadline=owner.deadline)
    assert local.version == 0 and local.last_confirmed is None
    assert not saved and not registrations and owner.next_wakeup() is None
    assert workspace.query() == workspace.limit


@pytest.mark.parametrize('boundary', ['rows', 'bytes'])
def test_actual_output_window_forces_flush_before_admitting_another_record(monkeypatch, boundary):
    clock(monkeypatch)
    from demiflow.execution.worker.operator_unit import OperatorUnitBinding
    from demiflow.execution.worker.operator_output import OperatorOutputBuffer
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_d import make_record
    owner, workspace, wake, saved = controller()
    local = slot('a', flush_delay_seconds=1)
    bounds = local.bounds
    live = OperatorOutputBuffer(unit_id=local.unit_id, bounds=bounds,
        max_rows=2 if boundary == 'rows' else 10, memory_bytes=65536,
        frame_call=lambda function, *args, **kwargs: function(*args, **kwargs))
    unit = OperatorUnitBinding(slot=local,
        inputs=SimpleNamespace(unit=local.unit, bounds=bounds, safe=True), outputs=live, kernel=None)
    route = dict(producer_unit_id=local.unit_id, edge_id='edge', output_port='out',
                 target_partition='p0', route_epoch=0)
    record = make_record(0, {'text': 'original'}, bounds)
    owner.add(local)
    try:
        with local.mutation():
            live.append(record, streams=[route])
        assert not owner.schedule()
        if boundary == 'bytes':
            live.memory_bytes = live.retained_bytes
            with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
                with local.mutation():
                    live.append(record, streams=[route])
            assert len(live.rows) == 1
        else:
            with local.mutation():
                live.append(record, streams=[route])
            assert len(live.rows) == 2
        assert not unit.ready_for_input()
        assert owner.schedule()
        receive(owner, wake)
        owner.confirm(saved[0][0])
    finally:
        owner.stop(deadline=owner.deadline)
        live.close()


@pytest.mark.parametrize('saving', [False, True])
def test_partial_live_output_keeps_a_segment_for_the_next_widest_record(saving):
    from demiflow.execution.worker.operator_unit import OperatorUnitBinding
    from demiflow.execution.worker.operator_output import OperatorOutputBuffer
    from test_runtime_v3_d import make_record
    local = slot('a')
    live = OperatorOutputBuffer(unit_id=local.unit_id, bounds=local.bounds,
        max_rows=64, memory_bytes=65536,
        limits=dict(output_segments=2, output_streams=1),
        frame_call=lambda function, *args, **kwargs: function(*args, **kwargs))
    unit = OperatorUnitBinding(slot=local,
        inputs=SimpleNamespace(unit=local.unit, bounds=local.bounds, safe=True), outputs=live, kernel=None)
    local.output_saver = SimpleNamespace(outputs=() if saving else ({'segments': ('saved',)},))
    local.current = SimpleNamespace(state='output_saving') if saving else None
    route = dict(producer_unit_id=local.unit_id, edge_id='edge', output_port='out',
                 target_partition='p0', route_epoch=0)
    try:
        assert unit.ready_for_input()  # One fresh segment still fits.
        live.append(make_record(0, {'original': 1}, local.bounds), streams=[route])
        assert not live.needs_save  # A byte-full next row can still need a new segment.
        assert not unit.ready_for_input()
        local.current = None
        local.output_saver.outputs = ()
        assert unit.ready_for_input()
    finally:
        live.close()


def test_dirty_memory_batch_wakes_only_for_first_tail_and_real_flush_eligibility(monkeypatch):
    now = clock(monkeypatch)
    owner, workspace, wake, saved = controller()
    local = slot('a', flush_delay_seconds=1)
    owner.add(local)
    notifications = []
    local._wake = lambda: notifications.append(local.generation)
    try:
        for _ in range(100):
            with local.mutation():
                pass
        assert notifications == [1] and local.generation == 100
        assert owner.next_wakeup() == 101 and not owner.schedule()
        now[0] = 101
        with local.mutation():
            pass
        assert notifications == [1, 101]
        assert owner.schedule()
        receive(owner, wake)
        owner.confirm(saved[0][0])
        now[0] = 101.1
        with local.mutation():
            pass
        assert notifications[-1] == 102
        local.flush_pressure = lambda: True
        with local.mutation():
            pass
        assert notifications[-1] == 103
        assert owner.schedule()
        receive(owner, wake)
        owner.confirm(saved[1][0])
    finally:
        owner.stop(deadline=owner.deadline)


def test_original_registration_and_saver_receipts_wake_their_buffered_tail(monkeypatch):
    now = clock(monkeypatch)
    entered, release = threading.Event(), threading.Event()
    registered, state, notifications = [], [0], []
    def persist(handle, **kwargs):
        entered.set()
        assert release.wait(3)
        return handle.value
    owner, workspace, wake, saved = controller(register=registered.append)
    local = slot('a', flush_delay_seconds=1, persist=persist,
        capture=lambda candidate: SimpleNamespace(value=state[0]))
    owner.add(local)
    local._wake = lambda: notifications.append(local.generation)
    try:
        with local.mutation():
            state[0] = 1
        now[0] = 101
        assert not owner.schedule() and len(registered) == 1
        for _ in range(100):
            with local.mutation():
                state[0] += 1
        assert notifications == [1]
        owner.registered(registered[0])
        with local.mutation():
            state[0] += 1
        assert notifications == [1, 102]
        assert owner.schedule() and entered.wait(1)
        for _ in range(100):
            with local.mutation():
                state[0] += 1
        assert notifications == [1, 102]
        release.set()
        receive(owner, wake)
        assert saved[0][1] == 102
        owner.confirm(saved[0][0])
        assert local.dirty and local.current is None
        now[0] = 102
        assert not owner.schedule() and len(registered) == 2
        owner.registered(registered[1])
        assert owner.schedule()
        receive(owner, wake)
        assert saved[1][1] == 202
        owner.confirm(saved[1][0])
    finally:
        release.set()
        owner.stop(deadline=owner.deadline)


def test_business_codec_returns_wake_only_a_capture_waiting_for_that_memory():
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    registered = []
    owner, workspace, wake, saved = controller(register=registered.append)
    local = slot('a')
    owner.add(local)
    worker = object.__new__(DataflowWorkerExecutor)
    worker._operator_checkpoint_work = SimpleNamespace(controller=owner)
    worker._work_condition = threading.Condition()
    worker._checkpoint_memory_generation = 0
    worker._checkpoint_dirty = threading.Event()
    worker._transport_dirty = threading.Event()
    runner_wakes = []
    worker._runner = SimpleNamespace(_thread=threading.current_thread(),
        wake=lambda: runner_wakes.append(1))
    workspace._wake = worker._wake_frame_workspace
    try:
        with local.mutation():
            pass
        for _ in range(100):
            with workspace.business_scope():
                workspace.claim('business', 4096)
        assert not worker._checkpoint_dirty.is_set() and not runner_wakes
        assert worker._checkpoint_memory_generation == 100
        assert not owner.schedule() and len(registered) == 1
        with workspace.business_scope():
            workspace.claim('business', 4096)
        assert not worker._checkpoint_dirty.is_set(), 'Registration has its original receipt wake'
        owner.registered(registered[0])
        workspace.observe_business(workspace.limit - 512)
        assert not owner.schedule() and owner.waiting_for_memory()
        worker._checkpoint_dirty.clear()
        workspace.observe_business(0)
        assert worker._checkpoint_dirty.is_set(), 'Real capture pressure must retry on returned memory'
        assert owner.schedule()
        receive(owner, wake)
        owner.confirm(saved[0][0])
        assert not owner.waiting_for_memory()
    finally:
        owner.stop(deadline=owner.deadline)
