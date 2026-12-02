"""Scheduler exit needs the original close intent and complete owner evidence."""
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_e import new_scheduler, make_work, place


def close_boundary(scheduler, *, lose_reply=False):
    resources = scheduler._resources
    calls = []
    intent = {}
    revision = len(resources.applied)

    def close(context, spec):
        nonlocal revision
        calls.append((context, dict(spec)))
        if not intent:
            revision += 1
            intent.update(run_id='run-1', state='CLOSING', desired_revision=revision,
                          close_document=dict(spec))
        else:
            assert calls[0] == calls[-1]
        if lose_reply and len(calls) == 1:
            raise ConnectionError('original close reply lost')
        return {'desired_revision': revision}

    resources.close = close
    resources.state.scope = lambda scope: intent or None
    original = resources.get
    resources.get = lambda scope: dict(original(scope), desired_revision=revision)
    return resources, calls


def test_lost_close_reply_recovers_original_intent_without_second_mutation():
    scheduler = new_scheduler()
    lease = place(scheduler, make_work())
    resources, calls = close_boundary(scheduler, lose_reply=True)
    resources.allocations[lease.allocation_id]['cleanup'] = 'CONFIRMED'
    with pytest.raises(ConnectionError, match='close reply lost'):
        scheduler.close(deadline_ms=100)
    assert scheduler.physical_exit_confirmed
    scheduler.close(deadline_ms=500)
    assert len(calls) == 1 and scheduler._closed
    assert len(resources.applied) == 1  # no second retirement authority


def test_close_retry_preserves_grace_and_stops_admission_until_exit():
    scheduler = new_scheduler()
    lease = place(scheduler, make_work())
    resources, calls = close_boundary(scheduler)
    with pytest.raises(DataflowError, match='exit remains unconfirmed'):
        scheduler.close(deadline_ms=15)
    assert not scheduler.physical_exit_confirmed
    for operation in (scheduler.enqueue, lambda work: place(scheduler, work)):
        with pytest.raises(DataflowError, match='closed'):
            operation(make_work())
    resources.allocations[lease.allocation_id]['cleanup'] = 'CONFIRMED'
    scheduler.close(deadline_ms=500)
    assert len(calls) == 1
    assert calls[0][1]['terminate_deadline_ms'] == 15
    assert scheduler.physical_exit_confirmed


def test_missing_uncertain_launch_is_not_an_exit_proof():
    scheduler = new_scheduler()
    resources = scheduler._resources
    resources.apply = lambda *args: (_ for _ in ()).throw(ConnectionError('unknown launch'))
    with pytest.raises(DataflowError, match='acceptance remains unconfirmed'):
        place(scheduler, make_work())
    pending = scheduler._pending_apply[1].allocation_id
    resources, calls = close_boundary(scheduler)
    real_close = resources.close
    resources.close = lambda *args: (_ for _ in ()).throw(ConnectionError('close not accepted'))
    # A missing allocation can also be absent on a complete current snapshot
    # while its original launch acceptance remains uncertain.
    resources.apply = lambda *args: {'desired_revision': 1}
    with pytest.raises(ConnectionError, match='not accepted'):
        scheduler.close(deadline_ms=15)
    assert not scheduler.physical_exit_confirmed
    assert scheduler._pending_apply[1].allocation_id == pending
    resources.close = real_close
    scheduler.close(deadline_ms=100)
    assert scheduler.physical_exit_confirmed
    assert scheduler._pending_apply is None


def test_later_resource_page_with_live_owner_prevents_confirmation():
    scheduler = new_scheduler()
    resources, calls = close_boundary(scheduler)
    live = True
    pages = []
    def get(scope, token=None):
        pages.append(token)
        if token is None:
            return dict(snapshot_id='original-snapshot', allocations=[], next_page_token='second')
        assert token == 'second'
        return dict(snapshot_id='original-snapshot', allocations=[dict(allocation_id='original-owner',
                    cleanup='PENDING' if live else 'CONFIRMED')], next_page_token=None)
    resources.get = get
    with pytest.raises(DataflowError, match='exit remains unconfirmed'):
        scheduler.close(deadline_ms=15)
    assert not scheduler.physical_exit_confirmed and 'second' in pages
    live = False
    scheduler.close(deadline_ms=100)
    assert scheduler.physical_exit_confirmed and len(calls) == 1


@pytest.mark.parametrize('deadline', [True, 0, -1])
def test_invalid_close_deadline_does_not_start_close(deadline):
    scheduler = new_scheduler()
    with pytest.raises(DataflowError, match='positive remaining deadline'):
        scheduler.close(deadline_ms=deadline)
    assert not scheduler._closing and scheduler._close_mutation is None


def test_never_spawned_positive_cleanup_supersedes_requested_phase():
    scheduler = new_scheduler()
    resources, calls = close_boundary(scheduler)
    resources.get = lambda scope: dict(allocations=[dict(allocation_id='never-spawned',
        phase='REQUESTED', cleanup='CONFIRMED')],
        pending_and_shortfall=[dict(allocation_id='never-spawned', phase='REQUESTED')])
    scheduler.close(deadline_ms=100)
    assert scheduler.physical_exit_confirmed


def test_scope_exit_streams_confirmed_history_without_retaining_all_allocation_ids():
    import time
    import weakref

    class ObservedId(str):
        pass

    scheduler = new_scheduler()
    observed = []

    def get(scope, token=None):
        # The caller may still hold its previous page while fetching the next.
        # Older confirmed pages must no longer own any allocation identity.
        assert all(ref() is None for ref in observed[:-1])
        index = 0 if token is None else int(token)
        allocation_id = ObservedId('old-allocation-' + str(index))
        observed.append(weakref.ref(allocation_id))
        return dict(snapshot_id='same-snapshot',
                    allocations=[dict(allocation_id=allocation_id, cleanup='CONFIRMED')],
                    pending_and_shortfall=[], next_page_token=str(index + 1) if index < 7 else None)

    scheduler._resources.get = get
    assert scheduler._scope_exit_confirmed(deadline=time.monotonic() + 1)
    assert len(observed) == 8 and all(ref() is None for ref in observed)


def test_pending_owner_is_cleared_only_by_its_later_page_exit_proof():
    import time

    scheduler = new_scheduler()
    exited = False

    def get(scope, token=None):
        return dict(snapshot_id='same-snapshot', pending_and_shortfall=[dict(allocation_id='original')],
                    allocations=([dict(allocation_id='original', cleanup='CONFIRMED' if exited else 'PENDING')]
                                 if token else [dict(allocation_id='unrelated', cleanup='CONFIRMED')]),
                    next_page_token=None if token else 'second')

    scheduler._resources.get = get
    assert not scheduler._scope_exit_confirmed(deadline=time.monotonic() + 1)
    exited = True
    assert scheduler._scope_exit_confirmed(deadline=time.monotonic() + 1)
