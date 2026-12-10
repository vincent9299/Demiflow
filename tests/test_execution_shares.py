"""Run execution grants keep actual ownership across actions and logical work."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.execution_shares import (
    ExecutionDemand, ExecutionGrant, ExecutionShareRequest, ExecutionShareReturn, WorkerBinding,
    ExecutionShareReclaim, ExecutionShareWakeup, execution_cohort_id,
)
from demiflow.execution.contracts.request_shares import ShareWait
from demiflow.execution.scheduler.execution_shares import ExecutionShareState
from test_runtime_v3_c import bounds, make, sha


def state(*, groups=None, **limits):
    return ExecutionShareState(run_id='run', fence='fence', quota_epoch=1,
        node_groups={} if groups is None else groups,
        bounds=bounds(max_nodes=64, max_partitions=8, max_pending_events=32, **limits))


def register(authority, action='action', declarations=(('node', 4, 2, None),), *, progress=None, groups=None,
             edge_pairs=()):
    nodes = tuple(make('GraphNode', occurrence_id=sha(action + '-' + name), kind='transform',
        kernel=make('KernelSpec', kind='map', state='none', effect='pure', configuration={
            'concurrency': replica, 'node_concurrency': cap, 'concurrency_group': group,
            'control_declaration_id': name})) for name, replica, cap, group in declarations)
    edges = tuple(make('GraphEdge', edge_id=sha(action + left + right), producer=sha(action + '-' + left),
                       consumer=sha(action + '-' + right)) for left, right in edge_pairs)
    graph = make('DataflowGraph', action_id=action, dag_id=sha(action), nodes=nodes, edges=edges)
    stage = make('StageSpec', stage_id='stage', occurrences=tuple(node.occurrence_id for node in nodes),
                 partitions=('p0',), replica_min=1, replica_target=1, replica_max=2,
                 resident_bytes=1024, output_bytes=1024)
    physical = make('PhysicalDataflow', dag_id=graph.dag_id, stages=(stage,), bounds=authority._bounds)
    if progress is not None:
        cohort = execution_cohort_id(('stage',))
        physical = replace(physical, schema='demiflow.physical_dataflow.v5', residency=replace(
            physical.residency, simultaneous_groups=(('stage',),), execution_progress={cohort: progress},
            execution_group_progress={cohort: {} if groups is None else groups}))
    authority.register_action(action, graph, physical)
    return graph, physical


def binding(authority, action='action', holder='a', work='first', epoch=1, declarations=('node',)):
    authority.admit_holder(action, holder, 'boot-' + holder)
    return WorkerBinding('run', 1, 'fence', action, holder, 'boot-' + holder, sha(work), epoch,
                         tuple(sha(action + '-' + name) for name in declarations))


def request(authority, owner, sequence, desired=1, declaration='node'):
    return authority.dispatch_authenticated(owner, sha(owner.action_id + '-' + declaration),
        ExecutionShareRequest(declaration, desired, str(sequence), 1))


def returned(authority, owner, sequence, grant, idle=None):
    return authority.dispatch_authenticated(owner, None,
        ExecutionShareReturn(grant.grant_id, grant.slots if idle is None else idle, str(sequence), 1))


def test_same_canonical_node_is_one_capacity_across_actions():
    authority = state()
    graph, physical = register(authority)
    register(authority, 'other')
    a, b = binding(authority), binding(authority, 'other', 'b')
    first = request(authority, a, 1, desired=2)
    assert first.slots == 2
    assert request(authority, b, 1) == ShareWait('capacity')
    assert authority._actions['action'][:2] == (graph, physical)
    assert authority._actions['action'][0] is graph
    returned(authority, a, 2, first, idle=1)
    assert request(authority, b, 2).slots == 1
    with pytest.raises(DataflowError, match='across actions'):
        register(authority, 'conflict', (('node', 4, 3, None),))
    assert 'conflict' not in authority._actions
    with pytest.raises(DataflowError, match='original graph'):
        authority.register_action('forged-action', graph, physical)


def test_local_idle_without_demand_rpc_still_yields_to_a_real_competitor():
    from types import SimpleNamespace
    from demiflow.execution.contracts.execution_shares import ExecutionLimits
    from demiflow.execution.worker.execution_slots import _ExecutionSlots
    authority = state()
    register(authority, declarations=(('node', 2, 2, None),))
    register(authority, 'other', declarations=(('node', 2, 2, None),))
    a, b = binding(authority), binding(authority, 'other', 'b')
    occurrence = a.occurrences[0]
    worker = _ExecutionSlots(limits={occurrence: ExecutionLimits(2, 2)},
        declaration_ids={occurrence: 'node'}, bounds=authority._bounds,
        holder=(a.allocation_id, a.boot_id), quota_epoch=1, wake=lambda: None)
    worker.bind_work(SimpleNamespace(work_id=a.work_id), assignment_epoch=a.assignment_epoch)
    def exchange():
        pending = worker.next_control()
        assert pending is not None
        kind, occurrence_id, command, _ = pending
        result = authority.dispatch_authenticated(a, occurrence_id, command)
        worker.accept_reply(pending, result)
        return kind, command
    assert worker.try_begin(occurrence) is None
    assert exchange()[0] == 'execution_demand'
    assert exchange()[0] == 'execution_share_request'
    active = worker.try_begin(occurrence)
    finished = worker.try_begin(occurrence)
    worker.finish(finished)
    worker.set_demand(occurrence, reason='input_wait', desired=0)
    assert worker.next_control() is None
    assert request(authority, b, 1, 2) == ShareWait('capacity')
    for owner, occurrence_id, notice in authority.take_notices(action_id='action', max_notices=32):
        if type(notice) is ExecutionShareReclaim:
            worker.receive_reclaim(notice, work_key=(owner.work_id, owner.assignment_epoch),
                occurrence_id=occurrence_id)
    kind, returned = exchange()
    assert kind == 'execution_share_return' and returned.idle_slots == 1
    assert sum(held.remaining for held in authority._grants.values()) == 1
    assert request(authority, b, 2, 2).slots == 1
    assert sum(held.remaining for held in authority._grants.values()) == 2
    worker.finish(active)
    assert exchange()[0] == 'execution_share_return'
    assert request(authority, b, 3).slots == 1
    assert sum(held.remaining for held in authority._grants.values()) == 2


def test_concurrent_grants_jointly_respect_node_and_group_without_partial_debit():
    authority = state(groups={'group': 3})
    register(authority, declarations=(('one', 4, 2, 'group'), ('two', 4, 2, 'group')))
    a = binding(authority, holder='a', declarations=('one', 'two'))
    b = binding(authority, holder='b', declarations=('one', 'two'))
    start = Barrier(2)

    def ask(owner, declaration):
        start.wait()
        return request(authority, owner, 1, 2, declaration)

    with ThreadPoolExecutor(2) as threads:
        futures = [threads.submit(ask, a, 'one'), threads.submit(ask, b, 'two')]
        grants = [future.result(timeout=5) for future in futures]
    assert all(type(value) is ExecutionGrant for value in grants)
    assert sorted(value.slots for value in grants) == [1, 2]
    assert sum(item.remaining for item in authority._grants.values()) == 3
    assert request(authority, a, 2, 1, 'two') == ShareWait('capacity')
    assert sum(item.remaining for item in authority._grants.values()) == 3
    returned(authority, a, 3, grants[0])
    extra = request(authority, a, 4, 1, 'two')
    if grants[1].slots == 2:
        assert extra == ShareWait('capacity')  # Node two still at its own cap.
    else:
        assert extra.slots == 1


def test_additional_grants_and_partial_returns_do_not_rewrite_old_receipts():
    authority = state()
    register(authority)
    a = binding(authority)
    first = request(authority, a, 1)
    assert request(authority, a, 1) is first
    second = request(authority, a, 2)
    assert first.grant_id != second.grant_id and first.slots == second.slots == 1
    with pytest.raises(DataflowError, match='changed its payload'):
        request(authority, a, 2, 2)
    assert returned(authority, a, 3, first) is None
    assert returned(authority, a, 3, first) is None
    assert authority._grants[second.grant_id].remaining == 1
    with pytest.raises(DataflowError, match='obsolete physical'):
        request(authority, a, 1)


def test_work_release_retains_grant_and_sequence_but_rejects_old_business():
    authority = state()
    register(authority)
    old = binding(authority)
    grant = request(authority, old, 1)
    authority.release_work(old)
    assert authority._grants[grant.grant_id].remaining == 1
    with pytest.raises(DataflowError, match='released'):
        request(authority, old, 2)
    new = replace(old, work_id=sha('second'), assignment_epoch=2)
    extra = request(authority, new, 2)
    assert extra.grant_id != grant.grant_id
    with pytest.raises(DataflowError):
        request(authority, old, 3)
    with pytest.raises(DataflowError, match='original work binding'):
        returned(authority, new, 3, grant)
    with pytest.raises(DataflowError, match='original work binding'):
        returned(authority, old, 3, extra)
    returned(authority, old, 3, grant)
    authority.release_work(old)  # Late old release cannot remove the new work.
    assert authority._holders[('a', 'boot-a')].binding == new
    assert authority._holders[('a', 'boot-a')].active
    assert authority._grants[extra.grant_id].remaining == 1


def test_real_exit_is_separate_from_action_stop_or_work_release():
    authority = state()
    register(authority)
    register(authority, 'other')
    a, b = binding(authority), binding(authority, 'other', 'b')
    grant = request(authority, a, 1, 2)
    authority.release_work(a)
    authority.stop_action('action')
    assert request(authority, b, 1) == ShareWait('capacity')
    authority.confirm_holder_exit(('a', 'wrong-boot'))
    assert request(authority, b, 2) == ShareWait('capacity')
    assert authority._grants[grant.grant_id].remaining == 2
    authority.confirm_holder_exit(('a', 'boot-a'))
    authority.confirm_holder_exit(('a', 'boot-a'))
    assert request(authority, b, 3, 2).slots == 2
    with pytest.raises(DataflowError):
        request(authority, a, 2)


def test_demand_revision_is_current_work_total_and_never_returns_active_slots():
    authority = state()
    register(authority)
    a = binding(authority)
    grant = request(authority, a, 1, 2)
    occurrence = a.occurrences[0]
    blocked = ExecutionDemand(1, 'node', 3, 'output_blocked', 0)
    authority.dispatch_authenticated(a, occurrence, blocked)
    authority.dispatch_authenticated(a, occurrence, replace(blocked, revision=2, reason='ready', desired=4))
    assert authority._holders[('a', 'boot-a')].demand['node'] == blocked
    assert authority._grants[grant.grant_id].remaining == 2
    with pytest.raises(DataflowError, match='revision changed'):
        authority.dispatch_authenticated(a, occurrence, replace(blocked, desired=1))
    with pytest.raises(DataflowError, match='total demand'):
        authority.dispatch_authenticated(a, occurrence, replace(blocked, revision=4, desired=5))
    returned(authority, a, 2, grant)
    assert request(authority, a, 3) == ShareWait('capacity')
    authority.dispatch_authenticated(a, occurrence, replace(blocked, revision=4, reason='ready', desired=1))
    assert request(authority, a, 4).slots == 1


@pytest.mark.parametrize('reason', ['input_wait', 'output_blocked'])
def test_uncontended_idle_grant_is_reused_until_an_actual_competitor_requests_it(reason):
    authority = state()
    register(authority)
    a, b = binding(authority), binding(authority, holder='b')
    original = request(authority, a, 1, 2)
    for revision in range(1, 101):
        authority.dispatch_authenticated(a, a.occurrences[0],
            ExecutionDemand(1, 'node', revision, reason if revision % 2 else 'ready',
                            0 if revision % 2 else 2))
        assert authority.take_notices(action_id='action', max_notices=32) == ()
    assert len(authority._grants) == 1 and authority._next_grant == 2
    assert authority._grants[original.grant_id].remaining == 2
    assert request(authority, b, 1, 2) == ShareWait('capacity')
    assert authority.take_notices(action_id='action', max_notices=32) == (
        (a, a.occurrences[0], ExecutionShareReclaim(1, original.grant_id)),)
    assert authority._grants[original.grant_id].remaining == 2
    returned(authority, a, 2, original, 1)
    assert request(authority, b, 2, 2).slots == 1
    assert authority._grants[original.grant_id].remaining == 1


def test_authentication_identity_and_allowed_occurrences_cannot_expand_capacity():
    authority = state()
    register(authority)
    owner = binding(authority)
    for changed in (replace(owner, fence='other'), replace(owner, attempt=2),
                    replace(owner, action_id='unknown'), replace(owner, occurrences=(sha('forged'),))):
        with pytest.raises(DataflowError):
            request(authority, changed, 1)
    assert not authority._grants
    grant = request(authority, owner, 1)
    thief = binding(authority, holder='b')
    request(authority, thief, 1)
    with pytest.raises(DataflowError, match='original execution grant'):
        returned(authority, thief, 2, grant)
    with pytest.raises(DataflowError, match='replica limit'):
        request(authority, owner, 2, 4)


def test_live_grants_and_physical_control_streams_are_bounded():
    authority = state()
    authority._bounds = replace(authority._bounds, max_pending_events=1, max_partitions=1)
    register(authority)
    a = binding(authority)
    first = request(authority, a, 1)
    with pytest.raises(DataflowError, match='grants exceed'):
        request(authority, a, 2)
    with pytest.raises(DataflowError, match='holder table'):
        request(authority, binding(authority, holder='b'), 1)
    assert len(authority._grants) == 1
    returned(authority, a, 2, first)
    assert request(authority, a, 3).slots == 1


def test_confirmed_retired_boots_do_not_accumulate_in_the_live_holder_window():
    authority = state()
    authority._bounds = replace(authority._bounds, max_partitions=1)
    register(authority)
    for index in range(4):
        owner = binding(authority, holder='physical-' + str(index))
        request(authority, owner, 1)
        authority.confirm_holder_exit((owner.allocation_id, owner.boot_id))
        assert not authority._holders and not authority._grants
        with pytest.raises(DataflowError, match='already exited'):
            request(authority, owner, 2)  # A queued old authority projection cannot recreate the birth.


def test_reclaim_uses_original_grant_work_and_wakes_the_exact_wait_operation():
    authority = state()
    register(authority)
    old, waiter = binding(authority), binding(authority, holder='b')
    grant = request(authority, old, 1, 2)
    authority.release_work(old)
    new = replace(old, work_id=sha('new'), assignment_epoch=2)
    authority.dispatch_authenticated(new, new.occurrences[0], ExecutionDemand(1, 'node', 1, 'ready', 2))
    assert request(authority, waiter, 1) == ShareWait('capacity')
    notice, = authority.take_notices(action_id='action', max_notices=32)
    assert notice == (old, old.occurrences[0], ExecutionShareReclaim(1, grant.grant_id))
    assert authority.take_notices(action_id='action', max_notices=32) == ()
    assert authority._grants[grant.grant_id].remaining == 2  # Notice is not a receipt.
    returned(authority, old, 2, grant, 1)
    wake, = authority.take_notices(action_id='action', max_notices=32)
    assert wake == (waiter, waiter.occurrences[0], ExecutionShareWakeup(1, '1'))
    assert request(authority, waiter, 1) == ShareWait('capacity')  # Exact original reply.
    assert request(authority, waiter, 2).slots == 1
    assert authority._grants[grant.grant_id].remaining == 1  # Still-running callback keeps its slot.


def test_one_group_reservation_allows_alternative_consumers_but_not_extra_generator_slots():
    authority = state(groups={'group': 2})
    register(authority, declarations=(('a', 4, None, 'group'), ('b', 4, None, 'group'), ('c', 4, None, 'group')),
             progress={'a': 1, 'b': 1, 'c': 1}, groups={'group': 2})
    cohort = execution_cohort_id(('stage',))
    a = binding(authority, holder='a', declarations=('a',))
    b = binding(authority, holder='b', declarations=('b',))
    c = binding(authority, holder='c', declarations=('c',))
    assert request(authority, a, 1, 4, 'a') == ShareWait('progress_reservation')
    assert authority.reserve_progress('action', (cohort,))
    gen = request(authority, a, 2, 4, 'a')
    assert gen.slots == 1  # Its extra slots cannot consume the downstream reservation.
    middle = request(authority, b, 1, 1, 'b')
    assert request(authority, c, 1, 1, 'c') == ShareWait('capacity')
    returned(authority, b, 2, middle)
    last = request(authority, c, 2, 1, 'c')
    assert last.slots == 1 and authority._grants[gen.grant_id].remaining == 1
    with pytest.raises(DataflowError, match='unreturned work'):
        authority.release_progress('action', (cohort,))
    authority.stop_action('action')  # Cancellation still does not prove callbacks ended.
    with pytest.raises(DataflowError, match='unreturned work'):
        authority.release_progress('action', (cohort,))
    for owner in (a, b, c):
        authority.confirm_holder_exit((owner.allocation_id, owner.boot_id))
    authority.release_progress('action', (cohort,))
    assert not authority._reserved


def test_two_actions_reserve_all_progress_dimensions_or_none():
    authority = state(groups={'group': 2, 'other': 1})
    declarations = (('a', 4, 2, 'group'), ('b', 4, 2, 'group'), ('c', 4, 1, 'other'))
    register(authority, declarations=declarations, progress={'a': 1, 'b': 1, 'c': 1},
             groups={'group': 2, 'other': 1})
    register(authority, 'second', declarations, progress={'a': 1, 'b': 1, 'c': 1},
             groups={'group': 2, 'other': 1})
    cohort = execution_cohort_id(('stage',))
    assert authority.can_reserve_progress('action', (cohort,))
    assert not authority._reserved  # Peek is not a reservation.
    assert authority.reserve_progress('action', (cohort,))
    assert not authority.reserve_progress('second', (cohort,))
    assert authority._reserved == {('action', cohort)}
    authority.release_progress('action', (cohort,))
    assert authority.reserve_progress('second', (cohort,))
    assert authority._reserved == {('second', cohort)}


def test_unrelated_scalar_work_cannot_consume_a_reserved_progress_gap():
    authority = state(groups={'group': 2})
    register(authority, declarations=(('a', 4, None, 'group'), ('b', 4, None, 'group')),
             progress={'a': 1, 'b': 1}, groups={'group': 2})
    register(authority, 'scalar', (('plain', 4, None, 'group'),))
    cohort = execution_cohort_id(('stage',))
    assert authority.reserve_progress('action', (cohort,))
    scalar = binding(authority, 'scalar', 's', declarations=('plain',))
    assert request(authority, scalar, 1, 1, 'plain') == ShareWait('capacity')
    a = binding(authority, declarations=('a',))
    assert request(authority, a, 1, 4, 'a').slots == 1
    assert request(authority, scalar, 2, 1, 'plain') == ShareWait('capacity')


def test_node_only_progress_is_enforced_without_a_group_table():
    authority = state()
    register(authority, progress={'node': 2})
    register(authority, 'other')
    cohort = execution_cohort_id(('stage',))
    assert authority.reserve_progress('action', (cohort,))
    assert request(authority, binding(authority, 'other', 'b'), 1) == ShareWait('capacity')
    assert request(authority, binding(authority), 1, 2).slots == 2


def test_scalar_only_group_one_needs_no_fixed_progress_reservation():
    authority = state(groups={'group': 1})
    register(authority, declarations=(('a', 1, None, 'group'), ('b', 1, None, 'group')))
    a, b = binding(authority, declarations=('a',)), binding(authority, holder='b', declarations=('b',))
    first = request(authority, a, 1, 1, 'a')
    assert request(authority, b, 1, 1, 'b') == ShareWait('capacity')
    returned(authority, a, 2, first)
    assert request(authority, b, 2, 1, 'b').slots == 1
    assert not authority._reserved


def test_waiting_consumer_reclaims_other_declaration_on_the_same_physical_holder():
    authority = state(groups={'group': 2})
    register(authority, declarations=(('a', 1, None, 'group'), ('b', 1, None, 'group'),
                                      ('c', 1, None, 'group')),
             progress={'a': 1, 'b': 1, 'c': 1}, groups={'group': 2})
    owner = binding(authority, declarations=('a', 'b', 'c'))
    cohort = execution_cohort_id(('stage',))
    assert authority.reserve_progress('action', (cohort,))
    active_generator = request(authority, owner, 1, 1, 'a')
    idle_scalar = request(authority, owner, 2, 1, 'b')
    # B returned locally, but its last observed demand can still be ready while
    # the business thread is waiting for C. No new B traffic is needed to reclaim.
    assert request(authority, owner, 3, 1, 'c') == ShareWait('capacity')
    notices = authority.take_notices(action_id='action', max_notices=32)
    assert idle_scalar.grant_id in {notice.grant_id for _, _, notice in notices
                                   if type(notice) is ExecutionShareReclaim}
    assert authority._grants[active_generator.grant_id].remaining == 1
    # The worker can return B's disabled idle slot. A's true generator callback
    # has not ended and its slot must continue counting throughout the handoff.
    returned(authority, owner, 4, idle_scalar)
    assert request(authority, owner, 5, 1, 'c').slots == 1
    assert authority._grants[active_generator.grant_id].remaining == 1


def test_idle_return_cannot_be_immediately_reacquired_ahead_of_an_existing_waiter():
    authority = state()
    register(authority)
    a, b = binding(authority), binding(authority, holder='b')
    grant = request(authority, a, 1, 2)
    assert request(authority, b, 1, 2) == ShareWait('capacity')
    returned(authority, a, 2, grant)
    assert request(authority, a, 3, 2) == ShareWait('capacity')
    assert request(authority, b, 2, 2).slots == 2


def test_ready_consumer_unblocks_original_memory_producer_before_unrelated_extra_work():
    authority = state(groups={'group': 2})
    register(authority, declarations=(('p', 1, None, 'group'), ('c', 1, None, 'group'),
                                      ('x', 1, None, 'group')), edge_pairs=(('p', 'c'),))
    p, c = binding(authority, holder='p', declarations=('p',)), binding(authority, holder='c', declarations=('c',))
    x, waiting_x = binding(authority, holder='x', declarations=('x',)), binding(authority, holder='z', declarations=('x',))
    request(authority, p, 1, 1, 'p')
    held = request(authority, x, 1, 1, 'x')
    assert request(authority, waiting_x, 1, 1, 'x') == ShareWait('capacity')
    assert request(authority, c, 1, 1, 'c') == ShareWait('capacity')
    authority.dispatch_authenticated(p, p.occurrences[0], ExecutionDemand(1, 'p', 1, 'output_blocked', 0))
    returned(authority, x, 2, held)
    assert request(authority, waiting_x, 2, 1, 'x') == ShareWait('capacity')
    assert request(authority, c, 2, 1, 'c').slots == 1


def test_scheduler_place_reserves_the_whole_cohort_and_exit_retires_only_original_holder():
    from types import SimpleNamespace
    from demiflow.execution.scheduler.placement import DataflowScheduler
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from test_runtime_v3_e import ResourceObservations, make_sealed, make_host

    authority = state(groups={'group': 2})
    graph, physical = register(authority, declarations=(('a', 2, None, 'group'), ('b', 2, None, 'group')),
                               progress={'a': 1, 'b': 1}, groups={'group': 2})
    resources = ResourceObservations()
    resources.state.resource_owner = lambda: ('run', 1, 'fence')
    scheduler = DataflowScheduler(physical, resources=resources, action_id='action', execution_shares=authority,
                                  sealed=make_sealed(physical), hosts=(make_host(physical),))
    work = make('PartitionWork', work_id=compute_whole_work_id('action', physical.plan_revision, 'stage', 'p0'),
                stage_id='stage', partition_id='p0', source_split_ids=(), input_refs=())
    ready = make('ReadyWork', stage_id='stage', partition_id='p0', resident_bytes=physical.stages[0].resident_bytes,
                 operation_id=sha('prepare'))
    lease = scheduler.place(ready, prepare=resources.prepare, deadline_ms=1000)
    cohort = execution_cohort_id(('stage',))
    assert authority._reserved == {('action', cohort)}
    scheduler.complete_phase(commit_id='a' * 64, completed_work_ids=())
    assert authority._reserved == {('action', cohort)}  # No first D12 event yet is not completion.
    epoch = scheduler.assign_work(lease, work)
    scheduler.complete_phase(commit_id='a' * 64, completed_work_ids=())
    assert authority._reserved == {('action', cohort)}
    owner = WorkerBinding('run', 1, 'fence', 'action', lease.allocation_id, lease.boot_id, work.work_id, epoch,
                          tuple(node.occurrence_id for node in graph.nodes))
    grant = request(authority, owner, 1, 2, 'a')
    assert grant.slots == 1
    scheduler.complete(work.work_id, assignment_epoch=epoch, completion_ref=make('ArtifactRef'))
    scheduler.complete_phase(commit_id='a' * 64, completed_work_ids=(work.work_id,))
    assert not authority._reserved
    assert authority._grants[grant.grant_id].remaining == 1
    resources.cleanup = 'PENDING'
    with pytest.raises(DataflowError, match='unconfirmed'):
        scheduler.retire_worker(lease, deadline_ms=1)
    assert authority._grants[grant.grant_id].remaining == 1
    resources.allocations[lease.allocation_id]['cleanup'] = 'CONFIRMED'
    scheduler.retire_worker(lease, deadline_ms=100)
    assert grant.grant_id not in authority._grants
