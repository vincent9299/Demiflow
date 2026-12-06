"""One run window covers real scheduler assignments across ordinary actions.

Only 08's external resource observations are simulated. Work identity, sealed
plan checks, admission and completion all pass through the production scheduler.
Source-use and cut ACK calls exercise the agreed provider port; these tests do
not stand in for 03/09/13 end-to-end wiring.
"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import ShareWait
from demiflow.execution.scheduler.execution_shares import ExecutionShareState
from demiflow.execution.scheduler.placement import DataflowScheduler
from test_runtime_v3_c import bounds, make, sha
from test_runtime_v3_e import ResourceObservations, make_host, make_sealed


def state(*, rows=4, size=40, mode='hard', headroom=0, attempt=1, recovery_pending=None, **limits):
    return ExecutionShareState(run_id='run', fence='fence', quota_epoch=attempt, node_groups={},
        source_window={'rows': rows, 'bytes': size, 'byte_mode': mode, 'headroom_bytes': headroom},
        source_window_recovery_pending=recovery_pending,
        bounds=bounds(max_nodes=64, max_partitions=8, max_pending_events=32, **limits))


def assigned(authority, action='action', *, source=True, independent=False):
    occurrence = sha(action + '-source')
    node = make('GraphNode', occurrence_id=occurrence, kind='source' if source else 'transform',
                kernel=make('KernelSpec', kind='source' if source else 'map', configuration={}))
    graph = make('DataflowGraph', action_id=action, dag_id=sha(action), nodes=(node,), edges=(),
                 sources=(occurrence,) if source else ())
    stage = make('StageSpec', stage_id='stage', occurrences=(occurrence,),
                 partitions=('p0',) if independent else ('p0', 'p1'),
                 replica_min=1, replica_target=1, replica_max=1, resident_bytes=1024, output_bytes=1024)
    physical = make('PhysicalDataflow', dag_id=graph.dag_id, stages=(stage,), bounds=authority._bounds)
    if independent:
        from demiflow.execution.contracts.operator_checkpoint_spec import LEGACY_SCHEMA as SCHEMA
        from demiflow.execution.worker.operator_budget import operator_unit_memory, operator_stage_memory
        window = operator_unit_memory(bounds=authority._bounds, input_streams=0, input_ranges=0,
            pending_inputs=0, output_streams=0, output_rows=1, output_ranges=1, output_segments=1,
            row_bytes=1024, row_codec_bytes=4096, image_bytes=0, image_workspace_bytes=0,
            work_wire_bytes=1024, source_window=True, restore_proof=False)
        splits = tuple(make('SourceSplit', split_id=sha(action + str(i)), source_id=occurrence) for i in range(2))
        # Provider-port fixture: the scheduler still checks its real assignment
        # and sealed v1 unit inventory; this is not cold restore/SDK acceptance.
        stage = replace(stage, instance_resident_bytes=512, work_buffer_bytes=512,
            output_distributions={occurrence: make('Distribution', schema='demiflow.distribution.v1',
                kind='unknown', partitions=stage.partitions, keys=(), key_encoding_version=None,
                partition_function=None, order='none', boundaries_ref=None)})
        from demiflow.execution.scheduler.driver_control import control_base_capacity, control_budget_layout
        layout = dict(control_budget_layout(capacity_bytes=control_base_capacity(authority._bounds,
            operation_bytes=1024), raw_window_bytes=1024, operation_bytes=1024,
            completion_peak_bytes=1024, control_retained_bytes=1024))
        layout.update(schema='demiflow.control_budget_layout.v2', raw_window_bytes=1024,
                      completion_peak_bytes=1024, control_retained_bytes=1024)
        physical = replace(physical, schema='demiflow.physical_dataflow.v9', stages=(stage,),
            control_layout=layout, splits=splits, operator_checkpoint=dict(schema=SCHEMA,
            units={occurrence: dict(stage_id='stage', scope_kind='source', state_adapter='source',
                inputs=[], outputs=[], limits=window)}, stages={'stage': operator_stage_memory([window])},
            driver_workspace_bytes=1024))
    authority.register_action(action, graph, physical)
    resources = ResourceObservations()
    resources.state.resource_owner = lambda: ('run', authority.quota_epoch, 'fence')
    scheduler = DataflowScheduler(physical, resources=resources, action_id=action, execution_shares=authority,
                                  sealed=make_sealed(physical), hosts=(make_host(physical),))
    work = make('PartitionWork', work_id=compute_whole_work_id(action, physical.plan_revision, 'stage', 'p0'),
                stage_id='stage', partition_id='p0',
                source_split_ids=tuple(split.split_id for split in physical.splits), input_refs=())
    ready = make('ReadyWork', stage_id='stage', partition_id='p0', resident_bytes=stage.resident_bytes,
                 operation_id=sha(action + '-prepare'))
    lease = scheduler.place(ready, prepare=resources.prepare, deadline_ms=1000)
    epoch = scheduler.assign_work(lease, work)
    binding = (action, lease.allocation_id, lease.boot_id, work.work_id, epoch)
    return scheduler, resources, lease, work, binding


def lease(authority, binding, operation=1, rows=4, size=40):
    return authority.lease_source_window(binding, operation_id=operation, desired_rows=rows, desired_bytes=size)


def seal(authority, binding, grant, rows=1, size=10):
    authority.seal_source_window(binding, grant_id=grant.grant_id, consumed_rows=rows, consumed_bytes=size)


def ack(authority, binding, grant):
    authority.acknowledge_source_window(binding, grant_id=grant.grant_id, commit_id=sha('actual-commit'))


def test_independent_source_splits_share_the_original_run_budget_and_confirm_separately():
    authority = state(rows=4, size=40)
    _, _, instance, work, original = assigned(authority, independent=True)
    left, right = sorted(authority._source_works)
    assert left[:5] == right[:5] == original and left[5] == right[5] and left[6] != right[6]
    first = lease(authority, left, rows=2, size=20)
    second = lease(authority, right, rows=2, size=20)
    seal(authority, left, first)
    assert isinstance(lease(authority, left, operation=2, rows=2, size=20), ShareWait)
    ack(authority, left, first)
    following = lease(authority, left, operation=2, rows=2, size=20)
    assert following.grant_id == '2'
    assert authority._source_works[right].grants[1].usage is None
    assert sum(g.bytes for source in authority._source_works.values() for g in source.grants.values()) == 40
    for guessed in (original, (*left[:6], sha('not-assigned')), (*left[:5], sha('other-source'), left[6])):
        with pytest.raises(DataflowError):
            lease(authority, guessed)
    authority.complete_work((instance.allocation_id, instance.boot_id), work_id=work.work_id,
                            assignment_epoch=original[4])
    assert all(not source.active for source in authority._source_works.values())
    assert sum(len(source.grants) for source in authority._source_works.values()) == 2
    seal(authority, left, following)
    seal(authority, right, second)
    ack(authority, left, following)
    ack(authority, right, second)
    assert not any(source.grants for source in authority._source_works.values())


def test_window_without_node_caps_uses_original_action_and_assignment():
    authority = state()
    scheduler, _, instance, work, binding = assigned(authority)
    assert not authority._declarations
    assert scheduler.assign_work(instance, work) == binding[-1]
    assert list(authority._source_works) == [binding]
    assert authority.source_window_capacity == {'rows': 4, 'bytes': 40}
    with pytest.raises(TypeError):
        authority.source_window_capacity['bytes'] = 100


def test_non_source_and_guessed_work_cannot_lease_source_credit():
    authority = state()
    _, _, _, _, non_source = assigned(authority, source=False)
    with pytest.raises(DataflowError) as failed:
        lease(authority, non_source)
    assert failed.value.code == 'FENCED'
    *_, original = assigned(authority, 'actual')
    for changed in (original[:-1] + (original[-1] + 1,), original[:3] + (sha('wrong'), original[-1])):
        with pytest.raises(DataflowError) as failed:
            lease(authority, changed)
        assert failed.value.code == 'FENCED'
    assert not any(item.grants for item in authority._source_works.values())


def test_two_actions_concurrently_share_one_cap_and_uncertain_send_reuses_grant():
    authority = state(rows=5, size=50)
    *_, a = assigned(authority, 'a')
    *_, b = assigned(authority, 'b')
    barrier = Barrier(2)
    def ask(binding):
        barrier.wait()
        return lease(authority, binding, size=25)
    with ThreadPoolExecutor(2) as threads:
        futures = [threads.submit(ask, binding) for binding in (a, b)]
        grants = [future.result(timeout=5) for future in futures]
    assert sum(item.rows for item in grants) == 5
    assert sum(item.bytes for item in grants) == 50
    for binding, grant in zip((a, b), grants):
        assert lease(authority, binding, size=25) is grant
    with pytest.raises(DataflowError, match='payload'):
        lease(authority, a, rows=2)


def test_capture_does_not_refund_and_next_generation_shares_original_headroom():
    authority = state(rows=4, size=20, mode='target', headroom=10)
    *_, binding = assigned(authority)
    first = lease(authority, binding, rows=2, size=20)
    with pytest.raises(DataflowError) as failed:
        lease(authority, binding, 2, rows=2, size=20)
    assert failed.value.code == 'CAPACITY_PENDING'
    seal(authority, binding, first)
    second = lease(authority, binding, 2, rows=2, size=10)
    assert (second.rows, second.bytes) == (2, 10)
    seal(authority, binding, second, rows=0, size=0)
    assert lease(authority, binding, 3, rows=4, size=20) == ShareWait('capacity')
    with pytest.raises(DataflowError, match='skipped'):
        ack(authority, binding, second)
    ack(authority, binding, first)
    ack(authority, binding, first)  # The overlapping later cut cannot refund it twice.
    third = lease(authority, binding, 3, rows=4, size=20)
    assert (third.rows, third.bytes) == (2, 20)
    assert sum(item.bytes for item in authority._source_works[binding].grants.values()) == 30


def test_release_rebind_and_actual_exit_retain_unconfirmed_source_debt():
    authority = state()
    scheduler, resources, instance, work, original = assigned(authority)
    first = lease(authority, original)
    seal(authority, original, first)
    scheduler.complete(work.work_id, assignment_epoch=original[-1], completion_ref=make('ArtifactRef'))
    new = replace(work, partition_id='p1', work_id=compute_whole_work_id(
        'action', scheduler._physical.plan_revision, 'stage', 'p1'))
    epoch = scheduler.assign_work(instance, new)
    current = original[:3] + (new.work_id, epoch)
    assert lease(authority, current) == ShareWait('capacity')
    scheduler.complete(new.work_id, assignment_epoch=epoch, completion_ref=make('ArtifactRef'))
    scheduler.retire_worker(instance, deadline_ms=1000)
    assert resources.allocations[instance.allocation_id]['cleanup'] == 'CONFIRMED'
    assert authority._source_works[original].grants
    with pytest.raises(DataflowError) as failed:
        authority.retire()
    assert failed.value.code == 'CAPACITY_PENDING'
    ack(authority, original, first)
    ack(authority, original, first)  # Compacted old coverage returns no additional capacity.
    authority.retire()
    assert not authority._source_works


def test_stopping_and_zero_use_closure_do_not_refund_unknown_work():
    authority = state()
    *_, original = assigned(authority)
    *_, other = assigned(authority, 'other')
    grant = lease(authority, original)
    authority.stop_action('action')
    seal(authority, original, grant, rows=0, size=0)
    assert lease(authority, other) == ShareWait('capacity')
    with pytest.raises(DataflowError) as failed:
        lease(authority, original, 2)
    assert failed.value.code == 'FENCED'
    ack(authority, original, grant)
    assert lease(authority, other).rows == 4


def test_exact_closed_usage_and_ordered_ack_reject_changed_or_unknown_facts():
    authority = state()
    *_, binding = assigned(authority)
    grant = lease(authority, binding)
    with pytest.raises(DataflowError, match='still-readable'):
        ack(authority, binding, grant)
    with pytest.raises(DataflowError, match='exceeds'):
        seal(authority, binding, grant, rows=5)
    seal(authority, binding, grant)
    seal(authority, binding, grant)
    with pytest.raises(DataflowError, match='changed'):
        seal(authority, binding, grant, rows=2)
    ack(authority, binding, grant)
    with pytest.raises(DataflowError, match='confirmed'):
        lease(authority, binding)


@pytest.mark.parametrize('mode,extra', [('hard', 1), ('target', True), ('target', -1)])
def test_no_implicit_or_per_lease_headroom(mode, extra):
    with pytest.raises(DataflowError) as failed:
        state(mode=mode, headroom=extra)
    assert failed.value.code == 'INVALID_CONTRACT'


def test_control_metadata_failure_is_atomic_before_source_assignment():
    authority = state()
    scheduler, _, instance, work, original = assigned(authority)
    scheduler.complete(work.work_id, assignment_epoch=original[-1], completion_ref=make('ArtifactRef'))
    new = replace(work, partition_id='p1', work_id=compute_whole_work_id(
        'action', scheduler._physical.plan_revision, 'stage', 'p1'))
    authority._bounds = replace(authority._bounds, max_control_bytes=64)
    with pytest.raises(DataflowError) as failed:
        scheduler.assign_work(instance, new)
    assert failed.value.code == 'BUDGET_EXCEEDED'
    assert scheduler._assignment_epoch == original[-1]
    assert not scheduler._work_assignments
    assert list(authority._source_works) == [original]


def test_waiting_action_precedes_replenishment_and_stopped_waiter_does_not_block():
    authority = state()
    *_, a = assigned(authority, 'a')
    *_, b = assigned(authority, 'b')
    *_, c = assigned(authority, 'c')
    first = lease(authority, a)
    assert lease(authority, b) == ShareWait('capacity')
    assert lease(authority, c) == ShareWait('capacity')
    seal(authority, a, first)
    ack(authority, a, first)
    assert lease(authority, a, 2) == ShareWait('capacity')
    authority.stop_action('b')
    assert lease(authority, c).rows == 4


def test_grant_bound_rejection_preserves_original_debt_and_sequence():
    authority = state(rows=8, size=80)
    *_, binding = assigned(authority)
    first = lease(authority, binding)
    seal(authority, binding, first)
    authority._bounds = replace(authority._bounds, max_pending_events=1)
    with pytest.raises(DataflowError) as failed:
        lease(authority, binding, 2)
    assert failed.value.code == 'BUDGET_EXCEEDED'
    assert authority._source_works[binding].sequence == 1
    ack(authority, binding, first)
    assert lease(authority, binding, 2).rows == 4


def test_small_remainder_waits_instead_of_shortening_a_legal_record_portion():
    authority = state(rows=5, size=50)
    *_, a = assigned(authority, 'a')
    *_, b = assigned(authority, 'b')
    first = lease(authority, a)
    # A legitimate 25-byte record fits the requested 40-byte read portion.
    # The remaining ten bytes must not become a delivered grant for b.
    assert lease(authority, b) == ShareWait('capacity')
    seal(authority, a, first, rows=1, size=25)
    assert lease(authority, b) == ShareWait('capacity')
    ack(authority, a, first)
    assert lease(authority, b).bytes == 40


def test_abandon_requires_stop_and_actual_exit_then_only_clears_its_action():
    authority = state()
    scheduler, _, instance, work, original = assigned(authority)
    *_, other = assigned(authority, 'other')
    grant = lease(authority, original)
    with pytest.raises(DataflowError) as failure:
        authority.abandon_source_windows('action')
    assert failure.value.code == 'FENCED'
    authority.stop_action('action')
    scheduler.complete(work.work_id, assignment_epoch=original[-1], completion_ref=make('ArtifactRef'))
    with pytest.raises(DataflowError) as failure:
        authority.abandon_source_windows('action')
    assert failure.value.code == 'CAPACITY_PENDING'  # work release is not exit
    assert lease(authority, other) == ShareWait('capacity')
    scheduler.retire_worker(instance, deadline_ms=1000)
    assert authority._source_works[original].grants
    # The provider port is called only after 03 also verifies 13/material/store
    # closure. Those external proofs are not manufactured by this component test.
    authority.abandon_source_windows('action')
    authority.abandon_source_windows('action')
    assert original not in authority._source_works and other in authority._source_works
    assert lease(authority, other).rows == 4
    with pytest.raises(DataflowError):
        lease(authority, original, 2)


def test_only_original_cut_and_next_generation_fit_one_source_work():
    authority = state(rows=40, size=400)
    *_, binding = assigned(authority)
    first = lease(authority, binding)
    seal(authority, binding, first)
    second = lease(authority, binding, 2)
    seal(authority, binding, second)
    assert lease(authority, binding, 3) == ShareWait('capacity')
    assert len(authority._source_works[binding].grants) == 2
    assert lease(authority, binding, 3) == ShareWait('capacity')
    ack(authority, binding, first)
    third = lease(authority, binding, 3)
    assert third.grant_id == '3' and len(authority._source_works[binding].grants) == 2


def test_empty_split_source_stage_cannot_be_admitted_as_compute_chunk():
    authority = state()
    scheduler, _, instance, work, binding = assigned(authority)
    scheduler.complete(work.work_id, assignment_epoch=binding[-1], completion_ref=make('ArtifactRef'))
    malformed = replace(work, work_id=sha('source-as-compute'), chunk=make('WorkChunk'))
    with pytest.raises(DataflowError, match='compute chunk cannot own'):
        authority._admit_work('action', instance.allocation_id, instance.boot_id, (),
                              work=malformed, assignment_epoch=binding[-1] + 1)
    assert list(authority._source_works) == [binding]


@pytest.mark.parametrize('attempt,pending', [(2, None), (1, True)])
def test_recovery_gates_only_new_source_leases_without_consuming_an_operation(attempt, pending):
    authority = state(attempt=attempt, recovery_pending=pending)
    # Normal scheduler construction and metadata assignment remain available;
    # they do not authorize source reading or certify old recovery materials.
    *_, first = assigned(authority, 'first')
    *_, second = assigned(authority, 'second')
    for binding in (first, second):
        with pytest.raises(DataflowError) as failure:
            lease(authority, binding)
        assert failure.value.code == 'CAPACITY_PENDING' and failure.value.retryable
        assert authority._source_works[binding].sequence == 0
        assert not authority._source_works[binding].grants
    assert not authority._source_waiters
    # The actual 01/13/15 disposition proof is a separate integration
    # obligation; this component call checks only the agreed provider port.
    authority.confirm_source_window_recovery()
    original = lease(authority, first)
    authority.confirm_source_window_recovery()
    assert lease(authority, first) is original
    assert lease(authority, second) == ShareWait('capacity')
    seal(authority, first, original)
    authority.confirm_source_window_recovery()
    assert lease(authority, second) == ShareWait('capacity')
    ack(authority, first, original)
    assert lease(authority, second).rows == 4


def test_explicit_completed_recovery_is_frozen_by_original_run_owner():
    authority = state(attempt=2, recovery_pending=False)
    *_, binding = assigned(authority)
    assert lease(authority, binding).rows == 4
    with pytest.raises(DataflowError) as failure:
        authority.retire()
    assert failure.value.code == 'CAPACITY_PENDING'
    with pytest.raises(DataflowError, match='active original run window'):
        authority.confirm_source_window_recovery()
    with pytest.raises(DataflowError) as failure:
        lease(authority, binding)
    assert failure.value.code == 'FENCED'


@pytest.mark.parametrize('pending', [0, 1, 'ready', {}, ()])
def test_recovery_pending_never_coerces_unproven_input(pending):
    with pytest.raises(DataflowError) as failure:
        state(recovery_pending=pending)
    assert failure.value.code == 'INVALID_CONTRACT'
