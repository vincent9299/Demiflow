"""Adapt the original durable phase scheduler to independent local confirmations."""
import time

from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_park import decode_operator_work_park


def advance_phase(execution):
    """Move a bounded window only after quiet local custody and real body release.

    No capture command or common version is created. The original scheduler
    chooses the next memory cohort, and the original physical retirement path
    drains and joins every old owner before admitting that cohort.
    """
    draining = execution._draining_operator_demand()
    if (execution._stopping and not draining) or execution._cancelled or execution._state != 'running':
        return
    phase = execution._durable_residency
    active = execution._current_work_endpoints()
    if not execution._endpoints or execution._whole_pending:
        return
    if any(key not in execution._operator_parks for key in active):
        return
    size = execution._physical.operator_checkpoint['driver_workspace_bytes']
    hold = execution._control_residency.acquire(size, lane='operation')
    if hold is None:
        return
    from ..checkpoint.operator_workspace import OperatorVerificationWorkspace
    from ..checkpoint.operator_park import operator_phase_inputs, verify_operator_delivery_custody
    from ..scheduler.residency import choose_durable_phase
    parks, finished_parked, next_index = {}, set(), None
    try:
        with OperatorVerificationWorkspace(capacity=size, bounds=execution._bounds,
                deadline=time.monotonic() + execution._bounds.timeout_ms / 1000).scope() as memory:
            for allocation, endpoint in active.items():
                receipt = decode_operator_work_park(execution._operator_parks[allocation], bounds=execution._bounds)
                parks[allocation] = receipt
                for payload in execution._exchange.operator_park_payloads(endpoint):
                    custody = verify_operator_delivery_custody(ledger=execution._operator_checkpoint,
                        receipt=receipt, payload=payload, workspace=memory)
                    producer, command = execution._exchange.begin_operator_custody(custody)
                    producer.send_business(command)
            if not execution._exchange.independent_phase_drained():
                return  # Only real producer_handed_off/consumer release retires the bodies.
            for key in active:
                if (execution._operator_finishing.get(key) == parks[key].value['activity_generation']
                        or execution._current_work(active[key]).work_id in execution._pending_completions):
                    # Custody may drain while natural completion is pending,
                    # but do not kill its original release reply by parking.
                    # This hint is bound to the same current quiet generation.
                    # An older EOI can precede a later authorized input close;
                    # _done alone must not pin that consumer in the only slot.
                    return
            from ..checkpoint.operator_completion import operator_work_finished
            for endpoint in active.values():
                work = execution._current_work(endpoint)
                if operator_work_finished(ledger=execution._operator_checkpoint, work=work, workspace=memory):
                    finished_parked.add(work.work_id)
            completed = {execution._works[key].partition_id
                for key in execution._operator_completed_work | finished_parked}
            if phase.all_partitions <= completed and not finished_parked:
                return  # The original final publication path owns this boundary.
            if not phase.all_partitions <= completed:
                ready, eof = operator_phase_inputs(ledger=execution._operator_checkpoint, workspace=memory)
                next_index = choose_durable_phase(execution._physical, phase.groups, phase.partition_groups,
                    completed=completed, value_inputs=phase._value_inputs, sources=phase._sources,
                    finite_seals=execution._exchange.finite_seals, edge_eoi=eof,
                    waiting_for=lambda parts: bool(ready.intersection(parts)) or
                        execution._exchange.parked_work_ready(parts, execution._physical.exchanges))
            if next_index == phase.active_index and active:
                execution._resume_workers()
                return
    finally:
        hold.release()
    # No new business commands enter the old cohort after its quiet receipt.
    execution._retire_phase_workers(set(), parked_images=parks)
    execution._exchange.retire_independent_phase_receivers()
    # This is the same finished-head rule as cold isolation: the original
    # scheduler has now joined the parked physical owner. No completion writer
    # was pending, so a finished consumer need not reopen its closed terminal
    # merely to receive an upstream's later drain. That upstream still runs.
    execution._control_residency.reserve_retained(finished_parked)
    execution._operator_completed_work.update(finished_parked)
    from .operator_execution import _restore_owner
    for work_id in tuple(execution._phase_work_assignments):
        reference = execution._work_restore_refs.get(work_id)
        if reference is not None:
            receipt = execution._store.release_closure(reference, owner=_restore_owner(execution, work_id))
            if receipt.present is not None or receipt.charged_bytes:
                raise DataflowError('UNKNOWN_EFFECT', 'Exited phase dispatch carrier remains held')
            del execution._work_restore_refs[work_id]
        execution._operator_restore_owners.pop(work_id, None)
        # Old authority remains in the saved head and 11's demand evidence.
        # A new physical assignment must obtain its own original close reply.
        execution._work_satisfactions.pop(work_id, None)
        execution._terminal_frontier_requests.pop(work_id, None)
        for key in tuple(execution._demand_frontier_requests):
            if key[0] == work_id:
                del execution._demand_frontier_requests[key]
    for allocation in execution._phase_work_assignments.values():
        execution._terminal_stop_sources.pop(allocation[0], None)
    execution._phase_work_assignments.clear()
    execution._operator_parks.clear()
    execution._operator_finishing.clear()
    execution._restored_window_frontiers.clear()
    execution._started_works.clear()
    execution._last_released_work.clear()
    execution._by_partition.clear()
    execution._whole_pending.clear()
    execution._lease_by_operation.clear()
    execution._idle.clear()
    execution._done.clear()
    execution._source_done.clear()
    execution._source_windows.clear()  # Original 07 debts survive this live-send metadata.
    phase.completed.update(completed)
    if next_index is not None:
        phase.active_index = next_index
    deadline = time.monotonic() + execution._bounds.timeout_ms / 1000
    execution._operator_checkpoint.retire_exited_candidates(deadline=deadline)
    execution._operator_checkpoint.retire_exited_transports(deadline=deadline)
    execution._control_residency.finish_control_step()
    if next_index is not None:
        execution._launch_phase()


def select_initial_phase(execution):
    """Drain a cold run's saved downstream backlog before granting new source work."""
    from ..checkpoint.operator_workspace import OperatorVerificationWorkspace
    from ..checkpoint.operator_park import operator_phase_inputs
    from ..scheduler.residency import choose_durable_phase
    phase = execution._durable_residency
    size = execution._physical.operator_checkpoint['driver_workspace_bytes']
    hold = execution._control_residency.acquire(size, lane='operation')
    if hold is None:
        raise DataflowError('CAPACITY_PENDING', 'Initial phase awaits its original O lane', retryable=True)
    try:
        with OperatorVerificationWorkspace(capacity=size, bounds=execution._bounds,
                deadline=time.monotonic() + execution._bounds.timeout_ms / 1000).scope() as memory:
            ready, eof = operator_phase_inputs(ledger=execution._operator_checkpoint, workspace=memory)
            phase.active_index = choose_durable_phase(execution._physical, phase.groups, phase.partition_groups,
                completed={execution._works[key].partition_id for key in execution._operator_completed_work}, value_inputs=phase._value_inputs, sources=phase._sources,
                finite_seals=execution._exchange.finite_seals, edge_eoi=eof,
                waiting_for=lambda parts: bool(ready.intersection(parts)))
    finally:
        hold.release()
