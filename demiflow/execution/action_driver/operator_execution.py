"""Compose independent local recovery with the original work and publication lifecycle."""
from concurrent.futures import Future
from contextvars import copy_context
from contextlib import ExitStack
from threading import Thread
import json
import time

from ..contracts.dataflow import ArtifactRef
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import UNIT_SCHEMA


def _startup_workspace(execution, size, *, deadline):
    """Wait before dispatch on the run's existing serial operation lane."""
    from ..hosts.endpoints import _startup_remaining
    while True:
        execution._check_stop()
        remaining = _startup_remaining(deadline) / 1000
        hold = execution._control_residency.acquire(size, lane='operation')
        if hold is not None:
            return hold
        execution._control_residency.budget.wait_for_workspace('operation', timeout=min(.05, remaining))


def activate(execution):
    """Bind the original journal service before any original worker dispatch."""
    from ..journal.operator_checkpoints import OperatorCheckpointJournal
    from ..checkpoint.operator_control import OperatorCheckpointControl
    from dataclasses import replace
    from functools import partial
    from .work_satisfaction import require_original_operator_demand
    specification = execution._physical.operator_checkpoint
    size = specification['driver_workspace_bytes']
    hold = _startup_workspace(execution, size, deadline=execution._preparation_deadline)
    try:
        # These serial reads precede worker dispatch and use the already
        # admitted operation lane, including its original startup deadline.
        bounds = replace(execution._bounds, max_resident_bytes=size)
        ledger = OperatorCheckpointJournal(execution._action.context.journal, execution._fence(),
            execution._action.action_id, bounds=bounds, deadline=execution._preparation_deadline)
        if (execution._physical.checkpoint_storage_bytes is not None
                and execution._action.record['result'] is None):
            ledger.reserve_storage()
    finally:
        hold.release()
    # A completed action already owns its sealed protocol and confirmed
    # heads. Recovery reads and authenticates those existing facts; it must
    # not try to admit an unfinished checkpoint plan a second time.
    if execution._action.record['result'] is None:
        ledger.activate()
    execution._services.journal_service.bind_operator_checkpoints(OperatorCheckpointControl(
        execution._action, ledger=ledger, store=execution._store,
        workspace_bytes=specification['driver_workspace_bytes'], deadline=None,
        source_windows=execution._source_window_authority(),
        authorize_demand=partial(require_original_operator_demand, execution)))
    execution._operator_checkpoint = ledger


def declare_work(execution, lease, stage, work, epoch):
    """Declare original unit membership after 07 admission and before business."""
    origin = dict(attempt=execution._attempt(), fence=execution._fence(), work_id=work.work_id,
        allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=epoch)
    for occurrence in stage.occurrences:
        template = execution._physical.operator_checkpoint['units'][occurrence]
        source = template['scope_kind'] == 'source'
        scopes = (tuple(split.split_id for split in execution._physical.splits
                        if split.source_id == occurrence and split.split_id in work.source_split_ids)
                  if source else (work.partition_id,))
        for scope in scopes:
            unit = dict(schema=UNIT_SCHEMA, run_id=execution._run_id(), action_id=execution._action.action_id,
                plan_revision=execution._physical.plan_revision, occurrence_id=occurrence,
                partition_id=work.partition_id, scope_kind=template['scope_kind'], scope_id=scope)
            execution._operator_checkpoint.declare(unit, origin=origin, work=work)
            if (source and execution._work_restore_refs.get(work.work_id) is not None
                    and execution._operator_checkpoint.confirmed_source_finished(unit, origin=origin, work=work)):
                # 13 selected and protected this final source before dispatch.
                # Close new read admission before leasing an unused new grant;
                # old attempt debts remain with their original recovery gate.
                execution._source_window_authority().complete_source_reading((execution._action.action_id,
                    lease.allocation_id, lease.boot_id, work.work_id, epoch, occurrence, scope))


def advance(execution):
    """Publish only after actual work release and independent final receipts."""
    for allocation, receipt in tuple(execution._operator_parks.items()):
        endpoint = execution._endpoints.get(allocation)
        origin = receipt['origin']
        if (endpoint is None or endpoint.logical_worker_identity[1] != (origin['work_id'], origin['assignment_epoch'])
                or endpoint.worker_identity != (allocation, origin['boot_id'])
                or endpoint.execution_view().activity_generation != receipt['activity_generation']):
            del execution._operator_parks[allocation]
            execution._operator_finishing.pop(allocation, None)
    if execution._publication_future is not None:
        poll_publication(execution)
        return
    if execution._state == 'succeeded':
        return
    retire_completions(execution)
    expected = {execution._initial_work(stage, partition).work_id
                for stage in execution._physical.stages for partition in stage.partitions}
    if not expected <= execution._operator_completed_work:
        if execution._durable_residency is not None:
            from .operator_residency import advance_phase
            advance_phase(execution)
        return
    size = execution._physical.operator_checkpoint['driver_workspace_bytes']
    hold = execution._control_residency.acquire(size, lane='operation')
    if hold is None:
        return
    try:
        from ..checkpoint.operator_workspace import OperatorVerificationWorkspace
        with OperatorVerificationWorkspace(capacity=size, bounds=execution._bounds,
                deadline=time.monotonic() + execution._bounds.timeout_ms / 1000).scope() as memory:
            heads = execution._operator_checkpoint.final_heads(workspace=memory)
            if heads is None:
                return
            with memory.holding(heads):
                from ..checkpoint.operator_publication import validate_final_inputs
                validate_final_inputs(heads, graph=execution._graph, bounds=execution._bounds)
                execution._operator_checkpoint.release_plan_for_publication(workspace=memory)
        from demiflow.resources.capacity import track_owned_thread
        context, future = copy_context(), Future()
        def publish(hold=hold):
            try:
                result = context.run(_publish, execution, heads, size)
            except BaseException as error:
                future.set_exception(error)
            else:
                future.set_result(result)
            finally:
                hold.release()
        thread = Thread(target=publish, name='demiflow-terminal-publication', daemon=True)
        track_owned_thread(thread)
        thread.start()
        execution._publication_thread, execution._publication_future = thread, future
        hold = None
    finally:
        if hold is not None:
            hold.release()


def observe_quiet_work(execution, *, endpoint, event, work):
    """Verify one current quiet observation using the original serial O lane.

    A delayed idle cannot authorize a different work or activity generation.
    Keep at most one passive receipt per physical Worker, charged to the
    driver's existing control account. The caller still owns actual Drain and
    retirement; this function neither captures state nor releases resources.
    """
    from ..checkpoint.operator_park import verify_operator_work_park
    from ..checkpoint.operator_workspace import OperatorVerificationWorkspace
    payload = event.payload
    if 'operator_heads' not in payload:
        raise DataflowError('FENCED', 'Independent idle omitted its exact local head observation')
    binding = (event.work_id, event.assignment_epoch)
    generation = payload['activity_generation']
    def current():
        return (endpoint.worker_identity == (event.allocation_id, event.boot_id)
            and endpoint.logical_worker_identity[1] == binding
            and endpoint.execution_view().activity_generation == generation)
    if not current():
        raise DataflowError('FENCED', 'Independent idle changed its original active work')
    size = execution._physical.operator_checkpoint['driver_workspace_bytes']
    hold = execution._control_residency.acquire(size, lane='operation')
    if hold is None:
        raise DataflowError('CAPACITY_PENDING', 'Independent idle awaits its original operation workspace', retryable=True)
    try:
        with OperatorVerificationWorkspace(capacity=size, bounds=execution._bounds,
                deadline=time.monotonic() + execution._bounds.timeout_ms / 1000).scope() as memory:
            receipt = verify_operator_work_park(execution._action, ledger=execution._operator_checkpoint,
                work=work, origin=dict(attempt=event.attempt, fence=event.fence, work_id=event.work_id,
                    allocation_id=event.allocation_id, boot_id=event.boot_id, assignment_epoch=event.assignment_epoch),
                activity_generation=generation, heads=payload['operator_heads'], workspace=memory)
            if not current():
                raise DataflowError('FENCED', 'Independent work changed during idle verification')
            execution._control_residency.reserve_retained((event.allocation_id, receipt.value,
                {event.allocation_id: generation} if payload['done'] else {}))
            execution._operator_parks[event.allocation_id] = receipt.value
            if payload['done']:
                execution._operator_finishing[event.allocation_id] = generation
            else:
                execution._operator_finishing.pop(event.allocation_id, None)
    finally:
        hold.release()


def validate_completion(execution, work, frontiers):
    """Borrow the original serial O lane for independent completion proof."""
    from ..checkpoint.operator_workspace import OperatorVerificationWorkspace
    from ..checkpoint.operator_completion import validate_operator_completion
    size = execution._physical.operator_checkpoint['driver_workspace_bytes']
    hold = execution._control_residency.acquire(size, lane='operation')
    if hold is None:
        raise DataflowError('CAPACITY_PENDING', 'Independent completion awaits its original operation workspace', retryable=True)
    try:
        with OperatorVerificationWorkspace(capacity=size, bounds=execution._bounds,
                deadline=time.monotonic() + execution._bounds.timeout_ms / 1000).scope() as memory:
            with memory.holding(frontiers):
                validate_operator_completion(ledger=execution._operator_checkpoint, physical=execution._physical,
                    graph=execution._graph, work=work, frontiers=frontiers, workspace=memory, store=execution._store)
    finally:
        hold.release()


def _publish(execution, heads, capacity):
    from ..checkpoint.commit import CommitCoordinator
    from ..checkpoint.operator_workspace import OperatorVerificationWorkspace
    from ..checkpoint.operator_publication import final_position, terminal_heads
    from ..outputs.combine import combine_prepared_sinks
    deadline = time.monotonic() + execution._bounds.timeout_ms / 1000
    with OperatorVerificationWorkspace(capacity=capacity, bounds=execution._bounds, deadline=deadline).scope() as memory:
        with memory.holding(heads), ExitStack() as retained:
            if execution._fit is not None:
                completed = frozenset(head['candidate']['unit']['occurrence_id'] for head in heads)
                with memory.holding(completed):
                    execution._fit.verify_completed(None, completed_occurrences=completed)
                del completed
            if execution._graph_write is not None:
                completed = frozenset(head['candidate']['unit']['occurrence_id'] for head in heads)
                with memory.holding(completed):
                    execution._graph_write.verify_completed(None, completed_occurrences=completed)
                del completed
            outputs = {}
            for sink_id, sink in execution._sinks.items():
                selected = terminal_heads(heads, graph=execution._graph, sink_id=sink_id)
                works = {head['candidate']['origin']['work_id']: execution._works[head['candidate']['origin']['work_id']]
                         for head in selected}
                refs = tuple(ArtifactRef(**head['state_refs']['terminal']) for head in selected)
                manifest = combine_prepared_sinks(refs, sink_id=sink_id, store=execution._store,
                    bounds=execution._bounds, expected_work=works, confirmed_prefix=None)
                outputs[sink_id] = (sink, {**manifest, 'final': True})
                retained.enter_context(memory.holding(outputs[sink_id][1]))
            position = final_position(execution._action.action_id, heads, bounds=execution._bounds)
            fact = CommitCoordinator(execution._action).commit(1, outputs=outputs, position=position)
            satisfied = any(head['candidate']['unit']['occurrence_id'] in execution._graph.terminals
                and head['completion']['reason'] == 'demand_satisfied' for head in heads)
            return fact, satisfied


def poll_publication(execution):
    """Retain the original target ACK after its actual publication thread exits."""
    future = execution._publication_future
    if future is None or not future.done():
        return
    execution._publication_thread.join()
    execution._publication_future = execution._publication_thread = None
    fact, satisfied = future.result()
    _accept_publication(execution, fact, satisfied=satisfied)


def _accept_publication(execution, fact, *, replay=False, satisfied=False):
    if fact['status'] != 'acked' or set(fact['prepared']['sinks']) != set(execution._sinks):
        raise DataflowError('FENCED', 'Independent final result lacks its original target ACK')
    from ..outputs.object_sink import row_preparation
    from ..outputs.terminals import published_result
    sink_id = execution._terminal_sink_id
    prepared = row_preparation(execution._sinks[sink_id], fact['prepared']['sinks'][sink_id])
    reference = ArtifactRef(**prepared['ref'])
    publication = json.loads(b''.join(execution._store.read(reference, max_bytes=execution._bounds.max_control_bytes)))
    if replay:
        execution._terminal.restore(publication, store=execution._store)
        execution._terminal_seen = publication['manifest']['total_rows']
    rows = publication['manifest']['total_rows']
    completion = ('cancelled' if satisfied and execution._request.kind == 'run'
        else 'terminal_satisfied' if satisfied or execution._request.kind == 'take'
        and execution._limit is not None and rows >= execution._limit else 'source_exhausted')
    from ..journal.dataflow_stage_facts import confirmed_write_receipts
    receipts = confirmed_write_receipts(execution._action.context.journal,
        execution._action.action_id, {node.occurrence_id: node.kernel.configuration['commit_scope']
            for node in execution._graph.nodes if node.kernel.kind == 'WriteOp'}, bounds=execution._bounds)
    if execution._fit is not None:
        for occurrence, receipt in receipts.items():
            execution._fit.confirm_graph_output(occurrence, receipt)
    execution._terminal_result = published_result(execution._request.kind, publication,
        result_ref=reference, write_receipts=receipts, completion=completion)
    execution._confirmed_rows = rows
    execution._source_exhausted = completion == 'source_exhausted'
    for item in execution._pending_completions.values():
        item['committed'] = True
        execution._release_completed_hold(item)
    execution._state = 'succeeded'


def close(execution):
    """Retire candidate custody after the original Driver and Workers exit."""
    service = execution._services.journal_service
    if not service.physically_stopped() or execution._publication_future is not None:
        raise DataflowError('CAPACITY_PENDING', 'Independent checkpoint owners have not physically stopped')
    deadline = time.monotonic() + execution._bounds.timeout_ms / 1000
    run = execution._action.context
    if execution._operator_restore_selection is not None:
        execution._operator_restore_selection.close()
        execution._operator_restore_selection = None
    if execution._operator_restore_hold is not None:
        execution._operator_restore_hold.release()
        execution._operator_restore_hold = None
    run.journal.cleanup_exited_worker_closures(run.fence, execution._action.action_id,
        bounds=execution._bounds, deadline=deadline)
    result = execution._operator_checkpoint.retire_exited_candidates(deadline=deadline)
    execution._operator_checkpoint.retire_exited_transports(deadline=deadline)
    complete = execution._operator_checkpoint.retire_consumed_outputs(deadline=deadline, limit=16, restart=True)
    while not complete:
        complete = execution._operator_checkpoint.retire_consumed_outputs(deadline=deadline, limit=16)
    for work_id, reference in tuple(execution._work_restore_refs.items()):
        if reference is not None:
            receipt = execution._store.release_closure(reference, owner=_restore_owner(execution, work_id))
            if receipt.present is not None or receipt.charged_bytes:
                raise DataflowError('UNKNOWN_EFFECT', 'Independent dispatch material is still held')
        del execution._work_restore_refs[work_id]
    return result


def _restore_owner(execution, work_id):
    if work_id in execution._operator_restore_owners:
        return execution._operator_restore_owners[work_id]
    from ..contracts.recovery_contract import identity
    return identity(['operator-work-restore-v1', execution._run_id(), execution._action.action_id,
                     execution._attempt(), work_id])


def require_final_live_result(execution):
    """Permit code-only live-program checking after complete local results.

    This reads no mutable callable and publishes nothing. Actual material and
    native target recovery still run through prepare_recovery before delivery.
    """
    from ..checkpoint.operator_workspace import OperatorVerificationWorkspace
    from ..checkpoint.operator_publication import validate_final_inputs
    size = execution._physical.operator_checkpoint['driver_workspace_bytes']
    hold = _startup_workspace(execution, size, deadline=execution._preparation_deadline)
    try:
        with OperatorVerificationWorkspace(capacity=size, bounds=execution._bounds,
                deadline=execution._preparation_deadline).scope() as memory:
            heads = execution._operator_checkpoint.final_heads(workspace=memory,
                read_only=execution._action.record['result'] is not None)
            if heads is None:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Attempt-only live program has no complete independent result')
            with memory.holding(heads):
                validate_final_inputs(heads, graph=execution._graph, bounds=execution._bounds)
    finally:
        hold.release()


def prepare_recovery(execution):
    """Select local heads after old physical isolation and before new dispatch."""
    from ..checkpoint.operator_work_restore import prepare_operator_work_restore, retire_previous_operator_restore
    from ..checkpoint.operator_workspace import OperatorVerificationWorkspace
    from ..checkpoint.operator_recovery import OperatorRecoverySelection
    run, ledger = execution._action.context, execution._operator_checkpoint
    run.assert_execution_control_ready()
    deadline = time.monotonic() + execution._bounds.timeout_ms / 1000
    # A hard Driver exit can precede its normal per-worker retirement. The
    # recovered original scopes are now physically isolated; reconcile their
    # producer holds before the source gate inspects entry-time obligations.
    run.journal.cleanup_exited_worker_closures(run.fence, execution._action.action_id,
        bounds=execution._bounds, deadline=deadline)
    ledger.retire_exited_candidates(deadline=deadline)
    ledger.retire_exited_transports(deadline=deadline)
    size = execution._physical.operator_checkpoint['driver_workspace_bytes']
    hold = _startup_workspace(execution, size, deadline=deadline)
    try:
        with OperatorVerificationWorkspace(capacity=size, bounds=execution._bounds, deadline=deadline).scope() as memory:
            if execution._action.record['result'] is not None:
                # Graph writes have already run their original target
                # reconciliation in prepare(). A completed parent now reads
                # its final ACK; it cannot reopen a restore selection, reserve
                # checkpoint space or submit another publication transaction.
                from ..checkpoint.operator_publication import confirmed_publication
                publication = confirmed_publication(execution._action,
                    physical=execution._physical, graph=execution._graph,
                    store=execution._store, sinks=execution._sinks,
                    sink_id=execution._terminal_sink_id, bounds=execution._bounds, deadline=deadline)
                if publication is None:
                    raise DataflowError('INCOMPATIBLE_HISTORY', 'Completed action lacks its original final publication')
                completed = frozenset(occ for stage in execution._physical.stages for occ in stage.occurrences)
                if execution._graph_write is not None:
                    execution._graph_write.verify_completed(None, completed_occurrences=completed)
                if execution._fit is not None:
                    execution._fit.verify_completed(None, completed_occurrences=completed)
                from ..contracts.recovery_contract import identity
                fact = run.journal.execution_commit(identity([run.ref.run_id, execution._action.action_id, 1]))
                _accept_publication(execution, fact, replay=True, satisfied=publication[3] in ('terminal_satisfied', 'cancelled'))
                return True
            retire_previous_operator_restore(execution._action, ledger=ledger, store=execution._store,
                deadline=deadline, workspace=memory)
            heads = ledger.final_heads(workspace=memory)
            if heads is not None:
                with memory.holding(heads):
                    from ..checkpoint.operator_publication import validate_final_inputs
                    validate_final_inputs(heads, graph=execution._graph, bounds=execution._bounds)
                    ledger.release_plan_for_publication(workspace=memory)
                for stage in execution._physical.stages:
                    for partition in stage.partitions:
                        work = execution._initial_work(stage, partition)
                        execution._control_residency.reserve_retained(work)
                        execution._works[work.work_id] = work
                # Native target reconciliation precedes any source grant.
                # Reuse the original final membership/intent, including a
                # prepared publication whose receipt was lost.
                fact, satisfied = _publish(execution, heads, size)
                _accept_publication(execution, fact, replay=True, satisfied=satisfied)
                return True
            if execution._physical.recovery in ('attempt_only', 'delivery_only'):
                raise DataflowError('INCOMPATIBLE_HISTORY',
                    f"Original {execution._physical.recovery.replace('_', '-')} execution "
                    'has no complete independent result; start a new run')
            for stage in execution._physical.stages:
                for partition in stage.partitions:
                    work = execution._initial_work(stage, partition)
                    owner = _restore_owner(execution, work.work_id)
                    selection = OperatorRecoverySelection(ledger, store=execution._store,
                        owner=owner, deadline=deadline, workspace=memory)
                    execution._operator_restore_selection = selection
                    def register(reference):
                        execution._control_residency.reserve_retained((work.work_id, reference))
                        execution._work_restore_refs[work.work_id] = reference
                    try:
                        reference, prefixes, routes, demands = prepare_operator_work_restore(execution._action,
                            physical=execution._physical, graph=execution._graph, work=work, ledger=ledger,
                            store=execution._store, owner=owner, deadline=deadline, workspace=memory,
                            selection=selection, register_carrier=register, recover_demand=True)
                    finally:
                        if not selection.active:
                            execution._operator_restore_selection = None
                    from .downstream_satisfaction import restore_operator_demands
                    restore_operator_demands(execution, work, demands)
                    from ..checkpoint.operator_completion import operator_work_finished
                    if operator_work_finished(ledger=ledger, work=work, workspace=memory):
                        # Cold recovery already isolated the old physical owner
                        # and validated these selected immutable final heads.
                        execution._control_residency.reserve_retained(work)
                        execution._works[work.work_id] = work
                        execution._operator_completed_work.add(work.work_id)
                    _restore_routes(execution, routes)
                    for sink_id, prefix in prefixes:
                        if sink_id == execution._terminal_sink_id:
                            rows = execution._terminal.restore_confirmed_work_prefix(prefix, work=work,
                                action_id=execution._action.action_id, sink_id=sink_id)
                            execution._terminal_seen = rows
    finally:
        if execution._operator_restore_selection is None:
            hold.release()
        else:
            # Failed pin cleanup still retains its original metadata. Keep
            # the same operation loan until close actually retires the view.
            execution._operator_restore_hold = hold
    # A confirmed take prefix can reach the limit before every producer has
    # saved its own stop. Start those workers paused, just as for a live take.
    if execution._limit is not None and execution._terminal_seen == execution._limit > 0:
        execution.satisfy_terminal()
        return False
    if getattr(execution, '_terminal_close_rows', None) is not None:
        # The selected confirmed heads retain the old consumer decision.
        # Resume only the remaining independent save/close work, never demand.
        execution.satisfy_terminal(completion='cancelled' if execution._request.kind == 'run'
                                   else 'terminal_satisfied')
    return False


def _restore_routes(execution, routes):
    """Restore transport progress and the same authenticated natural EOI.

    A completed producer will not send its old EOI again. Its persisted
    emitted_eoi fact must also reach the original write-finish gate. A closed
    output alone is withdrawal, and grants no natural batch finish.
    """
    for fact in routes:
        execution._exchange.restore_operator_prefix(fact)
        if execution._graph_write is not None and fact.get('emitted_eoi', False):
            spec = next(edge for edge in execution._physical.exchanges
                if edge.edge_id == fact['stream']['edge_id'])
            execution._graph_write.observe_eoi(spec, fact['producer_partition'])


def prepare_phase_work(execution, work, *, lease):
    """Refresh exact local/foreign heads after the prior physical owner exits.

    The original fresh physical birth uniquely owns this dispatch carrier;
    repeated work in one attempt cannot reuse an already released pin operation.
    """
    from ..contracts.recovery_contract import identity
    from ..checkpoint.operator_recovery import OperatorRecoverySelection
    from ..checkpoint.operator_work_restore import prepare_operator_work_restore
    from ..checkpoint.operator_workspace import OperatorVerificationWorkspace
    if lease is None or work.work_id in execution._phase_work_assignments:
        raise DataflowError('FENCED', 'Independent work refresh requires a new inactive physical binding')
    owner = identity(['operator-phase-restore-v1', execution._run_id(), execution._action.action_id,
        execution._attempt(), work.work_id, lease.allocation_id, lease.boot_id])
    size = execution._physical.operator_checkpoint['driver_workspace_bytes']
    hold = execution._control_residency.acquire(size, lane='operation')
    if hold is None:
        raise DataflowError('CAPACITY_PENDING', 'Independent work refresh awaits the original O lane',
            retryable=True, context={'operator_dispatch_capacity_pending': True})
    deadline = time.monotonic() + execution._bounds.timeout_ms / 1000
    try:
        prior = execution._work_restore_refs.get(work.work_id)
        if prior is not None:
            receipt = execution._store.release_closure(prior, owner=_restore_owner(execution, work.work_id))
            if receipt.present is not None or receipt.charged_bytes:
                raise DataflowError('UNKNOWN_EFFECT', 'Previous independent dispatch carrier is still held')
            del execution._work_restore_refs[work.work_id]
        execution._control_residency.reserve_retained((work.work_id, owner))
        execution._operator_restore_owners[work.work_id] = owner
        with OperatorVerificationWorkspace(capacity=size, bounds=execution._bounds, deadline=deadline).scope() as memory:
            selection = OperatorRecoverySelection(execution._operator_checkpoint, store=execution._store,
                owner=owner, deadline=deadline, workspace=memory)
            execution._operator_restore_selection = selection
            def register(reference):
                execution._control_residency.reserve_retained((work.work_id, reference))
                execution._work_restore_refs[work.work_id] = reference
            try:
                reference, prefixes, routes, demands = prepare_operator_work_restore(execution._action,
                    physical=execution._physical, graph=execution._graph, work=work,
                    ledger=execution._operator_checkpoint, store=execution._store, owner=owner,
                    deadline=deadline, workspace=memory, selection=selection, register_carrier=register,
                    dispatch_birth=dict(allocation_id=lease.allocation_id, boot_id=lease.boot_id))
            finally:
                if not selection.active:
                    execution._operator_restore_selection = None
            _restore_routes(execution, routes)
            # This same-attempt terminal subscription already received the
            # prior phase's original outputs. Only the new Worker restores its
            # writer prefix; resetting 12's reader would deliver it twice.
            # Cold recovery installs its reader once in prepare_recovery.
            return reference
    finally:
        if execution._operator_restore_selection is None:
            hold.release()
        else:
            execution._operator_restore_hold = hold


def retire_completions(execution):
    """Compact actual released work already proved by its own final unit heads.

    The natural completion was validated in 13 before acceptance. Its physical
    work release permits dropping the old DTO; final publication still verifies
    all current durable final heads and exact cross-edge input conservation.
    """
    for work_id in tuple(execution._pending_completions):
        item = execution._pending_completions[work_id]
        if not item['released']:
            continue
        execution._control_residency.reserve_retained(work_id)
        item['committed'] = True  # Independent final receipt, not a synthetic cut ACK.
        execution._release_completed_hold(item)
        reference = item['ref']
        del item  # End the DTO borrow before the original prepaid hold retires.
        if execution._control_residency.retire_confirmed_whole_completion(work_id, completion_ref=reference):
            execution._operator_completed_work.add(work_id)
            execution._scheduler.retire_independent_releases(work_ids=(work_id,))
