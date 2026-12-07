"""Read original final outputs before admitting any new computation."""
import time

from ..contracts.dataflow_errors import DataflowError


def _closed_history(action, bounds, deadline):
    """A passive prefilter only; 13 remains the final-result authority."""
    if not action.replaying:
        return False
    journal = action.context.journal
    acked = False
    after = 0
    while True:
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Confirmed-result selection expired')
        fact = journal.native_recovery_commit_page(action.context.fence, action.action_id,
            after_sequence=after, bounds=bounds, deadline=deadline)
        if fact is None:
            break
        if fact['status'] not in ('acked', 'aborted'):
            # This candidate still requires the original publication
            # recovery path; the read-only probe must never publish it.
            return False
        acked |= fact['status'] == 'acked'
        after = fact['sequence']
    return acked


def prepare_confirmed_execution(request, *, bounds, deadline, track_input_progress=False,
                                observation_rows=0):
    """Return the same driver prepared solely for a 13-authenticated final ACK.

    A nonfinal ACK grants no execution: close the original probe owners, then
    let the caller perform strict execute admission. No callable is compiled,
    loaded or constructed, and no provider/host or PublicationReservation is
    created here. Current limits still bound every read and retained object.
    """
    action = request.action
    if not _closed_history(action, bounds, deadline):
        return None
    from ..seal.sealed_plans import load_execution_plan
    from ..seal.plan import validate_execution_binding
    from ..scheduler.native_limits import intersect_bounds
    from .services import make_driver_services
    from .dataflow import DataflowExecution, _retain_cleanup_error
    from ..checkpoint.coordinator import DataflowCheckpointCoordinator
    from ..exchange.deliveries import DeliveryExchange

    bundle = load_execution_plan(action.context.directory, action.action_id,
        purpose='confirmed_results', bounds=bounds, deadline=deadline)
    graph, physical, sealed = bundle['graph'], bundle['physical'], bundle['sealed']
    if any('completion_barrier' in node.kernel.configuration for node in graph.nodes):
        # A final parent ACK does not replace the original write-target
        # reconciliation. Keep F's preflight -> target start -> parent recovery
        # order even when E already has a final output; no read-only shortcut
        # may bypass an unresolved externally published write scope.
        return None
    validate_execution_binding(request, graph)
    bounds = intersect_bounds(physical.bounds, bounds)
    services = make_driver_services(action, policy=physical.policy, bounds=bounds,
        deployment=None, deadline=deadline, purpose='confirmed_results')
    execution = None
    failure = None
    keep = False
    try:
        execution = DataflowExecution(request, services=services,
            track_input_progress=track_input_progress, observation_rows=observation_rows)
        execution._preparation_deadline = deadline
        execution._graph, execution._physical, execution._sealed = graph, physical, sealed
        execution._prepare_sinks(graph)
        if physical.operator_checkpoint is not None:
            from ..checkpoint.operator_publication import confirmed_publication
            publication = confirmed_publication(action, physical=physical, graph=graph, store=services.store,
                sinks=execution._sinks, sink_id=execution._terminal_sink_id, bounds=bounds, deadline=deadline)
            if publication is None:
                return None
            execution._verified_operator_publication = publication
            execution._exchange = DeliveryExchange(bounds=bounds, physical=physical, store=services.store)
            execution._confirmed_readonly = execution._prepared = True
            keep = True
            return execution
        execution._checkpoint = DataflowCheckpointCoordinator(action, physical, store=services.store,
            driver_service=services.journal_service)
        image = execution._checkpoint.recover(sinks=execution._sinks)
        if image is None or not image.cut.final:
            return None
        if execution._terminal_sink_id not in image.confirmed_sinks:
            raise DataflowError('CORRUPT_ARTIFACT', 'Final ACK lacks its original terminal publication')
        execution._exchange = DeliveryExchange(bounds=bounds, physical=physical, store=services.store)
        execution._verified_completed_image = execution._restore_image = image
        execution._confirmed_readonly = execution._prepared = True
        keep = True
        return execution
    except BaseException as error:
        failure = error
        raise
    finally:
        if not keep:
            try:
                if execution is not None:
                    execution.close()
                else:
                    cleanup_error = None
                    for close in (lambda: services.journal_service.close(deadline_ms=bounds.timeout_ms),
                                  services.store.close):
                        try:
                            close()
                        except BaseException as error:
                            cleanup_error = _retain_cleanup_error(cleanup_error, error)
                    if cleanup_error is not None:
                        raise cleanup_error
            except BaseException as cleanup:
                if failure is None:
                    raise
                _retain_cleanup_error(failure, cleanup)


def start_confirmed_execution(execution):
    """Open only the original final output reader; no transport or worker starts."""
    from functools import partial
    from ..outputs.terminals import TerminalSubscription
    from ..hosts.endpoints import batch_business_commands

    operator = getattr(execution, '_verified_operator_publication', None)
    if operator is not None:
        if (execution._physical.operator_checkpoint is None or execution._scheduler is not None
                or execution._scope_open or execution._services.resources is not None):
            raise DataflowError('FENCED', 'Independent result read lost its original final boundary')
        from ..outputs.terminals import published_result
        reference, publication, work_outputs, completion = operator
        execution._check_stop()
        terminal = execution._terminal = TerminalSubscription(execution._bounds, execution._exchange,
            batch_commands=partial(batch_business_commands, ()), store=execution._store)
        terminal.restore(publication, store=execution._store, work_outputs=work_outputs)
        execution._confirmed_rows = execution._terminal_seen = publication['manifest']['total_rows']
        execution._terminal_result = published_result(execution._request.kind, publication, result_ref=reference,
            completion=completion, write_receipts={})
        execution._source_exhausted = completion == 'source_exhausted'
        execution._started = True
        execution._state = 'succeeded'
        return

    image = execution._verified_completed_image
    if (image is None or not image.cut.final or execution._scheduler is not None
            or execution._scope_open or execution._services.resources is not None):
        raise DataflowError('FENCED', 'Read-only start lost its original final-result boundary')
    execution._check_stop()
    terminal = execution._terminal = TerminalSubscription(execution._bounds, execution._exchange,
        batch_commands=partial(batch_business_commands, ()), store=execution._store)
    publication = execution._publication(image)
    execution._terminal_seen = publication['manifest']['total_rows']
    terminal.restore(publication, store=execution._store,
        work_outputs=execution._checkpoint.confirmed_terminal_work(image, execution._terminal_sink_id))
    execution._set_result(image)
    execution._started = True
