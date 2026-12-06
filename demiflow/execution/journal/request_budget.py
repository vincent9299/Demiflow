"""Original request quota transactions; no model records or result authority."""
import json

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identity


def migrate(db):
    """Add only a nullable digest and indexed lookup to the original table.

    NULL historical rows are never backfilled. The index and future digests use
    the same SQLite pages limited by the original sealed control-store budget.
    """
    columns = {row[1] for row in db.execute('PRAGMA table_info(runtime_reservations)')}
    indexed = db.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name='runtime_request_reservations'").fetchone()
    if 'request_binding' in columns and indexed:
        return
    record = db.execute('SELECT document FROM runtime_identity').fetchone()
    if record is not None:
        ceiling = json.loads(record[0])['limits']['max_control_bytes']
        pages = ceiling // db.execute('PRAGMA page_size').fetchone()[0]
        if pages < db.execute('PRAGMA page_count').fetchone()[0]:
            raise RecoveryContractError('Execution control store exceeds disk budget')
        db.execute('PRAGMA max_page_count=' + str(pages))
    db.execute('SAVEPOINT request_budget_migration')
    try:
        if 'request_binding' not in columns:
            db.execute('ALTER TABLE runtime_reservations ADD COLUMN request_binding TEXT')
        db.execute('CREATE INDEX IF NOT EXISTS runtime_request_reservations ON runtime_reservations(reservation_id)')
        db.execute('RELEASE request_budget_migration')
    except BaseException:
        if db.in_transaction:
            db.execute('ROLLBACK TO request_budget_migration')
            db.execute('RELEASE request_budget_migration')
        raise


def reserve(service, command, *, event, lease):
    """Admit on the existing authenticated work and same quota transaction."""
    from demiflow.execution.contracts.dataflow import NativeJournalReply, thaw_record_value
    from demiflow.execution.contracts.dataflow_codec import decode_native_command
    from demiflow.execution.contracts.request_budget import validate_budget_command
    from .dataflow_authority import _lease_matches

    validate_budget_command(command)
    if event is None or event.work_id is None or lease is None:
        raise DataflowError('FENCED', 'Request budget requires its authenticated logical work')
    _lease_matches(service._action, event)
    payload = thaw_record_value(event.payload) if event.payload is not None else {}
    if event.kind != 'native_request' or decode_native_command(payload) != command:
        raise DataflowError('FENCED', 'Request budget differs from its authenticated payload')
    with service._lock:
        authorized, binding = service._authorize_worker_rpc(event, payload)
        if (service._closed or authorized != lease
                or (event.scope_id, event.plan_revision) != service._request_budget_scope
                or command.node_id not in service._worker_occurrences.get((lease.allocation_id, lease.boot_id), ())):
            raise DataflowError('FENCED', 'Request budget has no current sealed worker authority')
        declarations = service._request_budget_declarations.get(command.node_id, ())
        reservation, charges = command.reservation
        declaration = next((item for item in declarations if set(item.components) == set(charges)), None)
        if (declaration is None or any(pair != (1, declaration.components[name]) for name, pair in charges.items())
                or declaration.components['requests'] != service._action.context.limits['max_requests']):
            raise DataflowError('FENCED', 'Request budget differs from its sealed component ceilings')
        if command.operation == 'reserve_http_retry' and (
                command.options['expected_status'] not in declaration.retry_statuses
                or command.options['max_attempts'] != declaration.max_attempts):
            raise DataflowError('FENCED', 'Request retry differs from its sealed finite declaration')
        service._check_model_admission()
        owner = {'run_id': event.run_id, 'action_id': command.action_id, 'node_id': command.node_id,
            'attempt': event.attempt, 'fence': event.fence, 'scope_id': event.scope_id,
            'plan_revision': event.plan_revision, 'controller_epoch': event.controller_epoch,
            'allocation_id': event.allocation_id, 'boot_id': event.boot_id, 'stage_id': lease.stage_id,
            'partition_id': binding['partition_id'], 'work_id': event.work_id,
            'assignment_epoch': event.assignment_epoch, 'request_key': command.request_key,
            'reservation_id': reservation, 'operation': command.operation, 'options': dict(command.options),
            'declaration': declaration.fingerprint()}
        with service._journal.execution_guard(service._fence) as db:
            current = service._worker_binding(event.allocation_id, db=db)
            if current != binding:
                raise DataflowError('FENCED', 'Request work changed before its budget transaction')
            if declaration.replay_forbidden:
                # The original request key includes the logical row occurrence.
                # Keep this intent in the existing quota rows, with no result
                # log or additional RPC. The same authenticated RPC can retry;
                # a new invocation/owner cannot reuse an uncertain permission.
                reservation = identity(['nonreplayable-request-budget-v1', event.run_id,
                    command.action_id, command.node_id, command.request_key,
                    0 if command.operation == 'reserve' else command.options['expected_attempt']])
                previous = db.execute('SELECT request_binding FROM runtime_reservations '
                    'WHERE reservation_id=? LIMIT 1', (reservation,)).fetchone()
                expected = identity({'request_binding': identity(owner), 'charges': dict(charges)})
                if previous is not None and previous[0] != expected:
                    raise DataflowError('UNKNOWN_EFFECT',
                        'Original nonreplayable request was admitted without a confirmed operator result')
            service._journal.reserve_budgets_in_transaction(db, reservation, dict(charges),
                                                          request_binding=identity(owner))
    return NativeJournalReply(command.operation_id, True, None)
