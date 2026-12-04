"""Carry one authenticated metadata index through launch and original K3."""
from ..contracts.dataflow_errors import DataflowError


def validate_physical_restore(assignment, *, recovery_image=None):
    binding = getattr(assignment, 'restore_index', None)
    if binding is None:
        if recovery_image is not None or assignment.restore_refs:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Physical recovery requires its authenticated participant index')
        return None
    from ..contracts.restore_index import freeze_restore_index_binding
    binding = freeze_restore_index_binding(binding, bounds=assignment.bounds)
    if tuple(binding[key] for key in ('run_id', 'action_id', 'plan_id', 'plan_revision')) != (
            assignment.run_id, assignment.action_id, assignment.plan_id, assignment.plan_revision):
        raise DataflowError('FENCED', 'Physical restore index differs from the original assignment')
    if recovery_image is not None and (recovery_image.commit_id != binding['commit_id']
            or recovery_image.cut.plan_revision != assignment.plan_revision):
        raise DataflowError('FENCED', 'Legacy recovery argument differs from the authenticated index')
    return binding


def physical_restore_payload(assignment):
    binding = validate_physical_restore(assignment)
    if binding is not None:
        from ..contracts.worker import worker_restore_payload
        return worker_restore_payload(assignment)
    return dict(assignment_ref=assignment.action_id, restore_point=None, state_refs=[])


def verify_restore_receipt(assignment, receipt):
    """Only the same installed metadata index acknowledges physical Restore."""
    binding = validate_physical_restore(assignment)
    expected = [] if binding is None else [binding['index_ref']['digest']]
    if (type(receipt) is not dict or receipt.get('kind') != 'Restored'
            or receipt.get('state') != 'READY' or receipt.get('state_checksums') != expected):
        raise DataflowError('UNKNOWN_EFFECT', 'Physical Restore did not acknowledge the original index digest')
