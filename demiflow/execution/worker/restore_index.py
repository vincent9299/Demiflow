"""Install only the authenticated metadata index during physical Restore."""
from ..contracts.dataflow import ArtifactRef
from ..contracts.dataflow_errors import DataflowError
from ..contracts.restore_index import (freeze_restore_index_binding, decode_restore_index,
                                       validate_indexed_work_restore)


def install_restore_index(executor, binding):
    assignment, workspace = executor.assignment, executor._frame_workspace
    original = assignment.restore_index
    if binding is None:
        if original is not None:
            raise DataflowError('FENCED', 'Physical Restore omitted its original index')
        return ()
    value = freeze_restore_index_binding(binding, bounds=assignment.bounds)
    if value != original or tuple(value[name] for name in ('run_id','action_id','plan_id','plan_revision')) != (
            assignment.run_id, assignment.action_id, assignment.plan_id, assignment.plan_revision):
        raise DataflowError('FENCED', 'Physical Restore changed its authenticated index binding')
    old = getattr(executor, '_installed_restore_binding', None)
    if old is not None:
        if old != value:
            raise DataflowError('FENCED', 'Physical Restore changed an installed index')
        return (value['index_ref']['digest'],)
    services = executor._instance_services
    if value['load_peak_bytes'] > workspace.query():
        raise DataflowError('RESOURCE_INFEASIBLE', 'Restore index exceeds original available loading workspace')
    # The narrow M15 purpose authorizes exactly index_ref, without a business
    # work or permission to read image_ref/restore_ref. Every retry rechecks it.
    services.journal.check_restore_index(value)
    services.check_stop()
    ref = ArtifactRef(**dict(value['index_ref']))
    with workspace.business_scope():
        workspace.claim('business', value['load_peak_bytes'])
        raw = bytearray(ref.size_bytes)
        services.store.read_into(ref, raw)
        services.check_stop()
        index = decode_restore_index(bytes(raw), binding=value, bounds=assignment.bounds)
        del raw
    retained = value['decoded_upper_bytes']
    if not workspace.hold_queue(retained):
        raise DataflowError('CAPACITY_PENDING', 'Original index installation awaits physical room')
    executor._installed_restore_index = index
    executor._installed_restore_binding = value
    executor._restore_index_bytes = retained
    return (ref.digest,)


def require_indexed_work(executor, work, ref):
    index = getattr(executor, '_installed_restore_index', None)
    if index is None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Work restore requires its installed authenticated participant index')
    a = executor.assignment
    return validate_indexed_work_restore(index, work=work, restore_ref=ref,
        action_id=a.action_id, plan_id=a.plan_id, plan_revision=a.plan_revision, bounds=a.bounds)


def release_restore_index(executor):
    # Only actual physical close retires the instance's metadata, not release
    # of an earlier work or the driver's narrower read-purpose retirement.
    size = getattr(executor, '_restore_index_bytes', 0)
    if size:
        executor._frame_workspace.release_queue(size)
    executor._installed_restore_index = executor._installed_restore_binding = None
    executor._restore_index_bytes = 0


def validate_indexed_contribution(member, contribution):
    """A current dispatch cannot rewrite the authenticated old member epoch."""
    if 'prior_assignment_epoch' in member and (
            contribution.assignment_epoch != member['prior_assignment_epoch']
            or contribution.work_id != member['work_id']
            or contribution.participant_id != member['participant_id']):
        raise DataflowError('FENCED', 'Work restore changed its original indexed member or prior epoch')
