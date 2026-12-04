"""Original 13-verified physical restore projection and its material lifetime."""
from ..contracts.dataflow_errors import DataflowError


def prepare(ex):
    image = ex._restore_image
    if image is None or image.cut.final or not image.resume_work_ids:
        return None
    states = ex._restore_indexes
    existing = states.get(image.commit_id)
    if existing is not None:
        if existing['image'] is not image:
            raise DataflowError('FENCED', 'Restore index changed its original verified generation')
        if not existing['held']:
            _retain(ex, existing)
        return existing['binding']
    if len(states) >= ex._bounds.max_pending_events:
        raise DataflowError('CAPACITY_PENDING', 'Original physical restore generations still own their material')
    from ..contracts.dataflow_codec import encode_wire
    from ..contracts.restore_index import MEDIA, encode_restore_index, restore_index_binding
    from ..contracts.recovery_contract import identity
    # Reserve before encoding or creating the full per-work mapping. The same
    # original driver writer protects every intermediate carrier on failure.
    ex._control_residency.reserve_retained(image, copies=6)
    refs = {}
    stages = {stage.stage_id: stage for stage in ex._physical.stages}
    for key in image.resume_work_ids:
        work = image.cut.work_specs[key]
        refs[key] = ex._prepare_work_restore(work, stages[work.stage_id], refresh=True)
        if refs[key] is None:
            raise DataflowError('FENCED', 'Verified resume work lost its original restore carrier')
    raw = encode_wire(image, type_name='RecoveryImage', bounds=ex._bounds)
    image_ref = ex._store.put(iter((raw,)), max_bytes=ex._bounds.max_control_bytes,
                              media_type='application/x-demiflow-recovery-image-v3')
    del raw
    index = ex._checkpoint.project_restore_index(image, image_ref=image_ref, restore_refs=refs)
    ex._control_residency.reserve_retained((image, refs, index), copies=6)
    raw = encode_restore_index(index, bounds=ex._bounds)
    index_ref = ex._store.put(iter((raw,)), max_bytes=ex._bounds.max_control_bytes, media_type=MEDIA)
    binding = restore_index_binding(index, index_ref=index_ref, bounds=ex._bounds)
    owner = identity(['driver-physical-restore', ex._action.action_id, ex._attempt(), image.commit_id])
    state = dict(image=image, image_ref=image_ref, refs=refs, index=index,
                 index_ref=index_ref, binding=binding, owner=owner, held=False, loading=set())
    ex._control_residency.reserve_retained(state)
    states[image.commit_id] = state  # Keep the original owner even if retain is ambiguous.
    _retain(ex, state)
    return binding


def _retain(ex, state):
    reply = ex._store.retain_closure(state['index_ref'], owner=state['owner'])
    if reply.present is not True:
        raise DataflowError('UNKNOWN_EFFECT', 'Original restore index closure retention is unconfirmed')
    state['held'] = True


def bind_loading(ex, lease, binding):
    state = ex._restore_indexes.get(binding['commit_id'])
    if state is None or state['binding'] != binding or not state['held']:
        raise DataflowError('FENCED', 'Physical loading lost its original authenticated index custody')
    ex._control_residency.reserve_retained((lease.allocation_id, lease.boot_id))
    state['loading'].add((lease.allocation_id, lease.boot_id))
    actual = ex._services.journal_service.bind_worker_restore_index(lease,
        coordinator=ex._checkpoint, image=state['image'], image_ref=state['image_ref'],
        restore_refs=state['refs'], index_ref=state['index_ref'])
    if actual != binding:
        raise DataflowError('FENCED', 'Physical loading authority changed the original index')


def retire_loading(ex, lease, binding):
    state = ex._restore_indexes.get(binding['commit_id'])
    if state is None or state['binding'] != binding:
        raise DataflowError('FENCED', 'Installed index lost its original loading owner')
    key = lease.allocation_id, lease.boot_id
    if key not in state['loading']:
        return False
    ex._services.journal_service.retire_worker_restore_index(lease, binding=binding)
    state['loading'].remove(key)
    return True


def validate_work(ex, endpoint, work, restore_ref):
    view = endpoint.execution_view()
    if not view.activated:
        raise DataflowError('FENCED', 'Work restore precedes original physical index installation')
    binding = view.assignment.restore_index
    if binding is None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Restored work requires its original installed index')
    state = ex._restore_indexes.get(binding['commit_id'])
    if state is None or state['binding'] != binding or not state['held']:
        raise DataflowError('FENCED', 'Restored work lost original physical index custody')
    from ..contracts.restore_index import validate_indexed_work_restore
    validate_indexed_work_restore(state['index'], work=work, restore_ref=restore_ref,
        action_id=ex._action.action_id, plan_id=ex._physical.plan_id,
        plan_revision=ex._physical.plan_revision, bounds=ex._bounds)


def release_unused(ex, *, physical_closed=False):
    """Retire only after original endpoint and loading IO owners actually exit."""
    states = getattr(ex, '_restore_indexes', {})
    live = set()
    if not physical_closed:
        for endpoint in ex._endpoints.values():
            binding = endpoint.execution_view().assignment.restore_index
            if binding is not None:
                live.add(binding['commit_id'])
    failure = None
    for key, state in tuple(states.items()):
        if key in live:
            continue
        try:
            reply = ex._store.release_closure(state['index_ref'], owner=state['owner'])
            if reply.present is not None or reply.charged_bytes:
                raise DataflowError('UNKNOWN_EFFECT', 'Original restore index closure has not retired')
        except BaseException as error:
            from .dataflow import _retain_cleanup_error
            failure = _retain_cleanup_error(failure, error)
        else:
            del states[key]
    if failure is not None:
        raise failure
