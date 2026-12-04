"""Bounded projections of the last ACK and its explicitly retained origins."""
from dataclasses import replace
from types import MappingProxyType
import hashlib
import time
import math

from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError

IMAGE_MEDIA = 'application/x-demiflow-recovery-image-v3'


class Workspace:
    """Charge retained projections before each original metadata IO/codec call."""
    def __init__(self, coordinator, bounds, deadline, *retained):
        from dataclasses import fields
        original = coordinator._physical.bounds
        if type(bounds) is not Bounds or type(deadline) not in (int,float) or not math.isfinite(deadline):
            raise DataflowError('INVALID_CONTRACT', 'Recovery projection needs explicit bounds and a finite monotonic deadline')
        if any(getattr(bounds, f.name) > getattr(original, f.name) for f in fields(original)):
            raise DataflowError('BUDGET_EXCEEDED', 'Recovery projection exceeds its sealed bounds')
        self.coordinator, self.bounds = coordinator, bounds
        self.deadline = min(deadline, time.monotonic() + bounds.timeout_ms / 1000,
            time.monotonic() + max(0, coordinator._action.context.deadline - time.time()))
        self.retained = (coordinator._physical, coordinator._last_image,
                         coordinator._pending_control_values(), retained)

    def remaining(self, *values):
        from demiflow.execution.contracts.control_memory import owned_control_memory
        if time.monotonic() >= self.deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Original recovery projection expired')
        self.coordinator._action.context.check_stop()
        held = owned_control_memory((self.retained, values), maximum=self.bounds.max_resident_bytes, unique=True)
        if held >= self.bounds.max_resident_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Recovery projection has no remaining workspace')
        return replace(self.bounds, max_resident_bytes=self.bounds.max_resident_bytes - held)


def save_image(image, *, store, workspace, retained=()):
    """Write the unchanged authenticated image through the original writer."""
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    raw = encode_wire(image, type_name='RecoveryImage', bounds=workspace.remaining(image, retained))
    workspace.remaining(image, retained, raw)
    return store.put(iter((raw,)), max_bytes=len(raw), media_type=IMAGE_MEDIA)


def read_image(ref, *, workspace, retained=()):
    """Verify an explicitly referenced original image, never scan ACK history."""
    from demiflow.execution.contracts.dataflow_codec import decode_wire
    from demiflow.execution.contracts.record_codec import admit_workspace
    from demiflow.execution.storage.reading import read_sealed_chunks
    owner = workspace.coordinator
    bounds = workspace.remaining(ref, retained)
    if type(ref) is not ArtifactRef or ref.media_type != IMAGE_MEDIA or ref.size_bytes > bounds.max_control_bytes:
        raise DataflowError('FENCED', 'Recovery origin is not its original bounded image')
    admit_workspace(2 * ref.size_bytes + 256, bounds)
    try:
        raw = b''.join(read_sealed_chunks(owner._store, ref, media_type=IMAGE_MEDIA, max_bytes=ref.size_bytes))
    except (FileNotFoundError, KeyError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Original recovery image material is missing') from exc
    if len(raw) != ref.size_bytes or hashlib.sha256(raw).hexdigest() != ref.digest:
        raise DataflowError('CORRUPT_ARTIFACT', 'Recovery origin image changed its exact bytes')
    image = decode_wire(raw, type_name='RecoveryImage', bounds=workspace.remaining(ref, retained, raw))
    del raw
    context = owner._action.context
    fact = context.journal.native_recovery_commit_page(context.fence, owner._action.action_id,
        after_sequence=image.cut.sequence - 1, bounds=workspace.remaining(ref, retained, image),
        deadline=workspace.deadline)
    if (fact is None or fact['status'] != 'acked' or fact['commit_id'] != image.commit_id
            or fact['sequence'] != image.cut.sequence or fact['action_id'] != owner._action.action_id):
        raise DataflowError('FENCED', 'Recovery origin lacks its exact original ACK')
    # This image's exact digest is a typed material edge of the authenticated
    # current ACK. The original 13 save projected it from an already verified
    # previous ACK, before retiring that generation. Do not require its native
    # private state file after GC: that file is not an active material root.
    from demiflow.execution.contracts.recovery_contract import identity
    if (image.commit_id != identity([context.ref.run_id, owner._action.action_id, image.cut.sequence])
            or image.cut.plan_revision != owner._physical.plan_revision):
        raise DataflowError('FENCED', 'Recovery origin changed its original action or sealed revision')
    return image


def origins(owner, image, contributions, *, workspace, store=None):
    """Select only direct original cuts named by still unfinished contributions."""
    wanted = {c.cut_id for c in contributions if c.completion_ref is None and c.cut_id != image.cut.cut_id}
    result = {}
    if not wanted:
        return result
    for ref in image.material_roots:
        if ref.media_type != IMAGE_MEDIA:
            continue
        original = read_image(ref, workspace=workspace, retained=(image, contributions, result))
        if original.cut.sequence >= image.cut.sequence:
            raise DataflowError('FENCED', 'Recovery dependency is not an earlier original ACK')
        if original.cut.cut_id in wanted:
            if original.cut.cut_id in result:
                raise DataflowError('FENCED', 'Recovery origin repeats a different original image')
            result[original.cut.cut_id] = (original, ref)
    if wanted - result.keys():
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Parked member lacks its retained original ACK image')
    return result


def select(owner, image, *, bounds, deadline):
    """Return the unique original resume/parked work set from this exact ACK."""
    if image is None or image is not owner._last_image or owner._last_image_origin is None:
        raise DataflowError('FENCED', 'Recovery members require the exact last authenticated ACK')
    workspace = Workspace(owner, bounds, deadline, image)
    originals = origins(owner, image, image.contributions, workspace=workspace)
    current_ref = save_image(image, store=owner._store, workspace=workspace, retained=originals)
    result, seen = [], set()
    for contribution in image.contributions:
        if contribution.completion_ref is not None:
            continue
        key = contribution.work_id
        if key in seen or key in image.completed_work:
            raise DataflowError('FENCED', 'Recovery member duplicates or reopens a completed work')
        seen.add(key)
        if contribution.cut_id == image.cut.cut_id:
            if key not in image.resume_work_ids:
                raise DataflowError('FENCED', 'Current unfinished member is absent from the original resume set')
            origin, ref, phase = image, current_ref, 'resume'
        else:
            origin, ref = originals[contribution.cut_id]
            phase = 'parked'
        work = origin.cut.work_specs.get(key)
        if (work is None or key not in origin.resume_work_ids
                or contribution not in origin.contributions
                or origin.cut.work_assignments.get(key) !=
                    (contribution.allocation_id, contribution.boot_id, contribution.assignment_epoch)):
            raise DataflowError('FENCED', 'Recovery member changed its original work, contribution or epoch')
        workspace.remaining(originals, result, current_ref, seen)
        if len(result) >= bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Recovery members exceed the original bounded window')
        result.append(MappingProxyType(dict(work=work, participant_id=contribution.participant_id,
            phase=phase, origin_commit_id=origin.commit_id, origin_image_ref=ref,
            assignment_epoch=contribution.assignment_epoch, contribution=contribution)))
    if {m['work'].work_id for m in result if m['phase'] == 'resume'} != set(image.resume_work_ids):
        raise DataflowError('FENCED', 'Recovery projection omitted an original current member')
    workspace.remaining(originals, result)
    return tuple(sorted(result, key=lambda m: (m['participant_id'], m['work'].work_id)))


def inherited_roots(owner, contributions, *, store, bounds, deadline):
    """Acquire still needed original images before the previous generation exits."""
    previous = owner._last_image
    wanted = {c.cut_id for c in contributions if c.completion_ref is None}
    if previous is None:
        return ()
    workspace = Workspace(owner, bounds, deadline, contributions)
    old = tuple(c for c in contributions if c.cut_id != previous.cut.cut_id)
    selected = origins(owner, previous, old, workspace=workspace)
    refs = [ref for _, ref in selected.values()]
    if previous.cut.cut_id in wanted:
        refs.append(save_image(previous, store=store, workspace=workspace, retained=(selected, refs)))
    return tuple(refs)
