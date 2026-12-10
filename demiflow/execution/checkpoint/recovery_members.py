"""Bounded projections of the last ACK and its explicitly retained origins."""
from dataclasses import replace
from types import MappingProxyType
import hashlib
import time
import math

from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError

IMAGE_MEDIA = 'application/x-demiflow-recovery-image-v3'
ORIGIN_MEDIA = 'application/x-demiflow-recovery-member-origin-v1'
ORIGIN_SCHEMA = 'demiflow.recovery_member_origin.v1'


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



def _member(image, contribution):
    """Read original runnable identity while its exact ACK is still held."""
    work = image.cut.work_specs.get(contribution.work_id)
    if (work is None or contribution not in image.contributions
            or contribution.completion_ref is not None
            or contribution.work_id not in image.resume_work_ids
            or contribution.cut_id != image.cut.cut_id
            or image.cut.work_assignments.get(work.work_id) !=
                (contribution.allocation_id, contribution.boot_id, contribution.assignment_epoch)):
        raise DataflowError('FENCED', 'Recovery member changed its original work, contribution or epoch')
    return work


def _projection(owner, image, contribution, *, workspace, retained=()):
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    work = _member(image, contribution)
    context = owner._action.context
    digest = wire_digest(image, 'RecoveryImage', workspace.remaining(image, contribution, retained))
    return dict(schema=ORIGIN_SCHEMA, run_id=context.ref.run_id, action_id=owner._action.action_id,
        plan_id=owner._physical.plan_id, plan_revision=image.cut.plan_revision,
        origin_commit_id=image.commit_id, origin_sequence=image.cut.sequence,
        origin_cut_id=image.cut.cut_id, origin_image_digest=digest,
        participant_id=contribution.participant_id, work=work,
        assignment_epoch=contribution.assignment_epoch, contribution=contribution)


def _check_origin(owner, image, value, contribution):
    from demiflow.execution.contracts.recovery_contract import identity
    context = owner._action.context
    if ((value['run_id'], value['action_id'], value['plan_id'], value['plan_revision']) !=
            (context.ref.run_id, owner._action.action_id, owner._physical.plan_id, image.cut.plan_revision)
            or value['origin_sequence'] >= image.cut.sequence
            or value['origin_commit_id'] != identity([context.ref.run_id, owner._action.action_id, value['origin_sequence']])
            or value['origin_cut_id'] != contribution.cut_id or value['contribution'] != contribution
            or value['work'].work_id != contribution.work_id
            or value['assignment_epoch'] != contribution.assignment_epoch
            or value['participant_id'] != contribution.participant_id):
        raise DataflowError('FENCED', 'Recovery projection changed its original ACK identity or member')
    return value


def _read_origin(ref, *, workspace, retained=()):
    from demiflow.execution.contracts.recovery_member_origin import decode_recovery_member_origin
    from demiflow.execution.contracts.record_codec import admit_workspace
    from demiflow.execution.storage.reading import read_sealed_chunks
    bounds = workspace.remaining(ref, retained)
    if ref.media_type != ORIGIN_MEDIA or ref.size_bytes > bounds.max_control_bytes:
        raise DataflowError('FENCED', 'Recovery projection changed its original typed carrier')
    admit_workspace(2 * ref.size_bytes + 256, bounds)
    try:
        raw = b''.join(read_sealed_chunks(workspace.coordinator._store, ref,
            media_type=ORIGIN_MEDIA, max_bytes=ref.size_bytes))
    except (FileNotFoundError, KeyError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Original recovery member material is missing') from exc
    if len(raw) != ref.size_bytes or hashlib.sha256(raw).hexdigest() != ref.digest:
        raise DataflowError('CORRUPT_ARTIFACT', 'Original recovery member bytes changed')
    return decode_recovery_member_origin(raw, bounds=workspace.remaining(ref, retained, raw))


def origins(owner, image, contributions, *, workspace):
    """Follow only authenticated direct member roots; preserve legacy read meaning.

    The current verified ACK authenticates projection bytes. It is neither
    necessary nor valid to scan an old ACK or reopen a legally collected image.
    Legacy whole-image roots remain readable for confirmed historical material
    and migration while those original roots are still held.
    """
    wanted = {c.work_id:c for c in contributions if c.completion_ref is None and c.cut_id != image.cut.cut_id}
    result = {}
    if not wanted:
        return result
    def add(value, ref):
        key = value['work'].work_id
        if key not in wanted:
            return
        _check_origin(owner, image, value, wanted[key])
        if key in result:
            raise DataflowError('FENCED', 'Recovery member repeats different origin evidence')
        result[key] = value, ref
        workspace.remaining(image, contributions, result)
    for ref in image.material_roots:
        if ref.media_type == ORIGIN_MEDIA:
            add(_read_origin(ref, workspace=workspace, retained=(image, contributions, result)), ref)
        elif ref.media_type == IMAGE_MEDIA:
            original = read_image(ref, workspace=workspace, retained=(image, contributions, result))
            for contribution in wanted.values():
                if contribution.cut_id == original.cut.cut_id:
                    add(_projection(owner, original, contribution, workspace=workspace,
                        retained=(image, contributions, result)), ref)
    if wanted.keys() - result.keys():
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Parked member lacks its authenticated original member evidence')
    return result


def require_source_frontiers(owner, image, members):
    """The current ACK, never an origin projection, owns source progress."""
    for work, value in members:
        domains = owner._physical.chunk_policies
        relevant = [policy for policy in domains.values()
                    if set(work.source_split_ids) & set(policy.source_split_ids)]
        for policy in relevant:
            frontier = image.chunk_frontiers.get(policy.domain_id)
            if frontier is None:
                raise DataflowError('FENCED', 'Current ACK omits a required original source frontier')
            actual = {c.split_id: c for c in frontier.source_cursors}
            if any(actual.get(c.split_id) != c for c in value.sources):
                raise DataflowError('FENCED', 'Current ACK source frontier differs from its original member cursor')


def select(owner, image, *, bounds, deadline):
    """Return the unique original resume/parked work set from this exact ACK."""
    if image is None or image is not owner._last_image or owner._last_image_origin is None:
        raise DataflowError('FENCED', 'Recovery members require the exact last authenticated ACK')
    workspace = Workspace(owner, bounds, deadline, image)
    originals = origins(owner, image, image.contributions, workspace=workspace)
    # Only a current unfinished member needs a saved current-image carrier.
    # Completed-only phase handoffs return no members; parked members already
    # own their original carrier. Preserve all membership, bounds and deadline
    # checks below without repeatedly encoding/writing an unused whole image.
    current_ref = (save_image(image, store=owner._store, workspace=workspace, retained=originals)
                   if any(c.completion_ref is None and c.cut_id == image.cut.cut_id
                          for c in image.contributions) else None)
    result, seen = [], set()
    for contribution in image.contributions:
        if contribution.completion_ref is not None:
            continue
        key = contribution.work_id
        if key in seen or key in image.completed_work:
            raise DataflowError('FENCED', 'Recovery member duplicates or reopens a completed work')
        seen.add(key)
        if contribution.cut_id == image.cut.cut_id:
            work = _member(image, contribution)
            commit, ref, phase = image.commit_id, current_ref, 'resume'
        else:
            origin, ref = originals[key]
            work, commit, phase = origin['work'], origin['origin_commit_id'], 'parked'
        workspace.remaining(originals, result, current_ref, seen)
        if len(result) >= bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Recovery members exceed the original bounded window')
        result.append(MappingProxyType(dict(work=work, participant_id=contribution.participant_id,
            phase=phase, origin_commit_id=commit, origin_image_ref=ref,
            assignment_epoch=contribution.assignment_epoch, contribution=contribution)))
    if {m['work'].work_id for m in result if m['phase'] == 'resume'} != set(image.resume_work_ids):
        raise DataflowError('FENCED', 'Recovery projection omitted an original current member')
    require_source_frontiers(owner, image, ((m['work'], m['contribution']) for m in result))
    from demiflow.execution.contracts.restore_index import freeze_recovery_members
    return freeze_recovery_members(tuple(sorted(result, key=lambda m:(m['participant_id'],m['work'].work_id))),
        bounds=workspace.remaining(originals, result))


def inherited_roots(owner, contributions, *, store, bounds, deadline):
    """Save minimal original members before the previous ACK root can retire.

    Existing minimal roots are reused byte-for-byte. No new image points to a
    whole old image or a prior origin's root list; failed save/hold/ACK leaves
    retirement to the original coordinator lifecycle and never releases here.
    """
    from demiflow.execution.contracts.recovery_member_origin import (
        encode_recovery_member_origin, recovery_member_origin_roots)
    previous = owner._last_image
    if previous is None or owner._last_image_origin is None:
        raise DataflowError('FENCED', 'Origin projection requires the still-held original ACK')
    workspace = Workspace(owner, bounds, deadline, contributions)
    old = tuple(c for c in contributions if c.cut_id != previous.cut.cut_id)
    selected = origins(owner, previous, old, workspace=workspace)
    refs = []
    for contribution in contributions:
        if contribution not in previous.contributions or contribution.completion_ref is not None:
            raise DataflowError('FENCED', 'Origin projection is not the original unfinished ACK member')
        if contribution.cut_id == previous.cut.cut_id:
            value = _projection(owner, previous, contribution, workspace=workspace, retained=(selected, refs))
        else:
            value, ref = selected[contribution.work_id]
            if ref.media_type == ORIGIN_MEDIA:
                refs.append(ref)
                continue
        roots = recovery_member_origin_roots(value, bounds=workspace.remaining(selected, refs, value))
        if any(ref.media_type in (ORIGIN_MEDIA, IMAGE_MEDIA) for ref in roots):
            raise DataflowError('FENCED', 'Minimal member cannot retain another origin or a whole image')
        # The current ACK authenticates the original work/contribution and its
        # typed closure. The candidate's ordinary retain_closure rechecks those
        # same children before any old root can retire; direct-root membership
        # would incorrectly reject children already held beneath another root.
        raw = encode_recovery_member_origin(value, bounds=workspace.remaining(selected, refs, value, roots))
        workspace.remaining(selected, refs, value, roots, raw)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=ORIGIN_MEDIA)
        workspace.remaining(selected, refs, value, roots, raw, ref)
        refs.append(ref)
    return tuple(refs)
