"""Closed chunk cut values; no capture, material access or commit authority."""
from collections.abc import Mapping
from types import MappingProxyType

from .dataflow_errors import DataflowError

CUT_SCHEMA = 'demiflow.dataflow_cut_request.v5'
CONTRIBUTION_SCHEMA = 'demiflow.dataflow_cut_contribution.v6'
IMAGE_SCHEMA = 'demiflow.dataflow_recovery_image.v6'


def _fail(message):
    raise DataflowError('INVALID_CONTRACT', message)


def participant(work):
    """Project the original work-aware participant, without authenticating it."""
    from .dataflow_codec import compute_participant_id
    return compute_participant_id(work.stage_id, work.partition_id,
                                  work_id=None if work.chunk is None else work.work_id)


def freeze_cut(cut):
    """Freeze typed runtime membership, including bounded completed evidence."""
    from .dataflow import ArtifactRef, ChunkFrontier, PartitionWork, WorkCompletion, WORK_COMPLETION_MEDIA
    from .dataflow import _ident, _sha256, _int
    if any(not isinstance(value, Mapping) for value in (cut.work_specs, cut.work_assignments,
            cut.chunk_frontiers, cut.handoff_completions)):
        _fail('Chunk cut requires all explicit membership maps')
    if set(cut.work_specs) != set(cut.work_assignments):
        _fail('Cut work specs and owner assignments differ')
    specs, owners, expected = {}, {}, set()
    for key, work in cut.work_specs.items():
        if type(work) is not PartitionWork or key != work.work_id:
            _fail('Cut work spec differs from its original map identity')
        owner = cut.work_assignments[key]
        if type(owner) not in (tuple, list) or len(owner) != 3:
            _fail('Cut work owner requires allocation, boot and epoch')
        allocation, boot, epoch = owner
        _ident(allocation, 'CutRequest allocation')
        _ident(boot, 'CutRequest boot')
        _int(epoch, 'CutRequest assignment_epoch', minimum=1, maximum=2**63 - 1)
        expected.add(participant(work))
        specs[key], owners[key] = work, (allocation, boot, epoch)
    if len(expected) != len(specs) or expected != set(cut.participants):
        _fail('Chunk cut participants differ from its original works')
    frontiers = {}
    for key, value in cut.chunk_frontiers.items():
        if type(value) is not ChunkFrontier or key != value.domain_id:
            _fail('Chunk cut requires typed frontiers at their original domain keys')
        frontiers[key] = value
    handoffs = {}
    for key, value in cut.handoff_completions.items():
        _sha256(key, 'CutRequest handoff work')
        if type(value) is ArtifactRef:
            if value.media_type != WORK_COMPLETION_MEDIA:
                _fail('Cut handoff requires original completion material')
        elif type(value) is WorkCompletion:
            if value.work_id != key:
                _fail('Cut inline handoff differs from its original work')
            if key in owners and owners[key] != (value.allocation_id, value.boot_id, value.assignment_epoch):
                _fail('Cut inline handoff differs from its original owner')
            if key in specs and specs[key].chunk != value.chunk:
                _fail('Cut inline handoff changed its original source range')
        else:
            _fail('Cut handoff requires typed original completion evidence')
        handoffs[key] = value
    if not specs and not frontiers and not handoffs and not cut.final:
        _fail('An empty nonfinal chunk cut requires actual frontier or completion evidence')
    for name, value in (('work_specs', specs), ('work_assignments', owners),
                        ('chunk_frontiers', frontiers), ('handoff_completions', handoffs)):
        object.__setattr__(cut, name, MappingProxyType(value))


def consumed_work_ids(cut, drained, evidence):
    """Select structurally covered completion identities; 13 proves consumption."""
    return _consumed_work_ids(cut, drained, evidence)


def _consumed_work_ids(cut, drained, evidence, *, historical_roots=False):
    domains = {value.domain_id for value in drained}
    from .terminal_prefix import terminal_domain_consumed
    # Historical v1 images could already have pruned these roots. Retain their
    # original storage grammar so confirmed output stays readable. This mode
    # is private to image validation; it never supplies new resume authority.
    terminal = terminal_domain_consumed((v.domain_id, v.completion, v.terminal_prefix) for v in drained
        if not historical_roots or v.schema != 'demiflow.drained_domain_output.v1')
    refs = set(evidence)
    return frozenset(key for key, work in cut.work_specs.items()
        if work.chunk is not None and work.chunk.domain_id in domains
        and (work.chunk.domain_id not in terminal or key in terminal[work.chunk.domain_id])
        and cut.handoff_completions.get(key) in refs
        and cut.chunk_frontiers[work.chunk.domain_id].released_position
            <= (work.chunk.split_ordinal, work.chunk.chunk_ordinal)
            < (cut.chunk_frontiers[work.chunk.domain_id].next_split_ordinal,
               cut.chunk_frontiers[work.chunk.domain_id].next_chunk_ordinal))


def material_dependencies(cut, frontiers, drained, *, evidence=(), _historical_roots=False):
    """Enumerate typed reliable roots; a live carrier is never a durable root."""
    from .dataflow import ArtifactRef, WORK_COMPLETION_MEDIA
    roots, completed = set(), {}

    def material(ref):
        if type(ref) is not ArtifactRef:
            _fail('Chunk recovery requires reliable material, never live transport')
        roots.add(ref)

    def cursor(value):
        if value.lease_ref is not None:
            material(value.lease_ref)
        for ref in value.pending_refs:
            material(ref)

    def chunk(value):
        material(value.input_ref)
        cursor(value.start_cursor)
        cursor(value.end_cursor)

    def work(value):
        if value.chunk is not None:
            chunk(value.chunk)
        for ref in value.input_refs:
            material(ref)

    def done(key, ref):
        if type(ref) is not ArtifactRef or ref.media_type != WORK_COMPLETION_MEDIA:
            _fail('Chunk recovery completion must be projected to original reliable evidence')
        if key in completed and completed[key] != ref:
            _fail('Chunk recovery repeats a work with different completion evidence')
        completed[key] = ref

    consumed = _consumed_work_ids(cut, drained, evidence, historical_roots=_historical_roots)
    for key, value in cut.work_specs.items():
        if key not in consumed:
            work(value)
    for key, ref in cut.handoff_completions.items():
        done(key, ref)
    for frontier in frontiers.values():
        for value in frontier.source_cursors:
            cursor(value)
        for value in frontier.building_chunks:
            chunk(value)
        for value in frontier.ready_work:
            work(value)
        for name in ('completed', 'retained_deliveries'):
            for key, ref in getattr(frontier, name).items():
                done(key, ref)
    for output in drained:
        material(output.data_ref)
        from .terminal_prefix import terminal_prefix_roots
        for ref in terminal_prefix_roots(output.terminal_prefix):
            material(ref)
        for value in (*output.start_cursors.values(), *output.end_cursors.values()):
            cursor(value)
    return roots, completed


def freeze_image(image):
    """Validate the durable typed projection; 13 still proves actual coverage."""
    from .dataflow import (ArtifactRef, ChunkFrontier, DrainedDomainOutput, WORK_COMPLETION_MEDIA,
                           canonical_recovery_roots, recovery_material_lower_bound, _str_tuple)
    if image.cut.schema != CUT_SCHEMA:
        _fail('Chunk RecoveryImage requires its explicit chunk cut version')
    if not isinstance(image.chunk_frontiers, Mapping):
        _fail('Chunk RecoveryImage requires a typed frontier map')
    frontiers = {}
    for key, value in image.chunk_frontiers.items():
        if type(value) is not ChunkFrontier or key != value.domain_id:
            _fail('Chunk RecoveryImage requires its original typed frontier identity')
        frontiers[key] = value
    if frontiers != dict(image.cut.chunk_frontiers):
        _fail('Chunk RecoveryImage frontier differs from its frozen cut')
    if type(image.drained_outputs) is not tuple:
        _fail('Chunk RecoveryImage drained outputs require a typed immutable tuple')
    previous = None
    for value in image.drained_outputs:
        if type(value) is not DrainedDomainOutput or value.cut_id != image.cut.cut_id:
            _fail('Drained output differs from its original cut')
        if value.terminal_prefix is not None and value.terminal_prefix['plan_revision'] != image.cut.plan_revision:
            _fail('Terminal prefix differs from its original plan revision')
        key = value.domain_id, value.sink_id
        if previous is not None and key <= previous:
            _fail('Drained output domains and sinks must be unique and canonical')
        if value.domain_id not in frontiers:
            _fail('Drained output has no frozen original domain')
        previous = key
    material, evidence = canonical_recovery_roots(image.material_roots, image.evidence_refs)
    roots, finished = material_dependencies(image.cut, frontiers, image.drained_outputs,
        evidence=evidence, _historical_roots=True)
    seen, participants, resumable, whole_finished = set(), set(), set(), {}
    for item in image.contributions:
        if item.schema != CONTRIBUTION_SCHEMA or item.cut_id != image.cut.cut_id:
            _fail('Chunk image requires current contributions from the same cut')
        work = image.cut.work_specs.get(item.work_id)
        if (work is None or item.work_id in seen or item.participant_id in participants
                or item.participant_id != participant(work) or item.chunk != work.chunk
                or (item.allocation_id, item.boot_id, item.assignment_epoch) != image.cut.work_assignments[item.work_id]
                or item.final != image.cut.final
                or {cursor.split_id for cursor in item.sources} != set(work.source_split_ids)):
            _fail('Chunk image contribution differs from its original frozen work')
        seen.add(item.work_id)
        participants.add(item.participant_id)
        if item.completion_ref is None:
            resumable.add(item.work_id)
        else:
            ref = item.completion_ref
            if ref.media_type != WORK_COMPLETION_MEDIA or (item.work_id in finished and finished[item.work_id] != ref):
                _fail('Chunk image completion differs from its original evidence')
            finished[item.work_id] = ref
            if item.chunk is None:
                whole_finished[item.work_id] = ref
    ids = _str_tuple(image.resume_work_ids, 'RecoveryImage.resume_work_ids')
    if seen != set(image.cut.work_specs) or ids != tuple(sorted(resumable)):
        _fail('Chunk image does not cover its exact captured and resumable works')
    if dict(image.completed_work) != whole_finished:
        _fail('Chunk image completed_work contains only original whole-work completion evidence')
    if not set(finished.values()) <= set(material) | set(evidence) or not set(evidence) <= set(finished.values()):
        _fail('Chunk image completed evidence has missing or unrelated artifact roles')
    roots.update(recovery_material_lower_bound(image.cut, image.contributions,
        image.source_vector, image.confirmed_sinks,
        consumed_work_ids=_consumed_work_ids(image.cut, image.drained_outputs, evidence, historical_roots=True)))
    if not roots <= set(material):
        _fail('Chunk image is missing required reliable material roots')
    object.__setattr__(image, 'chunk_frontiers', MappingProxyType(frontiers))
    object.__setattr__(image, 'resume_work_ids', ids)
    object.__setattr__(image, 'material_roots', material)
    object.__setattr__(image, 'evidence_refs', evidence)
