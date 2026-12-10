"""One cut's reliable chunk projection, owned by the original coordinator.

Original captured works and contributions stay unchanged. Only already saved
owner material can replace live locators in the same RecoveryImage. This module
neither runs work, reads peers, issues consumption nor returns a domain slot.
"""
from dataclasses import dataclass, replace
from hashlib import sha256
from types import MappingProxyType

from demiflow.execution.contracts.dataflow import ArtifactRef, TransferBlock, WorkCompletion, WORK_COMPLETION_MEDIA, thaw_json
from demiflow.execution.contracts.dataflow_codec import decode_wire_document, encode_wire, wire_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.chunk_boundary import source_range_identity, work_identity
from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA, CONTRIBUTION_SCHEMA
from demiflow.execution.storage.segments import block_chunks, block_totals


def _fail(message, code='CORRUPT_ARTIFACT'):
    raise DataflowError(code, 'Chunk recovery projection: ' + message)


def _position(chunk):
    return chunk.domain_id, chunk.split_ordinal, chunk.chunk_ordinal


def _same_range(first, second):
    return source_range_identity(first, role='retained') == source_range_identity(second, role='retained')


class _Material:
    """Bounded proof of actual reliable frames; never resolves a live locator."""
    def __init__(self, store, bounds):
        self.store, self.bounds, self.checked, self.origins = store, bounds, {}, {}
        self.verified_sources = set()

    def source(self, chunk, *, physical, retained):
        """Prove actual source records as well as their saved frame envelope."""
        from demiflow.execution.contracts.chunk_work import validate_chunk_representation
        from demiflow.execution.contracts.control_memory import owned_control_memory
        from demiflow.execution.sources.chunk_capture import verify_chunk_source_material
        policy = physical.chunk_policies.get(chunk.domain_id)
        validate_chunk_representation(chunk, policy=policy, bounds=self.bounds)
        if self.actual(chunk.input_ref)[:2] != (chunk.row_count, chunk.encoded_bytes):
            _fail('saved source counts differ from its actual frames')
        key = wire_digest(chunk, 'WorkChunk', self.bounds)
        if key in self.verified_sources:
            return
        split = next((value for value in physical.splits if value.split_id == chunk.start_cursor.split_id), None)
        snapshot = next((value for value in physical.sources if split is not None
                         and value.source_id == split.source_id), None)
        if (split is None or snapshot is None or chunk.split_ordinal >= len(policy.source_split_ids)
                or policy.source_split_ids[chunk.split_ordinal] != split.split_id):
            _fail('source material lost its original sealed snapshot or split', 'FENCED')
        held = owned_control_memory((physical, retained, chunk, self.checked, self.origins, self.verified_sources),
            maximum=self.bounds.max_resident_bytes, unique=True)
        verify_chunk_source_material(chunk, policy=policy, snapshot=snapshot, split=split,
            store=self.store, bounds=self.bounds, resident_bytes=self.bounds.max_resident_bytes,
            retained_bytes=held)
        self.verified_sources.add(key)

    def actual(self, ref):
        if type(ref) is not ArtifactRef:
            _fail('saved root is not reliable material')
        if ref in self.checked:
            return self.checked[ref]
        if len(self.checked) >= self.bounds.max_pending_events:
            _fail('material membership exceeds the original window', 'BUDGET_EXCEEDED')
        rows, size = block_totals(self.store, ref, self.bounds)
        rows = 0 if rows is None and size == 0 else rows
        if type(rows) is not int or rows > self.bounds.max_output_rows or size > self.bounds.max_spill_bytes:
            _fail('saved forest exceeds its original complete work bound')
        digest, actual = sha256(), 0
        for part in block_chunks(self.store, ref, self.bounds):
            actual += len(part)
            if actual > size:
                _fail('saved frames exceed their original forest')
            digest.update(part)
        if actual != size:
            _fail('saved forest omits declared frames')
        result = rows, size, digest.hexdigest()
        self.checked[ref] = result
        return result

    def adopt(self, original, saved, *, rows=None, encoded_bytes=None):
        """Bind a saved root to the exact original owner-observed descriptor."""
        actual = self.actual(saved)
        if rows is not None and actual[0] != rows or encoded_bytes is not None and actual[1] != encoded_bytes:
            _fail('saved material differs from its owner-observed range')
        if type(original) is ArtifactRef:
            if original != saved and self.actual(original) != actual:
                _fail('reliable input changed its original frames')
        elif type(original) is TransferBlock:
            if original.row_count != actual[0]:
                _fail('saved material changed the original transfer row count')
        else:
            _fail('original material has no closed identity')
        key = wire_digest(original, type(original).__name__, self.bounds)
        prior = self.origins.get(key)
        if prior is not None and self.actual(prior) != actual:
            _fail('producer and receiver saved different frames for one original body')
        self.origins.setdefault(key, saved)
        return saved

    def resolve(self, original):
        if type(original) is ArtifactRef:
            self.actual(original)
            return original
        key = wire_digest(original, type(original).__name__, self.bounds)
        if key not in self.origins:
            _fail('live body lacks a saved original owner')
        return self.origins[key]


@dataclass(frozen=True)
class ChunkProjection:
    request: object
    contributions: tuple
    completions: object
    boundaries: object
    original_request: object
    original_contributions: tuple
    consumed_domains: frozenset = frozenset()


def project_candidate(coordinator, pending, *, store):
    """Project only the original coordinator's complete authenticated capture.

    It cannot be used as a recovery shortcut: all local entries must already
    have passed contribute_saved's captured/saved/original-owner comparison.
    """
    cut, physical = pending.request, coordinator._physical
    bounds = physical.bounds
    if (coordinator._pending.get(cut.cut_id) is not pending or pending.aborted
            or cut.schema != CUT_SCHEMA or pending.storage_key is None):
        _fail('projection requires the live original registered cut', 'FENCED')
    from .chunk_sources import project as project_sources
    sources, source_boundaries, source_digests = project_sources(coordinator, pending, store=store)
    inherited_sources = {value.work_id for value in sources}
    contributions = sources + tuple(pending.contributions[key] for key in cut.participants
                                   if key not in {value.participant_id for value in sources})
    pending.local_boundaries.update(source_boundaries)
    pending.boundary_digests.update(source_digests)
    by_work = {value.work_id: value for value in contributions}
    if set(by_work) != set(cut.work_specs) or set(pending.local_boundaries) != set(by_work):
        _fail('projection lacks exact saved capture membership', 'FENCED')
    from demiflow.execution.exchange.local_capture import read_saved_boundary
    graph = coordinator._boundary_graph()
    from .chunk_inheritance import candidate
    inherited = candidate(coordinator, cut)
    material, source_chunks, original_chunks = _Material(store, bounds), {}, {}
    for value in inherited.values():
        original_chunks[_position(value.chunk)] = value.chunk
    source_roles = {}
    for work in cut.work_specs.values():
        if work.chunk is not None:
            key = _position(work.chunk)
            if key in original_chunks and original_chunks[key] != work.chunk:
                _fail('one original source position changed its material or range')
            original_chunks[key] = work.chunk
    for frontier in cut.chunk_frontiers.values():
        for chunk in (*frontier.building_chunks, *(work.chunk for work in frontier.ready_work)):
            key = _position(chunk)
            if key in original_chunks and original_chunks[key] != chunk:
                _fail('frontier changed an original source position')
            original_chunks[key] = chunk
    for work_id, value in by_work.items():
        work, local = cut.work_specs[work_id], pending.local_boundaries[work_id]
        captured = pending.captured_events.get(work_id)
        completed_value = (coordinator._read_completion(cut, value.completion_ref)
            if pending.completion_contributions.get(value.participant_id) == value
            else pending.driver_completed.get(work_id))
        if work_id in inherited_sources and value.completion_ref is not None:
            completed_value = coordinator._read_boundary_completion(value)
        if (value.schema != CONTRIBUTION_SCHEMA or value.local_boundary_ref is None
                or work_id not in inherited_sources and completed_value is None and (captured is None
                    or pending.boundary_digests.get(work_id) != captured.payload['boundary_digest'])
                or local['schema'] != 'demiflow.local_boundary.v3'
                or thaw_json(local['chunk_state']['work_identity']) != work_identity(work)):
            _fail('saved capture differs from its original fixed boundary', 'FENCED')
        verified, digest = read_saved_boundary(value, work=work, graph=graph, physical=physical,
            store=store, bounds=bounds, completion=completed_value or cut.handoff_completions.get(work_id))
        if completed_value is not None:
            from .satisfaction import validate_boundary
            validate_boundary(coordinator, completed_value, verified)
        if verified != local or digest != pending.boundary_digests[work_id]:
            _fail('original saved bytes or capture digest changed', 'FENCED')
        state = local['chunk_state']
        if state['output'] is not None:
            saved_output = state['output']
            if material.actual(ArtifactRef(**saved_output['root_ref']))[:2] != (saved_output['rows'], saved_output['encoded_bytes']):
                _fail('partial output differs from its actual saved frames')
        if work.chunk is None:
            for field in ('building_chunks', 'ready_chunks', 'retained_chunks'):
                for document in state[field]:
                    chunk = decode_wire_document(thaw_json(document), type_name='WorkChunk', bounds=bounds)
                    key = _position(chunk)
                    retired = next((fact for fact in pending.memory_retirements
                                    if _position(fact.chunk) == key), None)
                    if retired is not None:
                        if (field != 'retained_chunks' or not _same_range(retired.chunk, chunk)
                                or retired.source_work_id != work_id):
                            _fail('retired source differs from its original captured range', 'FENCED')
                        # Its output is proved before commit. Do not reopen a
                        # retired input; preserve the frozen boundary until the
                        # actual drained output has been validated and held.
                        continue
                    if key in source_chunks and source_chunks[key] != chunk:
                        _fail('source owners disagree on one saved source range')
                    if chunk.start_cursor.split_id not in work.source_split_ids:
                        _fail('source saved material outside its original split', 'FENCED')
                    material.source(chunk, physical=physical, retained=(cut, contributions,
                        pending.local_boundaries, pending.boundary_digests, pending.driver_completed,
                        tuple(capture.request for capture in pending.captures.values()), source_chunks, original_chunks))
                    original = original_chunks.get(key)
                    if original is not None:
                        if not _same_range(original, chunk):
                            _fail('source saver changed the original cursor range')
                        material.adopt(original.input_ref, chunk.input_ref, rows=chunk.row_count,
                                       encoded_bytes=chunk.encoded_bytes)
                    source_chunks[key] = chunk
                    source_roles[key] = field
        elif state['completed_digest'] is None:
            cursor = state['input_cursor']
            if tuple(state['input_origins']) != tuple(wire_digest(ref, type(ref).__name__, bounds) for ref in work.input_refs):
                _fail('active input origins differ from its original captured work', 'FENCED')
            for original, saved in zip(work.input_refs, cursor['input_refs']):
                material.adopt(original, ArtifactRef(**saved))
        else:
            completion = completed_value or cut.handoff_completions.get(work_id)
            if type(completion) is not WorkCompletion or state['completed_digest'] != wire_digest(completion, 'WorkCompletion', bounds):
                _fail('completed saver lacks its original authenticated completion', 'FENCED')
            output = next(iter(completion.channels.values()), None)
            saved = state['output']
            if (output is None) != (saved is None):
                _fail('completed output membership changed')
            if output is not None:
                if output['rows'] != saved['rows']:
                    _fail('completed output changed its original row count')
                material.adopt(output['root_ref'], ArtifactRef(**saved['root_ref']),
                               rows=saved['rows'], encoded_bytes=saved['encoded_bytes'])
    if not set(original_chunks) <= set(source_chunks):
        _fail('source lineage lacks its original reliable owner capture')

    def project_work(work):
        if work.chunk is None:
            coordinator._validate_whole_input_boundary(work, pending.local_boundaries[work.work_id])
            return work
        local = pending.local_boundaries.get(work.work_id)
        cursor = local['chunk_state']['input_cursor'] if local is not None else None
        refs = (tuple(ArtifactRef(**ref) for ref in cursor['input_refs']) if cursor is not None
                else tuple(material.resolve(ref) for ref in work.input_refs))
        return replace(work, chunk=source_chunks[_position(work.chunk)], input_refs=refs)

    works = {key: project_work(work) for key, work in cut.work_specs.items()}
    completed = dict(inherited)
    completion_refs = {key: cut.handoff_completions[key] for key in inherited}
    for key, ref in completion_refs.items():
        coordinator._retain_pending_root(pending, ref)
    for work_id, original in cut.handoff_completions.items():
        if work_id in inherited:
            continue
        original_ref = original if type(original) is ArtifactRef else None
        if original_ref is not None:
            original = (coordinator._read_boundary_completion(by_work[work_id])
                if work_id in inherited_sources else coordinator._read_completion(cut, original_ref))
        if work_id not in works or type(original) is not WorkCompletion:
            _fail('handoff requires this cut\'s original captured completion', 'FENCED')
        local = pending.local_boundaries[work_id]
        if works[work_id].chunk is None:
            from .chunk_completion import verify_source_completion
            verify_source_completion(coordinator, original, works[work_id])
            if (original_ref is None or by_work[work_id].completion_ref != original_ref
                    or local['chunk_state']['completed_digest'] is not None):
                _fail('source EOF changed its original completion material', 'FENCED')
            coordinator._retain_pending_root(pending, original_ref)
            completed[work_id], completion_refs[work_id] = original, original_ref
            continue
        if local['chunk_state']['completed_digest'] != wire_digest(original, 'WorkCompletion', bounds):
            _fail('handoff differs from its completed-material capture', 'FENCED')
        channels = {}
        for channel, value in original.channels.items():
            ref = ArtifactRef(**local['chunk_state']['output']['root_ref'])
            rows, size, _ = material.actual(ref)
            if rows != value['rows']:
                _fail('reliable handoff changed output row count')
            channels[channel] = dict(value, root_ref=ref, encoded_bytes=size)
        value = replace(original, chunk=works[work_id].chunk, channels=channels)
        if original_ref is not None and value == original:
            ref = original_ref
        else:
            raw = encode_wire(value, type_name='WorkCompletion', bounds=bounds)
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
        coordinator._retain_pending_root(pending, ref)
        completed[work_id], completion_refs[work_id] = value, ref
    # Source capture may finish a real ready block or materialize its building
    # tail after begin froze the global context. Those values grant no work:
    # preserve them only in the original bounded source frontier.
    def first_work(chunk):
        from demiflow.execution.contracts.dataflow import PartitionWork
        from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id
        from demiflow.execution.contracts.chunk_work import validate_chunk_work
        source, = (work for work in works.values() if chunk.start_cursor.split_id in work.source_split_ids)
        edge, = (edge for edge in physical.exchanges if edge.chunk_domain_id == chunk.domain_id
                  and source.partition_id in edge.producer_partitions)
        partition = (edge.consumer_partitions[edge.producer_partitions.index(source.partition_id)]
                     if edge.routing == 'forward' else edge.consumer_partitions[0])
        stage, = (stage for stage in physical.stages if partition in stage.partitions)
        value = PartitionWork('demiflow.partition_work.v1', compute_chunk_work_id(
            coordinator._action.action_id, physical.plan_revision, stage.stage_id, partition,
            chunk.domain_id, chunk.split_ordinal, chunk.chunk_ordinal), stage.stage_id, partition,
            (), (chunk.input_ref,), chunk)
        validate_chunk_work(value, action_id=coordinator._action.action_id, plan_revision=physical.plan_revision,
            stages=physical.stages, splits=physical.splits, policies=physical.chunk_policies, bounds=bounds)
        return value
    vector = {cursor.split_id: cursor for value in contributions for cursor in value.sources}
    frontiers = {}
    for domain, frontier in cut.chunk_frontiers.items():
        def evidence(values):
            result = {}
            for key, original in values.items():
                expected = cut.handoff_completions.get(key)
                if (key not in completion_refs or original not in (expected, completed.get(key))):
                    _fail('frontier completion lacks same-cut original evidence', 'FENCED')
                result[key] = completion_refs[key]
            return result
        building = [source_chunks[_position(chunk)] for chunk in frontier.building_chunks]
        ready = [project_work(work) for work in frontier.ready_work]
        for key, chunk in source_chunks.items():
            if key[0] != domain or key in original_chunks:
                continue
            if source_roles[key] == 'building_chunks':
                building.append(chunk)
            elif source_roles[key] == 'ready_chunks':
                ready.append(first_work(chunk))
            else:
                _fail('source retained material has no original dispatched or ready role')
        policy = physical.chunk_policies[domain]
        frontiers[domain] = replace(frontier,
            source_cursors=tuple(vector[key] for key in policy.source_split_ids if key in vector),
            building_chunks=tuple(sorted(building, key=_position)),
            ready_work=tuple(sorted(ready, key=lambda work: _position(work.chunk))),
            completed=evidence(frontier.completed), retained_deliveries=evidence(frontier.retained_deliveries))
    projected_cut = replace(cut, work_specs=works, chunk_frontiers=frontiers,
                            handoff_completions=completion_refs)
    projected = tuple(replace(value, chunk=works[value.work_id].chunk,
        completion_ref=completion_refs.get(value.work_id)) for value in contributions)
    return ChunkProjection(projected_cut, projected, MappingProxyType(completed),
        MappingProxyType(dict(pending.local_boundaries)), cut, contributions)


def make_image(projection, *, commit_id, source_vector, confirmed, model_bindings, bounds, drained_outputs=()):
    """The one finalized image carries both original provenance and reliable roots."""
    from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA, material_dependencies, consumed_work_ids
    from demiflow.execution.contracts.dataflow import RecoveryImage, recovery_material_lower_bound
    from demiflow.execution.contracts.local_boundary import local_boundary_roots
    cut, values = projection.request, projection.contributions
    evidence = {cut.handoff_completions[key] for key, value in projection.completions.items()
                if value.chunk is not None and value.chunk.domain_id in projection.consumed_domains}
    consumed = consumed_work_ids(cut, drained_outputs, evidence)
    roots, completions = material_dependencies(cut, cut.chunk_frontiers, drained_outputs, evidence=evidence)
    roots.update(set(completions.values()) - evidence)
    # The same ACK's drained-range verifier still compares exact terminal
    # manifests, including inherited terminals absent from current contributors.
    # Those are output material, unlike their obsolete compute input.
    for value in projection.completions.values():
        if value.chunk is not None and value.chunk.domain_id in projection.consumed_domains:
            roots.update(value.sinks.values())
    roots.update(recovery_material_lower_bound(cut, values, source_vector, confirmed,
                                              consumed_work_ids=consumed))
    for key, value in projection.boundaries.items():
        if key not in consumed:
            roots.update(local_boundary_roots(value, bounds=bounds))
    whole = {value.work_id: value.completion_ref for value in values
             if value.chunk is None and value.completion_ref is not None}
    return RecoveryImage(commit_id, cut, values, confirmed, source_vector, model_bindings,
        schema=IMAGE_SCHEMA, completed_work=whole, chunk_frontiers=cut.chunk_frontiers,
        resume_work_ids=tuple(sorted(value.work_id for value in values if value.completion_ref is None)),
        material_roots=tuple(roots), evidence_refs=tuple(evidence), drained_outputs=drained_outputs)


def verify_ranges(image, *, boundaries, completions, physical, store, bounds, consumed_domains=()):
    """Recheck source coverage and each actual adjacent handoff in this image."""
    material = _Material(store, bounds)
    sources = {}
    for work_id, boundary in boundaries.items():
        work = image.cut.work_specs[work_id]
        if work.chunk is not None:
            continue
        for name in ('building_chunks', 'ready_chunks', 'retained_chunks'):
            for document in boundary['chunk_state'][name]:
                chunk = decode_wire_document(thaw_json(document), type_name='WorkChunk', bounds=bounds)
                key = _position(chunk)
                if key in sources and sources[key] != chunk:
                    _fail('source range has conflicting reliable material')
                material.source(chunk, physical=physical, retained=(image, boundaries, completions, sources))
                sources[key] = chunk
    vector = {cursor.split_id: cursor for cursor in image.source_vector}
    # 13 proved these complete drained ranges before publication. Their source
    # identities remain evidence; their retired audit bodies are not reopened.
    for value in completions.values():
        if value.chunk is not None and value.chunk.domain_id in consumed_domains:
            key = _position(value.chunk)
            if key in sources and sources[key] != value.chunk:
                _fail('consumed evidence changed its original source range')
            sources[key] = value.chunk
    for domain, frontier in image.chunk_frontiers.items():
        policy = physical.chunk_policies[domain]
        if {cursor.split_id: cursor for cursor in frontier.source_cursors} != {
                key: vector[key] for key in policy.source_split_ids if key in vector}:
            _fail('frontier source cursors differ from the actual saved read boundary')
        chunks = sorted((value for key, value in sources.items() if key[0] == domain),
                        key=lambda item: (item.split_ordinal, item.chunk_ordinal))
        previous = None
        for chunk in chunks:
            if previous is None:
                if (chunk.split_ordinal, chunk.chunk_ordinal) != frontier.released_position:
                    _fail('source material omits the original unreleased head')
            elif (chunk.split_ordinal == previous.split_ordinal and
                    (chunk.chunk_ordinal != previous.chunk_ordinal + 1 or chunk.start_cursor != previous.end_cursor)):
                _fail('source material crosses a missing or reordered range')
            elif chunk.split_ordinal != previous.split_ordinal and (not previous.last_in_split
                    or chunk.split_ordinal != previous.split_ordinal + 1 or chunk.chunk_ordinal != 0):
                _fail('source material crosses an unproved split boundary')
            previous = chunk
        if previous is not None and vector.get(previous.end_cursor.split_id) != previous.end_cursor:
            _fail('source read cursor crosses material not protected by this cut')
        represented = {_position(work.chunk) for work in image.cut.work_specs.values() if work.chunk is not None}
        represented.update(_position(work.chunk) for work in frontier.ready_work)
        represented.update(_position(chunk) for chunk in frontier.building_chunks)
        represented.update(_position(value.chunk) for value in completions.values() if value.chunk is not None)
        if any(_position(chunk) not in represented for chunk in chunks):
            _fail('saved source range has no active, ready, completed or building role')
        if len(chunks) > policy.max_pending_chunks:
            _fail('source ranges exceed the original domain window', 'BUDGET_EXCEEDED')
    for value in completions.values():
        if value.chunk is not None and sources.get(_position(value.chunk)) != value.chunk:
            _fail('completed handoff source range differs from the actual saved lineage')
    stages = {stage.stage_id: stage for stage in physical.stages}
    by_position = {(value.stage_id, *_position(value.chunk)): value
                   for value in completions.values() if value.chunk is not None}
    for work in image.cut.work_specs.values():
        if work.chunk is None:
            continue
        if sources.get(_position(work.chunk)) != work.chunk:
            _fail('work source lineage differs from its original saved range')
        if work.chunk.domain_id in consumed_domains:
            if work.work_id not in completions:
                _fail('consumed evidence cannot replace active computation')
            continue
        edges = [edge for edge in physical.exchanges if work.partition_id in edge.consumer_partitions
                 and edge.chunk_domain_id == work.chunk.domain_id]
        if len(edges) != 1 or len(work.input_refs) != 1:
            _fail('work lost its independent sealed input')
        edge = edges[0]
        producer_stages = [stage for stage in stages.values() if set(stage.partitions) & set(edge.producer_partitions)]
        if len(producer_stages) != 1:
            _fail('input has no unique sealed producer stage')
        predecessor = producer_stages[0]
        if any(split.source_id in predecessor.occurrences for split in physical.splits):
            expected = work.chunk.input_ref
        else:
            completed = by_position.get((predecessor.stage_id, *_position(work.chunk)))
            output = completed.channels.get(edge.channel_id) if completed is not None else None
            if output is None:
                _fail('input lacks its original adjacent completed output')
            expected = output['root_ref']
        local = boundaries[work.work_id]['chunk_state']
        cursor = local['input_cursor']
        if cursor is not None and cursor['member_index'] < len(work.input_refs) and (
                cursor['frame_position'] > material.actual(work.input_refs[cursor['member_index']])[0]):
            _fail('input read position crosses its actual saved frame extent')
        if material.actual(expected) != material.actual(work.input_refs[0]):
            _fail('adjacent output and input contain different original frames')
    return material


def boundary_proof_for(projection, *, physical, action_id, digests):
    """Existing ACK-prefix carrier; chunk material has no incremental live credit."""
    from demiflow.execution.exchange.boundary_proof import BoundaryProof
    from demiflow.execution.exchange.boundary_prefix import next_boundary_prefix
    return BoundaryProof(projection.request.cut_id, physical.plan_id, MappingProxyType(dict(digests)),
        action_id, projection.request.sequence,
        MappingProxyType({key: next_boundary_prefix(boundary, bounds=physical.bounds)
                          for key, boundary in projection.boundaries.items()}),
        MappingProxyType({key: boundary['chunk_state']['completed_digest']
                          for key, boundary in projection.boundaries.items()
                          if boundary['chunk_state']['completed_digest'] is not None}), MappingProxyType({}))


def verify_confirmed_image(coordinator, image):
    """Authenticate the exact original ACK before entering projection-aware reads."""
    from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document, decode_wire
    from demiflow.execution.exchange.local_capture import read_confirmed_chunk_boundary
    journal, bounds = coordinator._commit.journal, coordinator._physical.bounds
    fact = journal.execution_commit(image.commit_id)
    if (image.schema != IMAGE_SCHEMA or fact is None or fact['status'] != 'acked'
            or fact['action_id'] != coordinator._action.action_id or fact['sequence'] != image.cut.sequence):
        _fail('recovery projection requires its original journal ACK', 'FENCED')
    carrier = coordinator._read_carrier(fact)
    if (type(carrier) is not dict or set(carrier) != {
            'schema', 'run_id', 'action_id', 'attempt', 'fence', 'plan_id', 'image', 'residency'}
            or carrier['schema'] != 'demiflow.dataflow_cut.v6'
            or fact['commit_id'] != image.commit_id):
        _fail('recovery projection has no original closed ACK carrier', 'FENCED')
    from .control_workspace import decode_document
    original = decode_document(coordinator, carrier['image'], type_name='RecoveryImage', retained=(image,carrier,fact))
    if (original != image or carrier['run_id'] != coordinator._action.context.ref.run_id
            or carrier['action_id'] != coordinator._action.action_id
            or carrier['plan_id'] != coordinator._physical.plan_id):
        _fail('recovery projection differs from the entire original ACK carrier', 'FENCED')
    del original
    completed, boundaries, digests = {}, {}, {}
    graph = coordinator._boundary_graph()
    remaining = bounds.max_control_bytes
    for value in image.contributions:
        if value.completion_ref is not None:
            ref = value.completion_ref
            if ref.size_bytes > remaining or image.cut.handoff_completions.get(value.work_id) != ref:
                _fail('completion evidence differs from the same bounded cut')
            completion = decode_wire(b''.join(coordinator._store.read(ref, max_bytes=remaining)),
                                     type_name='WorkCompletion', bounds=bounds)
            remaining -= ref.size_bytes
            work = image.cut.work_specs[value.work_id]
            if ((completion.run_id, completion.action_id, completion.plan_id, completion.plan_revision,
                 completion.work_id, completion.stage_id, completion.partition_id, completion.chunk,
                 completion.allocation_id, completion.boot_id, completion.assignment_epoch,
                 completion.sources, completion.sinks) !=
                (carrier['run_id'], carrier['action_id'], carrier['plan_id'], image.cut.plan_revision,
                 value.work_id, work.stage_id, work.partition_id, work.chunk, value.allocation_id,
                 value.boot_id, value.assignment_epoch, value.sources, value.sinks)
                    or completion.attempt > carrier['attempt'] or completion.operator_states or completion.effects):
                _fail('completion changed its original ACKed work or physical birth', 'FENCED')
            completed[value.work_id] = completion
            if ref in image.evidence_refs:
                # The original complete drained range is checked below. Its
                # completed boundary and input are audit edges, not resumable
                # material; reading them would resurrect a settled scope.
                continue
        boundary, digest = read_confirmed_chunk_boundary(value, image=image,
            graph=graph, physical=coordinator._physical,
            store=coordinator._store, bounds=bounds, completion=completed.get(value.work_id))
        if value.work_id in completed:
            from .satisfaction import validate_boundary
            validate_boundary(coordinator, completed[value.work_id], boundary)
        boundaries[value.work_id], digests[value.work_id] = boundary, digest
    from .chunk_inheritance import read as read_handoff
    for key, ref in image.cut.handoff_completions.items():
        if key in completed:
            continue
        if key in image.cut.work_specs:
            _fail('active work cannot borrow a historical completion')
        completed[key] = read_handoff(coordinator, key, ref, maximum=remaining,
                                      retained=(carrier, image, boundaries, completed))
        remaining -= ref.size_bytes
    for frontier in image.chunk_frontiers.values():
        for key, ref in (*frontier.completed.items(), *frontier.retained_deliveries.items()):
            value = completed.get(key)
            if (value is None or image.cut.handoff_completions.get(key) != ref
                    or value.chunk.domain_id != frontier.domain_id
                    or (value.chunk.split_ordinal, value.chunk.chunk_ordinal) < frontier.released_position):
                _fail('confirmed frontier lost its exact current-window handoff')
    from .chunk_inheritance import validate_roles
    validate_roles(image.cut, completed)
    from .chunk_consumed import confirmed_domains
    consumed = confirmed_domains(coordinator, image, completed)
    verify_ranges(image, boundaries=boundaries, completions=completed,
        physical=coordinator._physical, store=coordinator._store, bounds=bounds,
        consumed_domains=consumed)
    from .drained import validate_outputs
    validate_outputs(coordinator, image.cut, completed, image.drained_outputs,
                     store=coordinator._store, confirmed=True)
    projection = ChunkProjection(image.cut, image.contributions, completed, boundaries, image.cut, image.contributions)
    return boundary_proof_for(projection, physical=coordinator._physical,
                              action_id=coordinator._action.action_id, digests=digests)
