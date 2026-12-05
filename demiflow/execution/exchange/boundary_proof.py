"""Atomic process-local proof of one candidate's exact cross-stage boundaries.

This is neither a recovery carrier nor publication authority. 03 supplies the
original authenticated captured events; 13 supplies already checked terminal
publication inputs. No proof is inferred from a current Worker, an ACK, an empty
inflight table or a larger route tail.
"""
from collections.abc import Mapping
from dataclasses import dataclass
import hashlib
from types import MappingProxyType

from ..contracts import local_boundary as contract
from ..contracts.dataflow import ArtifactRef, CutContribution, CutRequest, DataflowGraph, PartitionWork, PhysicalDataflow, RecoveryImage, WorkerEvent, WorkCompletion, thaw_json
from ..contracts.dataflow_codec import artifact_reference_from_fields, compute_participant_id, compute_whole_work_id
from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE, iter_record_frames


@dataclass(frozen=True)
class BoundaryProof:
    """Bounded process-local proof; installing next prefixes still requires ACK.

    ``open_blocks`` contains only exact, not-yet-compacted descriptors already
    present in the candidate. It holds no body and creates no durable history.
    """
    cut_id: str
    plan_id: str
    boundary_digests: Mapping
    action_id: str
    sequence: int
    next_prefixes: Mapping
    completed_digests: Mapping
    open_blocks: Mapping


def _fail(message, code='CORRUPT_ARTIFACT'):
    raise DataflowError(code, 'Local boundary proof: ' + message)


def _logical(boundary):
    outputs = []
    for value in boundary['outputs']:
        item = thaw_json(value)
        item.pop('data_ref')
        item['blocks'] = [dict(stream=block['stream'], block=block['block']) for block in item['blocks']]
        outputs.append(item)
    result = dict(work_id=boundary['work_id'], outputs=outputs)
    if boundary['schema'] in (contract.LOCAL_BOUNDARY_SCHEMA_V2, contract.LOCAL_BOUNDARY_SCHEMA_V4):
        result.update(schema=contract.LOGICAL_FRONTIER_SCHEMA_V2, prefix=thaw_json(boundary['prefix']))
    return result


def project_output_frontier(boundary, *, bounds):
    """Project checked historical output coordinates, without capture authority."""
    checked = contract.decode_local_boundary(boundary, bounds=bounds)
    return contract.normalize_logical_output_frontier(_logical(checked), bounds=bounds)


def _inherited_members(evidence, *, cut, boundaries, bounds):
    evidence = {} if evidence is None else evidence
    if (not isinstance(evidence, Mapping) or not isinstance(boundaries, Mapping)
            or len(evidence) > bounds.max_partitions
            or set(evidence) & set(cut.work_specs) or set(evidence) - set(boundaries)):
        _fail('inherited boundary cannot replace a current captured member', 'FENCED')
    for key, value in evidence.items():
        if (not isinstance(value, Mapping) or not {'work', 'contribution', 'digest'} <= value.keys()
                or set(value) - {'work', 'contribution', 'digest', 'boundary'}
                or type(value['work']) is not PartitionWork or value['work'].work_id != key
                or value['work'].chunk is not None
                or type(value['contribution']) is not CutContribution
                or value['contribution'].work_id != key
                or value['contribution'].completion_ref is not None
                or value['contribution'].local_boundary_ref is None
                or value['contribution'].cut_id == cut.cut_id
                or type(value['digest']) is not str or len(value['digest']) != 64
                or any(ch not in '0123456789abcdef' for ch in value['digest'])):
            _fail('inherited boundary lacks its exact original whole-work member', 'FENCED')
    return evidence


def _merge(blocks, block):
    previous = blocks.get(block['delivery_id'])
    if previous is not None:
        if not contract.checkpoint_block_matches(previous, block):
            _fail('one original delivery has conflicting block coordinates')
        if contract.checkpoint_ranges_intersect(previous['rows'], block['rows']):
            _fail('same original block rows are claimed twice')
        block = {**block, 'rows': contract.merge_checkpoint_ranges(list(previous['rows']) + list(block['rows']))}
    blocks[block['delivery_id']] = block


class _Materials:
    def __init__(self, store, bounds):
        self.store, self.bounds, self.checked, self.physical = store, bounds, {}, {}

    def verify(self, value, *, frames=False):
        ref = value if type(value) is ArtifactRef else artifact_reference_from_fields(dict(value))
        key = ref.store_id, ref.key
        if key in self.physical and self.physical[key] != ref:
            _fail('same physical material changes its content identity')
        self.physical[key] = ref
        key = ref, frames
        if key in self.checked:
            return self.checked[key]
        if len(self.checked) >= self.bounds.max_pending_events:
            _fail('candidate material proof exceeds its bounded window', 'BUDGET_EXCEEDED')
        if ref.size_bytes > self.bounds.max_spill_bytes:
            _fail('candidate material exceeds original read bound', 'BUDGET_EXCEEDED')
        if frames and ref.media_type != RECORD_FRAMES_MEDIA_TYPE:
            _fail('material slice is not the original record frames format')
        size, digest = 0, hashlib.sha256()
        def chunks():
            nonlocal size
            source = iter(self.store.read(ref, max_bytes=ref.size_bytes))
            try:
                for chunk in source:
                    if type(chunk) is not bytes or size + len(chunk) > ref.size_bytes:
                        _fail('material read exceeds its original byte length')
                    size += len(chunk)
                    digest.update(chunk)
                    yield chunk
                if size != ref.size_bytes or digest.hexdigest() != ref.digest:
                    _fail('material bytes differ from their original content identity')
            finally:
                close = getattr(source, 'close', None)
                if close is not None:
                    close()
        try:
            if frames:
                rows = sum(1 for _ in iter_record_frames(chunks(), self.bounds,
                    max_bytes=ref.size_bytes, max_rows=self.bounds.max_output_rows))
            else:
                for _ in chunks():
                    pass
                rows = None
        except (FileNotFoundError, KeyError) as error:
            raise DataflowError('CORRUPT_ARTIFACT', 'Local boundary proof: required material is missing') from error
        self.checked[key] = rows
        return rows

    def slices(self, values):
        for item in values:
            if item['frame_end'] > self.verify(item['data_ref'], frames=True):
                _fail('material slice extends beyond its actual saved frames')


def prove_local_boundaries(boundaries, *, cut, physical, graph, store, bounds,
                           delivery_evidence, terminal_evidence, completed_evidence=None, prior_proof=None,
                           active_contributions=None, inherited_evidence=None):
    """Prove the complete candidate, then return a process-local result.

    ``delivery_evidence[work_id]`` is the original authenticated WorkerEvent,
    not a reconstructed endpoint projection. ``terminal_evidence`` is supplied
    by 13 after 12 verifies its original sink/work publication input; its keys
    are ``(work_id, output_id)`` and values ``(ArtifactRef, start, end)``.
    No caller-visible frontier is advanced on a partial or failed proof.
    ``active_contributions`` exposes 13's original authenticated saved channel
    and worker-frontier references, including an open finite spool saved by
    the original worker. It does not turn that work into a natural completion.

    Explicit blocks prove new work; v2 prefixes must equal ``prior_proof``
    from 13's original ACK validation. ``next_prefixes`` may be installed only
    after this candidate itself is ACKed. Replay gaps still require their
    original sealed program proof and are refused rather than guessed here.
    """
    return _prove_boundary_set(boundaries, cut=cut, physical=physical, graph=graph, store=store,
        bounds=bounds, delivery_evidence=delivery_evidence, terminal_evidence=terminal_evidence,
        completed_evidence=completed_evidence, prior_proof=prior_proof,
        active_contributions=active_contributions, inherited_evidence=inherited_evidence)


def prove_confirmed_local_boundaries(boundaries, *, image, physical, graph, store, bounds,
                                    boundary_digests, terminal_evidence, inherited_evidence=None):
    """Recheck an original ACK image without inventing retired Worker events.

    13 must first verify the original ACK/carrier, typed closure and individual
    kernel-member bytes, and recompute ``boundary_digests`` from those bytes.
    Here the exact contributed boundary artifacts are read back and the same
    cross-edge/material proof runs again. The explicit v7 image also retains
    whole completions with their original natural facts and bound local v4.
    """
    if (type(image) is not RecoveryImage or image.schema not in
            ('demiflow.dataflow_recovery_image.v5', 'demiflow.dataflow_recovery_image.v7')
            or (image.cut.final and image.schema != 'demiflow.dataflow_recovery_image.v7')
            or any(value.schema != 'demiflow.dataflow_cut_contribution.v5'
                and value.completion_ref is None for value in image.contributions)):
        _fail('confirmed proof requires explicit local boundaries or natural completion', 'UNSUPPORTED_CAPABILITY')
    digests = contract.decode_checkpoint_boundary_digests(boundary_digests, bounds=bounds)
    contributions = {value.work_id: value for value in image.contributions
                     if value.completion_ref is None or value.schema == 'demiflow.dataflow_cut_contribution.v7'}
    active = {key for key, value in contributions.items() if value.completion_ref is None}
    if (not isinstance(boundaries, Mapping) or not active <= set(boundaries) <= set(contributions)
            or set(digests) != set(boundaries)):
        _fail('confirmed boundary and original contribution membership differ', 'FENCED')
    # The original coordinator supplies active capture facts only. Completed
    # v7 facts can also be provided, or are read from their exact image roots.
    # In either case the saved wrapper and member bytes are verified below.
    boundaries, digests = dict(boundaries), dict(digests)
    completed = {}
    from ..contracts.dataflow_codec import decode_wire
    remaining = min(bounds.max_control_bytes, bounds.max_state_bytes)
    by_work = {value.work_id: value for value in image.contributions}
    for work_id, ref in image.completed_work.items():
        if ref.size_bytes > remaining:
            _fail('completed evidence exceeds its original bounded envelope', 'BUDGET_EXCEEDED')
        raw = b''.join(store.read(ref, max_bytes=ref.size_bytes))
        if len(raw) != ref.size_bytes or hashlib.sha256(raw).hexdigest() != ref.digest:
            _fail('completed evidence differs from original ACK material')
        value = decode_wire(raw, type_name='WorkCompletion', bounds=bounds)
        origin = by_work[work_id]
        if (value.work_id != work_id or (value.participant_id, value.allocation_id, value.boot_id, value.assignment_epoch)
                != (origin.participant_id, origin.allocation_id, origin.boot_id, origin.assignment_epoch)
                or (value.sources, value.operator_states, value.buffers, value.effects, value.sinks)
                != (origin.sources, origin.operator_states, origin.buffers, origin.effects, origin.sinks)):
            _fail('completed evidence differs from its original ACK work', 'FENCED')
        completed[work_id] = value
        remaining -= ref.size_bytes
    inherited_evidence = _inherited_members(inherited_evidence, cut=image.cut,
        boundaries=boundaries, bounds=bounds)
    for work_id, contribution in contributions.items():
        if work_id not in image.cut.work_specs and contribution.completion_ref is None:
            original = inherited_evidence.get(work_id)
            if original is None or original['contribution'] != contribution or original['digest'] != digests[work_id]:
                _fail('inherited active boundary lacks its authenticated original ACK member', 'FENCED')
        ref = contribution.local_boundary_ref
        if ref not in image.material_roots or ref.size_bytes > min(bounds.max_control_bytes, bounds.max_state_bytes):
            _fail('confirmed boundary lacks its exact bounded original material root')
        size, digest, chunks = 0, hashlib.sha256(), []
        for chunk in store.read(ref, max_bytes=ref.size_bytes):
            if type(chunk) is not bytes or size + len(chunk) > ref.size_bytes:
                _fail('confirmed boundary read exceeds its original length')
            size += len(chunk); digest.update(chunk); chunks.append(chunk)
        if size != ref.size_bytes or digest.hexdigest() != ref.digest:
            _fail('confirmed boundary bytes differ from the original ACK material')
        raw = b''.join(chunks)
        chunks.clear()
        original = contract.decode_local_boundary(raw, bounds=bounds)
        expected_media = {contract.LOCAL_BOUNDARY_SCHEMA: contract.LOCAL_BOUNDARY_MEDIA,
            contract.LOCAL_BOUNDARY_SCHEMA_V2: contract.LOCAL_BOUNDARY_MEDIA_V2,
            contract.LOCAL_BOUNDARY_SCHEMA_V4: contract.LOCAL_BOUNDARY_MEDIA_V4}.get(original['schema'])
        if ref.media_type != expected_media:
            _fail('confirmed boundary media differs from its explicit version')
        if work_id in boundaries and original != contract.decode_local_boundary(boundaries[work_id], bounds=bounds):
            _fail('provided boundary differs from the original ACK contribution', 'FENCED')
        if contribution.schema == 'demiflow.dataflow_cut_contribution.v7':
            from ..contracts.dataflow import PartitionWork
            from .local_capture import read_saved_boundary
            done = completed[work_id]
            work = image.cut.work_specs.get(work_id)
            if work is None:
                work = PartitionWork('demiflow.partition_work.v1', work_id, done.stage_id, done.partition_id,
                                     tuple(item.split_id for item in done.sources), ())
            _, actual = read_saved_boundary(contribution, work=work, graph=graph,
                physical=physical, store=store, bounds=bounds, completion=done)
            if work_id in digests and actual != digests[work_id]:
                _fail('confirmed completed digest differs from original member bytes', 'FENCED')
            boundaries[work_id], digests[work_id] = original, actual
    # An inherited completed wrapper still belongs to its original cut. Only
    # its cut-independent natural facts participate in this generation's proof.
    current = {key: value for key, value in boundaries.items()
               if key in image.cut.work_specs or key in inherited_evidence}
    return _prove_boundary_set(current, cut=image.cut, physical=physical, graph=graph, store=store,
        bounds=bounds, boundary_digests={key: digests[key] for key in current},
        terminal_evidence=terminal_evidence, completed_evidence=completed, confirmed=True,
        active_contributions={key: value for key, value in contributions.items() if key in active},
        inherited_evidence=inherited_evidence)


def _prove_boundary_set(boundaries, *, cut, physical, graph, store, bounds, terminal_evidence,
                        delivery_evidence=None, boundary_digests=None, completed_evidence=None, prior_proof=None,
                        confirmed=False, active_contributions=None, inherited_evidence=None):
    from ..contracts.checkpoint_control import decode_checkpoint_captured
    if type(cut) is not CutRequest or type(physical) is not PhysicalDataflow or type(graph) is not DataflowGraph:
        _fail('proof requires the original sealed plan, graph and cut', 'INVALID_CONTRACT')
    if (cut.work_specs is None or cut.plan_revision != physical.plan_revision
            or graph.dag_id != physical.dag_id):
        _fail('candidate differs from its original plan and work membership', 'FENCED')
    inherited_evidence = _inherited_members(inherited_evidence, cut=cut,
        boundaries=boundaries, bounds=bounds)
    completed_evidence = {} if completed_evidence is None else completed_evidence
    active_contributions = {} if active_contributions is None else active_contributions
    if not isinstance(active_contributions, Mapping) or len(active_contributions) > bounds.max_pending_events:
        _fail('active evidence must retain its original bounded contribution membership', 'FENCED')
    if not isinstance(completed_evidence, Mapping):
        _fail('completed evidence must retain its original work membership', 'FENCED')
    modern_completed = {key for key, value in completed_evidence.items()
                        if type(value) is WorkCompletion and value.chunk is None
                        and value.schema in ('demiflow.work_completion.v2', 'demiflow.work_completion.v3', 'demiflow.work_completion.v4', 'demiflow.work_completion.v5')}
    if (not isinstance(boundaries, Mapping)
            or not (set(boundaries) & set(completed_evidence)) <= modern_completed
            or not set(cut.work_specs) <= set(boundaries) | set(completed_evidence)
            or not set(boundaries) <= set(cut.work_specs) | set(inherited_evidence)
            or (boundary_digests is None and (not isinstance(delivery_evidence, Mapping)
                or set(delivery_evidence) != set(boundaries) - modern_completed - set(inherited_evidence)))
            or not isinstance(terminal_evidence, Mapping)):
        _fail('candidate and authenticated capture membership differ', 'FENCED')
    if len(set(boundaries) | set(completed_evidence)) > bounds.max_partitions:
        _fail('candidate exceeds the original partition bound', 'BUDGET_EXCEEDED')
    if prior_proof is not None and (type(prior_proof) is not BoundaryProof
            or (prior_proof.action_id, prior_proof.plan_id) != (graph.action_id, physical.plan_id)
            or prior_proof.sequence >= cut.sequence):
        _fail('prior proof is not the preceding verified action/plan generation', 'FENCED')
    from .boundary_prefix import empty_prefix, has_prefix, prefix_maps, prove_stream_ranges, next_boundary_prefix
    stages = {stage.stage_id: stage for stage in physical.stages}
    edges, specs = {edge.edge_id: edge for edge in graph.edges}, {spec.edge_id: spec for spec in physical.exchanges}
    # Match the original stage assignment: fused edges have no exchange
    # delivery, lease or routed block, even when they share an output port
    # with an edge that crosses the stage boundary.
    stage_edges = {stage.stage_id: {spec.edge_id for spec in physical.exchanges
        if bool(set(stage.partitions).intersection(spec.producer_partitions))
        != bool(set(stage.partitions).intersection(spec.consumer_partitions))}
        for stage in physical.stages}
    splits, sources = {item.split_id: item for item in physical.splits}, {item.source_id: item for item in physical.sources}
    by_partition, parsed, captured = {}, {}, {}
    logical_works = {**cut.work_specs, **{key: value['work'] for key, value in inherited_evidence.items()}}
    execution_identity = None
    for work_id, raw in boundaries.items():
        inherited_origin = inherited_evidence.get(work_id)
        work = logical_works[work_id]
        stage = stages.get(work.stage_id)
        if (stage is None or work.partition_id not in stage.partitions
                or work_id != compute_whole_work_id(graph.action_id, cut.plan_revision, work.stage_id, work.partition_id)):
            _fail('captured work differs from its sealed stage', 'FENCED')
        if work.partition_id in by_partition:
            _fail('candidate repeats one original partition', 'FENCED')
        by_partition[work.partition_id] = work_id
        value = contract.decode_local_boundary(raw, bounds=bounds)
        expected_cut = cut.cut_id if inherited_origin is None else inherited_origin['contribution'].cut_id
        if (value['work_id'] != work_id or value['cut_id'] != expected_cut
                or value['plan_revision'] != cut.plan_revision):
            _fail('boundary is not a member of this original cut', 'FENCED')
        if work_id in modern_completed:
            from .local_capture import _completed_boundary_facts
            from ..contracts.dataflow_codec import wire_digest
            completed = completed_evidence[work_id]
            original, state_digests = _completed_boundary_facts(completed, work=work, graph=graph,
                physical=physical, store=store, bounds=bounds)
            if (value['schema'] != contract.LOCAL_BOUNDARY_SCHEMA_V4
                    or value['completed_digest'] != wire_digest(completed, 'WorkCompletion', bounds)
                    or {key: item for key, item in value.items() if key not in
                        ('schema', 'cut_id', 'plan_revision', 'completed_digest')}
                       != {key: item for key, item in original.items() if key != 'schema'}):
                _fail('completed local boundary differs from its original natural facts', 'FENCED')
            actual_digest = contract.local_boundary_digest(cut_id=value['cut_id'], work_id=work_id,
                plan_revision=value['plan_revision'], inputs=value['inputs'], outputs=value['outputs'],
                pending_inputs=value['pending_inputs'], state_digests=state_digests, bounds=bounds,
                prefix=value['prefix'], completed_digest=value['completed_digest'])
            if boundary_digests is not None and boundary_digests[work_id] != actual_digest:
                _fail('completed local digest differs from original state bytes', 'FENCED')
            facts = dict(boundary_digest=actual_digest)
        elif inherited_origin is not None:
            origin = inherited_origin['contribution']
            if (type(origin) is not CutContribution or origin.work_id != work_id
                    or origin.completion_ref is not None or origin.local_boundary_ref is None
                    or not confirmed and (prior_proof is None
                        or prior_proof.boundary_digests.get(work_id) != inherited_origin['digest'])
                    or confirmed and boundary_digests[work_id] != inherited_origin['digest']):
                _fail('inherited output lost its original confirmed boundary digest', 'FENCED')
            from .local_capture import read_saved_boundary
            original, digest = read_saved_boundary(origin, work=work, graph=graph,
                physical=physical, store=store, bounds=bounds)
            if original != value or digest != inherited_origin['digest']:
                _fail('inherited boundary changed its original material', 'FENCED')
            facts = dict(boundary_digest=digest)
        elif boundary_digests is not None:
            facts = dict(boundary_digest=boundary_digests[work_id])
        else:
            event = delivery_evidence[work_id]
            if (type(event) is not WorkerEvent or event.work_id != work_id
                    or (event.allocation_id, event.boot_id, event.assignment_epoch) != cut.work_assignments[work_id]
                    or event.plan_revision != cut.plan_revision):
                _fail('captured event differs from the original physical work', 'FENCED')
            facts = decode_checkpoint_captured(event, bounds=bounds)
            expected_capture = contract.checkpoint_capture_key(
                contract.checkpoint_storage_key(graph.action_id, cut.cut_id), plan_revision=cut.plan_revision,
                stage_id=work.stage_id, partition_id=work.partition_id)
            if facts['cut_id'] != cut.cut_id or facts['capture_id'] != expected_capture:
                _fail('captured event belongs to another cut or original capture purpose', 'FENCED')
            event_identity = event.run_id, event.attempt, event.fence
            if execution_identity is not None and execution_identity != event_identity:
                _fail('candidate mixes different original execution authorities', 'FENCED')
            execution_identity = event_identity
            if facts['output_frontier'] != contract.decode_logical_output_frontier(_logical(value), bounds=bounds):
                _fail('saved output differs from the actually captured logical frontier', 'FENCED')
        if value['schema'] in (contract.LOCAL_BOUNDARY_SCHEMA_V2, contract.LOCAL_BOUNDARY_SCHEMA_V4):
            prefix = value['prefix']
            if not confirmed and inherited_origin is None and has_prefix(prefix):
                inherited = (work_id in modern_completed and prior_proof is not None
                    and prior_proof.completed_digests.get(work_id) == value['completed_digest'])
                if not inherited and (prior_proof is None or prior_proof.next_prefixes.get(work_id) != prefix):
                    _fail('compressed prefix lacks its exact preceding ACK proof', 'FENCED')
        parsed[work_id], captured[work_id] = value, facts

    def edge_stream(stream, work, *, output=False, occurrence=None, port=None):
        spec, edge = specs.get(stream['edge_id']), edges.get(stream['edge_id'])
        if (spec is None or edge is None or stream['route_epoch'] != spec.route_epoch
                or stream['edge_id'] not in stage_edges[work.stage_id]
                or stream['producer_partition'] not in spec.producer_partitions
                or stream['target_partition'] not in spec.consumer_partitions):
            _fail('stream differs from its sealed exchange membership', 'FENCED')
        from .streams import exchange_stream_targets
        if stream['target_partition'] not in exchange_stream_targets(spec, stream['producer_partition']):
            _fail('stream is not reachable under its sealed routing', 'FENCED')
        if output:
            valid = (work.partition_id == stream['producer_partition'] and occurrence == edge.producer
                     and port == edge.output_port)
        else:
            valid = (work.partition_id == stream['target_partition']
                     and edge.consumer in stages[work.stage_id].occurrences
                     and (occurrence is None or (occurrence == edge.consumer and port == edge.input_port)))
        if not valid:
            _fail('stream differs from its actual occurrence, input port or partition', 'FENCED')
        return spec, edge

    materials = _Materials(store, bounds)
    produced, consumed, selected_terminal, inherited_inputs = {}, {}, set(), {}
    producer_prefixes, consumer_prefixes = {}, {}
    completed_digests, finite_logical = {}, {}
    parked = []
    all_partitions = {partition for stage in physical.stages for partition in stage.partitions}
    participating = ({work.partition_id for key, work in logical_works.items()
                      if key not in inherited_evidence}
                     | {value.partition_id for value in completed_evidence.values()})
    absent = all_partitions - participating
    from .finite_boundary import FiniteBoundaryVerifier
    routed_edges = set().union(*stage_edges.values())
    finite = FiniteBoundaryVerifier(specs=tuple(spec for spec in physical.exchanges
        if spec.edge_id in routed_edges), store=store, bounds=bounds)
    from .dataflow_channels import read_cut_finite_outputs
    for work_id, contribution in active_contributions.items():
        work = logical_works.get(work_id)
        inherited_origin = inherited_evidence.get(work_id)
        if (work is None or work_id not in parsed or work_id in modern_completed
                or type(contribution) is not CutContribution or contribution.work_id != work_id
                or contribution.completion_ref is not None or contribution.local_boundary_ref is None
                or inherited_origin is None and (contribution.cut_id != cut.cut_id or contribution.final != cut.final)
                or contribution.participant_id != compute_participant_id(work.stage_id, work.partition_id)
                or inherited_origin is None and (contribution.allocation_id, contribution.boot_id, contribution.assignment_epoch)
                   != cut.work_assignments[work_id]
                or inherited_origin is not None and inherited_origin['contribution'] != contribution):
            _fail('finite evidence differs from its original active saved owner', 'FENCED')
        from .parked_boundary import read_parked_deliveries
        parked.extend(read_parked_deliveries(contribution, work=work, physical=physical,
            store=store, bounds=bounds, absent=absent))
        sealed, pending = read_cut_finite_outputs(contribution, work=work,
            physical=physical, store=store, bounds=bounds)
        for spec, member in sealed:
            finite.producer(spec, member)
        for facts in pending:
            finite.open_producer(*facts)
    for work_id, completed in completed_evidence.items():
        if (type(completed) is not WorkCompletion or completed.work_id != work_id
                or completed.action_id != graph.action_id
                or (completed.plan_id, completed.plan_revision) != (physical.plan_id, physical.plan_revision)):
            _fail('completion differs from the sealed action/plan', 'FENCED')
        if completed.partition_id in by_partition and work_id not in modern_completed & set(parsed):
            _fail('completion repeats an active original partition', 'FENCED')
        by_partition[completed.partition_id] = work_id
        if work_id in cut.work_specs:
            work = cut.work_specs[work_id]
            if ((work.stage_id, work.partition_id) != (completed.stage_id, completed.partition_id)
                    or cut.work_assignments[work_id]
                    != (completed.allocation_id, completed.boot_id, completed.assignment_epoch)):
                _fail('completion differs from its frozen original owner', 'FENCED')
        from .dataflow_channels import read_completion_frontiers
        docs = read_completion_frontiers(completed, physical=physical, store=store, bounds=bounds)
        from .parked_boundary import delivery_range
        parked.extend(delivery_range(payload) for doc in docs.values()
            for payload in doc['durable_deliveries'].values() if payload['target_partition'] in absent)
        from ..contracts.dataflow_codec import wire_digest
        completed_digests[work_id] = wire_digest(completed, 'WorkCompletion', bounds)
        inherited = prior_proof is not None and prior_proof.completed_digests.get(work_id) == completed_digests[work_id]
        if work_id in modern_completed:
            if work_id not in parsed:
                from ..contracts.dataflow import PartitionWork
                from .local_capture import _completed_boundary_facts
                # Read-only projection of the already authenticated completed
                # logical member. It is never installed as a runnable work.
                work = cut.work_specs.get(work_id)
                if work is None:
                    work = PartitionWork('demiflow.partition_work.v1', work_id, completed.stage_id,
                        completed.partition_id, tuple(item.split_id for item in completed.sources), ())
                original, _ = _completed_boundary_facts(completed, work=work, graph=graph,
                    physical=physical, store=store, bounds=bounds)
                if has_prefix(original['prefix']) and not confirmed and not inherited:
                    if prior_proof is None or prior_proof.next_prefixes.get(work_id) != original['prefix']:
                        _fail('completed logical prefix lacks its original ACK proof', 'FENCED')
                logical_works[work_id], parsed[work_id] = work, original
            for doc in docs.values():
                if doc['channel_state']['mode'] == 'finite_sealed':
                    finite.completion(completed, doc)
            continue
        for channel, doc in docs.items():
            if doc['channel_state']['mode'] == 'finite_sealed':
                finite.completion(completed, doc)
                continue
            from .dataflow_channels import completion_has_exact_coverage
            if not completion_has_exact_coverage(doc):
                _fail('older completion lacks exact ranges for a mixed local candidate', 'UNSUPPORTED_CAPABILITY')
            cp = doc['exact_coverage']['prefix']
            if has_prefix(cp) and not confirmed and not inherited:
                old = None if prior_proof is None else prior_proof.next_prefixes.get(work_id)
                if old is None:
                    _fail('completed prefix lacks its exact preceding ACK proof', 'FENCED')
                for direction in ('inputs', 'outputs'):
                    expected = [entry for entry in old[direction] if entry['stream']['edge_id'] == doc['channel_state']['edge_id']]
                    if thaw_json(cp[direction]) != thaw_json(expected):
                        _fail('completed prefix changes its original ACK certificate', 'FENCED')
            for name, table in (('inputs', consumer_prefixes), ('outputs', producer_prefixes)):
                for entry in cp[name]:
                    key = contract.checkpoint_stream_id(entry['stream'])
                    if key in table:
                        _fail('completion repeats a certified stream', 'FENCED')
                    table[key] = entry
            for direction, table in (('inputs', consumed), ('outputs', produced)):
                for item in doc['exact_coverage'][direction]:
                    blocks = table.setdefault(contract.checkpoint_stream_id(item['stream']), {})
                    for block in item['coverage']['blocks']:
                        _merge(blocks, thaw_json(block))
        # 13 obtains these ranges from 12's original complete work manifests;
        # 11 only checks that the exact completion references are preserved.
        for sink_id, ref in completed.sinks.items():
            key = work_id, sink_id
            evidence = terminal_evidence.get(key)
            if (not isinstance(evidence, tuple) or len(evidence) != 3 or evidence[0] != ref
                    or type(evidence[1]) is not int or type(evidence[2]) is not int
                    or evidence[1] != 0 or evidence[2] < 0):
                _fail('completed terminal lacks its original verified publication range')
            materials.verify(ref)
            selected_terminal.add(key)
    for work_id, boundary in parsed.items():
        work, stage = logical_works[work_id], stages[logical_works[work_id].stage_id]
        inherited = (work_id in inherited_evidence or
            prior_proof is not None and work_id in completed_digests
            and prior_proof.completed_digests.get(work_id) == completed_digests[work_id])
        prefix = prefix_maps(boundary.get('prefix', empty_prefix()))
        for name, target in (('inputs', consumer_prefixes), ('outputs', producer_prefixes)):
            for stream_id, entry in prefix[name].items():
                original_edge = edges.get(entry['stream']['edge_id'])
                if original_edge is None:
                    _fail('prefix names an unsealed original edge', 'FENCED')
                edge_stream(entry['stream'], work, output=name == 'outputs',
                    occurrence=original_edge.producer if name == 'outputs' else None,
                    port=original_edge.output_port if name == 'outputs' else None)
                if stream_id in target:
                    _fail('candidate repeats one original certified stream', 'FENCED')
                target[stream_id] = entry
        for item in (*boundary['inputs'], *boundary['pending_inputs']):
            stream, port, coverage = item['stream'], item['port'], item['coverage']
            if stream['kind'] == 'source':
                split, source = splits.get(stream['split_id']), sources.get(stream['source_id'])
                if (split is None or source is None or stream['split_id'] not in work.source_split_ids
                        or split.source_id != source.source_id or port['occurrence_id'] != stream['source_id']
                        or port['input_port'] is not None
                        or stream['source_version'] != contract.checkpoint_source_version(source)):
                    _fail('source input differs from its original sealed split and version', 'FENCED')
            else:
                spec, _ = edge_stream(stream, work, occurrence=port['occurrence_id'], port=port['input_port'])
                if (coverage['kind'] == 'finite') != (spec.mode == 'finite_sealed'):
                    _fail('input coverage uses another channel coordinate space', 'FENCED')
                if coverage['kind'] == 'finite':
                    if work_id not in modern_completed:
                        finite.coverage(stream, coverage)
                    continue
                if coverage['through_route'] and boundary['schema'] not in (contract.LOCAL_BOUNDARY_SCHEMA_V2,
                        contract.LOCAL_BOUNDARY_SCHEMA_V4, contract.COMPLETED_BOUNDARY_SCHEMA):
                    _fail('compressed edge prefix requires original confirmed delivery-chain proof', 'UNSUPPORTED_CAPABILITY')
                blocks = consumed.setdefault(contract.checkpoint_stream_id(stream), {})
                for block in coverage['blocks']:
                    _merge(blocks, thaw_json(block))
                    if inherited and item in boundary['inputs']:
                        inherited_inputs.setdefault(contract.checkpoint_stream_id(stream), {})[block['delivery_id']] = block
            if 'materials' in item:
                materials.slices(item['materials'])
        for gap in boundary['gaps']:
            edge_stream(gap['stream'], work)
            if gap['downstream_boundary'] != captured[work_id]['boundary_digest']:
                _fail('gap targets another captured downstream boundary', 'FENCED')
            if gap['coverage']['kind'] == 'finite':
                finite.coverage(gap['stream'], gap['coverage'])
                continue
            if specs[gap['stream']['edge_id']].mode == 'finite_sealed':
                _fail('finite gap cannot use an incremental block identity', 'FENCED')
            if gap['recovery']['kind'] != 'material':
                _fail('replay gap requires original program/source/state proof', 'UNSUPPORTED_CAPABILITY')
            materials.slices(gap['recovery']['materials'])
            blocks = consumed.setdefault(contract.checkpoint_stream_id(gap['stream']), {})
            for block in gap['coverage']['blocks']:
                _merge(blocks, thaw_json(block))
        for output in boundary['outputs']:
            if output['occurrence_id'] not in stage.occurrences or output['partition_id'] != work.partition_id:
                _fail('logical output differs from its original stage occurrence', 'FENCED')
            outgoing = [edge for edge in graph.edges if edge.producer == output['occurrence_id']
                        and edge.output_port == output['output_port'] and edge.edge_id in stage_edges[work.stage_id]]
            totals = {}
            for entry in output['blocks']:
                spec, edge = edge_stream(entry['stream'], work, output=True,
                    occurrence=output['occurrence_id'], port=output['output_port'])
                if spec.mode == 'finite_sealed':
                    _fail('finite output requires original natural manifest completion', 'UNSUPPORTED_CAPABILITY')
                block = thaw_json(entry['block'])
                stream_id = contract.checkpoint_stream_id(entry['stream'])
                _merge(produced.setdefault(stream_id, {}), block)
                count = sum(end - start for start, end in block['rows'])
                key = edge.edge_id, entry['stream']['target_partition']
                totals[key] = totals.get(key, 0) + count
                if entry['material'] is not None:
                    materials.slices((entry['material'],))
            for edge in outgoing:
                spec = specs[edge.edge_id]
                if spec.mode == 'finite_sealed':
                    key = spec.edge_id, work.partition_id
                    if key not in finite.producers and key not in finite.pending:
                        _fail('finite output lacks its original saved seal and sent EOI', 'CAPACITY_PENDING')
                    finite_logical[key] = max(finite_logical.get(key, 0), output['end_output'])
                    continue
                counts = [totals.get((edge.edge_id, target), 0) for target in spec.consumer_partitions]
                if (any(count != output['rows'] for count in counts) if spec.routing == 'broadcast'
                        else sum(counts) != output['rows']):
                    _fail('logical output omits or duplicates original routed members')
            terminal = any(node.occurrence_id == output['occurrence_id'] and node.kind == 'terminal'
                           for node in graph.nodes)
            if terminal and output['output_port'] != 'main':
                _fail('terminal output changes its original port', 'FENCED')
            if output['rows'] and not outgoing and not terminal:
                _fail('nonzero boundary output has neither an actual exchange nor terminal')
            if terminal and output['rows']:
                key = work_id, output['output_id']
                evidence = terminal_evidence.get(key)
                if (not isinstance(evidence, tuple) or len(evidence) != 3 or type(evidence[0]) is not ArtifactRef
                        or evidence[1:] != (output['start_output'], output['end_output'])
                        or output['data_ref'] is None or dict(output['data_ref']) != {
                            name: getattr(evidence[0], name) for name in ('digest', 'size_bytes', 'store_id', 'key', 'media_type')}):
                    _fail('terminal range lacks its original verified publication input')
                materials.verify(evidence[0])
                selected_terminal.add(key)
    if set(terminal_evidence) != selected_terminal:
        _fail('terminal evidence names ranges outside the captured candidate', 'FENCED')
    # A prefix is an original ACK certificate, not a numerical max tail.
    # New members still retain their exact original descriptors and materials.
    if not confirmed and prior_proof is not None:
        from .boundary_prefix import covered_by_prefix
        for stream, blocks in consumed.items():
            for block in blocks.values():
                if covered_by_prefix(block, producer_prefixes.get(stream)):
                    original = prior_proof.open_blocks.get(stream, {}).get(block['delivery_id'])
                    if original is None:
                        # The exact same already-ACKed completion or parked boundary can
                        # retain full input descriptors after open_blocks has
                        # correctly compacted them. Its immutable digest is
                        # the original proof; a new active range has no such
                        # authority merely because it lies below a prefix.
                        original = inherited_inputs.get(stream, {}).get(block['delivery_id'])
                    if original is None or not contract.checkpoint_block_matches(original, block):
                        _fail('old unprocessed block differs from its original ACK range', 'FENCED')
                    if not contract.checkpoint_ranges_contain(original['rows'], block['rows']):
                        _fail('old unprocessed rows exceed their original ACK range', 'FENCED')
    finite_results = finite.prove(participating_partitions=frozenset(by_partition), final=cut.final)
    for key, end_output in finite_logical.items():
        result, spec = finite_results[key], specs[key[0]]
        counts = tuple(result.target_rows.values())
        if result.verified_frames is not None and result.verified_frames < result.total_frames:
            # Unused tails were not decoded as consumed rows. The successful
            # original producer's authenticated frame count still proves its
            # logical output cardinality; broadcast writes one frame per target.
            from .streams import exchange_stream_targets
            targets = len(exchange_stream_targets(spec, key[1]))
            if spec.routing == 'broadcast' and result.total_frames % targets:
                _fail('finite producer count is not a complete original broadcast')
            logical_rows = result.total_frames // targets if spec.routing == 'broadcast' else result.total_frames
        else:
            logical_rows = (counts[0] if counts else 0) if spec.routing == 'broadcast' else sum(counts)
        if end_output != logical_rows:
            _fail('logical output differs from actual finite manifest rows')
    # An absent phase has made no consumer progress. Its exact still-leased
    # durable sends remain in the sender's authenticated saved frontier. Count
    # that custody only for conservation; never create a consumer prefix.
    for stream, block in parked:
        from .boundary_prefix import covered_by_prefix
        stream_id = contract.checkpoint_stream_id(stream)
        if not covered_by_prefix(block, consumer_prefixes.get(stream_id)):
            members = consumed.setdefault(stream_id, {})
            previous = members.get(block['delivery_id'])
            if previous is not None:
                if not contract.checkpoint_block_matches(previous, block):
                    _fail('parked custody changes an original consumed block')
                # Sender custody is a recovery copy, not another consumption.
                # The parked consumer may already have processed some rows.
                members[block['delivery_id']] = dict(block, rows=contract.merge_checkpoint_ranges(
                    list(previous['rows']) + list(block['rows'])))
            else:
                _merge(members, block)
    prove_stream_ranges(produced, consumed, producer_prefixes, consumer_prefixes)
    next_prefixes = {work_id: next_boundary_prefix(value, bounds=bounds) for work_id, value in parsed.items()}
    next_inputs = {contract.checkpoint_stream_id(item['stream']): item for value in next_prefixes.values()
                   for item in value['inputs']}
    # Keep only the already described, still-uncompacted block identities for
    # the next live proof. These are not durable history and own no body.
    open_blocks = {}
    for stream in set(produced) | set(consumed):
        candidates = {**produced.get(stream, {}), **consumed.get(stream, {})}
        through = next_inputs.get(stream, {}).get('through_route', 0)
        values = {key: contract.decode_checkpoint_block({**thaw_json(block), 'rows': [[0, block['row_count']]]}, bounds=bounds)
                  for key, block in candidates.items() if block['last_route_sequence'] >= through}
        if values:
            open_blocks[stream] = MappingProxyType(values)
    return BoundaryProof(cut.cut_id, physical.plan_id,
        MappingProxyType({work_id: captured[work_id]['boundary_digest'] for work_id in sorted(boundaries)}),
        graph.action_id, cut.sequence,
        MappingProxyType(next_prefixes), MappingProxyType(completed_digests), MappingProxyType(open_blocks))
