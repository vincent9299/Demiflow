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
from ..contracts.dataflow import ArtifactRef, CutRequest, DataflowGraph, PhysicalDataflow, RecoveryImage, WorkerEvent, thaw_json
from ..contracts.dataflow_codec import artifact_reference_from_fields, compute_whole_work_id
from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE, iter_record_frames


@dataclass(frozen=True)
class BoundaryProof:
    cut_id: str
    plan_id: str
    boundary_digests: Mapping


def _fail(message, code='CORRUPT_ARTIFACT'):
    raise DataflowError(code, 'Local boundary proof: ' + message)


def _logical(boundary):
    outputs = []
    for value in boundary['outputs']:
        item = thaw_json(value)
        item.pop('data_ref')
        item['blocks'] = [dict(stream=block['stream'], block=block['block']) for block in item['blocks']]
        outputs.append(item)
    return dict(work_id=boundary['work_id'], outputs=outputs)


def _merge(blocks, block):
    previous = blocks.get(block['delivery_id'])
    if previous is not None:
        if not contract.checkpoint_block_matches(previous, block):
            _fail('one original delivery has conflicting block coordinates')
        if contract.checkpoint_ranges_intersect(previous['rows'], block['rows']):
            _fail('same original block rows are claimed twice')
        block = {**block, 'rows': contract.merge_checkpoint_ranges(list(previous['rows']) + list(block['rows']))}
    blocks[block['delivery_id']] = block


def _covered(actual, expected):
    return (actual is not None and contract.checkpoint_block_matches(actual, expected)
            and contract.checkpoint_ranges_contain(actual['rows'], expected['rows']))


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
                           delivery_evidence, terminal_evidence):
    """Prove the complete candidate, then return a process-local result.

    ``delivery_evidence[work_id]`` is the original authenticated WorkerEvent,
    not a reconstructed endpoint projection. ``terminal_evidence`` is supplied
    by 13 after 12 verifies its original sink/work publication input; its keys
    are ``(work_id, output_id)`` and values ``(ArtifactRef, start, end)``.
    No caller-visible frontier is advanced on a partial or failed proof.

    This first path requires explicit original blocks. Compressed prefixes and
    replay gaps require their original confirmed-image/program proof and are
    explicitly refused until that consumer is connected, never guessed here.
    """
    return _prove_boundary_set(boundaries, cut=cut, physical=physical, graph=graph, store=store,
        bounds=bounds, delivery_evidence=delivery_evidence, terminal_evidence=terminal_evidence)


def prove_confirmed_local_boundaries(boundaries, *, image, physical, graph, store, bounds,
                                    boundary_digests, terminal_evidence):
    """Recheck an original ACK image without inventing retired Worker events.

    13 must first verify the original ACK/carrier, typed closure and individual
    kernel-member bytes, and recompute ``boundary_digests`` from those bytes.
    Here the exact contributed boundary artifacts are read back and the same
    cross-edge/material proof runs again. This path currently requires a full,
    nonfinal all-v5 candidate; inherited v4 completions need their original
    precise delivery-chain projection before they can join this proof.
    """
    if (type(image) is not RecoveryImage or image.schema != 'demiflow.dataflow_recovery_image.v5'
            or image.cut.final or image.completed_work or any(
                value.schema != 'demiflow.dataflow_cut_contribution.v5' or value.completion_ref is not None
                for value in image.contributions)):
        _fail('confirmed proof requires a nonfinal all-v5 original image', 'UNSUPPORTED_CAPABILITY')
    digests = contract.decode_checkpoint_boundary_digests(boundary_digests, bounds=bounds)
    contributions = {value.work_id: value for value in image.contributions}
    if (not isinstance(boundaries, Mapping) or set(boundaries) != set(contributions)
            or set(digests) != set(contributions)):
        _fail('confirmed boundary and original contribution membership differ', 'FENCED')
    for work_id, contribution in contributions.items():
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
        if original != contract.decode_local_boundary(boundaries[work_id], bounds=bounds):
            _fail('provided boundary differs from the original ACK contribution', 'FENCED')
    return _prove_boundary_set(boundaries, cut=image.cut, physical=physical, graph=graph, store=store,
        bounds=bounds, boundary_digests=digests, terminal_evidence=terminal_evidence)


def _prove_boundary_set(boundaries, *, cut, physical, graph, store, bounds, terminal_evidence,
                        delivery_evidence=None, boundary_digests=None):
    from ..contracts.checkpoint_control import decode_checkpoint_captured
    if type(cut) is not CutRequest or type(physical) is not PhysicalDataflow or type(graph) is not DataflowGraph:
        _fail('proof requires the original sealed plan, graph and cut', 'INVALID_CONTRACT')
    if (cut.work_specs is None or cut.plan_revision != physical.plan_revision
            or graph.dag_id != physical.dag_id):
        _fail('candidate differs from its original plan and work membership', 'FENCED')
    if (not isinstance(boundaries, Mapping) or set(boundaries) != set(cut.work_specs)
            or (boundary_digests is None and (not isinstance(delivery_evidence, Mapping)
                or set(delivery_evidence) != set(boundaries)))
            or not isinstance(terminal_evidence, Mapping)):
        _fail('candidate and authenticated capture membership differ', 'FENCED')
    if len(boundaries) > bounds.max_partitions:
        _fail('candidate exceeds the original partition bound', 'BUDGET_EXCEEDED')
    stages = {stage.stage_id: stage for stage in physical.stages}
    edges, specs = {edge.edge_id: edge for edge in graph.edges}, {spec.edge_id: spec for spec in physical.exchanges}
    splits, sources = {item.split_id: item for item in physical.splits}, {item.source_id: item for item in physical.sources}
    by_partition, parsed, captured = {}, {}, {}
    execution_identity = None
    for work_id, raw in boundaries.items():
        work = cut.work_specs[work_id]
        stage = stages.get(work.stage_id)
        if (stage is None or work.partition_id not in stage.partitions
                or work_id != compute_whole_work_id(graph.action_id, cut.plan_revision, work.stage_id, work.partition_id)):
            _fail('captured work differs from its sealed stage', 'FENCED')
        if work.partition_id in by_partition:
            _fail('candidate repeats one original partition', 'FENCED')
        by_partition[work.partition_id] = work_id
        value = contract.decode_local_boundary(raw, bounds=bounds)
        if (value['work_id'] != work_id or value['cut_id'] != cut.cut_id
                or value['plan_revision'] != cut.plan_revision):
            _fail('boundary is not a member of this original cut', 'FENCED')
        if boundary_digests is not None:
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
        parsed[work_id], captured[work_id] = value, facts

    def edge_stream(stream, work, *, output=False, occurrence=None, port=None):
        spec, edge = specs.get(stream['edge_id']), edges.get(stream['edge_id'])
        if (spec is None or edge is None or stream['route_epoch'] != spec.route_epoch
                or stream['producer_partition'] not in spec.producer_partitions
                or stream['target_partition'] not in spec.consumer_partitions):
            _fail('stream differs from its sealed exchange membership', 'FENCED')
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
    produced, consumed, selected_terminal = {}, {}, set()
    for work_id, boundary in parsed.items():
        work, stage = cut.work_specs[work_id], stages[cut.work_specs[work_id].stage_id]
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
                edge_stream(stream, work, occurrence=port['occurrence_id'], port=port['input_port'])
                if coverage['through_route']:
                    _fail('compressed edge prefix requires original confirmed delivery-chain proof', 'UNSUPPORTED_CAPABILITY')
                blocks = consumed.setdefault(contract.checkpoint_stream_id(stream), {})
                for block in coverage['blocks']:
                    _merge(blocks, thaw_json(block))
            if 'materials' in item:
                materials.slices(item['materials'])
        for gap in boundary['gaps']:
            edge_stream(gap['stream'], work)
            if gap['downstream_boundary'] != captured[work_id]['boundary_digest']:
                _fail('gap targets another captured downstream boundary', 'FENCED')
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
                        and edge.output_port == output['output_port'] and edge.edge_id in specs]
            totals = {}
            for entry in output['blocks']:
                spec, edge = edge_stream(entry['stream'], work, output=True,
                    occurrence=output['occurrence_id'], port=output['output_port'])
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
                counts = [totals.get((edge.edge_id, target), 0) for target in spec.consumer_partitions]
                if (any(count != output['rows'] for count in counts) if spec.routing == 'broadcast'
                        else sum(counts) != output['rows']):
                    _fail('logical output omits or duplicates original routed members')
            terminal = output['occurrence_id'] in graph.terminals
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
    # Both directions are essential: a late consumer cannot capture input that
    # its producer has not captured, even when that input has reliable material.
    for stream_id in set(produced) | set(consumed):
        original, accounted = produced.get(stream_id, {}), consumed.get(stream_id, {})
        for key, block in original.items():
            if not _covered(accounted.get(key), block):
                _fail('producer has a missing downstream processed/pending/gap range')
        for key, block in accounted.items():
            if not _covered(original.get(key), block):
                _fail('consumer boundary is ahead of its original producer frontier')
    return BoundaryProof(cut.cut_id, physical.plan_id,
        MappingProxyType({work_id: captured[work_id]['boundary_digest'] for work_id in sorted(parsed)}))
