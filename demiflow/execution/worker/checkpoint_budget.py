"""Passive space for the original fixed capture and its one resident saver.

The proof covers closed source/scalar layouts and finite material handed to
a scalar suffix after its original producer has completed. Unknown algorithms
and source metadata need their original owners' format and output proofs.
No live reader, kernel, writer, or resource authority is constructed here.
"""
from dataclasses import dataclass, replace
from types import MappingProxyType

from demiflow.execution.operator_bindings.checkpoint import pending_image_capability, checkpoint_batch_rows

from demiflow.execution.contracts.record_codec import metadata_structure_bound as metadata_bytes
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document


@dataclass(frozen=True)
class CheckpointMemory:
    capture_bytes: int
    save_bytes: int

    @property
    def additional_bytes(self):
        return self.capture_bytes + self.save_bytes


@dataclass(frozen=True)
class CheckpointOutputBound:
    edge_id: str
    rows: int
    payload_bytes: int
    deliveries: int


@dataclass(frozen=True)
class CheckpointEntryBound:
    entry: tuple
    input_rows: int
    outputs: tuple[CheckpointOutputBound, ...]
    terminal_rows: int = 0
    terminal_payload_bytes: int = 0


@dataclass(frozen=True)
class CheckpointIngressBound:
    rows: int
    payload_bytes: int
    frame_bytes: int
    body_bytes: int
    descriptor_limit: int
    metadata_bytes: int


@dataclass(frozen=True)
class WorkCheckpointWindow:
    """Passive limits for one original work, not a mutable quota authority.

    Every output rows/payload/delivery value includes all actual targets:
    broadcast multiplies all three; forward has only its original paired
    target. descriptor_limit covers both original input and output block tables.
    Source entries consume admission_units but never invent an input block.

    Ingress is separate from business admission. It includes delivered inputs
    awaiting their callback and the previous ACK's still-unconsumed gaps. An
    ACK never resets ingress or releases physical bodies. Natural callback
    return only retires an execution permit; unused output reservations may
    retire only after the complete result stream and owned children finish.
    """
    stage_id: str
    admission_units: int
    entries: object
    descriptor_limit: int
    metadata_bytes: int
    ingress: object
    capture_limits: object = None


_SCALAR_KINDS = frozenset({'union', 'MapOp', 'BoundMapOp', 'FlatMapOp', 'FilterOp', 'LimitOp', 'SelectColumnsOp',
                         'DropColumnsOp', 'RenameColumnsOp', 'RandomSampleOp'})


def _block_description(*, output, spec, partition, index=0):
    maximum = 2**63 - 1
    block = dict(delivery_id=f'{index:064x}', block_id='f' * 64,
        first_route_sequence=maximum, last_route_sequence=maximum,
        row_count=maximum, rows=[[maximum - 1, maximum]])
    if not output:
        return block
    return dict(stream=dict(kind='edge', edge_id=spec.edge_id,
        producer_partition=partition, target_partition=max(spec.consumer_partitions, key=len),
        route_epoch=maximum), block=block)


def _closed_record_metadata(*, policy, block_partition=False, material_refs=0):
    """Original source/scalar metadata maxima shared by format proofs."""
    from demiflow.execution.contracts.record_schema import SCHEMA_MEDIA_TYPE
    maximum = 2**63 - 1
    ref = dict(store_id=policy.store_id, key='f' * 64, digest='f' * 64,
               size_bytes=maximum, media_type=SCHEMA_MEDIA_TYPE)
    meta = dict(v=3, sp={'index': maximum,
        'dataflow_task': {'group': 'f' * 128, 'ordinal': maximum}},
        eb=maximum, p=None, r=None, s=ref)
    from demiflow.execution.contracts.dataflow import MAX_RECORD_MATERIAL_REFS
    if type(material_refs) is not int or not 0 <= material_refs <= MAX_RECORD_MATERIAL_REFS:
        raise RecoveryContractError('Source material sidecar lacks its original closed bound')
    from demiflow.execution.sources.chunk_metadata import _maximum_ref
    materials = [_maximum_ref(material=True) for _ in range(material_refs)]
    if materials:
        meta.update(v=4, mr=materials)
    partition = (dict(occurrence_id='f' * 64, index=maximum - 1, count=maximum)
                 if block_partition else None)
    if partition is not None:
        meta['bp'] = partition
    return meta


def _closed_row_sizes(*, bounds, policy, block_partition=False, finite_target=None, material_refs=0):
    """Proved inline source/scalar adapters preserve this closed metadata.

    The scope excludes native Arrow sources; the admitted single-block
    repartition sidecar is explicit. Ordinary Record construction detaches
    NumPy parents via freeze_array.
    Schema refs are original RecordSchemas objects in the declared run store.
    """
    from demiflow.execution.contracts.record_codec import (
        frame_storage_bound, frozen_payload_memory_bound,
    )
    from demiflow.execution.contracts.buffer_layout import frozen_row_layout_bound
    maximum = 2**63 - 1
    meta = _closed_record_metadata(policy=policy, block_partition=block_partition, material_refs=material_refs)
    ref, partition, materials = meta['s'], meta.get('bp'), meta.get('mr', [])
    metadata = len(document(meta, bounds.max_control_bytes))
    outer_value = dict(record_id='f' * 64, sequence=maximum)
    if finite_target is not None:
        outer_value['target'] = finite_target
    outer = len(document(outer_value, bounds.max_control_bytes))
    frame = frame_storage_bound(1, bounds.max_row_bytes, bounds=bounds,
        metadata_bytes=metadata, outer_metadata_bytes=outer)
    native, tree = frozen_payload_memory_bound(bounds.max_row_bytes)
    layout_bound = frozen_row_layout_bound(bounds.max_row_bytes,
        record_metadata=dict(record_id='f' * 64, source_position=meta['sp'],
            sequence=maximum, encoded_bytes=maximum, schema_ref=ref,
            block_partition=partition, material_refs=materials),
        backing_bytes=bounds.max_row_bytes, bounds=bounds)
    layout, layout_tree = layout_bound.encoded_bytes, layout_bound.metadata_bytes
    body = max(native + metadata_bytes(meta) + 256,
               frame + 256,
               layout_bound.backing_bytes + 3 * layout + layout_tree + 256)
    codec = max(native + tree + metadata_bytes(meta) + 2 * (bounds.max_row_bytes + metadata) + 512,
                3 * frame + native + 4096,
                3 * layout_tree + 1024 + bounds.max_row_bytes)
    return frame, body, codec, layout_bound


def closed_record_sizes(*, bounds, policy, block_partition=False, finite_target=None, material_refs=0):
    """Public closed-format proof; this query neither opens IO nor grants memory."""
    return _closed_row_sizes(bounds=bounds, policy=policy, block_partition=block_partition,
                             finite_target=finite_target, material_refs=material_refs)


def checkpoint_output_bundle_memory(graph, *, exchanges, sources, splits, policy, bounds,
                                    rows, payload_bytes):
    """Retain a bounded expansion using its cumulative original payload limit.

    Every Record/provenance/layout shell is counted separately. Only the typed
    payload is pooled; native source parents keep their full per-row charge.
    This is capacity for a physical output buffer, never a capture trigger.
    """
    from ..contracts.buffer_layout import frozen_row_layout_bound
    from ..contracts.record_codec import frozen_payload_memory_bound, frame_storage_bound
    from ..sources.chunk_metadata import source_chunk_metadata_bounds, source_record_memory_bound
    row = checkpoint_row_format_bound(graph, exchanges=exchanges, sources=sources,
        splits=splits, policy=policy, bounds=bounds)
    if row is None:
        return None
    native = _native_source_formats(graph, sources=sources, splits=splits, bounds=bounds)
    if native:
        return rows * row[1]  # Logical payload cannot discount any native parent.
    options = _row_shape_options(graph, exchanges)
    meta = _closed_record_metadata(policy=policy, block_partition=options['block_partition'],
                                  material_refs=options['material_refs'])
    # IteratorReader uses the same bounded scalar Record construction as
    # ItemsReader. Its attempt-only replay policy is independent of that
    # layout proof and still forbids restoring a nonfinal cursor.
    snapshots = {source.source_id: source for source in sources}
    source_bytes = max((source_chunk_metadata_bounds(snapshots[split.source_id], split, bounds=bounds)[1]
                        for split in splits), default=0)
    source_memory = max((source_record_memory_bound(snapshots[split.source_id], split, bounds=bounds)
                         for split in splits), default=0)
    decoded, _ = frozen_payload_memory_bound(payload_bytes, record_count=rows)
    maximum = 2**63 - 1
    layout = frozen_row_layout_bound(payload_bytes, record_count=rows,
        record_metadata=dict(record_id='f' * 64, source_position=meta['sp'], sequence=maximum,
            encoded_bytes=maximum, schema_ref=meta['s'], block_partition=meta.get('bp'),
            material_refs=meta.get('mr', [])), backing_bytes=payload_bytes, bounds=bounds)
    metadata_wire = min(bounds.max_control_bytes, source_bytes + len(document(meta, bounds.max_control_bytes)))
    outer = dict(record_id='f' * 64, sequence=maximum)
    if options['finite_target'] is not None:
        outer['target'] = options['finite_target']
    frames = frame_storage_bound(rows, payload_bytes, bounds=bounds,
        metadata_bytes=metadata_wire, outer_metadata_bytes=len(document(outer, bounds.max_control_bytes)))
    # Sum the ordinary/encoded/native-layout envelopes: a buffer can contain
    # all three representations concurrently. No alias sharing is assumed.
    return (decoded + frames + layout.backing_bytes + 3 * layout.encoded_bytes + layout.metadata_bytes
        + rows * (1024 + metadata_bytes(meta) + source_memory + 3 * source_bytes))


def checkpoint_output_frame_bytes(*, row_frame_bytes, rows, payload_bytes, bounds):
    """Project the original frame proof onto a cumulative typed-payload cap.

    All closed source/scalar frame proofs use frame_storage_bound's same
    two-byte escape slope. A saturated per-line ceiling cannot be discounted.
    Provenance/refs/framing remain charged separately for every actual row.
    """
    from ..contracts.record_codec import line_limit
    if row_frame_bytes >= line_limit(bounds):
        return rows * row_frame_bytes
    return rows * (row_frame_bytes - 2 * bounds.max_row_bytes) + 2 * min(
        payload_bytes, rows * bounds.max_row_bytes)


def _native_source_formats(graph, *, sources, splits, bounds):
    """Ask the source owner about every original non-inline source split."""
    from demiflow.execution.sources.chunk_metadata import (
        source_native_layout_bound, source_chunk_metadata_bounds,
        source_control_memory_bound, source_scalar_file_layout,
    )
    snapshots = {source.source_id: source for source in sources}
    if len(snapshots) != len(sources):
        return None
    facts = {}
    for node in graph.nodes:
        if node.kind != 'source' or node.kernel.kind in {'range', 'items', 'materialized', 'iterable'}:
            continue
        source = snapshots.get(node.occurrence_id)
        members = [split for split in splits if split.source_id == node.occurrence_id]
        if source is None or not members:
            return None
        for split in members:
            if source_scalar_file_layout(source, split, bounds=bounds):
                continue  # Original scalar Record proof below includes provenance.
            layout = source_native_layout_bound(source, split, bounds=bounds)
            metadata = source_chunk_metadata_bounds(source, split, bounds=bounds)
            control = source_control_memory_bound(source, split, bounds=bounds)
            if layout is None or metadata is None or control is None or split.split_id in facts:
                return None
            facts[split.split_id] = (layout, metadata, control)
    return facts


def source_frame_storage_bound(*, source_record_metadata_bytes, bounds):
    """Complete source F0; the metadata limit is an explicit sealed fact."""
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    if type(source_record_metadata_bytes) is not int or not 0 <= source_record_metadata_bytes <= bounds.max_control_bytes:
        raise DataflowError('INVALID_CONTRACT', 'Source F0 requires its explicit sealed metadata bound')
    from demiflow.execution.contracts.record_codec import frame_storage_bound, _json_shape
    outer = _json_shape(dict(record_id='f' * 64, sequence=2**63 - 1), bounds.max_control_bytes)[0]
    return frame_storage_bound(1, bounds.max_row_bytes, bounds=bounds,
        metadata_bytes=source_record_metadata_bytes, outer_metadata_bytes=outer)


def checkpoint_closed_payload_bound(graph, *, sources, bounds, allow_rename=True):
    """Compose inline source facts through scalar adapters of bounded growth.

    Unknown source or output grammars retain their full nominal row limit.
    The returned bound describes this sealed graph, never sampled data and
    never a change to execution Bounds. All covered rows use scalar frames.
    """
    from ..sources.chunk_metadata import source_inline_payload_bound
    from ..kernels.operator_image_budget import operator_payload_growth
    source_ids = {node.occurrence_id for node in graph.nodes if node.kind == 'source'}
    if not source_ids or {source.source_id for source in sources} != source_ids:
        return None
    sizes = [source_inline_payload_bound(source, bounds=bounds) for source in sources]
    if None in sizes:
        return None
    # One graph-wide maximum must cover all intermediate rows, including
    # separate branches. Sum positive growth without assuming execution order.
    size = max(sizes)
    for node in graph.nodes:
        if node.kind not in ('source', 'terminal'):
            extra = operator_payload_growth(node.kernel, allow_rename=allow_rename)
            if extra is None:
                return None
            size += extra
    return size if size <= bounds.max_row_bytes else None


def checkpoint_row_format_bound(graph, *, exchanges, sources, splits, policy, bounds,
                                source_record_metadata_bytes=None):
    """Compose one complete source/scalar row's capture and reliable formats.

    Return frame bytes, retained body bytes, codec workspace and native layout
    ceilings, or None when the original sealed source has no closed proof.
    Each selected native row conservatively owns its complete parent and
    layout. Current reader/decoder state coexists with saved and restored
    frames; logical row bytes never stand in for the parent allocation.
    This passive query opens no source and grants no material capacity.
    """
    from demiflow.execution.contracts.buffer_layout import FrozenRowLayoutBound
    from demiflow.execution.contracts.record_codec import (
        frame_storage_bound, json_metadata_memory_bound, frozen_payload_memory_bound,
    )
    facts = _native_source_formats(graph, sources=sources, splits=splits, bounds=bounds)
    if facts is None:
        return None
    options = _row_shape_options(graph, exchanges)
    frame, body, codec, layout = _closed_row_sizes(bounds=bounds, policy=policy, **options)
    # Inline sources also retain their complete provenance, even though they
    # have no native parent layout. The smaller scalar metadata is not F0.
    from demiflow.execution.sources.chunk_metadata import source_chunk_metadata_bounds, source_record_memory_bound
    source_map = {source.source_id: source for source in sources}
    metadata_bounds = [source_chunk_metadata_bounds(source_map[split.source_id], split, bounds=bounds)
                       for split in splits if split.source_id in source_map]
    if (any(split.source_id not in source_map for split in splits)
            or any(value is None for value in metadata_bounds)):
        return None
    required_metadata = max((value[1] for value in metadata_bounds), default=0)
    if source_record_metadata_bytes is None:
        source_record_metadata_bytes = required_metadata
    if (type(source_record_metadata_bytes) is not int
            or not required_metadata <= source_record_metadata_bytes <= bounds.max_control_bytes):
        return None
    source_frame = source_frame_storage_bound(
        source_record_metadata_bytes=source_record_metadata_bytes, bounds=bounds)
    source_memory = (max((source_record_memory_bound(source_map[split.source_id], split, bounds=bounds)
                          for split in splits), default=0)
                     if source_record_metadata_bytes == required_metadata
                     else json_metadata_memory_bound(source_record_metadata_bytes))
    # The original source provenance survives write receipt projection. Its
    # complete grammar must coexist with appended sidecars, not merely be the
    # larger of two separately sized Records. Existing materialized readers
    # already allow all legal sidecars; the codec's original limit still caps
    # the combined metadata.
    from ..outputs.write_batches import write_batch_checkpoint_capability
    additions = sum((write_batch_checkpoint_capability(node.kernel) or {}).get('material_refs', 0)
                    for node in graph.nodes)
    if additions:
        from ..sources.chunk_metadata import _maximum_ref
        from ..contracts.dataflow import MAX_RECORD_MATERIAL_REFS
        extra = len(document(dict(mr=[_maximum_ref(material=True)
            for _ in range(min(additions, MAX_RECORD_MATERIAL_REFS))]), bounds.max_control_bytes))
        source_frame = source_frame_storage_bound(source_record_metadata_bytes=min(
            bounds.max_control_bytes, source_record_metadata_bytes + extra), bounds=bounds)
        source_memory += json_metadata_memory_bound(extra)
    decoded, tree = frozen_payload_memory_bound(bounds.max_row_bytes)
    frame = max(frame, source_frame)
    body = max(body, decoded + source_memory + 256, source_frame + 256)
    codec = max(codec, 3 * source_frame + decoded + tree + source_memory + 4096)
    scalar = _closed_record_metadata(policy=policy, block_partition=options['block_partition'],
                                    material_refs=options['material_refs'])
    scalar_bytes = len(document(scalar, bounds.max_control_bytes))
    outer = dict(record_id='f' * 64, sequence=2**63 - 1)
    if options['finite_target'] is not None:
        outer['target'] = options['finite_target']
    outer_bytes = len(document(outer, bounds.max_control_bytes))
    for native, (_, source_metadata), _ in facts.values():
        # Source provenance survives scalar adapters; their added task/block
        # sidecars coexist. The original codec enforces the control ceiling.
        metadata_wire = min(bounds.max_control_bytes, source_metadata + scalar_bytes)
        metadata_memory = json_metadata_memory_bound(metadata_wire)
        source_frame = frame_storage_bound(1, bounds.max_row_bytes, bounds=bounds,
            metadata_bytes=metadata_wire, outer_metadata_bytes=outer_bytes)
        source_layout = FrozenRowLayoutBound(
            min(bounds.max_control_bytes, native.encoded_bytes + metadata_wire),
            native.metadata_bytes + metadata_memory, native.backing_bytes)
        frame = max(frame, source_frame)
        body = max(body, decoded + metadata_memory + 256,
            native.backing_bytes + source_layout.metadata_bytes + 3 * source_layout.encoded_bytes + 512)
        # Original current reader and one decoder/layout construction may
        # overlap the capture's held parents. A reliable frame additionally
        # owns the typed decoded row and its encoding tree until save returns.
        codec = max(codec, 2 * (native.backing_bytes + native.metadata_bytes)
            + 3 * metadata_memory + decoded + tree + 3 * source_frame + 1024)
        layout = FrozenRowLayoutBound(max(layout.encoded_bytes, source_layout.encoded_bytes),
            max(layout.metadata_bytes, source_layout.metadata_bytes),
            max(layout.backing_bytes, source_layout.backing_bytes))
    if max(frame, body, codec, layout.encoded_bytes, layout.metadata_bytes, layout.backing_bytes) >= 2**63:
        return None
    return frame, body, codec, layout


def _capture_stage_ids(graph, stages, exchanges):
    """Static local-capable suffix; this does not certify a live finite seal.

    A finite producer and its ancestors keep ordinary whole-work/spool
    execution. Only their already sealed material may feed a local capture.
    The Driver must separately prove those prefix completions and seals before
    it enables this suffix's original checkpoint window.
    """
    owners = {occ: stage.stage_id for stage in stages for occ in stage.occurrences}
    specs = {spec.edge_id: spec for spec in exchanges}
    prefix = {owners[node.occurrence_id] for node in graph.nodes
              if node.kind not in {'source', 'terminal'}
              and any(port.requirement != 'incremental' for port in node.kernel.inputs)}
    cross = [edge for edge in graph.edges if owners[edge.producer] != owners[edge.consumer]]
    if any(edge.edge_id not in specs for edge in cross):
        return None
    prefix.update(owners[edge.producer] for edge in cross
                  if specs[edge.edge_id].mode == 'finite_sealed')
    while True:
        enlarged = prefix | {owners[edge.producer] for edge in cross
                             if owners[edge.consumer] in prefix}
        if enlarged == prefix:
            break
        prefix = enlarged
    suffix = {stage.stage_id for stage in stages} - prefix
    if (not suffix or any(owners[node.occurrence_id] not in suffix
                          for node in graph.nodes if node.kind == 'terminal')):
        return None
    if any(owners[edge.producer] in prefix and owners[edge.consumer] in suffix
           and specs[edge.edge_id].mode != 'finite_sealed' for edge in cross):
        return None
    if prefix:
        # Current finite candidates require every active suffix peer to be
        # resident. Memory links already require one simultaneous cohort in
        # the original solver; durable phase transitions need their own gap
        # receiver proof before they can share this local window.
        links = [(owners[edge.producer], owners[edge.consumer], specs[edge.edge_id].mode)
                 for edge in cross if owners[edge.producer] in suffix and owners[edge.consumer] in suffix]
        if any(mode != 'memory_incremental' for _, _, mode in links):
            return None
        reached = {next(iter(suffix))}
        while True:
            enlarged = reached | {left for left, right, _ in links if right in reached}
            enlarged |= {right for left, right, _ in links if left in reached}
            if enlarged == reached:
                break
            reached = enlarged
        if reached != suffix:
            return None
    return frozenset(suffix)


def _row_shape_options(graph, exchanges):
    """Metadata preserved by the admitted source/scalar/material paths."""
    from ..outputs.write_batches import write_batch_checkpoint_capability
    # A write preserves the incoming sidecars and can append its one receipt
    # material. Chained writes therefore add to the original input bound.
    write_refs = sum((write_batch_checkpoint_capability(node.kernel) or {}).get('material_refs', 0)
                     for node in graph.nodes)
    from ..contracts.dataflow import MAX_RECORD_MATERIAL_REFS
    return dict(block_partition=any(node.kernel.kind in ('RepartitionOp', 'RandomShuffleOp', 'RandomizeBlockOrderOp')
                                   for node in graph.nodes),
        material_refs=min(MAX_RECORD_MATERIAL_REFS, write_refs + max((node.kernel.configuration.get('record_material_refs_max', 0)
            if node.kind == 'source' else (pending_image_capability(node.kernel) or {}).get('material_refs', 0)
            for node in graph.nodes), default=0)),
        finite_target=max((part for spec in exchanges if spec.mode == 'finite_sealed'
                           for part in spec.consumer_partitions), key=len, default=None))


def checkpoint_capture_cohort(graph, physical, active_partitions):
    """Freeze original phase membership, independently of capture resources.

    03 supplies the original sealed phase partitions, including logical members
    served in finite waves. This descriptor does not claim simultaneous worker
    residency or grant snapshot capability, memory, storage, or source credit.
    Those obligations stay with the actual registered work and its own owners.
    """
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    members = tuple(active_partitions)
    known = {partition for stage in physical.stages for partition in stage.partitions}
    if (len(members) > physical.bounds.max_partitions
            or any(type(partition) is not str or partition not in known for partition in members)
            or len(set(members)) != len(members)):
        raise DataflowError('INVALID_CONTRACT', 'Capture cohort contains unsealed, duplicate or excess partitions')
    return tuple(sorted(members))


def _chunk_policies(graph, stages, exchanges, splits, *, bounds, chunk_policy, chunk_policies):
    """Normalize candidate domains against the complete original graph.

    This checks structural applicability only; the compiler still proves the
    domain identity and replay independence before sealing the candidate.
    """
    from collections.abc import Mapping
    from demiflow.execution.contracts.dataflow import ChunkPolicy
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    if chunk_policy is not None and chunk_policies is not None:
        raise DataflowError('INVALID_CONTRACT', 'Supply either chunk_policy or chunk_policies')
    if chunk_policy is not None:
        if type(chunk_policy) is not ChunkPolicy:
            return None
        chunk_policies = {chunk_policy.domain_id: chunk_policy}
    if chunk_policies is None:
        return {}
    if not isinstance(chunk_policies, Mapping) or len(chunk_policies) > bounds.max_nodes:
        return None
    nodes = {node.occurrence_id for node in graph.nodes}
    owners, split_owners = {}, {}
    result = {}
    for domain, candidate in chunk_policies.items():
        if (type(candidate) is not ChunkPolicy or domain != candidate.domain_id
                or not set(candidate.occurrences) <= nodes
                or candidate.max_rows > bounds.max_pending_events):
            return None
        for occurrence in candidate.occurrences:
            if occurrence in owners:
                return None
            owners[occurrence] = domain
        selected = tuple(split.split_id for split in splits if split.source_id in candidate.occurrences)
        if not selected or selected != candidate.source_split_ids:
            return None
        for split in selected:
            if split in split_owners:
                return None
            split_owners[split] = domain
        result[domain] = candidate
    for stage in stages:
        memberships = {owners.get(occurrence) for occurrence in stage.occurrences}
        if len(memberships) != 1:
            return None
    specs = {spec.edge_id: spec for spec in exchanges}
    for edge in graph.edges:
        producer, consumer = owners.get(edge.producer), owners.get(edge.consumer)
        if producer != consumer:
            return None  # No independent replay proof for a crossing domain.
        spec = specs.get(edge.edge_id)
        if spec is not None and producer is not None:
            if (spec.mode != result[producer].handoff_mode
                    or spec.chunk_domain_id not in (None, producer)):
                return None
        elif spec is not None and spec.chunk_domain_id is not None:
            return None
    return result


def _chunk_stage_admission_units(graph, stages, chunk_policy, bounds):
    """Propagate complete worst-case input cardinality through a linear domain.

    max_rows counts source rows. An expanding upstream kernel increases the
    later stage's required units; giving every stage max_rows would understate
    an indivisible chunk. This pure count does not prove replay independence.
    """
    from demiflow.execution.kernels.dataflow import invocation_output_bound
    from demiflow.execution.kernels.operator import pure_fixed_batch_image
    nodes = {node.occurrence_id: node for node in graph.nodes
             if node.occurrence_id in chunk_policy.occurrences}
    owners = {occ: stage.stage_id for stage in stages for occ in stage.occurrences}
    sources = [node for node in nodes.values() if node.kind == 'source']
    if len(sources) != 1 or not set(nodes) <= owners.keys():
        return None
    incoming, outgoing = {}, {}
    for edge in graph.edges:
        if edge.producer not in nodes and edge.consumer not in nodes:
            continue
        if edge.producer not in nodes or edge.consumer not in nodes:
            return None
        if edge.consumer in incoming or edge.producer in outgoing:
            return None
        incoming[edge.consumer], outgoing[edge.producer] = edge, edge
    node, rows, visited, stages_seen, units = sources[0], chunk_policy.max_rows, set(), [], {}
    while True:
        if node.occurrence_id in visited:
            return None
        visited.add(node.occurrence_id)
        owner = owners[node.occurrence_id]
        if not stages_seen or stages_seen[-1] != owner:
            if owner in stages_seen:
                return None
            stages_seen.append(owner)
            units[owner] = rows
        elif pure_fixed_batch_image(node.kernel):
            # The existing partial-batch EOI entry reserves its own complete
            # invocation. Count it beside the source/root entries, not instead.
            units[owner] += rows
        if node.kind == 'terminal':
            return units if len(visited) == len(nodes) and node.occurrence_id not in outgoing else None
        if node.kind != 'source':
            bound = invocation_output_bound(node.kernel, bounds=bounds,
                input_rows=node.kernel.configuration['batch_size'] if pure_fixed_batch_image(node.kernel) else 1)
            if bound is None:
                return None
            rows *= bound[0]
        if rows >= 2**63 or rows > bounds.max_pending_events:
            return None
        edge = outgoing.get(node.occurrence_id)
        if edge is None:
            return None
        node = nodes[edge.consumer]


def pending_capture_limits(graph, stages, bounds):
    """A sealed optional suballocation; actual fixed material must pass admission.

    It is carved out before the original physical residency solve, never from
    a live grant. All old static proofs remain unchanged without this fact.
    The byte ceilings do NOT promise every otherwise legal row can be captured.
    """
    if not any(pending_image_capability(node.kernel) is not None for node in graph.nodes):
        return None
    participants = sum(len(stage.partitions) for stage in stages)
    quota = min(bounds.max_state_bytes // max(1, 8 * participants),
                bounds.max_resident_bytes // max(1, 128 * participants),
                bounds.max_control_bytes // max(1, 8 * participants))
    if quota < 65536:
        return None
    return MappingProxyType(dict(image=quota, metadata=quota, forest=quota,
        ingress=quota, codec=16 * quota))


def materialized_source_counts(sources):
    """Exact extents already authenticated by the materialized source owner."""
    result = {}
    for source in sources:
        count = source.immutable_identity.get('row_count')
        if (source.kind in ('materialized', 'MaterializedSource') and source.finite
                and type(count) is int and 0 <= count < 2**63):
            result[source.source_id] = count
    return result


def _finite_entry_counts(graph, *, bounds, stages=(), structural=False, streaming_groups=False, source_counts=None,
                         fixed_predictions=False):
    """Upper entry counts from sealed source extents and whole-call bounds.

    This does not read a source or infer its width from a sample. Unknown
    extents/outputs keep the original window. An EOI invocation is counted
    separately; a partial batch still reserves its complete output vector.
    """
    from demiflow.execution.kernels.dataflow import invocation_output_bound
    nodes = {node.occurrence_id: node for node in graph.nodes}
    parents = {occ: [] for occ in nodes}
    for edge in graph.edges:
        parents[edge.consumer].append(edge.producer)
    outputs, inputs, visiting = {}, {}, set()
    partitions = {occ: len(stage.partitions) for stage in stages for occ in stage.occurrences}
    source_counts = {} if source_counts is None else source_counts
    def count(occ):
        if occ in outputs:
            return outputs[occ]
        if occ in visiting:
            return None
        visiting.add(occ)
        node = nodes[occ]
        if node.kind == 'source':
            cfg = node.kernel.configuration
            value = (cfg.get('rows') if node.kernel.kind == 'items'
                     else cfg.get('row_count', cfg.get('count')))
            if occ in source_counts:
                value = source_counts[occ]
            if type(value) is not int or not 0 <= value < 2**63:
                value = None
            inputs[occ] = value
        else:
            counts = [count(parent) for parent in parents[occ]]
            incoming = None if not counts or any(v is None for v in counts) else sum(counts)
            inputs[occ] = incoming
            bound = invocation_output_bound(node.kernel, bounds=bounds,
                input_rows=checkpoint_batch_rows(node.kernel) or 1)
            # One input can cause no more than one whole invocation, including
            # batch/timer flushes. Keeping the full vector is conservative for
            # partial batches and arbitrary bounded-many adapters alike.
            value = None if incoming is None or bound is None else incoming * bound[0]
            if fixed_predictions:
                config = node.kernel.configuration
                if (node.kernel.kind == 'union' or node.kernel.kind == 'prompt'
                        and config.get('predict_step') is not None):
                    # A prompt answered by a fitted model emits at most one row
                    # for each input row, answered or kept as an error; the step
                    # union concatenates those rows. Neither proof relies on a
                    # sampled callback.
                    value = incoming
            if streaming_groups:
                from ..kernels.operator_image_budget import streaming_group_state
                if streaming_group_state(node.kernel):
                    # Each nonempty emitted group removes its original members.
                    # Timer, pressure and EOF never duplicate those rows or emit
                    # empty groups. This is a whole-input bound, not a promise
                    # that one push emits only one group. Old cut queries opt out.
                    value = incoming
            if (structural and node.kernel.kind == 'RepartitionOp'
                    and node.kernel.configuration.get('num_blocks') == 1
                    and node.kernel.configuration.get('target_num_rows_per_block') is None
                    and partitions.get(occ) == 1):
                # The original one-block repartition changes placement and
                # row order, never row multiplicity. Its whole-call adapter
                # has no per-input yield bound, but its finite extent is the
                # complete original input. Historical proofs opt out.
                value = incoming
            if node.kernel.kind == 'LimitOp' and occ in partitions:
                # One whole work per logical partition owns this local Limit.
                # Chunk works may restart the operator, so their caller omits
                # this whole-stage proof. Neither case truncates real inputs.
                limit = node.kernel.configuration.get('limit')
                if type(limit) is int and 0 <= limit < 2**63:
                    extent = limit * partitions[occ]
                    value = extent if value is None else min(value, extent)
        visiting.remove(occ)
        outputs[occ] = value if value is None or value < 2**63 else None
        return outputs[occ]
    for occ in nodes:
        count(occ)
    return inputs, outputs


def checkpoint_work_windows(graph, stages, *, exchanges, splits, policy, bounds,
                            chunk_policy=None, chunk_policies=None, sources=()):
    """Derive the same hard window from sealed facts for planning and execution.

    Every row entry includes its complete bounded generator and fused output
    vector. A first yielded row is never a whole generator/batch proof.
    The original target checkpoint_rows selects a window; unlike the trigger,
    this returned limit must be enforced before the first callback. No live
    allocation, measured row, callback, journal, or store is consulted.

    A chunk candidate instead supplies its complete max_rows: every callback
    vector must fit in full or the query declines it. This is a passive query;
    the original production assignment/cut gates remain the admission authority.

    With finite material, the returned mapping omits ordinary prefix works.
    Its suffix still needs the Driver's actual completion/seal proof before
    execution enables these limits; this query never issues that permission.
    """
    from demiflow.execution.kernels.dataflow import invocation_output_bound
    from demiflow.execution.kernels.operator import pure_fixed_batch_image
    policies = _chunk_policies(graph, stages, exchanges, splits, bounds=bounds,
        chunk_policy=chunk_policy, chunk_policies=chunk_policies)
    if policies is None:
        return None
    if policies and (len(sources) != len(graph.sources)
            or {source.source_id for source in sources} != set(graph.sources)):
        return None
    if graph.jobs or len(stages) < 2:
        return None
    dynamic = pending_capture_limits(graph, stages, bounds)
    finite_counts, finite_outputs = _finite_entry_counts(graph, bounds=bounds,
        stages=() if policies else stages)
    native_sources = _native_source_formats(graph, sources=sources, splits=splits, bounds=bounds)
    if native_sources is None:
        return None
    nodes = {node.occurrence_id: node for node in graph.nodes}
    chunk_units, chunk_occurrences = {}, set()
    for candidate in policies.values():
        domain_units = _chunk_stage_admission_units(graph, stages, candidate, bounds)
        if domain_units is None or chunk_units.keys() & domain_units.keys():
            return None
        chunk_units.update(domain_units)
        chunk_occurrences.update(candidate.occurrences)
    owners = {occ: stage for stage in stages for occ in stage.occurrences}
    if set(owners) != set(nodes):
        return None
    for node in nodes.values():
        spec = node.kernel
        if node.kind == 'source':
            from demiflow.execution.contracts.dataflow import MAX_RECORD_MATERIAL_REFS
            material_bound = spec.configuration.get('record_material_refs_max')
            if spec.kind == 'materialized':
                if type(material_bound) is not int or material_bound not in (0, MAX_RECORD_MATERIAL_REFS):
                    return None
            elif spec.kind not in {'range', 'items'} and not any(
                    split.source_id == node.occurrence_id and split.split_id in native_sources for split in splits):
                return None
        elif node.kind == 'terminal':
            if spec.kind not in {'take', 'take_all', 'count', 'materialize', 'iter_rows', 'iter_batches', 'run'}:
                return None
        elif spec.kind == 'RepartitionOp':
            # Only the existing single-block, no-sort partition layout is
            # proved here; its finite algorithm runs before the local suffix.
            if (spec.state != 'none' or spec.effect != 'pure'
                    or spec.configuration.get('num_blocks') != 1
                    or spec.configuration.get('target_num_rows_per_block') is not None
                    or spec.configuration.get('keys') or spec.configuration.get('sort')
                    or spec.configuration.get('shuffle')):
                return None
        elif pending_image_capability(spec) is not None:
            if node.occurrence_id in chunk_occurrences:
                return None  # Pending independent calls do not prove chunk replay independence.
        elif (dynamic is not None and invocation_output_bound(spec, bounds=bounds) is not None
                and all(port.requirement == 'incremental' for port in spec.inputs)):
            # Quiescent remains mandatory for every unproved pending owner.
            # Capturing an attempt-only image does not authorize its recovery.
            pass
        elif (spec.kind not in _SCALAR_KINDS and not pure_fixed_batch_image(spec)
              or spec.state != 'none' or spec.effect != 'pure'
              or (spec.configuration.get('streaming_map')
                  and spec.configuration.get('row_result') != 'mapping')
              or spec.configuration.get('material_output')
              or spec.configuration.get('fixed_worker_min_bytes') is not None
              or spec.configuration.get('batch_size') not in (None, 1) and not pure_fixed_batch_image(spec)
              or any(port.requirement != 'incremental' for port in spec.inputs)):
            return None
    if any(split.split_id not in native_sources and any(
            type(v) is not int or not 0 <= v < 2**63 for v in split.locator.values()) for split in splits):
        return None
    ex = {item.edge_id: item for item in exchanges}
    cross = {edge.edge_id: edge for edge in graph.edges
             if owners[edge.producer].stage_id != owners[edge.consumer].stage_id}
    if any(key not in ex or ex[key].mode not in {'memory_incremental', 'durable_incremental', 'finite_sealed'} for key in cross):
        return None
    capture_stages = _capture_stage_ids(graph, stages, exchanges)
    if capture_stages is None:
        return None
    outgoing = {}
    for edge in graph.edges:
        outgoing.setdefault(edge.producer, []).append(edge)
    entries, units, descriptors = {}, {}, {}
    for stage in stages:
        if stage.stage_id not in capture_stages:
            continue
        roots = {(occ, None) for occ in stage.occurrences if nodes[occ].kind == 'source'}
        roots.update((edge.consumer, edge.input_port) for edge in cross.values()
                     if owners[edge.consumer].stage_id == stage.stage_id)
        # A final partial batch has its own actual EOI entry, including when
        # its normal rows arrived through a fused upstream kernel. This is the
        # same business port and original invocation, not a second executor.
        roots.update((occ, nodes[occ].kernel.inputs[0].name) for occ in stage.occurrences
                     if checkpoint_batch_rows(nodes[occ].kernel) is not None)
        values = {}
        for entry in sorted(roots, key=lambda value: (value[0], value[1] or '')):
            totals = {}
            terminal_rows = 0
            def visit(occ, active, multiplicity=1):
                nonlocal terminal_rows
                if occ in active:
                    raise ValueError('cycle in checkpoint entry graph')
                node = nodes[occ]
                if node.kind == 'terminal':
                    terminal_rows += multiplicity
                    return
                bound = ((1, bounds.max_row_bytes) if node.kind == 'source'
                         else invocation_output_bound(node.kernel, bounds=bounds,
                             input_rows=checkpoint_batch_rows(node.kernel) or 1))
                if bound is None:
                    raise ValueError('whole callback output has no passive bound')
                rows, payload = bound
                for edge in outgoing.get(occ, ()):
                    if edge.edge_id not in cross:
                        visit(edge.consumer, active | {occ}, multiplicity * rows)
                    else:
                        spec = ex[edge.edge_id]
                        targets = len(spec.consumer_partitions) if spec.routing == 'broadcast' else 1
                        old_rows, old_bytes = totals.get(edge.edge_id, (0, 0))
                        totals[edge.edge_id] = (old_rows + multiplicity * rows * targets,
                                               old_bytes + multiplicity * payload * targets)
            try:
                visit(entry[0], set())
            except ValueError:
                return None
            values[entry] = CheckpointEntryBound(entry, 1, tuple(
                CheckpointOutputBound(key, rows, payload, rows)
                for key, (rows, payload) in sorted(totals.items())),
                terminal_rows, terminal_rows * bounds.max_row_bytes)
        if not values:
            return None
        per_entry = max((int(entry[1] is not None) + sum(v.deliveries for v in value.outputs)
                         for entry, value in values.items()), default=0)
        deliveries = max(value.terminal_rows + sum(output.deliveries for output in value.outputs)
                         for value in values.values())
        # A real callback must finish its entire vector before the next safe
        # point. Connection credit admits material without processing it, but
        # the physical outbox retains both the preceding ACK's unconsumed gap
        # and this window until their last actual body owners exit. These are
        # the two concrete coexisting publication sets, not a generation
        # allowance replenished by ACK. Zero capacity means no optional proof.
        # A trigger fixes one prefix while its saver runs beside later work.
        # Keep the trigger separate from this enforced capacity: an admitted
        # suffix needs a second trigger-sized window. Original hard limits may
        # reduce that overlap; they never grow to satisfy this preference.
        # Partition owners divide the stage's original overlap window. Extra
        # logical partitions do not duplicate that window per physical Worker.
        requested = chunk_units.get(stage.stage_id, 2 * policy.checkpoint_rows // len(stage.partitions))
        size = min(requested,
            64 // max(1, deliveries),
            bounds.max_pending_events // max(1, 2 * deliveries),
            bounds.max_pending_events // max(1, per_entry))
        if stage.stage_id not in chunk_units:
            counts = [finite_counts.get(occ) for occ, _ in roots]
            if all(value is not None for value in counts):
                # Keep one real final-flush entry per batching root. This is
                # a scheduling window only; no business batch is shortened.
                finish_entries = sum(checkpoint_batch_rows(nodes[occ].kernel) is not None
                                     for occ, _ in roots)
                size = min(size, max(1, sum(counts) + finish_entries))
        if size < 1 or stage.stage_id in chunk_units and size != requested:
            return None  # A whole candidate chunk cannot be silently truncated.
        entries[stage.stage_id] = MappingProxyType(values)
        units[stage.stage_id], descriptors[stage.stage_id] = size, size * per_entry
    try:
        row_format = checkpoint_row_format_bound(graph, exchanges=exchanges, sources=sources,
            splits=splits, policy=policy, bounds=bounds)
        if row_format is None:
            return None
        frame, body, _, layout = row_format
    except (ValueError, OverflowError, RecoveryContractError):
        return None
    result = {}
    for stage in stages:
        if stage.stage_id not in capture_stages:
            continue
        incoming = {}
        for key, edge in cross.items():
            if owners[edge.consumer].stage_id != stage.stage_id:
                continue
            if ex[key].mode == 'finite_sealed':
                continue  # Original sealed reader holds refs, not queued transfers.
            producer = owners[edge.producer]
            count = max(sum(value.rows for value in entry.outputs if value.edge_id == key)
                        for entry in entries[producer.stage_id].values()) * units[producer.stage_id]
            # Current producer window and the preceding ACK's not-yet-consumed
            # original gap coexist. This is a hard aggregate ingress cap, not
            # an allowance refreshed on each ACK. Runtime must keep old use.
            from demiflow.execution.exchange.streams import exchange_stream_producers
            peers = 2 * max(len(exchange_stream_producers(ex[key], target))
                            for target in stage.partitions)
            count *= peers
            payload = max(sum(value.payload_bytes for value in entry.outputs if value.edge_id == key)
                          for entry in entries[producer.stage_id].values()) * units[producer.stage_id] * peers
            extent = finite_outputs.get(edge.producer)
            if extent is not None:
                # Old-gap and current-window rows belong to the SAME finite
                # source extent. Broadcast can send that extent to each target,
                # but no target can receive it twice as new logical deliveries.
                count = min(count, max(1, extent))
                payload = min(payload, count * bounds.max_row_bytes)
            descriptor = _block_description(output=False, spec=ex[key], partition=max(stage.partitions, key=len))
            from demiflow.execution.exchange.gap_capture import checkpoint_transfer_metadata_bound
            _, payload_metadata = checkpoint_transfer_metadata_bound(spec=ex[key], store_id=policy.store_id,
                layout_bytes=layout.encoded_bytes, layout_memory=layout.metadata_bytes)
            incoming[key] = CheckpointIngressBound(count, payload,
                count * max(frame, layout.encoded_bytes + layout.backing_bytes)
                    if ex[key].mode == 'memory_incremental' else count * frame,
                count * body, count, count * (metadata_bytes(descriptor) + payload_metadata))
        metadata = 0
        for key, edge in cross.items():
            if owners[edge.producer].stage_id == stage.stage_id:
                count = max(sum(value.deliveries for value in entry.outputs if value.edge_id == key)
                            for entry in entries[stage.stage_id].values()) * units[stage.stage_id]
                metadata += count * metadata_bytes(_block_description(output=True, spec=ex[key],
                    partition=max(stage.partitions, key=len)))
            if (owners[edge.consumer].stage_id == stage.stage_id
                    and ex[key].mode != 'finite_sealed'):
                metadata += units[stage.stage_id] * metadata_bytes(_block_description(output=False,
                    spec=ex[key], partition=max(stage.partitions, key=len)))
        if metadata > bounds.max_control_bytes or sum(v.descriptor_limit for v in incoming.values()) > bounds.max_pending_events:
            return None
        result[stage.stage_id] = WorkCheckpointWindow(stage.stage_id, units[stage.stage_id],
            entries[stage.stage_id], descriptors[stage.stage_id], metadata, MappingProxyType(incoming),
            None if stage.stage_id in chunk_units else dynamic)
        # Partial batch membership may retain original peer roots. A batch
        # larger than the proved upstream body window needs ordinary execution;
        # a receipt cannot free those roots or grant extra publication space.
        batches = [min(checkpoint_batch_rows(nodes[occ].kernel), finite_counts[occ])
                   if finite_counts.get(occ) is not None else checkpoint_batch_rows(nodes[occ].kernel)
                   for occ in stage.occurrences if checkpoint_batch_rows(nodes[occ].kernel) is not None]
        if batches and incoming and max(batches) > min(value.rows for value in incoming.values()):
            return None
    return MappingProxyType(result)


def checkpoint_kernel_image_bounds(graph, stage, *, exchanges, policy, bounds, stages=None, sources=(), splits=()):
    """Combine 10's original image format with the proved closed Record layout."""
    from demiflow.execution.kernels.operator import kernel_image_bound
    row_format = checkpoint_row_format_bound(graph, exchanges=exchanges, sources=sources,
        splits=splits, policy=policy, bounds=bounds)
    if row_format is None:
        raise RecoveryContractError('Original source has no closed checkpoint row format')
    frame, _, _, _ = row_format
    # state_codec's Record fragment and record_frames both escape the same
    # document once. The frame's named record_id/sequence envelope is larger
    # than the fragment's positional record tag/id/sequence envelope.
    nodes = {node.occurrence_id: node for node in graph.nodes}
    dynamic = pending_capture_limits(graph, stages or (stage,), bounds)
    if dynamic is not None:
        count = sum(nodes[occ].kind not in {'source', 'terminal'} for occ in stage.occurrences)
        return {occ: dynamic['image'] // max(1, count) for occ in stage.occurrences
                if nodes[occ].kind not in {'source', 'terminal'}}
    return {occ: kernel_image_bound(nodes[occ].kernel, bounds=bounds, buffered_record_bytes=frame)
            for occ in stage.occurrences if nodes[occ].kind not in {'source', 'terminal'}}


def checkpoint_kernel_capture_workspace(graph, stage, *, exchanges, policy, bounds, stages=None, sources=(), splits=()):
    """The largest sequential original image encoding, beside all retained images."""
    from demiflow.execution.kernels.operator import kernel_capture_workspace_bound
    dynamic = pending_capture_limits(graph, stages or (stage,), bounds)
    if dynamic is not None:
        return dynamic['codec']
    row_format = checkpoint_row_format_bound(graph, exchanges=exchanges, sources=sources,
        splits=splits, policy=policy, bounds=bounds)
    if row_format is None:
        raise RecoveryContractError('Original source has no closed checkpoint row format')
    frame, body, codec, _ = row_format
    nodes = {node.occurrence_id: node for node in graph.nodes}
    return max((kernel_capture_workspace_bound(nodes[occ].kernel, bounds=bounds,
        buffered_record_bytes=frame, buffered_record_memory_bytes=body + codec)
        for occ in stage.occurrences if nodes[occ].kind not in {'source', 'terminal'}), default=0)


def _frozen_size(value):
    # snapshot._freeze replaces maps with MappingProxyType and lists with
    # tuples. Count every immutable leaf occurrence, including repeated IDs:
    # aliasing can only reduce the actual original metadata_bytes charge.
    return metadata_bytes(value)


def _source_usage_proof(graph, stage, *, bounds):
    """The original single pending cut and its next reading grant, enforced by07."""
    from demiflow.execution.contracts.execution_shares import source_window_usage_bounds
    count = 2 if any(node.kind == 'source' and node.occurrence_id in stage.occurrences
                     for node in graph.nodes) else 0
    proof = source_window_usage_bounds(count, bounds=bounds)
    if proof is None:
        return None
    # Each immutable usage view has at most two grants. An earlier ACK can
    # retire live use while a later frozen cut still holds that same prefix;
    # the capture/live/event views are charged separately by the caller.
    # Include the original owner and two overlapping cut-map shells as well.
    maximum = 2**63 - 1
    control = dict(bounds=None, _admit=None, _current=str(maximum), _last=maximum,
        _uses={str(maximum - i): None for i in range(count)},
        _cuts={f'{i:064x}': None for i in range(2)},
        cut_credit={f'{i:064x}': None for i in range(2)})
    return dict(encoded_bytes=proof['encoded_bytes'],
                resident_bytes=proof['resident_bytes'] + metadata_bytes(control))


def _source_usage_template(graph, stage):
    maximum = 2**63 - 1
    if not any(node.kind == 'source' and node.occurrence_id in stage.occurrences for node in graph.nodes):
        return []
    return [dict(grant=dict(grant_id=str(maximum - i), rows=maximum, bytes=maximum),
                 consumed_rows=maximum, consumed_bytes=maximum) for i in (1, 0)]


def _fused_frontier_template(graph, stage, splits):
    maximum = 2**63 - 1
    return dict(schema='demiflow.worker-frontier.v7',
        source_window_usage=_source_usage_template(graph, stage), nodes=list(stage.occurrences),
        splits=[split.split_id for split in splits],
        inputs=[[edge.edge_id, stage.partitions[0]] for edge in graph.edges],
        finished_ports=[edge.edge_id for edge in graph.edges],
        closed_inputs=[edge.edge_id for edge in graph.edges],
        closed_outputs=[edge.edge_id for edge in graph.edges], durable_deliveries={}, emitted_eoi=[],
        metrics={node.occurrence_id: dict(rows_output=maximum) for node in graph.nodes},
        event_sequence=maximum, consumed_deliveries={}, memory_frontiers={}, transport_tails={}, finite_reads={})


def fused_state_storage_bound(graph, stage, *, bounds, splits):
    """Complete original packed-image/frontier sum for one fully fused work."""
    from demiflow.execution.kernels.operator import kernel_image_bound
    from demiflow.execution.contracts.state_codec import _HEADER_BYTES, _MAGIC
    if len(stage.partitions) != 1 or set(stage.occurrences) != {node.occurrence_id for node in graph.nodes}:
        return None
    if _source_usage_proof(graph, stage, bounds=bounds) is None:
        return None
    images = sum(kernel_image_bound(node.kernel, bounds=bounds) + _HEADER_BYTES + len(_MAGIC) + 3
                 for node in graph.nodes if node.kind not in {'source', 'terminal'})
    return images + len(document(_fused_frontier_template(graph, stage, splits), bounds.max_state_bytes))


@dataclass(frozen=True)
class WorkSnapshotBound:
    """Original writers' byte ceilings for one sealed whole-work capture.

    state_bytes includes kernel packs and the worker frontier; local_bytes is
    the saved LocalBoundary; channel_bytes counts this work's channel copies;
    gap_bytes counts newly saved memory bodies, not already durable material.
    memory reserves retained capture and saver beside original business use.
    """
    state_bytes: int
    local_bytes: int
    channel_bytes: int
    gap_bytes: int
    memory: CheckpointMemory
    local_memory: int = 0
    satisfaction_frontier_bytes: int | None = None
    satisfaction_frontier_nodes: int | None = None


def _base_work_snapshot_bounds(graph, stages, *, exchanges, splits, policy, bounds,
                         chunk_policy=None, chunk_policies=None, sources=()):
    """Compose original owner formats for the enforced scalar work windows.

    Unknown whole-call/image/material shapes return no proof. Every descriptor
    count comes from checkpoint_work_windows, never a live grant or credit.
    Completed finite prefix bodies remain under their original business owner;
    only the local-capable suffix creates these new immutable snapshots.
    The complete state sum is checked by 13 before P can be sealed.
    """
    from demiflow.execution.kernels.operator import kernel_image_bound
    from demiflow.execution.kernels.image_pack import _IMAGE_WORKSPACE
    from demiflow.execution.contracts.state_codec import _HEADER_BYTES, _MAGIC, _MAX_MEMBERS
    from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_SCHEMA_V2
    from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
    from demiflow.execution.exchange.dataflow_state import checkpoint_channel_template
    from demiflow.execution.exchange.gap_capture import checkpoint_gap_template
    from demiflow.execution.storage.block_capture import forest_seal_storage_bound
    windows = checkpoint_work_windows(graph, stages, exchanges=exchanges,
        splits=splits, policy=policy, bounds=bounds, chunk_policy=chunk_policy,
        chunk_policies=chunk_policies, sources=sources)
    if windows is None:
        return None
    nodes = {node.occurrence_id: node for node in graph.nodes}
    owners = {occ: stage.stage_id for stage in stages for occ in stage.occurrences}
    cross = {edge.edge_id: edge for edge in graph.edges if owners[edge.producer] != owners[edge.consumer]}
    specs = {spec.edge_id: spec for spec in exchanges}
    maximum = 2**63 - 1
    reference = dict(store_id=policy.store_id, key='f' * 64, digest='f' * 64,
        size_bytes=maximum, media_type='\U0010ffff' * 256)
    row_format = checkpoint_row_format_bound(graph, exchanges=exchanges, sources=sources,
        splits=splits, policy=policy, bounds=bounds)
    native_sources = _native_source_formats(graph, sources=sources, splits=splits, bounds=bounds)
    if row_format is None or native_sources is None:
        return None
    frame, _, codec, _ = row_format
    members = {}
    for stage in stages:
        if stage.stage_id not in windows:
            continue
        window = windows[stage.stage_id]
        for partition in stage.partitions:
            local_nodes = [nodes[occ] for occ in stage.occurrences]
            kernels = [node for node in local_nodes if node.kind not in {'source', 'terminal'}]
            state_ids = [node.occurrence_id for node in kernels]
            images = sum(checkpoint_kernel_image_bounds(graph, stage, exchanges=exchanges,
                policy=policy, bounds=bounds, stages=stages, sources=sources, splits=splits).values())
            packed = images + len(kernels) * (_HEADER_BYTES + len(_MAGIC) + 3)
            incoming = [edge for edge in cross.values() if owners[edge.consumer] == stage.stage_id]
            outgoing = [edge for edge in cross.values() if owners[edge.producer] == stage.stage_id]
            inputs, pending, gaps, channels = [], [], [], []
            finite_reads = {}
            prefix = dict(inputs=[], outputs=[], output_positions=[])
            source_bytes = source_cursor_wire = source_cursor_memory = source_cursor_nodes = 0
            for node in local_nodes:
                if node.kind != 'source':
                    continue
                assigned_splits = [split for index, split in enumerate(
                    value for value in splits if value.source_id == node.occurrence_id)
                    if stage.partitions[index % len(stage.partitions)] == partition]
                for split in assigned_splits:
                    native = native_sources.get(split.split_id)
                    if native is None:
                        offset = {'next' if node.kernel.kind == 'range' else 'index': maximum}
                    else:
                        # The source owner bounds its complete cursor grammar.
                        # This shell contributes only common fields; add the
                        # complete original wire/tree maxima below, not a
                        # guessed native offset schema.
                        offset = {}
                        source_cursor_wire += native[1][0]
                        source_cursor_memory += native[2]
                        from ..sources.chunk_metadata import source_control_node_bound
                        cursor_nodes = source_control_node_bound(
                            next(source for source in sources if source.source_id == split.source_id),
                            split, bounds=bounds)
                        if cursor_nodes is None:
                            return None
                        source_cursor_nodes += cursor_nodes
                        source_bytes += native[2]
                    cursor = dict(split_id='f' * 64, offset=offset, next_sequence=maximum,
                                  end_of_input=False, lease_ref=None, pending_refs=[])
                    inputs.append(dict(input_id='f' * 64,
                        port=dict(occurrence_id=node.occurrence_id, input_port=None),
                        stream=dict(kind='source', source_id=node.occurrence_id, split_id='f' * 64,
                                    source_version='f' * 64),
                        coverage=dict(kind='source', through=maximum, complete=[]),
                        cursor=cursor, state_ids=state_ids))
                    source_bytes += _frozen_size((node.occurrence_id, offset, (), None))
            for edge in incoming:
                spec = specs[edge.edge_id]
                if spec.mode == 'finite_sealed':
                    finite_reads[edge.edge_id] = dict(seal_ref=reference,
                        positions={producer: maximum for producer in spec.producer_partitions})
                    for producer in spec.producer_partitions:
                        stream = dict(kind='edge', edge_id=edge.edge_id,
                            producer_partition=producer, target_partition=partition, route_epoch=maximum)
                        inputs.append(dict(input_id='f' * 64,
                            port=dict(occurrence_id=edge.consumer, input_port=edge.input_port), stream=stream,
                            coverage=dict(kind='finite', manifest_ref=reference, ranges=[[0, maximum - 1]]),
                            cursor=None, state_ids=state_ids))
                        gaps.append(dict(stream=stream, downstream_boundary='f' * 64,
                            coverage=dict(kind='finite', manifest_ref=reference, ranges=[[maximum - 1, maximum]]),
                            recovery=dict(kind='material', materials=[dict(kind='finite', data_ref=reference,
                                frame_start=maximum - 1, frame_end=maximum)])))
                    continue
                ingress = window.ingress[edge.edge_id]
                from demiflow.execution.exchange.streams import exchange_stream_producers
                producers = exchange_stream_producers(spec, partition)
                for producer in producers:
                    stream = dict(kind='edge', edge_id=edge.edge_id,
                        producer_partition=producer, target_partition=partition, route_epoch=maximum)
                    # Each upstream partition owns the same sealed per-work
                    # window. Its old gap and current output are already in
                    # the aggregate ingress cap; do not repeat that whole cap
                    # for every producer stream.
                    gap = checkpoint_gap_template(stream,
                        blocks=ingress.descriptor_limit // len(producers),
                        reference={**reference, 'media_type': RECORD_FRAMES_MEDIA_TYPE})
                    gaps.append(gap)
                    port = dict(occurrence_id=edge.consumer, input_port=edge.input_port)
                    pending.append(dict(input_id='f' * 64, port=port, stream=stream,
                        coverage=gap['coverage'], materials=gap['recovery']['materials']))
                    blocks = [_block_description(output=False, spec=spec, partition=partition, index=index)
                              for index in range(window.admission_units)]
                    inputs.append(dict(input_id='f' * 64, port=port, stream=stream,
                        coverage=dict(kind='edge', through_route=maximum, blocks=blocks),
                        cursor=None, state_ids=state_ids))
                    prefix['inputs'].append(dict(stream=stream, through_route=maximum, rows=maximum))
            selections = [dict(input_id=value['input_id'], coverage=value['coverage']) for value in inputs]
            ports, counts = {}, {}
            for edge in outgoing:
                spec = specs[edge.edge_id]
                count = window.admission_units * max(sum(output.deliveries for output in entry.outputs
                    if output.edge_id == edge.edge_id) for entry in window.entries.values())
                counts[edge.edge_id] = count
                blocks = [_block_description(output=True, spec=spec, partition=partition, index=index)
                          for index in range(count)]
                ports.setdefault((edge.producer, edge.output_port), []).extend(blocks)
                from demiflow.execution.exchange.streams import exchange_stream_targets
                for target in exchange_stream_targets(spec, partition):
                    prefix['outputs'].append(dict(stream=dict(kind='edge', edge_id=edge.edge_id,
                        producer_partition=partition, target_partition=target, route_epoch=maximum),
                        through_route=maximum, rows=maximum))
            for node in local_nodes:
                if node.kind == 'terminal':
                    ports.setdefault((node.occurrence_id, 'main'), [])
            outputs = []
            for (occurrence, port), blocks in ports.items():
                outputs.append(dict(output_id='f' * 64, occurrence_id=occurrence, partition_id=partition,
                    output_port=port, start_output=maximum, end_output=maximum, rows=maximum,
                    input_slices=selections, blocks=[{**block, 'material': None} for block in blocks],
                    data_ref=reference if nodes[occurrence].kind == 'terminal' else None))
                prefix['output_positions'].append(dict(occurrence_id=occurrence, partition_id=partition,
                    output_port=port, end_output=maximum))
            local = dict(schema=LOCAL_BOUNDARY_SCHEMA_V2, cut_id='f' * 64, work_id='f' * 64,
                plan_revision=maximum, inputs=inputs, outputs=outputs, pending_inputs=pending,
                gaps=gaps, state_ids=state_ids, prefix=prefix)
            durable, consumed = {}, {}
            for edge in outgoing:
                spec = specs[edge.edge_id]
                if spec.mode != 'durable_incremental':
                    continue
                for index in range(counts[edge.edge_id]):
                    delivery = f'{len(durable):064x}'
                    durable[delivery] = dict(delivery_id=delivery, producer_partition=partition,
                        target_partition=max(spec.consumer_partitions, key=len), edge_id=edge.edge_id,
                        route_epoch=maximum, first_route_sequence=maximum, last_route_sequence=maximum,
                        block=dict(schema='demiflow.transfer_block.v1', block_id='f' * 64,
                            row_count=1, encoded_bytes=maximum, peer=None,
                            artifact={**reference, 'media_type': RECORD_FRAMES_MEDIA_TYPE}))
            for edge in incoming:
                if specs[edge.edge_id].mode == 'durable_incremental':
                    for index in range(window.admission_units + window.ingress[edge.edge_id].descriptor_limit):
                        consumed[f'{len(consumed):064x}'] = specs[edge.edge_id].channel_id
            for edge in (*incoming, *outgoing):
                channels.append(checkpoint_channel_template(specs[edge.edge_id], leases=counts.get(edge.edge_id, 0),
                    finite_seal=reference if specs[edge.edge_id].mode == 'finite_sealed' else None))
            source_usage = _source_usage_proof(graph, stage, bounds=bounds)
            if source_usage is None:
                return None
            frontier = dict(schema='demiflow.worker-frontier.v7',
                source_window_usage=_source_usage_template(graph, stage), nodes=list(stage.occurrences),
                splits=[split.split_id for split in splits],
                inputs=[[edge.edge_id, producer] for edge in graph.edges if edge.consumer in stage.occurrences
                    for producer in (specs[edge.edge_id].producer_partitions if edge.edge_id in cross else (partition,))],
                finished_ports=[edge.edge_id for edge in graph.edges],
                closed_inputs=[edge.edge_id for edge in graph.edges if edge.consumer in stage.occurrences],
                closed_outputs=[edge.edge_id for edge in graph.edges if edge.producer in stage.occurrences],
                durable_deliveries=durable, emitted_eoi=[edge.edge_id for edge in outgoing],
                metrics={node.occurrence_id: dict(rows_output=maximum) for node in local_nodes},
                event_sequence=maximum, consumed_deliveries=consumed,
                memory_frontiers={edge.edge_id: {producer: maximum for producer in specs[edge.edge_id].producer_partitions}
                                  for edge in incoming if specs[edge.edge_id].mode != 'finite_sealed'},
                transport_tails={edge.edge_id: {target: maximum for target in specs[edge.edge_id].consumer_partitions}
                                 for edge in outgoing}, finite_reads=finite_reads)
            # Active whole captures preserve the same typed sender frontier
            # as natural completion. Its per-channel copies coexist with the
            # frozen worker frontier and must fit the original save/storage
            # proof as well. Each descriptor belongs to one original edge.
            for edge, channel in zip((*incoming, *outgoing), channels):
                if specs[edge.edge_id].mode == 'memory_incremental':
                    continue  # Its original gap/save proof owns in-flight memory.
                channel.update(work_id='f' * 64, exact_coverage=None,
                    closed_inputs=[edge.edge_id] if edge in incoming else [],
                    emitted_eoi=[edge.edge_id] if edge in outgoing else [],
                    durable_deliveries={key: value for key, value in durable.items()
                        if value['edge_id'] == edge.edge_id},
                    consumed_deliveries={key: value for key, value in consumed.items()
                        if value == specs[edge.edge_id].channel_id},
                    transport_tails={edge.edge_id: frontier['transport_tails'][edge.edge_id]}
                        if edge.edge_id in frontier['transport_tails'] else {})
            try:
                local_wire = len(document(local, min(bounds.max_state_bytes, bounds.max_control_bytes)))
                frontier_wire = len(document(frontier, bounds.max_state_bytes))
                channel_wire = sum(len(document(channel, min(bounds.max_state_bytes, bounds.max_control_bytes)))
                                   for channel in channels)
            except (ValueError, OverflowError, RecoveryContractError):
                return None
            local_wire += source_cursor_wire
            if local_wire > min(bounds.max_state_bytes, bounds.max_control_bytes):
                return None
            local_memory = _frozen_size(local) + source_cursor_memory
            # R4 transports only processed/pending inputs, not the complete
            # LocalBoundary's outputs, gaps, prefix or kernel state. Count the
            # maximal original input grammar, including every repeated node.
            satisfaction_frontier = dict(inputs=inputs, pending_inputs=pending)
            satisfaction_frontier_bytes = len(document(satisfaction_frontier,
                min(bounds.max_state_bytes, bounds.max_control_bytes))) + source_cursor_wire
            def json_nodes(value):
                if isinstance(value, dict):
                    return 1 + sum(json_nodes(child) for child in value.values())
                if isinstance(value, (list, tuple)):
                    return 1 + sum(json_nodes(child) for child in value)
                return 1
            satisfaction_frontier_nodes = json_nodes(satisfaction_frontier) + source_cursor_nodes
            channel_memory = metadata_bytes(channels)
            dynamic = window.capture_limits
            forest = dynamic['forest'] if dynamic is not None else bounds.max_state_bytes
            # The queue's original payload and GapCapture's closed thawed copy can
            # coexist. They share physical body holds, not their metadata trees.
            ingress_memory = sum(value.body_bytes + 2 * value.metadata_bytes for value in window.ingress.values())
            # GapCapture also retains the complete producer frontier. Each local
            # saved gap, pending recovery and prefix template is counted separately
            # above; one full original metadata ceiling bounds that fixed frontier.
            from demiflow.execution.exchange.streams import exchange_stream_producers
            gap_metadata = sum(len(exchange_stream_producers(specs[edge.edge_id], partition))
                for edge in incoming if specs[edge.edge_id].mode != 'finite_sealed') * bounds.max_control_bytes
            encoding = checkpoint_kernel_capture_workspace(graph, stage, exchanges=exchanges,
                policy=policy, bounds=bounds, stages=stages, sources=sources, splits=splits)
            restored_metadata = metadata_bytes(('f' * 64, maximum,
                {edge.edge_id: [maximum, maximum, maximum] for edge in outgoing}))
            if dynamic is not None:
                gap_metadata = dynamic['metadata']
                # Body roots stay in the original transport allocation. Only
                # new fixed metadata is reserved a second time. The saver
                # pre-admits each actual codec peak against FrameWorkspace;
                # it can wait for real business exit, never presume a refund.
                ingress_memory = dynamic['metadata']
                # Encoding is temporary and pre-admitted in the existing
                # allocation. Only stable bytes coexist for the whole save.
                encoding = 0
            captured = (restored_metadata + images + frontier_wire + forest + source_bytes + local_memory
                        + channel_memory + ingress_memory + gap_metadata + encoding
                        + 3 * source_usage['resident_bytes'])
            index_bytes = min(bounds.max_control_bytes,
                forest_seal_storage_bound(bounds=replace(bounds, max_partitions=1,
                    max_state_bytes=forest)))
            refs_memory = (len(state_ids) + len(inputs) + len(channels) + 2) * _frozen_size(reference)
            scratch = 2 * min(65536, max(0, (bounds.max_batch_bytes - 1) // 2)) + 512
            saving = max(2 * forest + 2 * index_bytes + scratch + refs_memory,
                4 * local_memory + refs_memory, 4 * channel_memory + 65536 + refs_memory,
                codec + 2 * frame + gap_metadata + refs_memory,
                _IMAGE_WORKSPACE + 4 * _MAX_MEMBERS * _HEADER_BYTES + refs_memory,
                metadata_bytes(frontier) + 2 * frontier_wire + source_usage['resident_bytes'],
                # Original finite-manifest verification reads one bounded frame
                # and one bounded forest index; material bodies are never copied.
                0)
            if dynamic is not None:
                # This is the guaranteed extra save subwindow, NOT a claim
                # that arbitrary future records encode within it. Every real
                # operation still claims its complete peak in the unchanged
                # physical allocation, with the original finite deadline.
                saving = max(4 * local_memory + refs_memory,
                    4 * channel_memory + 65536 + refs_memory,
                    _IMAGE_WORKSPACE + 4 * _MAX_MEMBERS * _HEADER_BYTES + refs_memory)
            # Each invocation's complete payload budget is shared by all of
            # its rows. The existing frame grammar adds closed metadata per
            # row; a business batch does not duplicate its byte limit per row.
            frame_overhead = max(0, frame - 2 * bounds.max_row_bytes)
            gap_bytes = sum(2 * window.ingress[edge.edge_id].payload_bytes
                + window.ingress[edge.edge_id].rows * frame_overhead for edge in incoming
                if specs[edge.edge_id].mode == 'memory_incremental')
            members[stage.stage_id, partition] = WorkSnapshotBound(packed + frontier_wire, local_wire,
                channel_wire, gap_bytes, CheckpointMemory(captured, saving), local_memory,
                satisfaction_frontier_bytes, satisfaction_frontier_nodes)
    result = {}
    for stage in stages:
        values = [members[stage.stage_id, partition] for partition in stage.partitions
                  if (stage.stage_id, partition) in members]
        if values:
            result[stage.stage_id] = WorkSnapshotBound(
                *(max(getattr(value, field) for value in values)
                  for field in ('state_bytes', 'local_bytes', 'channel_bytes', 'gap_bytes')),
                CheckpointMemory(max(value.memory.capture_bytes for value in values),
                                 max(value.memory.save_bytes for value in values)),
                max(value.local_memory for value in values),
                max(value.satisfaction_frontier_bytes for value in values),
                max(value.satisfaction_frontier_nodes for value in values))
    return MappingProxyType(result)


def work_snapshot_bounds(graph, stages, *, exchanges, splits, policy, bounds,
                         chunk_policy=None, chunk_policies=None, sources=()):
    """Compose original work state and all possible channel-v8 demand proofs.

    Frontier shape is independent of channel evidence. Derive it first, then
    add11's complete demand carrier cost without recursively growing its own
    proof. Every original channel can retain the full authenticated flat table.
    """
    base = _base_work_snapshot_bounds(graph, stages, exchanges=exchanges, splits=splits,
        policy=policy, bounds=bounds, chunk_policy=chunk_policy, chunk_policies=chunk_policies, sources=sources)
    if base is None or not exchanges or not any(n.kernel.kind == 'LimitOp' for n in graph.nodes):
        return base
    from .completion_budget import _satisfaction_member_limit
    from ..exchange.demand_evidence import demand_evidence_format_bound
    policies = _chunk_policies(graph, stages, exchanges, splits, bounds=bounds,
        chunk_policy=chunk_policy, chunk_policies=chunk_policies)
    edges = {e.edge_id:e for e in graph.edges}
    result = {}
    for stage in stages:
        original = base.get(stage.stage_id)
        if original is None:return None
        limit = _satisfaction_member_limit(graph, stages=stages, exchanges=exchanges,
            sources=sources, splits=splits, bounds=bounds, stage=stage, policy=policy,
            chunk_policies=policies, _snapshots=base)
        copies=sum(edges[spec.edge_id].producer in stage.occurrences or
                   edges[spec.edge_id].consumer in stage.occurrences for spec in exchanges)
        demand=demand_evidence_format_bound(satisfaction_limit=limit,copies=copies)
        if demand is None:return None
        result[stage.stage_id]=replace(original,
            channel_bytes=original.channel_bytes+demand['channel_bytes'],
            memory=CheckpointMemory(original.memory.capture_bytes+demand['peak_bytes'],
                original.memory.save_bytes+demand['peak_bytes']))
    return MappingProxyType(result)


def measured_checkpoint_workspace_target(*, bounds):
    """Prefer bounded saving room when the complete asynchronous proof is absent.

    One business snapshot, one selected material snapshot and their control
    codec share a physical worker. Their declared byte windows provide an
    allocation target only: decoded shapes remain measured by FrameWorkspace.
    A partial grant confers no P, background-save capability or new run quota.
    """
    return min(bounds.max_resident_bytes, 2 * bounds.max_state_bytes + bounds.max_control_bytes)


def capture_memory_bound(graph, stage, *, bounds, splits):
    """Extra memory beside the unchanged business grants, or no proof.

    These are format/owner bounds, not estimates from a sample dataset or the
    enlarged Worker grant. In particular a controlled serial kernel retains
    its actual general image bound until module 10 proves a smaller format.
    """
    from demiflow.execution.kernels.operator import kernel_image_bound
    from demiflow.execution.kernels.image_pack import _IMAGE_WORKSPACE
    from demiflow.execution.contracts.state_codec import _HEADER_BYTES, _MAX_MEMBERS
    from demiflow.execution.outputs.sinks import publication_storage_bound
    from demiflow.execution.storage.block_capture import forest_seal_storage_bound
    if (graph.jobs or len(stage.partitions) != 1
            or set(stage.occurrences) != {n.occurrence_id for n in graph.nodes}
            or publication_storage_bound(graph, (stage,), bounds=bounds) is None):
        return None
    sources = [n for n in graph.nodes if n.kind == 'source']
    # These original readers own only {next:int} or {index:int}; their safe
    # point acknowledges the sole pending row and carries no lease/pending ref.
    cursor_fields = {'range': 'next', 'items': 'index'}
    if any(n.kernel.kind not in cursor_fields for n in sources):
        return None
    maximum = 2**63 - 1
    for split in splits:
        if any(type(v) is not int or not 0 <= v <= maximum for v in split.locator.values()):
            return None
    kernels = [n for n in graph.nodes if n.kind not in ('source', 'terminal')]
    from demiflow.execution.contracts.dataflow_kinds import kinds_with
    preserving = kinds_with('keeps_layout')
    if any(n.kernel.state != 'none' or n.kernel.effect != 'pure'
           or n.kernel.kind not in preserving
           or n.kernel.configuration.get('fixed_worker_min_bytes') is not None
           or any(p.requirement != 'incremental' for p in n.kernel.inputs) for n in kernels):
        return None
    states = sorted(n.occurrence_id for n in kernels)
    images = sum(kernel_image_bound(n.kernel, bounds=bounds) for n in kernels)
    inputs, source_bytes = [], 0
    for node in sources:
        offset = {cursor_fields[node.kernel.kind]: maximum}
        cursor = dict(split_id='f' * 64, offset=offset, next_sequence=maximum,
                      end_of_input=False, lease_ref=None, pending_refs=[])
        source_bytes += _frozen_size((node.occurrence_id, offset, (), None))
        inputs.append(dict(input_id='f' * 64,
            port=dict(occurrence_id=node.occurrence_id, input_port=None),
            stream=dict(kind='source', source_id=node.occurrence_id, split_id='f' * 64,
                        source_version='f' * 64),
            coverage=dict(kind='source', through=maximum, complete=[]),
            cursor=cursor, state_ids=states))
    slices = [dict(input_id=v['input_id'], coverage=v['coverage']) for v in inputs]
    # The sole terminal's saved manifest has one bounded typed root. This is
    # an ArtifactRef's closed field ceiling, not a guessed external URI.
    ref = dict(store_id='\U0010ffff' * 128, key='\U0010ffff' * 1024,
               digest='f' * 64, size_bytes=maximum, media_type='\U0010ffff' * 256)
    terminal = next(n for n in graph.nodes if n.kind == 'terminal')
    outputs = [dict(output_id='f' * 64, occurrence_id=terminal.occurrence_id,
        partition_id=stage.partitions[0], output_port='main', start_output=maximum,
        end_output=maximum, rows=maximum, input_slices=slices, blocks=[], data_ref=ref)]
    from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_SCHEMA_V2
    prefix = dict(inputs=[], outputs=[], output_positions=[dict(
        occurrence_id=terminal.occurrence_id, partition_id=stage.partitions[0],
        output_port='main', end_output=maximum)])
    local = dict(schema=LOCAL_BOUNDARY_SCHEMA_V2, cut_id='f' * 64, work_id='f' * 64,
        plan_revision=maximum, inputs=inputs, outputs=outputs, pending_inputs=[], gaps=[], state_ids=states,
        prefix=prefix)
    boundary = _frozen_size(local)
    # No actual channel ports exist inside this fused work. Include every
    # possible original completed occurrence/edge/split and int63 metric.
    source_usage = _source_usage_proof(graph, stage, bounds=bounds)
    if source_usage is None:
        return None
    frontier = _fused_frontier_template(graph, stage, splits)
    frontier_raw = len(document(frontier, bounds.max_state_bytes))
    # capture_record_blocks enforces this hard retained ceiling before copying
    # the forest; the current scratch body remains an original FD, not RAM.
    forest = bounds.max_state_bytes
    captured = (images + frontier_raw + forest + source_bytes + boundary
                + 3 * source_usage['resident_bytes'])
    # One save call runs at a time. Account its independently restored forest,
    # largest original index encoding, current scratch chunks, small image pack
    # metadata and the closed LocalBoundary copy/encoding. None reads a live
    # business object, and all remain beside the retained immutable capture.
    # Integer/literal sources produce no block tag and each accepted kernel
    # preserves that layout: this terminal has one forest. This is a passive
    # cardinality projection for the existing format helper; no run budget,
    # business partition count or runtime Bounds is changed.
    index_bytes = min(bounds.max_control_bytes,
        forest_seal_storage_bound(bounds=replace(bounds, max_partitions=1)))
    saved_refs = (len(states) + len(sources) + 2) * _frozen_size(ref)
    scratch = 2 * min(65536, max(0, (bounds.max_batch_bytes - 1) // 2)) + 512
    saving = max(2 * forest + 2 * index_bytes + scratch + saved_refs,
                 4 * boundary + saved_refs, 65536 + saved_refs,
                 _IMAGE_WORKSPACE + 4 * _MAX_MEMBERS * _HEADER_BYTES + saved_refs,
                 metadata_bytes(frontier) + 2 * frontier_raw + source_usage['resident_bytes'])
    return CheckpointMemory(captured, saving)


@dataclass(frozen=True)
class ChunkSnapshotOverhead:
    """Domain-wide additions beside existing per-work capture proofs.

    The coordinator owns one frontier; each capturing unit also holds the
    same bounded global cut context under its original stage grant.
    Material bytes count only memory handoff needing reliable capture; durable
    roots are already under their original owners and are not saved again.
    """
    frontier_bytes: int
    material_bytes: int
    memory: CheckpointMemory
    input_bytes: int
    chunk_resident_bytes: int
    chunk_spill_bytes: int
    chunk_metadata_bytes: int
    stage_retained_bytes: tuple[tuple[str, int], ...]
    stage_capture_memory: tuple[tuple[str, CheckpointMemory], ...]
    local_bytes: int
    domains: object = None
    whole_units: object = None


def _whole_capture_component(graph, stages, stage, *, exchanges, sources, splits,
                             policy, bounds, snapshot, chunk_policies=None):
    """Original whole-member grammar, without another global cut or grant."""
    from .completion_budget import _member_limits
    from demiflow.execution.contracts.completion_bounds import work_completion_format_bound
    from demiflow.execution.contracts.record_codec import _json_shape
    proofs = [work_completion_format_bound(_member_limits(graph, stages=stages,
        exchanges=exchanges, sources=sources, splits=splits, bounds=bounds, stage=stage,
        partition=partition, policy=policy, snapshot=snapshot, chunk_policies=chunk_policies), schema='demiflow.work_completion.v5')
        for partition in stage.partitions]
    if snapshot is None or any(proof is None for proof in proofs):
        return None
    owners = {occ: value.stage_id for value in stages for occ in value.occurrences}
    inputs = [spec for spec in exchanges if any(edge.edge_id == spec.edge_id
        and owners[edge.consumer] == stage.stage_id for edge in graph.edges)]
    # Use the same original producer topology enforced by 11 at registration.
    from demiflow.execution.contracts.whole_registration import whole_input_reference_limit
    refs = whole_input_reference_limit(
        finite_channels=sum(spec.mode == 'finite_sealed' for spec in inputs),
        durable_producers=sum(len(spec.producer_partitions) for spec in inputs
                              if spec.mode == 'durable_incremental'),
        max_pending_events=bounds.max_pending_events)
    maximum = 2**63 - 1
    ref = dict(store_id='s' * 128, key='\U0010ffff' * 1024, digest='f' * 64,
        size_bytes=maximum, media_type='\U0010ffff' * 256)
    assigned = max(sum(split.source_id in stage.occurrences
        and stage.partitions[index % len(stage.partitions)] == partition
        for source in graph.sources for index, split in enumerate(s for s in splits if s.source_id == source))
        for partition in stage.partitions)
    work = dict(schema='demiflow.partition_work.v1', work_id='f' * 64, stage_id=stage.stage_id,
        partition_id=max(stage.partitions, key=lambda value: _json_shape(value, bounds.max_control_bytes)[0]), chunk=None,
        input_refs=[ref] * refs, source_split_ids=['f' * 64] * assigned)
    wire, _ = _json_shape(work, bounds.max_control_bytes)
    memory = _frozen_size(work)
    return MappingProxyType(dict(count=len(stage.partitions), partition_work_bytes=wire,
        partition_work_memory=memory, work_completion_bytes=max(proof.encoded_bytes for proof in proofs),
        work_completion_memory=max(proof.decoded_resident_bytes for proof in proofs),
        local_bytes=snapshot.local_bytes, local_memory=snapshot.local_memory))


def chunk_snapshot_overhead(graph, stages, *, exchanges, sources, splits,
                            policy, bounds, chunk_policy=None, chunk_policies=None):
    """Prove one complete cut, with distinct domain W and outside whole units.

    Top-level byte fields are full-graph totals. ``domains`` retains the
    original per-domain quantities for the compiler's individual constraints;
    ``whole_units`` retains outside whole format components. No partial graph,
    live source, new budget, or guessed sharing participates in the proof.
    """
    from demiflow.execution.contracts.chunk_bounds import (chunk_metadata_bounds,
        chunk_capture_metadata_component, compose_capture_metadata_bounds)
    from demiflow.execution.sources.source_readers import source_chunk_metadata_bounds
    from demiflow.execution.sources.chunk_metadata import source_control_memory_bound
    from demiflow.execution.exchange.gap_capture import checkpoint_transfer_metadata_bound
    from demiflow.execution.storage.segments import chunk_storage_bound
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    policies = _chunk_policies(graph, stages, exchanges, splits, bounds=bounds,
        chunk_policy=chunk_policy, chunk_policies=chunk_policies)
    if not policies:
        return None
    windows = checkpoint_work_windows(graph, stages, exchanges=exchanges, splits=splits,
        policy=policy, bounds=bounds, chunk_policies=policies, sources=sources)
    if windows is None or set(windows) != {stage.stage_id for stage in stages}:
        return None
    source_map = {source.source_id: source for source in sources}
    if len(source_map) != len(sources) or set(source_map) != set(graph.sources):
        return None
    try:
        row_format = checkpoint_row_format_bound(graph, exchanges=exchanges, sources=sources,
            splits=splits, policy=policy, bounds=bounds)
        if row_format is None:
            return None
        frame, body, codec, layout = row_format
        domains, components, stage_domains = {}, {}, {}
        edges = {edge.edge_id: edge for edge in graph.edges}
        for domain, cp in policies.items():
            local_stages = tuple(stage for stage in stages if set(stage.occurrences) <= set(cp.occurrences))
            local_splits = tuple(split for split in splits if split.split_id in cp.source_split_ids)
            source_bounds = [source_chunk_metadata_bounds(source_map[split.source_id], split, bounds=bounds)
                             for split in local_splits]
            source_memory = [source_control_memory_bound(source_map[split.source_id], split, bounds=bounds)
                             for split in local_splits]
            if (not source_bounds or any(value is None for value in (*source_bounds, *source_memory))
                    or max(value[0] for value in source_bounds) > cp.source_cursor_metadata_bytes
                    or max(value[1] for value in source_bounds) > cp.source_record_metadata_bytes):
                return None
            input_frame = source_frame_storage_bound(
                source_record_metadata_bytes=cp.source_record_metadata_bytes, bounds=bounds)
            domain_format = checkpoint_row_format_bound(graph, exchanges=exchanges, sources=sources,
                splits=splits, policy=policy, bounds=bounds,
                source_record_metadata_bytes=max(cp.source_record_metadata_bytes,
                    max(source_chunk_metadata_bounds(source_map[split.source_id], split, bounds=bounds)[1]
                        for split in splits)))
            if domain_format is None:
                return None
            domain_frame, domain_body, domain_codec, domain_layout = domain_format
            stage_rows = {stage.stage_id: windows[stage.stage_id].admission_units * max(
                entry.terminal_rows + sum(item.rows for item in entry.outputs)
                for entry in windows[stage.stage_id].entries.values()) for stage in local_stages}
            source_stages = [stage for stage in local_stages if set(stage.occurrences) & set(graph.sources)]
            # Each domain has one ordered source owner; independent sources
            # require independent policies, never an inferred shared W.
            if len(source_stages) != 1:
                return None
            row_totals = [cp.max_rows, *stage_rows.values()]
            stage_rows[source_stages[0].stage_id] += cp.max_rows
            input_bytes = cp.max_rows * (bounds.max_row_bytes
                if cp.handoff_mode == 'memory_incremental' else input_frame)
            if input_bytes > cp.max_input_bytes:
                return None
            transfers = [checkpoint_transfer_metadata_bound(spec=spec, store_id=policy.store_id,
                row_count=max(row_totals), layout_bytes=max(row_totals) * domain_layout.encoded_bytes,
                layout_memory=max(row_totals) * domain_layout.metadata_bytes) for spec in exchanges
                if edges[spec.edge_id].producer in cp.occurrences]
            if not transfers or any(value is None for value in transfers):
                return None
            # Include each possible target's full v2/v3 provenance grammar,
            # including downstream origins and every original consumer edge.
            from .completion_budget import satisfaction_member_limit
            satisfaction_limits = [satisfaction_member_limit(graph, stages=stages,
                exchanges=exchanges, sources=sources, splits=splits, bounds=bounds,
                stage=stage, policy=policy, chunk_policies=policies) for stage in local_stages]
            if any(value is None for value in satisfaction_limits):
                return None
            satisfaction_bytes = max(2 + value.count * (value.encoded_bytes + 1) for value in satisfaction_limits)
            satisfaction_memory = max(64 + value.count * (2048 * value.nodes + 8 * value.encoded_bytes)
                                      for value in satisfaction_limits)
            metadata = chunk_metadata_bounds(cp, source_cursor_bytes=max(value[0] for value in source_bounds),
                transfer_bytes=max(value[0] for value in transfers),
                input_refs=max(1, max(sum(edges[spec.edge_id].consumer in stage.occurrences for spec in exchanges) for stage in local_stages)),
                channels=max(sum(edges[spec.edge_id].producer in stage.occurrences for spec in exchanges) for stage in local_stages),
                buffers=0, effects=0, sinks=max(sum(node.kind == 'terminal' and node.occurrence_id in stage.occurrences for node in graph.nodes) for stage in local_stages), bounds=bounds,
                source_cursor_memory=max(source_memory), transfer_memory=max(value[1] for value in transfers),
                completion_schema='demiflow.work_completion.v5',
                work_satisfactions_bytes=satisfaction_bytes, work_satisfactions_memory=satisfaction_memory)
            if metadata is None:
                return None
            descriptor = max(metadata[key] for key in ('work_chunk', 'partition_work', 'work_completion'))
            if descriptor > cp.max_chunk_metadata_bytes:
                return None
            component = chunk_capture_metadata_component(metadata,
                work_units=sum(len(stage.partitions) for stage in local_stages),
                source_units=len(source_stages[0].partitions), window=cp.max_pending_chunks,
                input_refs=1, bounds=bounds)
            if component is None:
                return None
            resident = sum(row_totals) * domain_body
            owned = (chunk_storage_bound(payload_bytes=sum(row_totals) * domain_frame,
                record_count=sum(row_totals), bounds=bounds) if cp.handoff_mode == 'durable_incremental' else 0)
            count = 2 * sum(row_totals) * cp.max_pending_chunks
            if count >= 2**63:
                return None
            material = (chunk_storage_bound(payload_bytes=count * domain_frame, record_count=count, bounds=bounds)
                        if cp.handoff_mode == 'memory_incremental' else 0)
            if (resident > cp.max_chunk_resident_bytes or owned > cp.max_chunk_spill_bytes
                    or material > bounds.max_spill_bytes):
                return None
            components[domain] = component
            stage_domains.update((stage.stage_id, domain) for stage in local_stages)
            domains[domain] = dict(frontier_bytes=metadata['chunk_frontier'], material_bytes=material,
                input_bytes=input_bytes, chunk_resident_bytes=resident, chunk_spill_bytes=owned,
                chunk_metadata_bytes=descriptor, stage_retained_bytes=tuple(
                    (stage_id, rows * domain_body) for stage_id, rows in stage_rows.items()),
                stage_capture_memory=tuple((stage.stage_id, CheckpointMemory(
                    cp.max_pending_chunks * (stage_rows[stage.stage_id] + max(row_totals)) * domain_body,
                    2 * domain_frame + domain_codec)) for stage in local_stages), local_bytes=component['all_local_bytes'])
        outside = [stage for stage in stages if stage.stage_id not in stage_domains]
        snapshots = (work_snapshot_bounds(graph, stages, exchanges=exchanges, splits=splits,
            policy=policy, bounds=bounds, chunk_policies=policies, sources=sources) if outside else {})
        if snapshots is None:
            return None
        whole = {stage.stage_id: _whole_capture_component(graph, stages, stage,
            exchanges=exchanges, sources=sources, splits=splits, policy=policy, bounds=bounds,
            snapshot=snapshots.get(stage.stage_id), chunk_policies=policies) for stage in outside}
        composed = compose_capture_metadata_bounds(components, whole_units=whole, bounds=bounds)
        if composed is None:
            return None
        unit_memory, retained = [], []
        for domain, value in domains.items():
            unit = composed['domains'][domain]
            value['stage_capture_memory'] = tuple((stage_id, CheckpointMemory(
                memory.capture_bytes + unit['unit_capture_memory'],
                memory.save_bytes + unit['unit_save_memory']))
                for stage_id, memory in value['stage_capture_memory'])
            unit_memory.extend(value['stage_capture_memory'])
            retained.extend(value['stage_retained_bytes'])
            value['memory'] = CheckpointMemory(components[domain]['coordinator_local_memory'],
                components[domain]['unit_save_memory'])
            domains[domain] = ChunkSnapshotOverhead(**value)
        for stage in outside:
            value = composed['whole_units'][stage.stage_id]
            unit_memory.append((stage.stage_id, CheckpointMemory(value['unit_capture_memory'], value['unit_save_memory'])))
            retained.append((stage.stage_id, 0))
        totals = {name: sum(getattr(value, name) for value in domains.values()) for name in
            ('material_bytes', 'input_bytes', 'chunk_resident_bytes', 'chunk_spill_bytes', 'chunk_metadata_bytes')}
        if (totals['material_bytes'] > bounds.max_spill_bytes
                or any(value >= 2**63 for value in totals.values())):
            return None
        captured = composed['coordinator_memory']
        return ChunkSnapshotOverhead(frontier_bytes=composed['global_cut_bytes'], **totals,
            memory=CheckpointMemory(captured, 4 * captured + 2 * composed['global_cut_bytes']),
            stage_retained_bytes=tuple(retained), stage_capture_memory=tuple(unit_memory),
            local_bytes=composed['all_local_bytes'], domains=MappingProxyType(domains),
            whole_units=MappingProxyType(whole))
    except (DataflowError, ValueError, OverflowError, RecoveryContractError, KeyError):
        return None


# Complete mandatory whole handoff proof, shared by04/03 and live09.
from .completion_budget import work_completion_member_limits, admit_work_completion


# Public original owner query used by 04; implementation is beside its actual
# Worker binding consumer, not duplicated in the compiler.
from .physical_composition import physical_instance_overhead


def chunk_completion_bound(graph, physical, *, stage):
    """Public pure v5 chunk handoff proof, including full codec coexistence.

    Invalid identities are errors; an unavailable owner format is None. The
    source-head work remains a whole completion. Independent chunk kernels
    have no persisted operator images/effects; unsupported state has no proof.
    """
    from ..contracts.dataflow import DataflowGraph, PhysicalDataflow, StageSpec
    from ..contracts.dataflow_errors import DataflowError
    from ..contracts.completion_bounds import CompletionFormatBound
    from ..contracts.chunk_bounds import chunk_metadata_bounds
    from ..sources.chunk_metadata import source_chunk_metadata_bounds, source_control_memory_bound
    from ..exchange.gap_capture import checkpoint_transfer_metadata_bound
    from .completion_budget import satisfaction_member_limit
    if (type(graph) is not DataflowGraph or type(physical) is not PhysicalDataflow or type(stage) is not StageSpec
            or stage not in physical.stages or graph.dag_id != physical.dag_id):
        raise DataflowError('FENCED', 'Chunk completion requires its exact sealed graph and stage')
    policies = _chunk_policies(graph, physical.stages, physical.exchanges, physical.splits,
        bounds=physical.bounds, chunk_policy=None, chunk_policies=physical.chunk_policies)
    if policies is None:
        raise DataflowError('INVALID_CONTRACT', 'Chunk completion has malformed original domain membership')
    matches = [cp for cp in policies.values() if set(stage.occurrences) <= set(cp.occurrences)]
    if len(matches) != 1:
        raise DataflowError('FENCED', 'Chunk completion stage has no unique original domain')
    cp, bounds = matches[0], physical.bounds
    nodes = {node.occurrence_id: node for node in graph.nodes}
    if any(occ not in nodes for occ in stage.occurrences):
        raise DataflowError('FENCED', 'Chunk completion stage changed original occurrences')
    local = [nodes[occ] for occ in stage.occurrences]
    if any(node.kind == 'source' or node.kernel.state != 'none' or node.kernel.effect != 'pure'
           for node in local if node.kind != 'terminal'):
        return None
    sources = {source.source_id: source for source in physical.sources}
    splits = [split for split in physical.splits if split.split_id in cp.source_split_ids]
    if len(splits) != len(cp.source_split_ids) or any(split.source_id not in sources for split in splits):
        raise DataflowError('FENCED', 'Chunk completion changed original source membership')
    cursors = [source_chunk_metadata_bounds(sources[s.source_id], s, bounds=bounds) for s in splits]
    memory = [source_control_memory_bound(sources[s.source_id], s, bounds=bounds) for s in splits]
    if not cursors or any(value is None for value in (*cursors, *memory)):
        return None
    edges = {edge.edge_id: edge for edge in graph.edges}
    if any(spec.edge_id not in edges for spec in physical.exchanges):
        raise DataflowError('FENCED', 'Chunk completion has a foreign exchange')
    specs = [spec for spec in physical.exchanges if edges[spec.edge_id].producer in cp.occurrences]
    windows = checkpoint_work_windows(graph, physical.stages, exchanges=physical.exchanges,
        splits=physical.splits, sources=physical.sources, policy=physical.policy, bounds=bounds,
        chunk_policies=policies)
    if windows is None or stage.stage_id not in windows:
        return None
    row_limit = max([cp.max_rows, *(windows[s.stage_id].admission_units * max(
        (entry.terminal_rows + sum(out.rows for out in entry.outputs) for entry in windows[s.stage_id].entries.values()), default=0)
        for s in physical.stages if set(s.occurrences) <= set(cp.occurrences))])
    row_format = checkpoint_row_format_bound(graph, exchanges=physical.exchanges,
        sources=physical.sources, splits=physical.splits, policy=physical.policy, bounds=bounds)
    if row_format is None:
        return None
    layout = row_format[3]
    transfers = [checkpoint_transfer_metadata_bound(spec=spec, store_id=physical.policy.store_id,
        row_count=row_limit, layout_bytes=row_limit * layout.encoded_bytes,
        layout_memory=row_limit * layout.metadata_bytes) for spec in specs]
    if not transfers or any(value is None for value in transfers):
        return None
    satisfaction = satisfaction_member_limit(graph, stages=physical.stages, exchanges=physical.exchanges,
        sources=physical.sources, splits=physical.splits, bounds=bounds, stage=stage,
        policy=physical.policy, chunk_policies=policies)
    if satisfaction is None:
        return None
    sat_wire = 2 + satisfaction.count * (satisfaction.encoded_bytes + 1)
    sat_memory = 64 + satisfaction.count * (2048 * satisfaction.nodes + 8 * satisfaction.encoded_bytes)
    inputs = [spec for spec in specs if edges[spec.edge_id].consumer in stage.occurrences]
    outputs = [spec for spec in specs if edges[spec.edge_id].producer in stage.occurrences]
    metadata = chunk_metadata_bounds(cp, source_cursor_bytes=max(value[0] for value in cursors),
        source_cursor_memory=max(memory), transfer_bytes=max(value[0] for value in transfers),
        transfer_memory=max(value[1] for value in transfers), input_refs=max(1, len(inputs)),
        channels=len(outputs), buffers=0, effects=0, sinks=sum(node.kind == 'terminal' for node in local),
        source_window_grants=0, bounds=bounds, completion_schema='demiflow.work_completion.v5',
        work_satisfactions_bytes=sat_wire, work_satisfactions_memory=sat_memory)
    if metadata is None:
        return None
    encoded, resident = metadata['work_completion'], metadata['work_completion_memory']
    # Same real codec layers as16's whole proof: DTO/projection/validation/
    # parse/freeze/traversal and four simultaneous encoded representations.
    peak = 6 * resident + 4 * encoded
    if peak >= 2**63:
        return None
    return CompletionFormatBound(encoded, resident, peak, peak)


def admit_chunk_completion(graph, physical, *, stage, memory_bytes):
    """Validate the same public proof before work opens any real business IO."""
    from ..contracts.dataflow_errors import DataflowError
    proof = chunk_completion_bound(graph, physical, stage=stage)
    if proof is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Chunk completion has no complete original member proof')
    if (proof.encoded_bytes > min(physical.bounds.max_control_bytes, physical.bounds.max_state_bytes)
            or proof.peak_bytes > min(memory_bytes, physical.bounds.max_resident_bytes)):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Chunk completion cannot fit its original control and physical workspace')
    return proof
