"""Passive space for the original fixed capture and its one resident saver.

The first proof is deliberately closed: a fully fused work, ordinary terminal,
and finite integer source cursor. External channels/gaps and opaque source
cursors need their owners' enforced windows before this function can prove them.
No live reader, kernel, writer, or resource authority is constructed here.
"""
from dataclasses import dataclass, replace
from types import MappingProxyType
import sys

from demiflow.execution.contracts.record_codec import metadata_bytes
from demiflow.execution.contracts.recovery_contract import document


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


_SCALAR_KINDS = frozenset({'MapOp', 'BoundMapOp', 'FilterOp', 'SelectColumnsOp',
                         'DropColumnsOp', 'RenameColumnsOp', 'AddColumnOp', 'RandomSampleOp'})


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


def _closed_row_sizes(*, bounds, policy):
    """range/items + original scalar adapters preserve this source metadata.

    The scope below excludes native Arrow sources and block-layout mutations.
    Ordinary Record construction detaches NumPy parents via freeze_array.
    Schema refs are original RecordSchemas objects in the declared run store.
    """
    from demiflow.execution.contracts.record_codec import (
        frame_storage_bound, frozen_payload_memory_bound,
    )
    from demiflow.execution.contracts.buffer_layout import frozen_row_layout_bound
    from demiflow.execution.contracts.record_schema import SCHEMA_MEDIA_TYPE
    maximum = 2**63 - 1
    ref = dict(store_id=policy.store_id, key='f' * 64, digest='f' * 64,
               size_bytes=maximum, media_type=SCHEMA_MEDIA_TYPE)
    meta = dict(v=3, sp={'index': maximum,
        'dataflow_task': {'group': 'f' * 128, 'ordinal': maximum}},
        eb=maximum, p=None, r=None, s=ref)
    metadata = len(document(meta, bounds.max_control_bytes))
    outer = len(document(dict(record_id='f' * 64, sequence=maximum), bounds.max_control_bytes))
    frame = frame_storage_bound(1, bounds.max_row_bytes, bounds=bounds,
        metadata_bytes=metadata, outer_metadata_bytes=outer)
    native, tree = frozen_payload_memory_bound(bounds.max_row_bytes)
    layout_bound = frozen_row_layout_bound(bounds.max_row_bytes,
        record_metadata=dict(record_id='f' * 64, source_position=meta['sp'],
            sequence=maximum, encoded_bytes=maximum, schema_ref=ref,
            block_partition=None, material_refs=[]),
        backing_bytes=bounds.max_row_bytes, bounds=bounds)
    layout, layout_tree = layout_bound.encoded_bytes, layout_bound.metadata_bytes
    body = max(native + metadata_bytes(meta) + 256,
               frame + 256,
               layout_bound.backing_bytes + 3 * layout + layout_tree + 256)
    codec = max(native + tree + metadata_bytes(meta) + 2 * (bounds.max_row_bytes + metadata) + 512,
                3 * frame + native + 4096,
                3 * layout_tree + 1024 + bounds.max_row_bytes)
    return frame, body, codec, layout_bound


def checkpoint_work_windows(graph, stages, *, exchanges, splits, policy, bounds):
    """Derive the same hard window from sealed facts for planning and execution.

    This first executable shape accepts independent scalar entry calls. It
    does not infer a whole generator/batch bound from its first yielded row.
    The original target checkpoint_rows selects a window; unlike the trigger,
    this returned limit must be enforced before the first callback. No live
    allocation, measured row, callback, journal, or store is consulted.
    """
    from demiflow.execution.kernels.dataflow import invocation_output_bound
    if graph.jobs or len(stages) < 2:
        return None
    nodes = {node.occurrence_id: node for node in graph.nodes}
    owners = {occ: stage for stage in stages for occ in stage.occurrences}
    if set(owners) != set(nodes) or any(len(stage.partitions) != 1 for stage in stages):
        return None
    for node in nodes.values():
        spec = node.kernel
        if node.kind == 'source':
            if spec.kind not in {'range', 'items'}:
                return None
        elif node.kind == 'terminal':
            if spec.kind not in {'take_all', 'count', 'materialize', 'iter_rows', 'iter_batches'}:
                return None
        elif (spec.kind not in _SCALAR_KINDS or spec.state != 'none' or spec.effect != 'pure'
              or spec.configuration.get('streaming_map')
              or spec.configuration.get('material_output')
              or spec.configuration.get('fixed_worker_min_bytes') is not None
              or spec.configuration.get('batch_size') not in (None, 1)
              or any(port.requirement != 'incremental' for port in spec.inputs)):
            return None
    if any(any(type(v) is not int or not 0 <= v < 2**63 for v in split.locator.values()) for split in splits):
        return None
    ex = {item.edge_id: item for item in exchanges}
    cross = {edge.edge_id: edge for edge in graph.edges
             if owners[edge.producer].stage_id != owners[edge.consumer].stage_id}
    if any(key not in ex or ex[key].mode not in {'memory_incremental', 'durable_incremental'} for key in cross):
        return None
    outgoing = {}
    for edge in graph.edges:
        outgoing.setdefault(edge.producer, []).append(edge)
    entries, units, descriptors = {}, {}, {}
    for stage in stages:
        roots = {(occ, None) for occ in stage.occurrences if nodes[occ].kind == 'source'}
        roots.update((edge.consumer, edge.input_port) for edge in cross.values()
                     if owners[edge.consumer].stage_id == stage.stage_id)
        values = {}
        for entry in sorted(roots, key=lambda value: (value[0], value[1] or '')):
            totals = {}
            def visit(occ, active, multiplicity=1):
                if occ in active:
                    raise ValueError('cycle in checkpoint entry graph')
                node = nodes[occ]
                if node.kind == 'terminal':
                    return
                bound = ((1, bounds.max_row_bytes) if node.kind == 'source'
                         else invocation_output_bound(node.kernel, bounds=bounds, input_rows=1))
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
            visit(entry[0], set())
            values[entry] = CheckpointEntryBound(entry, 1, tuple(
                CheckpointOutputBound(key, rows, payload, rows)
                for key, (rows, payload) in sorted(totals.items())))
        if not values:
            return None
        per_entry = max((int(entry[1] is not None) + sum(v.deliveries for v in value.outputs)
                         for entry, value in values.items()), default=0)
        # The existing physical outbox has at most 64 outstanding entries.
        # The same finite value also bounds this first scalar unconfirmed
        # window; channel admitted credit does not replenish it.
        # A trigger fixes one prefix while its saver runs beside later work.
        # Keep the trigger separate from this enforced capacity: an admitted
        # suffix needs a second trigger-sized window. Original hard limits may
        # reduce that overlap; they never grow to satisfy this preference.
        size = min(2 * policy.checkpoint_rows, 64, bounds.max_pending_events // max(1, per_entry))
        if size < 1:
            return None
        entries[stage.stage_id] = MappingProxyType(values)
        units[stage.stage_id], descriptors[stage.stage_id] = size, size * per_entry
    try:
        frame, body, _, layout = _closed_row_sizes(bounds=bounds, policy=policy)
    except (ValueError, OverflowError):
        return None
    result = {}
    for stage in stages:
        incoming = {}
        for key, edge in cross.items():
            if owners[edge.consumer].stage_id != stage.stage_id:
                continue
            producer = owners[edge.producer]
            count = max(sum(value.rows for value in entry.outputs if value.edge_id == key)
                        for entry in entries[producer.stage_id].values()) * units[producer.stage_id]
            # Current producer window and the preceding ACK's not-yet-consumed
            # original gap coexist. This is a hard aggregate ingress cap, not
            # an allowance refreshed on each ACK. Runtime must keep old use.
            count *= 2
            descriptor = _block_description(output=False, spec=ex[key], partition=stage.partitions[0])
            from demiflow.execution.exchange.gap_capture import checkpoint_transfer_metadata_bound
            _, payload_metadata = checkpoint_transfer_metadata_bound(spec=ex[key], store_id=policy.store_id,
                layout_bytes=layout.encoded_bytes, layout_memory=layout.metadata_bytes)
            incoming[key] = CheckpointIngressBound(count, count * bounds.max_row_bytes,
                count * max(frame, layout.encoded_bytes + layout.backing_bytes)
                    if ex[key].mode == 'memory_incremental' else count * frame,
                count * body, count, count * (metadata_bytes(descriptor) + payload_metadata))
        metadata = 0
        for key, edge in cross.items():
            if owners[edge.producer].stage_id == stage.stage_id:
                count = max(sum(value.deliveries for value in entry.outputs if value.edge_id == key)
                            for entry in entries[stage.stage_id].values()) * units[stage.stage_id]
                metadata += count * metadata_bytes(_block_description(output=True, spec=ex[key],
                    partition=stage.partitions[0]))
            if owners[edge.consumer].stage_id == stage.stage_id:
                metadata += units[stage.stage_id] * metadata_bytes(_block_description(output=False,
                    spec=ex[key], partition=stage.partitions[0]))
        if metadata > bounds.max_control_bytes or sum(v.descriptor_limit for v in incoming.values()) > bounds.max_pending_events:
            return None
        result[stage.stage_id] = WorkCheckpointWindow(stage.stage_id, units[stage.stage_id],
            entries[stage.stage_id], descriptors[stage.stage_id], metadata, MappingProxyType(incoming))
    return MappingProxyType(result)


def _frozen_size(value):
    # snapshot._freeze replaces maps with MappingProxyType and lists with
    # tuples. Count every immutable leaf occurrence, including repeated IDs:
    # aliasing can only reduce the actual original metadata_bytes charge.
    if type(value) is dict:
        return 256 + 64 * len(value) + sum(_frozen_size(k) + _frozen_size(v) for k, v in value.items())
    if type(value) in (list, tuple):
        return sys.getsizeof(tuple(value)) + sum(_frozen_size(v) for v in value)
    return sys.getsizeof(value)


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
    frontier = dict(schema='demiflow.worker-frontier.v5', nodes=list(stage.occurrences),
        splits=[s.split_id for s in splits], inputs=[], finished_ports=[e.edge_id for e in graph.edges],
        closed_inputs=[], closed_outputs=[], durable_deliveries={}, emitted_eoi=[],
        metrics={n.occurrence_id: dict(rows_input=maximum, rows_output=maximum) for n in graph.nodes},
        event_sequence=maximum, consumed_deliveries={}, memory_frontiers={}, transport_tails={}, finite_reads={})
    frontier_raw = len(document(frontier, bounds.max_state_bytes))
    # capture_record_blocks enforces this hard retained ceiling before copying
    # the forest; the current scratch body remains an original FD, not RAM.
    forest = bounds.max_state_bytes
    captured = images + frontier_raw + forest + source_bytes + boundary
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
                 metadata_bytes(frontier) + 2 * frontier_raw)
    return CheckpointMemory(captured, saving)
