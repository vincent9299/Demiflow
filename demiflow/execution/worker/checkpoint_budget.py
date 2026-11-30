"""Passive space for the original fixed capture and its one resident saver.

The first proof is deliberately closed: a fully fused work, ordinary terminal,
and finite integer source cursor. External channels/gaps and opaque source
cursors need their owners' enforced windows before this function can prove them.
No live reader, kernel, writer, or resource authority is constructed here.
"""
from dataclasses import dataclass, replace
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
