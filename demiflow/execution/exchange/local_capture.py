"""Authenticate saved local boundaries against their original kernel bytes."""
import hashlib

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import decode_local_boundary, local_boundary_digest
from demiflow.execution.storage.streams import read_kernel_image
from demiflow.execution.storage.reading import read_sealed_chunks


def persist_completion_boundary(*, work, inputs, outputs, pending_inputs, gaps,
                                prefix, state_ids, store, bounds):
    """Save the producer's original drained whole-work facts before cleanup.

    The caller supplies one frozen processing boundary. This helper neither
    samples a runner nor creates a cut, state snapshot, completion or ACK.
    Storage admission and ownership remain with the original store view.
    """
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.local_boundary import (
        COMPLETED_BOUNDARY_SCHEMA, COMPLETED_BOUNDARY_MEDIA, decode_completed_boundary)
    from demiflow.execution.contracts.recovery_contract import document
    from .dataflow_channels import _put_verified
    if type(work) is not PartitionWork or work.chunk is not None:
        raise DataflowError('INVALID_CONTRACT', 'Natural boundary requires its original whole work')
    value = dict(schema=COMPLETED_BOUNDARY_SCHEMA, work_id=work.work_id,
        inputs=inputs, outputs=outputs, pending_inputs=pending_inputs, gaps=gaps,
        prefix=prefix, state_ids=state_ids)
    # The neutral decoder admits the original graph before copying it, rejects
    # pending/gaps, and enforces the original IDs and canonical range order.
    value = decode_completed_boundary(value, bounds=bounds)
    raw = document(thaw_json(value), min(bounds.max_state_bytes, bounds.max_control_bytes))
    return _put_verified(store, raw, media_type=COMPLETED_BOUNDARY_MEDIA)


def persist_completed_source_boundary(*, work, domain_id, source_cursor, store, bounds, satisfaction_ids=()):
    """Save actual independent source EOF, without claiming ordinary output.

    09 supplies its original sealed domain and persisted cursor. The original
    store owns admission and custody; emitted chunk bodies still require the
    registered candidate saver and 13's complete domain proof.
    """
    from demiflow.execution.contracts.dataflow import PartitionWork, SourceCursor
    from demiflow.execution.contracts.checkpoint import cursor_json
    from demiflow.execution.contracts.local_boundary import (
        COMPLETED_SOURCE_BOUNDARY_SCHEMA, COMPLETED_SOURCE_BOUNDARY_MEDIA,
        COMPLETED_SOURCE_BOUNDARY_SCHEMA_V2, COMPLETED_SOURCE_BOUNDARY_MEDIA_V2,
        decode_completed_source_boundary)
    from demiflow.execution.contracts.recovery_contract import document
    from .dataflow_channels import _put_verified
    if (type(work) is not PartitionWork or work.chunk is not None or work.input_refs
            or type(source_cursor) is not SourceCursor
            or work.source_split_ids != (source_cursor.split_id,)):
        raise DataflowError('FENCED', 'Source EOF differs from its original independent work')
    stopped = bool(satisfaction_ids)
    value = decode_completed_source_boundary(dict(
        schema=COMPLETED_SOURCE_BOUNDARY_SCHEMA_V2 if stopped else COMPLETED_SOURCE_BOUNDARY_SCHEMA,
        work_id=work.work_id, domain_id=domain_id, source_cursor=cursor_json(source_cursor),
        **(dict(completion_reason='terminal_satisfied', satisfaction_ids=list(satisfaction_ids)) if stopped else {})), bounds=bounds)
    raw = document(thaw_json(value), min(bounds.max_state_bytes, bounds.max_control_bytes))
    return _put_verified(store, raw, media_type=COMPLETED_SOURCE_BOUNDARY_MEDIA_V2 if stopped else COMPLETED_SOURCE_BOUNDARY_MEDIA)


def _completed_source_boundary_facts(completion, *, work, physical, store, bounds):
    """Authenticate explicit source EOF against the original sealed domain.

    This checks source identity and actual boundary bytes. It does not prove
    that the independently emitted W material has been saved or consumed.
    """
    from demiflow.execution.contracts.dataflow import PartitionWork, WorkCompletion, WORK_COMPLETION_SCHEMA_V3
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from demiflow.execution.contracts.checkpoint import cursor_json
    from demiflow.execution.contracts.local_boundary import (
        COMPLETED_SOURCE_BOUNDARY_MEDIA, COMPLETED_SOURCE_BOUNDARY_MEDIA_V2, COMPLETED_SOURCE_BOUNDARY_MEDIA_TYPES,
        decode_completed_source_boundary, source_completion_satisfaction_ids)
    from .dataflow_channels import _completion_specs
    if (type(work) is not PartitionWork or type(completion) is not WorkCompletion
            or completion.schema not in (WORK_COMPLETION_SCHEMA_V3, "demiflow.work_completion.v4", "demiflow.work_completion.v5") or work.chunk is not None
            or completion.chunk is not None or work.input_refs or len(completion.sources) != 1
            or work.source_split_ids != (completion.sources[0].split_id,)
            or (completion.work_id, completion.stage_id, completion.partition_id)
               != (work.work_id, work.stage_id, work.partition_id)
            or work.work_id != compute_whole_work_id(completion.action_id, physical.plan_revision,
                                                     work.stage_id, work.partition_id)
            or completion.boundary_ref is None
            or completion.boundary_ref.media_type not in COMPLETED_SOURCE_BOUNDARY_MEDIA_TYPES
            or completion.operator_states or completion.channels or completion.buffers
            or completion.effects or completion.sinks):
        raise DataflowError('FENCED', 'Source completion differs from its original independent work')
    stopped = completion.boundary_ref.media_type == COMPLETED_SOURCE_BOUNDARY_MEDIA_V2
    ids = source_completion_satisfaction_ids(completion) if stopped else ()
    if not stopped and (completion.completion_reason != 'source_exhausted' or not completion.sources[0].end_of_input):
        raise DataflowError('FENCED', 'Historical source completion requires actual EOF')
    # Validate bounded physical membership before the first material read.
    if _completion_specs(completion, physical, bounds):
        raise DataflowError('FENCED', 'Source completion cannot own ordinary exchange channels')
    stage = next(item for item in physical.stages if item.stage_id == work.stage_id)
    split = next((item for item in physical.splits if item.split_id == work.source_split_ids[0]), None)
    source = next((item for item in physical.sources
                   if split is not None and item.source_id == split.source_id), None)
    policies = [item for item in physical.chunk_policies.values()
                if source is not None and item.occurrences[0] == source.source_id
                and split.split_id in item.source_split_ids]
    if source is None or stage.occurrences != (source.source_id,) or len(policies) != 1:
        raise DataflowError('FENCED', 'Source completion lacks its unique original sealed domain')
    policy, = policies
    limit = min(bounds.max_state_bytes, bounds.max_control_bytes)
    if completion.boundary_ref.size_bytes > limit:
        raise DataflowError('BUDGET_EXCEEDED', 'Source boundary exceeds its original metadata window')
    value = decode_completed_source_boundary(b''.join(read_sealed_chunks(store,
        completion.boundary_ref, media_type=completion.boundary_ref.media_type, max_bytes=limit)), bounds=bounds)
    if (value['work_id'] != work.work_id or value['domain_id'] != policy.domain_id
            or thaw_json(value['source_cursor']) != cursor_json(completion.sources[0])
            or tuple(value.get('satisfaction_ids', ())) != ids
            or (value['schema'].endswith('.v2')) != stopped):
        raise DataflowError('FENCED', 'Source boundary changes its original domain or actual EOF cursor')
    return value, policy


def _source_completion(completion):
    from demiflow.execution.contracts.dataflow import WorkCompletion
    from demiflow.execution.contracts.local_boundary import COMPLETED_SOURCE_BOUNDARY_MEDIA_TYPES
    return (type(completion) is WorkCompletion and completion.boundary_ref is not None
            and completion.boundary_ref.media_type in COMPLETED_SOURCE_BOUNDARY_MEDIA_TYPES)


def _validate_completed_source_local(boundary, contribution, completion, *, work, physical, store, bounds):
    """Bind a source local wrapper to EOF; 13 still proves complete W custody."""
    from demiflow.execution.contracts.chunk_boundary import work_identity
    from demiflow.execution.contracts.chunk_work import validate_chunk_representation
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    _, policy = _completed_source_boundary_facts(completion, work=work,
        physical=physical, store=store, bounds=bounds)
    state = boundary['chunk_state']
    if (contribution.schema != 'demiflow.dataflow_cut_contribution.v6'
            or contribution.completion_ref is None or contribution.chunk is not None
            or (contribution.allocation_id, contribution.boot_id, contribution.assignment_epoch)
               != (completion.allocation_id, completion.boot_id, completion.assignment_epoch)
            or contribution.sources != completion.sources or contribution.operator_states
            or contribution.channels or contribution.buffers or contribution.effects or contribution.sinks
            or any(boundary[name] for name in ('inputs', 'outputs', 'pending_inputs', 'gaps', 'state_ids'))
            or any(boundary['prefix'].values())
            or thaw_json(state['work_identity']) != work_identity(work)
            or any(state[name] is not None for name in ('completed_digest', 'input_cursor', 'processed_input', 'output'))
            or state['input_origins'] or state['building_chunks'] or state['ready_chunks']
            or len(state['retained_chunks']) > policy.max_pending_chunks):
        raise DataflowError('FENCED', 'Completed source wrapper changes its original EOF or domain role')
    cursor, = completion.sources
    for encoded in state['retained_chunks']:
        chunk = decode_wire_document(thaw_json(encoded), type_name='WorkChunk', bounds=bounds)
        validate_chunk_representation(chunk, policy=policy, bounds=bounds)
        if (chunk.domain_id != policy.domain_id or chunk.start_cursor.split_id != cursor.split_id
                or chunk.split_ordinal >= len(policy.source_split_ids)
                or policy.source_split_ids[chunk.split_ordinal] != cursor.split_id
                or chunk.end_cursor.next_sequence > cursor.next_sequence
                or chunk.last_in_split and chunk.end_cursor != cursor):
            raise DataflowError('FENCED', 'Completed source material changes its original split or EOF')


def _completed_boundary_facts(completion, *, work, graph, physical, store, bounds):
    """Authenticate original natural facts locally; cross-work proof stays 13/11."""
    from demiflow.execution.contracts.dataflow import (
        WorkCompletion, WORK_COMPLETION_SCHEMA_V2, WORK_COMPLETION_SCHEMA_V3)
    from demiflow.execution.contracts.local_boundary import (
        COMPLETED_BOUNDARY_MEDIA, decode_completed_boundary, checkpoint_source_version,
        checkpoint_stream_id, checkpoint_block_matches)
    from demiflow.execution.contracts.checkpoint import cursor_json
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from .dataflow_channels import read_completion_frontiers, completion_has_exact_coverage, _completion_specs
    from .streams import exchange_stream_targets
    if (type(completion) is not WorkCompletion
            or completion.schema not in (WORK_COMPLETION_SCHEMA_V2, WORK_COMPLETION_SCHEMA_V3, "demiflow.work_completion.v4", "demiflow.work_completion.v5")
            or work.chunk is not None or completion.chunk is not None
            or (completion.work_id, completion.stage_id, completion.partition_id)
               != (work.work_id, work.stage_id, work.partition_id)
            or completion.action_id != graph.action_id or graph.dag_id != physical.dag_id
            or (completion.plan_id, completion.plan_revision) != (physical.plan_id, physical.plan_revision)
            or work.work_id != compute_whole_work_id(graph.action_id, physical.plan_revision,
                                                     work.stage_id, work.partition_id)):
        raise DataflowError('FENCED', 'Natural boundary differs from its original whole work and plan')
    # The original completion guard allows only intersected, smaller recovery
    # ceilings. Run it before reading even the first natural boundary byte.
    boundary_specs = _completion_specs(completion, physical, bounds)
    ref = completion.boundary_ref
    limit = min(bounds.max_state_bytes, bounds.max_control_bytes)
    if ref.size_bytes > limit:
        raise DataflowError('BUDGET_EXCEEDED', 'Natural boundary exceeds its original metadata window')
    value = decode_completed_boundary(b''.join(read_sealed_chunks(store, ref,
        media_type=COMPLETED_BOUNDARY_MEDIA, max_bytes=limit)), bounds=bounds)
    stage = next((s for s in physical.stages if s.stage_id == work.stage_id), None)
    if stage is None or work.partition_id not in stage.partitions or value['work_id'] != work.work_id:
        raise DataflowError('FENCED', 'Natural boundary names another original stage or work')
    state_owners = {node.occurrence_id for node in graph.nodes
                    if node.occurrence_id in stage.occurrences and node.kind not in ('source', 'terminal')}
    if set(value['state_ids']) != set(completion.operator_states) or not set(value['state_ids']) <= state_owners:
        raise DataflowError('CORRUPT_ARTIFACT', 'Natural boundary changes its actual frozen state owners')
    sources = {item.split_id: cursor_json(item) for item in completion.sources}
    actual_sources = {item['stream']['split_id']: thaw_json(item['cursor']) for item in value['inputs']
                      if item['stream']['kind'] == 'source'}
    if (actual_sources != sources or set(sources) != set(work.source_split_ids)
            or sum(item['stream']['kind'] == 'source' for item in value['inputs']) != len(sources)):
        raise DataflowError('CORRUPT_ARTIFACT', 'Natural boundary changes its original source cursors')
    snapshots = {item.source_id: item for item in physical.sources}
    splits = {item.split_id: item for item in physical.splits}
    specs = {item.edge_id: item for item in boundary_specs.values()}
    edges = {item.edge_id: item for item in graph.edges}
    def stream_identity(stream, *, output, occurrence, port):
        spec, edge = specs.get(stream['edge_id']), edges.get(stream['edge_id'])
        if (spec is None or edge is None or stream['route_epoch'] != spec.route_epoch
                or stream['producer_partition'] not in spec.producer_partitions
                or stream['target_partition'] not in exchange_stream_targets(spec, stream['producer_partition'])
                or (work.partition_id, occurrence, port) !=
                   ((stream['producer_partition'], edge.producer, edge.output_port) if output else
                    (stream['target_partition'], edge.consumer, edge.input_port))):
            raise DataflowError('FENCED', 'Natural boundary changes its original stream, partition or port')
        return spec
    actual_inputs, actual_outputs = {}, {}
    for item in value['inputs']:
        stream, port = item['stream'], item['port']
        if stream['kind'] == 'source':
            snapshot, split = snapshots.get(stream['source_id']), splits.get(stream['split_id'])
            if (snapshot is None or split is None or split.source_id != snapshot.source_id
                    or port['occurrence_id'] != snapshot.source_id or port['input_port'] is not None
                    or snapshot.source_id not in stage.occurrences
                    or stream['source_version'] != checkpoint_source_version(snapshot)):
                raise DataflowError('FENCED', 'Natural input changes its original sealed source')
            continue
        spec = stream_identity(stream, output=False, occurrence=port['occurrence_id'], port=port['input_port'])
        if (item['coverage']['kind'] == 'finite') != (spec.mode == 'finite_sealed'):
            raise DataflowError('FENCED', 'Natural input changes its original coordinate space')
        key = checkpoint_stream_id(stream)
        if key in actual_inputs:
            raise DataflowError('CORRUPT_ARTIFACT', 'Natural input repeats one original stream')
        actual_inputs[key] = thaw_json(item['coverage'])
    expected_ports = {(edge.producer, edge.output_port) for edge in graph.edges
                      if edge.edge_id in specs and edge.producer in stage.occurrences}
    terminal_nodes = {node.occurrence_id for node in graph.nodes
                      if node.kind == 'terminal' and node.occurrence_id in stage.occurrences}
    expected_ports.update((node, 'main') for node in terminal_nodes)
    if {(item['occurrence_id'], item['output_port']) for item in value['outputs']} != expected_ports:
        raise DataflowError('FENCED', 'Natural boundary omits or adds an original logical output port')
    for output in value['outputs']:
        if output['partition_id'] != work.partition_id or output['occurrence_id'] not in stage.occurrences:
            raise DataflowError('FENCED', 'Natural output changes its original occurrence or partition')
        if output['occurrence_id'] in terminal_nodes and (output['rows'] or output['data_ref'] is not None):
            from demiflow.execution.contracts.dataflow_codec import artifact_reference_from_fields
            node = next(node for node in graph.nodes if node.occurrence_id == output['occurrence_id'])
            sink_id = node.kernel.configuration.get('sink_id', node.kernel.kind)
            if (output['data_ref'] is None or artifact_reference_from_fields(dict(output['data_ref']))
                    != completion.sinks.get(sink_id)):
                raise DataflowError('CORRUPT_ARTIFACT', 'Natural terminal output lacks its original completed sink material')
        for item in output['blocks']:
            spec = stream_identity(item['stream'], output=True, occurrence=output['occurrence_id'], port=output['output_port'])
            if spec.mode == 'finite_sealed':
                raise DataflowError('FENCED', 'Finite natural output cannot acquire route block coordinates')
            key = checkpoint_stream_id(item['stream'])
            actual_outputs.setdefault(key, []).append(thaw_json(item['block']))
    docs = read_completion_frontiers(completion, physical=physical, store=store, bounds=bounds)
    expected_inputs, expected_outputs = {}, {}
    for doc in docs.values():
        if not completion_has_exact_coverage(doc):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Natural boundary requires original exact channel coverage')
        exact = doc['exact_coverage']
        for direction, table in (('inputs', expected_inputs), ('outputs', expected_outputs)):
            for item in exact[direction]:
                table[checkpoint_stream_id(item['stream'])] = item['coverage']
        for direction in ('inputs', 'outputs'):
            selected = [thaw_json(item) for item in value['prefix'][direction]
                        if item['stream']['edge_id'] == doc['channel_state']['edge_id']]
            if selected != thaw_json(exact['prefix'][direction]):
                raise DataflowError('CORRUPT_ARTIFACT', 'Natural boundary changes its original channel prefix')
    if actual_inputs != expected_inputs:
        raise DataflowError('CORRUPT_ARTIFACT', 'Natural input differs from its exact completed channel ranges')
    for key, coverage in expected_outputs.items():
        if coverage['kind'] == 'finite':
            continue  # Its actual manifest/target counts are checked by aggregate finite proof.
        actual = sorted(actual_outputs.pop(key, []), key=lambda block: block['first_route_sequence'])
        expected = coverage['blocks']
        if (len(actual) != len(expected) or any(not checkpoint_block_matches(left, right)
                or left['rows'] != right['rows'] for left, right in zip(actual, expected))):
            raise DataflowError('CORRUPT_ARTIFACT', 'Natural output differs from its exact completed channel ranges')
    if actual_outputs:
        raise DataflowError('CORRUPT_ARTIFACT', 'Natural output adds an unrecorded original stream')
    digests = {}
    for occurrence in value['state_ids']:
        raw = read_kernel_image(store, completion.operator_states[occurrence], bounds,
                                occurrence=occurrence, partition=work.partition_id)
        digests[occurrence] = hashlib.sha256(raw).hexdigest()
    return value, digests


def bind_completed_boundary(completion, *, cut, work, graph, physical, store, bounds):
    """Bind original natural whole facts to one real cut without rerunning work.

    The returned local v4 and digest preserve all input/output positions and
    actual state refs, and bind the exact original WorkCompletion wire digest.
    13 remains responsible for candidate-wide proof and original adoption.
    """
    from demiflow.execution.contracts.dataflow import CutRequest
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_SCHEMA_V4, LOCAL_BOUNDARY_MEDIA_V4, encode_local_boundary
    from .dataflow_channels import _put_verified
    if (type(cut) is not CutRequest or cut.work_specs.get(work.work_id) != work
            or cut.work_assignments.get(work.work_id) !=
               (completion.allocation_id, completion.boot_id, completion.assignment_epoch)
            or completion.participant_id not in cut.participants or cut.plan_revision != physical.plan_revision):
        raise DataflowError('FENCED', 'Natural completion is not an original frozen cut member')
    value, digests = _completed_boundary_facts(completion, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds)
    local = {**thaw_json(value), 'schema': LOCAL_BOUNDARY_SCHEMA_V4,
             'cut_id': cut.cut_id, 'plan_revision': cut.plan_revision,
             'completed_digest': wire_digest(completion, 'WorkCompletion', bounds)}
    digest = local_boundary_digest(cut_id=cut.cut_id, work_id=work.work_id,
        plan_revision=cut.plan_revision, inputs=local['inputs'], outputs=local['outputs'],
        pending_inputs=local['pending_inputs'], state_digests=digests, bounds=bounds,
        prefix=local['prefix'], completed_digest=local['completed_digest'])
    raw = encode_local_boundary(local, bounds=bounds)
    ref = _put_verified(store, raw, media_type=LOCAL_BOUNDARY_MEDIA_V4)
    return ref, decode_local_boundary(raw, bounds=bounds), digest


def persist_completed_chunk_boundary(completion, *, cut, work, physical, store, bounds,
                                     transport, deadline_ms, frame_call, maximum_frame_bytes):
    """Save the registered original memory output in its existing candidate P.

    13 authenticates capture registration and owns the borrowed store view.
    03 owns the single saver and its frame allowance until actual thread exit.
    Only this extra transport reader is ours; saving never ACKs business work
    or changes the original inline completion whose digest identifies the cut.
    """
    from dataclasses import asdict
    from .dataflow_transport import _deadline, _remaining, read_peer, PeerBuffers
    from .gap_capture import borrowed_records
    from .dataflow_channels import _put_verified
    from demiflow.execution.contracts.dataflow import CutRequest, PartitionWork, TransferBlock, WorkCompletion
    from demiflow.execution.contracts.chunk_work import validate_chunk_work
    from demiflow.execution.contracts.chunk_boundary import completed_identity, work_identity, saved_progress
    from demiflow.execution.contracts.local_boundary import (
        checkpoint_storage_key, encode_local_boundary, LOCAL_BOUNDARY_MEDIA_V3)
    from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
    from demiflow.execution.contracts.transport import endpoint_from_document

    deadline = _deadline(deadline_ms)
    check_stop = lambda: _remaining(deadline)
    if (type(cut) is not CutRequest or type(work) is not PartitionWork
            or type(completion) is not WorkCompletion or type(transport) is not PeerBuffers
            or not callable(frame_call) or type(maximum_frame_bytes) is not int
            or maximum_frame_bytes < 0):
        raise DataflowError('INVALID_CONTRACT', 'Completed save requires its original typed inputs and frame bound')
    owner = completion.allocation_id, completion.boot_id, completion.assignment_epoch
    if (cut.work_specs.get(work.work_id) != work
            or cut.work_assignments.get(work.work_id) != owner
            or (completion.plan_id, completion.plan_revision) != (physical.plan_id, physical.plan_revision)
            or cut.plan_revision != physical.plan_revision or physical.bounds != bounds
            or completion.buffers or transport.endpoint.controller_id is None):
        raise DataflowError('FENCED', 'Completed save differs from its original cut, work or physical owner')
    context = store.checkpoint_context()
    if (context['driver_cut_key'] != checkpoint_storage_key(completion.action_id, cut.cut_id)
            or context['action_id'] != completion.action_id or context['bounds'] != bounds
            or store.store_id != physical.policy.store_id):
        raise DataflowError('FENCED', 'Completed save requires the original candidate storage purpose')
    if _source_completion(completion):
        try:
            return _persist_completed_source_chunks(completion, cut=cut, work=work, physical=physical,
                store=store, bounds=bounds, transport=transport, check_stop=check_stop,
                frame_call=frame_call, maximum_frame_bytes=maximum_frame_bytes)
        except BaseException as failure:
            _clear_saved_material_failure(failure)
            raise
    if cut.handoff_completions.get(work.work_id) != completion:
        raise DataflowError('FENCED', 'Completed save differs from its original registered completion')
    policy = validate_chunk_work(work, action_id=completion.action_id, plan_revision=physical.plan_revision,
        stages=physical.stages, splits=physical.splits, policies=physical.chunk_policies, bounds=physical.bounds)
    digest = completed_identity(work, completion, bounds=bounds)
    specs = tuple(spec for spec in physical.exchanges if work.partition_id in spec.producer_partitions)
    if (policy.handoff_mode != 'memory_incremental' or len(specs) > 1
            or set(completion.channels) != {spec.channel_id for spec in specs}
            or any(spec.chunk_domain_id != work.chunk.domain_id or spec.mode != 'memory_incremental'
                   for spec in specs)):
        raise DataflowError('FENCED', 'Completed save differs from its sealed memory output channels')
    output = next(iter(completion.channels.values()), None)
    hold = None
    try:
        saved_output = None
        if output is not None:
            root = output['root_ref']
            if (type(root) is not TransferBlock or root.peer is None or output['kind'] != 'chunk_output'
                    or (output['domain_id'], output['split_ordinal'], output['chunk_ordinal']) !=
                       (work.chunk.domain_id, work.chunk.split_ordinal, work.chunk.chunk_ordinal)
                    or (root.row_count, root.encoded_bytes) != (output['rows'], output['encoded_bytes'])):
                raise DataflowError('FENCED', 'Completed output changed its original memory range')
            publisher = endpoint_from_document(root.peer['producer'])
            if (publisher.allocation_id, publisher.boot_id) != owner[:2]:
                raise DataflowError('FENCED', 'Completed output belongs to another physical publisher')
            if output['rows'] > bounds.max_pending_events:
                raise DataflowError('BUDGET_EXCEEDED', 'Completed output exceeds its original row window')
            hold = read_peer(root.peer, bounds=bounds, receiver=transport.endpoint, transport=transport,
                deadline_ms=max(1, int(check_stop() * 1000)), on_released=None, frame_call=frame_call)
            saved_root, rows, size = _save_completed_records(
                borrowed_records(hold, row_count=output['rows'], bounds=bounds, frame_call=frame_call),
                rows=output['rows'], logical_bytes=output['encoded_bytes'], store=store, bounds=bounds,
                partition=work.partition_id, check_stop=check_stop, frame_call=frame_call,
                maximum_frame_bytes=maximum_frame_bytes)
            saved_output = dict(root_ref=asdict(saved_root), rows=rows, encoded_bytes=size)
        state = dict(completed_digest=digest, work_identity=work_identity(work), input_cursor=None,
            input_origins=[], processed_input=None, output=saved_output,
            building_chunks=[], ready_chunks=[], retained_chunks=[])
        prefix = dict(inputs=[], outputs=[], output_positions=[])
        local = dict(schema='demiflow.local_boundary.v3', cut_id=cut.cut_id, work_id=work.work_id,
            plan_revision=cut.plan_revision, inputs=[], outputs=[], pending_inputs=[], gaps=[],
            state_ids=[], prefix=prefix, chunk_state=state)
        check_stop()
        frame_call(admit_workspace, 4 * metadata_bytes(local), bounds)
        boundary_digest = local_boundary_digest(cut_id=cut.cut_id, work_id=work.work_id,
            plan_revision=cut.plan_revision, inputs=[], outputs=[], pending_inputs=[],
            state_digests={}, bounds=bounds, prefix=prefix, chunk_progress=saved_progress(state, bounds=bounds))
        raw = encode_local_boundary(local, bounds=bounds)
        if len(raw) > min(bounds.max_state_bytes, bounds.max_control_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'Completed boundary exceeds its original metadata allowance')
        check_stop()
        ref = _put_verified(store, raw, media_type=LOCAL_BOUNDARY_MEDIA_V3)
        check_stop()
        return ref, decode_local_boundary(raw, bounds=bounds), boundary_digest
    except BaseException as failure:
        # A Future retains its exception after the saver thread exits. Inactive
        # codec/callback frames must not retain borrowed native rows through
        # that traceback. Preserve error chains and source locations while
        # clearing their finished frame locals; actual cleanup still runs below.
        _clear_saved_material_failure(failure)
        raise
    finally:
        if hold is not None:
            hold.close()


def _clear_saved_material_failure(failure):
    """A completed Future must not retain exited native decoder frame owners."""
    import traceback
    pending, seen = [failure], set()
    while pending:
        error = pending.pop()
        if id(error) in seen:
            continue
        seen.add(id(error))
        traceback.clear_frames(error.__traceback__)
        pending.extend(value for value in (error.__cause__, error.__context__) if value is not None)


def _read_registered_completion(value, *, expected_work_id, completion, store, bounds, frame_call):
    """Read only a completion already named by the original registered cut."""
    from demiflow.execution.contracts.dataflow import ArtifactRef, WorkCompletion, WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import decode_wire
    from demiflow.execution.contracts.record_codec import admit_workspace
    if type(value) is ArtifactRef:
        limit = min(bounds.max_state_bytes, bounds.max_control_bytes)
        if value.media_type != WORK_COMPLETION_MEDIA or value.size_bytes > limit:
            raise DataflowError('FENCED', 'Source demand lacks its original bounded completion material')
        frame_call(admit_workspace, 4 * value.size_bytes + 4096, bounds)
        raw = b''.join(read_sealed_chunks(store, value, media_type=WORK_COMPLETION_MEDIA, max_bytes=limit))
        value = frame_call(decode_wire, raw, type_name='WorkCompletion', bounds=bounds)
    if (type(value) is not WorkCompletion or value.work_id != expected_work_id
            or (value.run_id, value.action_id, value.plan_id, value.plan_revision)
               != (completion.run_id, completion.action_id, completion.plan_id, completion.plan_revision)):
        raise DataflowError('FENCED', 'Source demand changes its original completion identity')
    return value


def completed_source_chunks(completion, *, cut, work, physical, store, bounds, frame_call, deadline_ms):
    """Project the original source W demand before binding any body publisher.

    The original registered driver store may read completion metadata already
    named by the frozen cut. No peer or source body is read. ``frame_call`` is
    the original driver's admitted control workspace; this grants no storage,
    transport, release or completion authority.
    """
    from demiflow.execution.contracts.dataflow import CutRequest, PartitionWork, WorkCompletion, TransferBlock
    from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA
    from demiflow.execution.contracts.chunk_work import validate_chunk_representation
    from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
    from demiflow.execution.contracts.transport import endpoint_from_document
    from .dataflow_transport import _deadline, _remaining
    deadline = _deadline(deadline_ms)
    check_stop = lambda: _remaining(deadline)
    check_stop()
    if (type(cut) is not CutRequest or type(work) is not PartitionWork
            or type(completion) is not WorkCompletion or not _source_completion(completion)
            or not callable(frame_call) or physical.bounds != bounds
            or (completion.plan_id, completion.plan_revision) != (physical.plan_id, physical.plan_revision)
            or cut.plan_revision != physical.plan_revision
            or cut.work_specs.get(work.work_id) != work
            or cut.work_assignments.get(work.work_id) !=
               (completion.allocation_id, completion.boot_id, completion.assignment_epoch)):
        raise DataflowError('FENCED', 'Source demand differs from its original registered work')
    if cut.schema != CUT_SCHEMA:
        raise DataflowError('FENCED', 'Source material requires its original chunk candidate')
    from demiflow.execution.contracts.local_boundary import checkpoint_storage_key
    context = store.checkpoint_context()
    if (context['driver_cut_key'] != checkpoint_storage_key(completion.action_id, cut.cut_id)
            or context['action_id'] != completion.action_id or context['bounds'] != bounds
            or store.store_id != physical.policy.store_id):
        raise DataflowError('FENCED', 'Source demand requires its original candidate storage purpose')
    registered = _read_registered_completion(cut.handoff_completions.get(work.work_id),
        expected_work_id=work.work_id, completion=completion, store=store, bounds=bounds, frame_call=frame_call)
    check_stop()
    if registered != completion:
        raise DataflowError('FENCED', 'Source save differs from its original registered completion')
    frame_call(admit_workspace, 4 * completion.boundary_ref.size_bytes + 4096, bounds)
    _, policy = _completed_source_boundary_facts(completion, work=work,
        physical=physical, store=store, bounds=bounds)
    check_stop()
    frontier = cut.chunk_frontiers.get(policy.domain_id)
    if frontier is None:
        raise DataflowError('FENCED', 'Source material lacks its frozen original domain frontier')
    cursor, = completion.sources
    demand = {}
    def require(chunk):
        check_stop()
        if chunk is None or chunk.start_cursor.split_id != cursor.split_id:
            return
        validate_chunk_representation(chunk, policy=policy, bounds=bounds)
        position = chunk.split_ordinal, chunk.chunk_ordinal
        if (chunk.split_ordinal >= len(policy.source_split_ids)
                or policy.source_split_ids[chunk.split_ordinal] != cursor.split_id
                or chunk.end_cursor.next_sequence > cursor.next_sequence
                or chunk.last_in_split and chunk.end_cursor != cursor):
            raise DataflowError('FENCED', 'Source demand changes its original split or EOF')
        if position < frontier.released_position:
            return
        # The frontier's next position is the original consumer head, not an
        # admitted-source upper bound. Ready/active W can be ahead of it.
        old = demand.get(position)
        if old is not None and old != chunk:
            raise DataflowError('FENCED', 'One source position changes its original material')
        if old is None:
            if len(demand) >= min(policy.max_pending_chunks, bounds.max_pending_events):
                raise DataflowError('BUDGET_EXCEEDED', 'Source material exceeds its original domain W')
            frame_call(admit_workspace, metadata_bytes(demand) + metadata_bytes(chunk) + 256, bounds)
            demand[position] = chunk
    for member in cut.work_specs.values():
        require(member.chunk)
    for chunk in frontier.building_chunks:
        require(chunk)
    for member in frontier.ready_work:
        require(member.chunk)
    for entries in (frontier.completed, frontier.retained_deliveries, cut.handoff_completions):
        for key, value in entries.items():
            if key == work.work_id and entries is cut.handoff_completions:
                continue  # Exact source EOF reference was authenticated above.
            check_stop()
            original = _read_registered_completion(value, expected_work_id=key, completion=completion,
                store=store, bounds=bounds, frame_call=frame_call)
            check_stop()
            require(original.chunk)
    for chunk in demand.values():
        if type(chunk.input_ref) is TransferBlock:
            publisher = endpoint_from_document(chunk.input_ref.peer['producer'])
            if (publisher.allocation_id, publisher.boot_id) != (completion.allocation_id, completion.boot_id):
                raise DataflowError('FENCED', 'Source material belongs to another original physical publisher')
    frame_call(admit_workspace, metadata_bytes(demand) + 64 * len(demand), bounds)
    check_stop()
    return tuple(demand[key] for key in sorted(demand))


def _persist_completed_source_chunks(completion, *, cut, work, physical, store, bounds,
                                     transport, check_stop, frame_call, maximum_frame_bytes):
    """Save only this source's original W demand through the same driver saver."""
    import json
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import ArtifactRef, TransferBlock
    from demiflow.execution.contracts.chunk_boundary import work_identity, saved_progress
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.local_boundary import encode_local_boundary, LOCAL_BOUNDARY_MEDIA_V3
    from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
    from demiflow.execution.contracts.transport import endpoint_from_document
    from demiflow.execution.sources.chunk_capture import verify_chunk_source_material
    from .dataflow_transport import read_peer
    from .gap_capture import borrowed_records
    from .dataflow_channels import _put_verified
    demand = completed_source_chunks(completion, cut=cut, work=work, physical=physical,
        store=store, bounds=bounds, frame_call=frame_call, deadline_ms=max(1, int(check_stop() * 1000)))
    _, policy = _completed_source_boundary_facts(completion, work=work,
        physical=physical, store=store, bounds=bounds)
    cursor, = completion.sources
    split = next(item for item in physical.splits if item.split_id == cursor.split_id)
    snapshot = next(item for item in physical.sources if item.source_id == split.source_id)
    saved, used = [], 0
    for chunk in demand:
        check_stop()
        root, hold = chunk.input_ref, None
        try:
            if type(root) is TransferBlock:
                publisher = endpoint_from_document(root.peer['producer'])
                if (publisher.allocation_id, publisher.boot_id) != (completion.allocation_id, completion.boot_id):
                    raise DataflowError('FENCED', 'Source material belongs to another original physical publisher')
                hold = read_peer(root.peer, bounds=bounds, receiver=transport.endpoint, transport=transport,
                    deadline_ms=max(1, int(check_stop() * 1000)), on_released=None, frame_call=frame_call)
                ref, rows, size = _save_completed_records(borrowed_records(hold, row_count=chunk.row_count,
                    bounds=bounds, frame_call=frame_call), rows=chunk.row_count, logical_bytes=chunk.encoded_bytes,
                    store=store, bounds=bounds, partition=work.partition_id, check_stop=check_stop,
                    frame_call=frame_call, maximum_frame_bytes=maximum_frame_bytes - used)
                chunk = replace(chunk, input_ref=ref, row_count=rows, encoded_bytes=size)
                used += size
            elif type(root) is not ArtifactRef:
                raise DataflowError('FENCED', 'Source material lost its original reliable or live body')
            # 05 verifies real source rows, logical bytes and original cursor
            # provenance after representation conversion, under this same frame.
            def verify(*, resident_bytes, retained):
                return verify_chunk_source_material(chunk, policy=policy, snapshot=snapshot, split=split,
                    store=store, bounds=bounds, resident_bytes=resident_bytes, retained_bytes=retained)
            frame_call(verify, retained=metadata_bytes((demand, saved)))
            frame_call(admit_workspace, 4 * metadata_bytes(chunk) + metadata_bytes(saved), bounds)
            saved.append(json.loads(encode_wire(chunk, type_name='WorkChunk', bounds=bounds)))
        finally:
            if hold is not None:
                hold.close()
    state = dict(completed_digest=None, work_identity=work_identity(work), input_cursor=None,
        input_origins=[], processed_input=None, output=None, building_chunks=[], ready_chunks=[], retained_chunks=saved)
    prefix = dict(inputs=[], outputs=[], output_positions=[])
    local = dict(schema='demiflow.local_boundary.v3', cut_id=cut.cut_id, work_id=work.work_id,
        plan_revision=cut.plan_revision, inputs=[], outputs=[], pending_inputs=[], gaps=[], state_ids=[],
        prefix=prefix, chunk_state=state)
    frame_call(admit_workspace, 4 * metadata_bytes(local), bounds)
    digest = local_boundary_digest(cut_id=cut.cut_id, work_id=work.work_id,
        plan_revision=cut.plan_revision, inputs=[], outputs=[], pending_inputs=[], state_digests={},
        bounds=bounds, prefix=prefix, chunk_progress=saved_progress(state, bounds=bounds))
    raw = encode_local_boundary(local, bounds=bounds)
    check_stop()
    ref = _put_verified(store, raw, media_type=LOCAL_BOUNDARY_MEDIA_V3)
    check_stop()
    return ref, decode_local_boundary(raw, bounds=bounds), digest


def _save_completed_records(records, *, rows, logical_bytes, store, bounds, partition,
                            check_stop, frame_call, maximum_frame_bytes):
    """Stream the full original body; reconcile the actual writer on all exits."""
    from demiflow.execution.contracts.record_codec import frame_parts
    from demiflow.execution.storage.segments import RecordBlocks
    blocks = RecordBlocks(store, bounds, partition, check_stop=check_stop, partitioned=False,
                          frame_call=frame_call, metadata_accounted=False, reconcile_tail=True)
    count = logical = encoded = 0
    iterator = iter(records)
    try:
        for record in iterator:
            check_stop()
            count += 1
            logical += record.encoded_bytes
            if count > rows or logical > logical_bytes:
                raise DataflowError('CORRUPT_ARTIFACT', 'Completed body exceeds its original rows or logical bytes')
            size, parts = frame_call(frame_parts, record, bounds, retained=blocks.retained_bytes)
            try:
                if encoded + size > maximum_frame_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Completed body exceeds its original reliable frame bound')
                blocks.append_parts(record, parts, size=size)
                encoded += size
            finally:
                parts.close()
        record = None
        if (count, logical) != (rows, logical_bytes):
            raise DataflowError('CORRUPT_ARTIFACT', 'Completed body omits original rows or logical bytes')
        check_stop()
        keys = blocks.prepare_blocks()
        if len(keys) != 1:
            raise DataflowError('FENCED', 'Completed body changed its original independent layout')
        tag, ref, actual_rows, actual_bytes = blocks.seal_block(keys[0])
        if tag is not None or (actual_rows, actual_bytes) != (count, encoded):
            raise DataflowError('CORRUPT_ARTIFACT', 'Completed material differs from its actual sealed forest')
        check_stop()
        return ref, actual_rows, actual_bytes
    finally:
        record = None
        try:
            close = getattr(iterator, 'close', None)
            if close is not None:
                close()
        finally:
            iterator = records = None
            blocks.close()


def _read_boundary_material(contribution, *, work, graph, physical, store, bounds, completion=None):
    """Read the exact saved input/output/state triple, without live Worker state.

    The digest uses each original kernel member's bytes, never its aggregate
    pack reference. The caller compares this value with authenticated capture
    facts during publication, or with the original ACK authority on recovery.
    """
    ref = contribution.local_boundary_ref
    if contribution.schema not in ('demiflow.dataflow_cut_contribution.v5', 'demiflow.dataflow_cut_contribution.v6',
                                    'demiflow.dataflow_cut_contribution.v7') or ref is None:
        raise DataflowError('INVALID_CONTRACT', 'Local validation requires an explicit saved boundary')
    if ref.size_bytes > min(bounds.max_state_bytes, bounds.max_control_bytes):
        raise DataflowError('BUDGET_EXCEEDED', 'Local boundary exceeds its original metadata bound')
    boundary = decode_local_boundary(b''.join(read_sealed_chunks(store, ref, media_type=ref.media_type,
        max_bytes=bounds.max_control_bytes)), bounds=bounds)
    from demiflow.execution.contracts.local_boundary import (LOCAL_BOUNDARY_SCHEMA, LOCAL_BOUNDARY_MEDIA,
        LOCAL_BOUNDARY_SCHEMA_V2, LOCAL_BOUNDARY_MEDIA_V2, LOCAL_BOUNDARY_SCHEMA_V3, LOCAL_BOUNDARY_MEDIA_V3,
        LOCAL_BOUNDARY_SCHEMA_V4, LOCAL_BOUNDARY_MEDIA_V4)
    media = {LOCAL_BOUNDARY_SCHEMA: LOCAL_BOUNDARY_MEDIA, LOCAL_BOUNDARY_SCHEMA_V2: LOCAL_BOUNDARY_MEDIA_V2,
             LOCAL_BOUNDARY_SCHEMA_V3: LOCAL_BOUNDARY_MEDIA_V3, LOCAL_BOUNDARY_SCHEMA_V4: LOCAL_BOUNDARY_MEDIA_V4}
    if media[boundary['schema']] != ref.media_type:
        raise DataflowError('CORRUPT_ARTIFACT', 'Local boundary schema differs from its original material type')
    if (boundary['cut_id'] != contribution.cut_id or boundary['work_id'] != work.work_id
            or boundary['plan_revision'] != physical.plan_revision):
        raise DataflowError('FENCED', 'Saved boundary differs from its original logical work')
    stage = next((item for item in physical.stages if item.stage_id == work.stage_id), None)
    if stage is None or work.partition_id not in stage.partitions:
        raise DataflowError('FENCED', 'Saved work has no original sealed stage')
    completed = (boundary['schema'] == LOCAL_BOUNDARY_SCHEMA_V3
                 and boundary['chunk_state']['completed_digest'] is not None)
    owners = {node.occurrence_id for node in graph.nodes
              if node.occurrence_id in stage.occurrences and node.kind not in ('source', 'terminal')}
    completed_whole = boundary['schema'] == LOCAL_BOUNDARY_SCHEMA_V4
    if completed_whole and (contribution.schema != 'demiflow.dataflow_cut_contribution.v7'
                            or contribution.completion_ref is None or work.chunk is not None):
        raise DataflowError('FENCED', 'Completed whole boundary lacks its original versioned contribution')
    expected = set(contribution.operator_states) if completed_whole else set() if completed else owners
    if (set(boundary['state_ids']) != expected or not expected <= owners
            or not expected <= set(contribution.operator_states)):
        raise DataflowError('CORRUPT_ARTIFACT', 'Local boundary omits or adds an original kernel state owner')
    state_digests = {}
    for occurrence in boundary['state_ids']:
        raw = read_kernel_image(store, contribution.operator_states[occurrence], bounds,
                                occurrence=occurrence, partition=work.partition_id)
        state_digests[occurrence] = hashlib.sha256(raw).hexdigest()
        del raw
    from demiflow.execution.contracts.checkpoint import cursor_json
    sources = {item.split_id: cursor_json(item) for item in contribution.sources}
    saved_sources = {}
    for value in boundary['inputs']:
        if value['stream']['kind'] == 'source':
            split = value['stream']['split_id']
            if split in saved_sources:
                raise DataflowError('CORRUPT_ARTIFACT', 'Local boundary repeats a source split')
            saved_sources[split] = thaw_json(value['cursor'])
    completed_source = boundary['schema'] == LOCAL_BOUNDARY_SCHEMA_V3 and _source_completion(completion)
    if completed_source:
        _validate_completed_source_local(boundary, contribution, completion, work=work,
            physical=physical, store=store, bounds=bounds)
    elif saved_sources != sources:
        raise DataflowError('CORRUPT_ARTIFACT', 'Saved source cursors differ from the fixed local boundary')
    return boundary, state_digests


def _digest(contribution, boundary, state_digests, *, physical, bounds):
    from demiflow.execution.contracts.chunk_boundary import saved_progress
    progress = (saved_progress(boundary['chunk_state'], bounds=bounds)
                if boundary['schema'] == 'demiflow.local_boundary.v3' else None)
    return local_boundary_digest(cut_id=contribution.cut_id, work_id=contribution.work_id,
        plan_revision=physical.plan_revision, inputs=boundary['inputs'], outputs=boundary['outputs'],
        pending_inputs=boundary['pending_inputs'], state_digests=state_digests, bounds=bounds,
        prefix=boundary.get('prefix'), chunk_progress=progress,
        completed_digest=boundary.get('completed_digest'))


def read_saved_boundary(contribution, *, work, graph, physical, store, bounds, completion=None):
    """Strict candidate validation against the actual original live identity."""
    boundary, state_digests = _read_boundary_material(contribution, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds, completion=completion)
    if boundary['schema'] == 'demiflow.local_boundary.v4':
        from demiflow.execution.contracts.dataflow_codec import wire_digest
        original, original_digests = _completed_boundary_facts(completion, work=work, graph=graph,
            physical=physical, store=store, bounds=bounds)
        if (boundary['completed_digest'] != wire_digest(completion, 'WorkCompletion', bounds)
                or {key: value for key, value in boundary.items() if key not in
                    ('schema', 'cut_id', 'plan_revision', 'completed_digest')}
                   != {key: value for key, value in original.items() if key != 'schema'}
                or original_digests != state_digests
                or contribution.operator_states != completion.operator_states):
            raise DataflowError('FENCED', 'Completed whole material changed its original completion facts')
    elif boundary['schema'] == 'demiflow.local_boundary.v3':
        from demiflow.execution.contracts.chunk_boundary import completed_identity, work_identity
        from demiflow.execution.contracts.dataflow_codec import wire_digest
        state = thaw_json(boundary['chunk_state'])
        completed = state['completed_digest'] is not None
        if completed:
            if state['completed_digest'] != completed_identity(work, completion, bounds=bounds):
                raise DataflowError('FENCED', 'Completed material changed its registered completion digest')
        elif completion is not None and not _source_completion(completion):
            raise DataflowError('FENCED', 'Completed material cannot masquerade as active progress')
        if state['work_identity'] != work_identity(work) or state['input_origins'] != [
                wire_digest(ref, type(ref).__name__, bounds) for ref in (() if completed else work.input_refs)]:
            raise DataflowError('FENCED', 'Chunk boundary changed its original work or input membership')
    elif completion is not None:
        raise DataflowError('FENCED', 'Completed material requires its explicit original chunk boundary')
    return boundary, _digest(contribution, boundary, state_digests, physical=physical, bounds=bounds)


def read_confirmed_chunk_boundary(contribution, *, image, graph, physical, store, bounds, completion=None):
    """Read material from 13's independently authenticated exact ACK image.

    This entry grants no recovery authority. The original coordinator first
    reads its journal ACK and compares the entire original prepared image.
    Candidate/contribute_saved never calls this material-projection reader.
    """
    from dataclasses import asdict
    from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA
    from demiflow.execution.contracts.chunk_boundary import work_identity, completed_identity
    from demiflow.execution.contracts.dataflow import ArtifactRef, RecoveryImage
    work = image.cut.work_specs.get(contribution.work_id) if type(image) is RecoveryImage else None
    if (type(image) is not RecoveryImage or image.schema != IMAGE_SCHEMA or work is None
            or contribution not in image.contributions or contribution.cut_id != image.cut.cut_id
            or contribution.local_boundary_ref not in image.material_roots
            or contribution.chunk != work.chunk):
        raise DataflowError('FENCED', 'Confirmed chunk boundary differs from the original image membership')
    boundary, state_digests = _read_boundary_material(contribution, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds, completion=completion)
    if boundary['schema'] != 'demiflow.local_boundary.v3':
        raise DataflowError('FENCED', 'Confirmed chunk needs its original v3 boundary')
    state = thaw_json(boundary['chunk_state'])
    if state['work_identity'] != work_identity(work):
        raise DataflowError('FENCED', 'Confirmed material changed original work or source range')
    if state['completed_digest'] is not None:
        if contribution.completion_ref is None or contribution.work_id in image.resume_work_ids:
            raise DataflowError('FENCED', 'Completed material cannot resume computation')
        completed_identity(work, completion, bounds=bounds)  # Original closed logical coordinates.
        output = next(iter(completion.channels.values()), None)
        saved = state['output']
        if (len(completion.channels) > 1 or (output is None) != (saved is None)
                or output is not None and (type(output['root_ref']) is not ArtifactRef
                    or (asdict(output['root_ref']), output['rows'], output['encoded_bytes']) !=
                       (saved['root_ref'], saved['rows'], saved['encoded_bytes']))):
            raise DataflowError('FENCED', 'Confirmed completion changed its saved output material or range')
    elif _source_completion(completion):
        if contribution.work_id in image.resume_work_ids:
            raise DataflowError('FENCED', 'Completed source material cannot resume source reading')
    else:
        if completion is not None or contribution.completion_ref is not None:
            raise DataflowError('FENCED', 'Active boundary cannot acquire a completed projection')
        if work.chunk is not None and state['input_cursor']['input_refs'] != [asdict(ref) for ref in work.input_refs]:
            raise DataflowError('FENCED', 'Confirmed work changed its original saved input material')
    return boundary, _digest(contribution, boundary, state_digests, physical=physical, bounds=bounds)


def read_dispatched_chunk_boundary(contribution, *, work, graph, physical, store, bounds):
    """Validate one already-authorized restore reference, never an arbitrary image.

    03 selects it only from 13's exact ACK; 09 first binds the new original
    work/epoch and exact registered restore_ref. This reader grants neither.
    """
    from dataclasses import asdict
    from demiflow.execution.contracts.chunk_boundary import work_identity
    if (contribution.schema != 'demiflow.dataflow_cut_contribution.v6'
            or contribution.work_id != work.work_id or contribution.chunk != work.chunk
            or contribution.completion_ref is not None):
        raise DataflowError('FENCED', 'Dispatched chunk restore is not the original active work')
    boundary, digests = _read_boundary_material(contribution, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds)
    if boundary['schema'] != 'demiflow.local_boundary.v3':
        raise DataflowError('FENCED', 'Chunk restore needs its original v3 boundary')
    state = thaw_json(boundary['chunk_state'])
    if (state['completed_digest'] is not None or state['work_identity'] != work_identity(work)
            or work.chunk is not None and state['input_cursor']['input_refs'] != [asdict(ref) for ref in work.input_refs]):
        raise DataflowError('FENCED', 'Dispatched chunk changed its original saved material or identity')
    return boundary, _digest(contribution, boundary, digests, physical=physical, bounds=bounds)
