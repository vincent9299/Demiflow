"""Pure maxima of the closed chunk grammar, without live owners or grants."""
from types import MappingProxyType

from .dataflow import ChunkPolicy, CONTROL_INT_MAX
from .dataflow_errors import DataflowError
from .record_codec import _json_shape, json_metadata_memory_bound, metadata_structure_bound


def chunk_metadata_bounds(policy, *, source_cursor_bytes, transfer_bytes,
                          input_refs, channels, buffers, effects, sinks, bounds,
                          source_cursor_memory=None, transfer_memory=None,
                          source_window_grants=0, work_satisfaction_bytes=0,
                          work_satisfaction_memory=None,
                          completion_schema='demiflow.work_completion.v3',
                          work_satisfactions_bytes=None, work_satisfactions_memory=None):
    """Bound all five W roles using source/transport owner-proved field widths.

    Returns encoded maxima for WorkChunk, PartitionWork, WorkCompletion and
    ChunkFrontier, plus the original JSON decoder's structural memory ceiling.
    Active PartitionWork occupies W even though its carrier is CutRequest.
    Counts are sealed cardinalities, never live credit or sampled observations.
    No reference is synthesized as available runtime material here.
    Original downstream chunk work has no source grants. Any other caller must
    supply its proved maximum retained grant count, independently of W.
    work_satisfaction_bytes=0 proves that the new optional member is absent;
    callers that can stop work must supply its complete finite maximum. None
    means unknown and produces no proof. Actual samples are not maxima.
    v4 callers must supply completion_schema and the complete required
    work_satisfactions_bytes array ceiling (including an empty array); its
    stable occurrence count comes from the original graph, not live samples.
    """
    if completion_schema not in ('demiflow.work_completion.v3','demiflow.work_completion.v4','demiflow.work_completion.v5'):
        raise DataflowError('INVALID_CONTRACT','Unknown chunk completion proof version')
    multi=completion_schema.endswith(('.v4','.v5'))
    if multi:
        if work_satisfaction_bytes:
            raise DataflowError('INVALID_CONTRACT','New completion cannot prove a historical single fact')
        if work_satisfactions_bytes is None:return None
        if type(work_satisfactions_bytes) is not int or work_satisfactions_bytes<2:
            raise DataflowError('INVALID_CONTRACT','The required satisfaction array needs its full proven width')
        work_satisfaction_bytes=work_satisfactions_bytes
        work_satisfaction_memory=work_satisfactions_memory
    elif work_satisfactions_bytes is not None or work_satisfactions_memory is not None:
        raise DataflowError('INVALID_CONTRACT','Historical completion cannot acquire a multi-Limit proof')
    satisfaction_key='work_satisfactions' if multi else 'work_satisfaction'
    if type(policy) is not ChunkPolicy:
        raise DataflowError('INVALID_CONTRACT', 'Chunk metadata needs a typed candidate policy')
    if work_satisfaction_bytes is None:
        return None
    values = (source_cursor_bytes, transfer_bytes, input_refs, channels, buffers, effects, sinks, work_satisfaction_bytes)
    if any(type(value) is not int or not 0 <= value <= CONTROL_INT_MAX for value in values):
        raise DataflowError('INVALID_CONTRACT', 'Chunk metadata requires bounded owner proofs')
    if not source_cursor_bytes or not transfer_bytes:
        return None
    if (max(input_refs, channels, buffers, effects, sinks, policy.max_pending_chunks) > bounds.max_pending_events
            or len(policy.source_split_ids) > bounds.max_partitions):
        return None
    for value in (source_cursor_memory, transfer_memory, work_satisfaction_memory):
        if value is not None and (type(value) is not int or not 0 < value <= CONTROL_INT_MAX):
            raise DataflowError('INVALID_CONTRACT', 'Chunk metadata resident proof must be positive and bounded')
    from .execution_shares import source_window_usage_bounds
    usage = source_window_usage_bounds(source_window_grants, bounds=bounds)
    if usage is None:
        return None
    source_memory = source_cursor_memory if source_cursor_memory is not None else json_metadata_memory_bound(source_cursor_bytes)
    transfer_memory = transfer_memory if transfer_memory is not None else json_metadata_memory_bound(transfer_bytes)
    maximum = CONTROL_INT_MAX
    ref = dict(digest='f' * 64, size_bytes=maximum, store_id='s' * 128,
               key='\x01' * 1024, media_type='\x01' * 256)
    def size(value):
        return _json_shape(value, bounds.max_control_bytes)[0]
    def typed(name, payload=None):
        return dict(type=name, payload=payload)
    try:
        reference = size(ref)
        material = max(size(typed('ArtifactRef')) - 4 + reference,
                       size(typed('TransferBlock')) - 4 + transfer_bytes)
        wc = dict(schema='demiflow.work_chunk.v1', domain_id='f' * 64,
            split_ordinal=maximum, chunk_ordinal=maximum, input_ref=None,
            start_cursor=None, end_cursor=None, row_count=maximum,
            encoded_bytes=maximum, last_in_split=False)
        chunk_bytes = size(wc) - 12 + material + 2 * source_cursor_bytes
        work = dict(schema='demiflow.partition_work.v1', work_id='f' * 64,
            stage_id='s' * 128, partition_id='p' * 128,
            source_split_ids=['f' * 64] * len(policy.source_split_ids),
            input_refs=[None] * input_refs, chunk=None)
        work_bytes = size(work) - 4 * (1 + input_refs) + chunk_bytes + input_refs * material
        output = dict(kind='chunk_output', root_ref=None, rows=maximum,
            encoded_bytes=maximum, domain_id='f' * 64, split_ordinal=maximum, chunk_ordinal=maximum)
        output_bytes = size(output) - 4 + material
        completion = dict(schema=completion_schema,
            run_id='r' * 128, action_id='a' * 128, attempt=maximum, fence='f' * 128,
            plan_id='f' * 64, plan_revision=maximum, stage_id='s' * 128,
            partition_id='p' * 128, work_id='f' * 64, participant_id='f' * 64,
            allocation_id='a' * 128, boot_id='b' * 128, assignment_epoch=maximum,
            sources=[None] * len(policy.source_split_ids), operator_states={},
            channels={('c' * 108 + f'{i:020d}'): None for i in range(channels)},
            buffers=[None] * buffers, effects=[None] * effects,
            sinks={('s' * 108 + f'{i:020d}'): None for i in range(sinks)},
            completion_reason='terminal_satisfied', chunk=None,
            boundary_ref=None, source_window_usage=[], terminal_stop_digest='f' * 64)
        completion_bytes = (size(completion) + chunk_bytes - 4
            + len(policy.source_split_ids) * (source_cursor_bytes - 4)
            + channels * (output_bytes - 4) + (buffers + effects + sinks) * (reference - 4)
            + usage['encoded_bytes'] - size([]) + reference - 4)
        if work_satisfaction_bytes:
            completion[satisfaction_key] = None
            completion_bytes += size({satisfaction_key: None}) - 5 + work_satisfaction_bytes
        frontier = dict(schema='demiflow.chunk_frontier.v1', domain_id='f' * 64,
            next_split_ordinal=maximum, next_chunk_ordinal=maximum,
            source_cursors=[None] * len(policy.source_split_ids), ready_work=[], completed={},
            finished=False, building_chunks=[], head_output_rows=maximum,
            released_position=[maximum, maximum], retained_deliveries={})
        # One distinct original position is in exactly one of building, ready,
        # active, completed or retained. Include the largest role plus the
        # complete binding in CutRequest for an active work (no live endpoint).
        evidence = max(reference + size(typed('ArtifactRef')) - 4,
                       completion_bytes + size(typed('WorkCompletion')) - 4)
        active = work_bytes + size(['a' * 128, 'b' * 128, maximum]) + 2 * 68
        slot = max(chunk_bytes + 1, work_bytes + 1, evidence + 68, active)
        frontier_bytes = (size(frontier) + len(policy.source_split_ids) * (source_cursor_bytes - 4)
                          + policy.max_pending_chunks * slot)
        # Satisfaction-bearing completion/frontier use v11, one byte wider.
        # Other completion/frontier use v9; WorkChunk/PartitionWork keep v6.
        def framed(name, count):
            version = (14 if completion_schema.endswith('.v5') else 12 if multi else 11 if work_satisfaction_bytes else 9) if name in ('WorkCompletion', 'ChunkFrontier') else 6
            return size(dict(schema=f'demiflow.runtime_wire.v{version}', type=name, payload=None)) - 4 + count
        result = dict(work_chunk=framed('WorkChunk', chunk_bytes),
                      partition_work=framed('PartitionWork', work_bytes),
                      work_completion=framed('WorkCompletion', completion_bytes),
                      chunk_frontier=framed('ChunkFrontier', frontier_bytes))
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            return None
        raise
    if max(result.values()) > min(bounds.max_control_bytes, bounds.max_state_bytes):
        return None
    # Compose the exact closed metadata trees. Unknown owner subtrees use
    # their explicit bound; encoded bytes are never treated as resident bytes.
    mem = metadata_structure_bound
    none = mem(None)
    reference_memory = mem(ref)
    material_memory = max(mem(typed('ArtifactRef')) - none + reference_memory,
                          mem(typed('TransferBlock')) - none + transfer_memory)
    chunk_memory = mem(wc) - 3 * none + material_memory + 2 * source_memory
    work_memory = mem(work) - (1 + input_refs) * none + chunk_memory + input_refs * material_memory
    output_memory = mem(output) - none + material_memory
    completion_memory = (mem(completion) - (1 + len(policy.source_split_ids) + channels + buffers + effects + sinks) * none
        + chunk_memory + len(policy.source_split_ids) * source_memory + channels * output_memory
        + (buffers + effects + sinks) * reference_memory
        + usage['resident_bytes'] - mem([]) + reference_memory - none)
    if work_satisfaction_bytes:
        completion_memory += (work_satisfaction_memory if work_satisfaction_memory is not None
                              else json_metadata_memory_bound(work_satisfaction_bytes)) - none
    # Mapping and sequence entries include their real bounded key/pointer
    # envelopes; all leaves are charged independently without alias discount.
    evidence_memory = max(reference_memory + mem(typed('ArtifactRef')) - none,
                          completion_memory + mem(typed('WorkCompletion')) - none)
    slot_memory = max(chunk_memory + 64, work_memory + 64, evidence_memory + mem('f' * 64) + 128,
                      work_memory + mem(['a' * 128, 'b' * 128, maximum]) + 2 * mem('f' * 64) + 256)
    frontier_memory = (mem(frontier) + len(policy.source_split_ids) * (source_memory - none)
                       + policy.max_pending_chunks * slot_memory)
    for name, amount in (('work_chunk', chunk_memory), ('partition_work', work_memory),
                         ('work_completion', completion_memory), ('chunk_frontier', frontier_memory)):
        result[name + '_memory'] = mem(dict(schema=('demiflow.runtime_wire.v14' if completion_schema.endswith('.v5') else 'demiflow.runtime_wire.v12' if multi else 'demiflow.runtime_wire.v11') if work_satisfaction_bytes and name in ('work_completion','chunk_frontier') else 'demiflow.runtime_wire.v6', type=name, payload=None)) - none + amount
    result['resident_bytes'] = result['chunk_frontier_memory']
    return MappingProxyType(result)


def _capture_counts(work_units, source_units, window, input_refs, bounds):
    values = work_units, source_units, window, input_refs
    if any(type(value) is not int or not 0 < value <= CONTROL_INT_MAX for value in values) or source_units > work_units:
        raise DataflowError('INVALID_CONTRACT', 'Chunk capture needs sealed unit and W counts')
    count = source_units + (work_units - source_units) * window
    if max(work_units, window, input_refs, count) > bounds.max_pending_events:
        return None
    return count


def _capture_size(value, bounds):
    return _json_shape(value, bounds.max_control_bytes)[0], metadata_structure_bound(value)


def chunk_capture_metadata_component(metadata, *, work_units, source_units, window, input_refs, bounds):
    """Project one domain's variable cut/local costs, without a global cut shell.

    Inputs are 09's original sealed unit counts and this domain's 16 metadata
    proof. Return None when an owner proof is unknown or a finite count exceeds
    the window. No subgraph, physical grant or checkpoint P is synthesized.
    """
    from demiflow.resources.contracts import _plain_mapping
    count = _capture_counts(work_units, source_units, window, input_refs, bounds)
    if count is None or metadata is None:
        return None
    required = ('chunk_frontier', 'partition_work', 'work_completion', 'work_chunk')
    names = (*required, *(name + '_memory' for name in required))
    if _plain_mapping(metadata) is None or any(name not in metadata or type(metadata[name]) is not int
            or not 0 < metadata[name] <= CONTROL_INT_MAX for name in names):
        raise DataflowError('INVALID_CONTRACT', 'Capture component needs complete original format proofs')
    base = lambda value: _capture_size(value, bounds)
    try:
        binding_wire, binding_memory = base(['a' * 128, 'b' * 128, CONTROL_INT_MAX])
        key_wire, key_memory = base('f' * 64)
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            return None
        raise
    entries_wire = count * (metadata['partition_work'] + metadata['work_completion'] + binding_wire + 4 * (key_wire + 4))
    entries_memory = count * (metadata['partition_work_memory'] + metadata['work_completion_memory'] + binding_memory + 4 * (key_memory + 128))
    position = dict(member_index=CONTROL_INT_MAX, frame_position=CONTROL_INT_MAX)
    state = dict(completed_digest='f' * 64, work_identity=None,
        input_cursor=dict(schema='demiflow.chunk-input-cursor.v1', work_id='f' * 64,
            input_refs=[None] * input_refs, **position), input_origins=['f' * 64] * input_refs,
        processed_input=position, output=dict(root_ref=None, rows=CONTROL_INT_MAX, encoded_bytes=CONTROL_INT_MAX),
        building_chunks=[], ready_chunks=[], retained_chunks=[])
    local = dict(schema='demiflow.local_boundary.v3', cut_id='f' * 64, work_id='f' * 64,
        plan_revision=CONTROL_INT_MAX, inputs=[], outputs=[], pending_inputs=[], gaps=[], state_ids=[],
        prefix=dict(inputs=[], outputs=[], output_positions=[]), chunk_state=state)
    try:
        local_wire, local_memory = base(local)
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            return None
        raise
    local_wire += metadata['partition_work'] + max(window, input_refs + 1) * metadata['work_chunk']
    local_memory += metadata['partition_work_memory'] + max(window, input_refs + 1) * metadata['work_chunk_memory']
    result = dict(participants=count, cut_entry_bytes=entries_wire, cut_entry_memory=entries_memory,
        frontier_bytes=metadata['chunk_frontier'] + key_wire + 4,
        frontier_memory=metadata['chunk_frontier_memory'] + key_memory + 128,
        local_bytes=local_wire, local_memory=local_memory, all_local_bytes=count * local_wire,
        coordinator_local_memory=count * (local_memory + metadata['work_completion_memory']),
        unit_local_memory=window * (local_memory + metadata['work_completion_memory']),
        unit_save_memory=4 * local_memory + 2 * local_wire)
    if (max(result.values()) > CONTROL_INT_MAX
            or local_wire > min(bounds.max_control_bytes, bounds.max_state_bytes)):
        return None
    return MappingProxyType(result)


_COMPONENT_FIELDS = frozenset({'participants', 'cut_entry_bytes', 'cut_entry_memory',
    'frontier_bytes', 'frontier_memory', 'local_bytes', 'local_memory', 'all_local_bytes',
    'coordinator_local_memory', 'unit_local_memory', 'unit_save_memory'})
_WHOLE_FIELDS = frozenset({'count', 'partition_work_bytes', 'partition_work_memory',
    'work_completion_bytes', 'work_completion_memory', 'local_bytes', 'local_memory'})


def compose_capture_metadata_bounds(domains, *, whole_units=None, bounds):
    """Compose one global cut from all domain components and outside whole units.

    ``domains`` maps original domain SHA to chunk_capture_metadata_component's
    result. ``whole_units`` maps original stage ID to count plus owner-proved
    partition_work/work_completion/local byte and memory maxima. Missing proofs
    return None. 09 proves whole payload members; 16 adds only the common closed
    cut grammar. Each unit receives the *same* global context; coordinator costs
    count it once. Per-domain W remains distinct. Returned per-unit bounds do
    not reserve resources, duplicate H/P, or infer simultaneous physical owners.
    """
    from demiflow.resources.contracts import _plain_mapping
    from .dataflow import _sha256, _ident
    if domains is None:
        return None
    whole_units = {} if whole_units is None else whole_units
    if (_plain_mapping(domains) is None or _plain_mapping(whole_units) is None
            or len(domains) + len(whole_units) > bounds.max_nodes):
        raise DataflowError('INVALID_CONTRACT', 'Global capture needs bounded original domain/whole maps')
    components, whole = {}, {}
    for key, value in domains.items():
        _sha256(key, 'Capture domain')
        if value is None:
            return None
        if (_plain_mapping(value) is None or set(value) != _COMPONENT_FIELDS
                or any(type(n) is not int or not 0 < n <= CONTROL_INT_MAX for n in value.values())):
            raise DataflowError('INVALID_CONTRACT', 'Invalid original domain format component')
        components[key] = value
    for key, value in whole_units.items():
        _ident(key, 'Whole capture stage')
        if value is None:
            return None
        if (_plain_mapping(value) is None or set(value) != _WHOLE_FIELDS
                or any(type(n) is not int or not 0 < n <= CONTROL_INT_MAX for n in value.values())):
            raise DataflowError('INVALID_CONTRACT', 'Whole capture requires complete owner-proved format limits')
        if value['local_bytes'] > min(bounds.max_control_bytes, bounds.max_state_bytes):
            return None
        whole[key] = value
    count = sum(v['participants'] for v in components.values()) + sum(v['count'] for v in whole.values())
    if not count or count > bounds.max_pending_events:
        return None
    cut = dict(schema='demiflow.dataflow_cut_request.v5', cut_id='f' * 64, sequence=CONTROL_INT_MAX,
        plan_revision=CONTROL_INT_MAX, route_epoch=CONTROL_INT_MAX, final=False, participants=[],
        work_specs={}, work_assignments={}, chunk_frontiers={}, handoff_completions={})
    base = lambda value: _capture_size(value, bounds)
    try:
        cut_wire, cut_memory = base(dict(schema='demiflow.runtime_wire.v11', type='CutRequest', payload=cut))
        binding_wire, binding_memory = base(['a' * 128, 'b' * 128, CONTROL_INT_MAX])
        key_wire, key_memory = base('f' * 64)
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            return None
        raise
    cut_wire += sum(v['frontier_bytes'] + v['cut_entry_bytes'] for v in components.values())
    cut_memory += sum(v['frontier_memory'] + v['cut_entry_memory'] for v in components.values())
    cut_wire += sum(v['count'] * (v['partition_work_bytes'] + v['work_completion_bytes']
        + binding_wire + 4 * (key_wire + 4)) for v in whole.values())
    cut_memory += sum(v['count'] * (v['partition_work_memory'] + v['work_completion_memory']
        + binding_memory + 4 * (key_memory + 128)) for v in whole.values())
    all_local = sum(v['all_local_bytes'] for v in components.values()) + sum(v['count'] * v['local_bytes'] for v in whole.values())
    coordinator = cut_memory + sum(v['coordinator_local_memory'] for v in components.values())
    coordinator += sum(v['count'] * (v['local_memory'] + v['work_completion_memory']) for v in whole.values())
    if (cut_wire > bounds.max_control_bytes or all_local > bounds.max_state_bytes
            or max(cut_memory, coordinator) > CONTROL_INT_MAX):
        return None
    def unit(value, *, chunk):
        return MappingProxyType(dict(local_bytes=value['local_bytes'], local_memory=value['local_memory'],
            unit_capture_memory=cut_memory + (value['unit_local_memory'] if chunk else value['local_memory'] + value['work_completion_memory']),
            unit_save_memory=value['unit_save_memory'] if chunk else 4 * value['local_memory'] + 2 * value['local_bytes']))
    domain_units = {key: unit(value, chunk=True) for key, value in components.items()}
    whole_units = {key: unit(value, chunk=False) for key, value in whole.items()}
    if any(max(value.values()) > CONTROL_INT_MAX for value in (*domain_units.values(), *whole_units.values())):
        return None
    return MappingProxyType(dict(global_cut_bytes=cut_wire, global_cut_memory=cut_memory,
        all_local_bytes=all_local, coordinator_memory=coordinator,
        domains=MappingProxyType(domain_units), whole_units=MappingProxyType(whole_units)))


def chunk_capture_metadata_bounds(metadata, *, work_units, source_units, window, input_refs, bounds):
    """Legacy single-domain query, using the same one-shell global composition."""
    component = chunk_capture_metadata_component(metadata, work_units=work_units, source_units=source_units,
        window=window, input_refs=input_refs, bounds=bounds)
    if component is None:
        return None
    global_ = compose_capture_metadata_bounds({'0' * 64: component}, bounds=bounds)
    if global_ is None:
        return None
    unit = global_['domains']['0' * 64]
    return MappingProxyType({key: global_[key] for key in ('global_cut_bytes', 'global_cut_memory',
        'all_local_bytes', 'coordinator_memory')} | dict(unit))
