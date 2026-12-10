"""Closed compiler proof for independently saved logical operator units.

The proof describes finite workspace inside existing grants. It does not
activate the protocol, construct an owner or authorize a candidate.
"""
from .dataflow_errors import DataflowError
from .local_boundary import _Budget, _fields, _freeze, _id, _uint

LEGACY_SCHEMA = 'demiflow.operator_checkpoint_spec.v1'
SCHEMA = 'demiflow.operator_checkpoint_spec.v2'
GROUP_SCHEMA = 'demiflow.operator_checkpoint_spec.v3'
EXPANSION_SCHEMA = 'demiflow.operator_checkpoint_spec.v4'
PAYLOAD_SCHEMA = 'demiflow.operator_checkpoint_spec.v5'
DEMAND_SCHEMA = 'demiflow.operator_checkpoint_spec.v6'
CLOSE_SCHEMA = 'demiflow.operator_checkpoint_spec.v7'
CAPACITY_SCHEMA = 'demiflow.operator_checkpoint_spec.v8'
STATE_CAPACITY_SCHEMA = 'demiflow.operator_checkpoint_spec.v9'
IMAGE_CAPACITY_SCHEMA = 'demiflow.operator_checkpoint_spec.v10'
FINITE_REPLAY_SCHEMA = 'demiflow.operator_checkpoint_spec.v11'
INPUT_CAPACITY_SCHEMA = 'demiflow.operator_checkpoint_spec.v12'
SPOOL_INDEX_SCHEMA = 'demiflow.operator_checkpoint_spec.v13'
VALUE_DEPENDENCY_SCHEMA = 'demiflow.operator_checkpoint_spec.v14'
ATTEMPT_ONLY_SCHEMA = 'demiflow.operator_checkpoint_spec.v15'
# v16 funds cooperative run close in the existing directed-demand grammar.
# Older plans keep their original resource proof and cannot acquire this right.
RUN_CLOSE_SCHEMA = 'demiflow.operator_checkpoint_spec.v16'
RUN_CLOSE_CAPACITY_SCHEMA = 'demiflow.operator_checkpoint_spec.v17'
RUN_CLOSE_SCHEMAS = (RUN_CLOSE_SCHEMA, RUN_CLOSE_CAPACITY_SCHEMA)
ATTEMPT_ONLY_SCHEMAS = (ATTEMPT_ONLY_SCHEMA, RUN_CLOSE_CAPACITY_SCHEMA)
VALUE_DEPENDENCY_SCHEMAS = (VALUE_DEPENDENCY_SCHEMA, *ATTEMPT_ONLY_SCHEMAS)
SPOOL_INDEX_SCHEMAS = (SPOOL_INDEX_SCHEMA, *VALUE_DEPENDENCY_SCHEMAS)
INPUT_CAPACITY_SCHEMAS = (INPUT_CAPACITY_SCHEMA, *SPOOL_INDEX_SCHEMAS)
FINITE_REPLAY_SCHEMAS = (FINITE_REPLAY_SCHEMA, *INPUT_CAPACITY_SCHEMAS)
IMAGE_CAPACITY_SCHEMAS = (IMAGE_CAPACITY_SCHEMA, *FINITE_REPLAY_SCHEMAS)
STATE_CAPACITY_SCHEMAS = (STATE_CAPACITY_SCHEMA, *IMAGE_CAPACITY_SCHEMAS)
CAPACITY_SCHEMAS = (CAPACITY_SCHEMA, *STATE_CAPACITY_SCHEMAS)
CLOSE_SCHEMAS = (CLOSE_SCHEMA, RUN_CLOSE_SCHEMA, *CAPACITY_SCHEMAS)
DEMAND_SCHEMAS = (DEMAND_SCHEMA, *CLOSE_SCHEMAS)
PAYLOAD_SCHEMAS = (PAYLOAD_SCHEMA, *DEMAND_SCHEMAS)
EXPANSION_SCHEMAS = (EXPANSION_SCHEMA, *PAYLOAD_SCHEMAS)
GROUP_SCHEMAS = (GROUP_SCHEMA, *EXPANSION_SCHEMAS)
RESTORE_SCHEMAS = (SCHEMA, *GROUP_SCHEMAS)
LEGACY_UNIT_LIMITS = (
    'input_streams', 'input_ranges', 'pending_inputs', 'output_streams', 'output_rows', 'output_ranges', 'output_segments',
    'progress_bytes', 'output_bytes', 'handoff_bytes', 'snapshot_metadata_bytes', 'spool_metadata_bytes',
    'image_bytes', 'image_workspace_bytes', 'capture_bytes', 'save_bytes',
    'work_wire_bytes', 'control_bytes', 'source_window_bytes',
)
UNIT_LIMITS = (*LEGACY_UNIT_LIMITS, 'restore_metadata_bytes', 'restore_workspace_bytes', 'restore_carrier_workspace_bytes')


def operator_finite_frame_capacity(limits):
    """Bound a measured saved frame with its finite route wrapper.

    The original frame writer admits the complete untargeted Record. Finite
    transport adds one target identifier (at most 128 characters, including
    worst-case six-byte JSON escapes) and its field delimiters. Revision 4
    checks this same bound before appending; older sealed plans are unchanged.
    This is one frame's capacity, not the full finite channel's row extent.
    """
    capacity = limits.get('format_capacity_bytes')
    return capacity + 1024 if capacity is not None and limits.get('progress_revision', 0) >= 4 else None


def operator_input_capacity(kernel, limits):
    """Bind a proved local producer's complete Record bound to input credit.

    The physical-plan owner must recompute this bound from every original
    local input before using it. Only optional default input credit changes;
    output, state, callback concurrency and the codec scratch remain intact.
    A zero bound or an older sealed proof preserves the original kernel.
    """
    size = limits.get('input_resident_bytes', 0)
    if not size:
        return kernel
    from dataclasses import replace
    from .dataflow import thaw_json
    config = thaw_json(kernel.configuration)
    credit, minimum = config.get('call_input_min_bytes'), config.get('codec_min_bytes')
    if (type(size) is not int or type(credit) is not int or type(minimum) is not int
            or not 0 < size <= credit < minimum or 'call_output_min_bytes' not in config):
        raise DataflowError('FENCED', 'Operator input capacity lacks its original default call credit')
    config['call_input_min_bytes'] = size
    config['codec_min_bytes'] = minimum - credit + size
    return replace(kernel, configuration=config)


def validate_operator_output_limits(outputs, *, limits):
    """Check decoded output descriptors against their sealed owner counts.

    Range ceilings apply separately to cumulative coverage and each of the
    segment coverage/selection arrays. Shared fan-out segments still have one
    descriptor per route; those descriptors all consume the declared budget.
    This check grants neither output durability nor permission to reclaim it.
    """
    counts = [len(outputs), 0, 0, 0, 0]
    for output in outputs:
        counts[1] += len(output['coverage'])
        counts[2] += len(output['segments'])
        for segment in output['segments']:
            from .operator_checkpoint import operator_output_index
            if operator_output_index(segment) is not None and not limits.get('spool_index_roots', 0):
                raise DataflowError('FENCED', 'Indexed output lacks its sealed original spool proof')
            counts[3] += len(segment['coverage'])
            counts[4] += len(segment['selection'])
    ceilings = (limits['output_streams'], limits['output_ranges'], limits['output_segments'],
                limits['output_ranges'], limits['output_ranges'])
    if any(count > maximum for count, maximum in zip(counts, ceilings)):
        raise DataflowError('BUDGET_EXCEEDED',
            'Operator output descriptors exceed their sealed owner counts '
            f'(actual={tuple(counts)}, limits={ceilings})')


def freeze_operator_checkpoint_spec(value, *, stages, bounds):
    """Detach a complete unit inventory and check its workspace arithmetic.

    One physical Saver shares the largest capture/save peak; a shared-state
    group keeps all its frozen member captures simultaneously. Live progress,
    output windows and candidate metadata coexist across every admitted unit;
    these are summed rather than divided among operators. Stage residency is
    checked by 04 against the original business and physical-instance costs.
    """
    budget = _Budget(bounds)
    value = budget.copy(value)
    _fields(value, ('schema', 'units', 'stages', 'driver_workspace_bytes',
            *(('groups',) if value.get('schema') in GROUP_SCHEMAS else ())))
    if value['schema'] not in (LEGACY_SCHEMA, *RESTORE_SCHEMAS):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown operator checkpoint specification')
    _uint(value['driver_workspace_bytes'], positive=True)
    if value['driver_workspace_bytes'] > bounds.max_resident_bytes:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Operator verification exceeds original resident capacity')
    owners = {occ: stage.stage_id for stage in stages for occ in stage.occurrences}
    if type(value['units']) is not dict or set(value['units']) != set(owners):
        raise DataflowError('FENCED', 'Operator checkpoint inventory differs from the physical occurrences')
    expected = {}
    for occurrence, unit in value['units'].items():
        _id(occurrence)
        _fields(unit, ('stage_id', 'scope_kind', 'state_adapter', 'inputs', 'outputs', 'limits'))
        if unit['stage_id'] != owners[occurrence]:
            raise DataflowError('FENCED', 'Operator checkpoint unit changed its original stage')
        if (unit['scope_kind'] not in ('source', 'partition', 'chunk')
                or unit['state_adapter'] not in ('source', 'kernel', 'terminal')):
            raise DataflowError('INVALID_CONTRACT', 'Operator checkpoint unit has no supported state owner')
        for name in ('inputs', 'outputs'):
            edges = budget.items(unit[name])
            for edge in edges:
                _id(edge)
            if edges != sorted(set(edges)):
                raise DataflowError('INVALID_CONTRACT', 'Operator logical edges must be sorted and unique')
        limits = unit['limits']
        fields = UNIT_LIMITS if value['schema'] in RESTORE_SCHEMAS else LEGACY_UNIT_LIMITS
        if value['schema'] in EXPANSION_SCHEMAS:
            fields = (*fields, 'output_payload_bytes')
        if value['schema'] in PAYLOAD_SCHEMAS:
            fields = (*fields, 'row_payload_bytes')
        if value['schema'] in CAPACITY_SCHEMAS:
            fields = (*fields, 'format_capacity_bytes')
        if value['schema'] in FINITE_REPLAY_SCHEMAS:
            fields = (*fields, 'replay_root_count')
        if value['schema'] in INPUT_CAPACITY_SCHEMAS:
            fields = (*fields, 'input_resident_bytes')
        if value['schema'] in SPOOL_INDEX_SCHEMAS:
            fields = (*fields, 'spool_index_roots')
        if 'progress_revision' in limits:
            fields = (*fields, 'progress_revision')
            if type(limits['progress_revision']) is not int or limits['progress_revision'] not in (1, 2, 3, 4, 5):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown input progress memory proof revision')
        _fields(limits, fields)
        for name, count in limits.items():
            _uint(count)
            if name == 'row_payload_bytes' and count > bounds.max_row_bytes:
                raise DataflowError('FENCED', 'Closed payload exceeds the original row limit')
            maximum = bounds.max_resident_bytes if name.endswith('_bytes') else bounds.max_pending_events
            if count > maximum:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Operator unit exceeds its original finite envelope')
        if (limits['image_bytes'] > bounds.max_state_bytes or not limits['output_rows']
                or limits['capture_bytes'] < limits['image_bytes'] + limits['output_bytes']
                or not 0 < limits['work_wire_bytes'] <= bounds.max_control_bytes or limits['control_bytes'] < 4096
                or limits['snapshot_metadata_bytes'] < 4096 or limits['spool_metadata_bytes'] < 4096):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Operator unit omits simultaneous capture or metadata')
        if value['schema'] in CAPACITY_SCHEMAS and not limits['format_capacity_bytes']:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Measured operator format requires a positive physical window')
        if value['schema'] in FINITE_REPLAY_SCHEMAS:
            from .operator_replay_index import MAX_ROOTS
            if not 0 < limits['replay_root_count'] <= MAX_ROOTS:
                raise DataflowError('FENCED', 'Replay roots exceed the original index grammar')
        if limits.get('spool_index_roots', 0):
            from .operator_replay_index import MAX_ROOTS
            if limits['spool_index_roots'] != MAX_ROOTS or unit['state_adapter'] != 'kernel':
                raise DataflowError('FENCED', 'Output index requires its sealed original kernel owner')
        from .operator_checkpoint_control import operator_checkpoint_control_bound
        request = operator_checkpoint_control_bound(work_wire_bytes=limits['work_wire_bytes'],
            canonical_work_wire=limits.get('progress_revision', 0) >= 3)
        if (request is None or request.encoded_bytes > min(bounds.max_control_bytes, bounds.max_state_bytes)
                or limits['control_bytes'] < 4096 + request.peak_bytes):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Operator unit omits its original asynchronous control owners')
        if ((unit['state_adapter'] == 'kernel') != bool(limits['image_bytes'])
                or bool(limits['image_bytes']) != bool(limits['image_workspace_bytes'])
                or unit['state_adapter'] == 'source' and any(limits[name] for name in
                    ('input_streams', 'input_ranges', 'pending_inputs'))):
            raise DataflowError('INVALID_CONTRACT', 'Operator state and input limits differ from their original adapter')
        from .execution_shares import source_unit_window_bound
        if unit['state_adapter'] == 'source':
            source = source_unit_window_bound(bounds=bounds)
            if source is None or limits['source_window_bytes'] < 4096 + source.peak_bytes:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Source unit omits its original grant metadata')
        elif limits['source_window_bytes']:
            raise DataflowError('FENCED', 'A source-free unit cannot reserve source grant metadata')
        stage = expected.setdefault(unit['stage_id'], dict(resident_bytes=0, capture_bytes=0, save_bytes=0))
        stage['resident_bytes'] += (limits['progress_bytes'] + limits['output_bytes']
            + limits['handoff_bytes']
            + limits['snapshot_metadata_bytes'] + limits['spool_metadata_bytes'] + limits['control_bytes']
            + limits['source_window_bytes'])
        stage['capture_bytes'] = max(stage['capture_bytes'], limits['capture_bytes'])
        stage['save_bytes'] = max(stage['save_bytes'], limits['save_bytes'], limits['image_workspace_bytes'])
    if len({unit['limits'].get('progress_revision', 0) for unit in value['units'].values()}) > 1:
        raise DataflowError('FENCED', 'Operator input progress mixes proof revisions')
    if value['schema'] in RESTORE_SCHEMAS:
        for stage_id, stage in expected.items():
            members = [unit['limits'] for unit in value['units'].values() if unit['stage_id'] == stage_id]
            if any(member['restore_metadata_bytes'] < 4096 or member['restore_workspace_bytes'] < 4096
                   or member['restore_carrier_workspace_bytes'] < 4096
                   for member in members):
                raise DataflowError('RESOURCE_INFEASIBLE', 'Operator unit omits its original cold restore owners')
            stage['restore_bytes'] = sum(member['restore_metadata_bytes'] for member in members) + max(
                max(member['restore_workspace_bytes'] for member in members),
                sum(member['restore_carrier_workspace_bytes'] for member in members))
    if value['schema'] in GROUP_SCHEMAS:
        groups = budget.items(value.get('groups'))
        used = set()
        if not groups and value['schema'] == GROUP_SCHEMA:
            raise DataflowError('INVALID_CONTRACT', 'Atomic checkpoint proof requires original shared groups')
        for group in groups:
            group = budget.items(group)
            if len(group) < 2 or len(set(group)) != len(group):
                raise DataflowError('INVALID_CONTRACT', 'Atomic checkpoint members must be distinct')
            for occ in group:
                _id(occ)
            if any(occ not in owners or occ in used for occ in group):
                raise DataflowError('FENCED', 'Atomic checkpoint group changes original ownership')
            used.update(group)
            stage_ids = {owners[occ] for occ in group}
            if len(stage_ids) != 1 or any(value['units'][occ]['state_adapter'] != 'kernel' for occ in group):
                raise DataflowError('FENCED', 'Shared checkpoint boundary requires one original kernel work')
            stage = expected[next(iter(stage_ids))]
            stage['capture_bytes'] = max(stage['capture_bytes'],
                sum(value['units'][occ]['limits']['capture_bytes'] for occ in group))
    if type(value['stages']) is not dict or value['stages'] != expected:
        raise DataflowError('FENCED', 'Operator checkpoint stage peaks differ from their original unit owners')
    for peak in expected.values():
        if sum(peak.values()) > bounds.max_resident_bytes:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Simultaneous operator owners exceed original resident capacity')
    return _freeze(value)
