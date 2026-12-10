"""An attempt-bound selection of independent heads for one original work.

This is a dispatch carrier, never a checkpoint round or a replacement journal.
13 authenticates the selected heads and original replay; 07 binds its exact
reference to the new work epoch before 09 may read any business state.
"""
from .dataflow import ArtifactRef, thaw_json
from .dataflow_errors import DataflowError
from .local_boundary import _Budget, _fields, _freeze, _id, _digest, _uint
from .operator_checkpoint import (
    MANIFEST_MEDIA_TYPES, decode_operator_unit, decode_operator_output,
    decode_operator_ranges, operator_ranges_contain, operator_unit_id,
    operator_stream_id, operator_ranges_difference, merge_operator_ranges,
)

SCHEMA = 'demiflow.operator_work_restore.v1'
MEDIA = 'application/vnd.demiflow.operator_work_restore.v1'
PAGED_SCHEMA = 'demiflow.operator_work_restore.v2'
PAGED_MEDIA = 'application/vnd.demiflow.operator_work_restore.v2'
ROUTED_SCHEMA = 'demiflow.operator_work_restore.v3'
ROUTED_MEDIA = 'application/vnd.demiflow.operator_work_restore.v3'
BIRTH_SCHEMA = 'demiflow.operator_work_restore.v4'
BIRTH_MEDIA = 'application/vnd.demiflow.operator_work_restore.v4'
MEDIA_TYPES = (MEDIA, PAGED_MEDIA, ROUTED_MEDIA, BIRTH_MEDIA)
SCHEMAS = (SCHEMA, PAGED_SCHEMA, ROUTED_SCHEMA, BIRTH_SCHEMA)


def work_units(physical, work, *, run_id, action_id, bounds):
    """Derive logical units only from the sealed stage and original split set."""
    from .operator_checkpoint import UNIT_SCHEMA
    stage = next((stage for stage in physical.stages if stage.stage_id == work.stage_id), None)
    if (physical.operator_checkpoint is None or stage is None or work.partition_id not in stage.partitions
            or work.chunk is not None):
        raise DataflowError('FENCED', 'Independent restore requires its original whole work')
    result = {}
    for occurrence in stage.occurrences:
        template = physical.operator_checkpoint['units'][occurrence]
        source = template['scope_kind'] == 'source'
        scopes = (tuple(split.split_id for split in physical.splits
                        if split.source_id == occurrence and split.split_id in work.source_split_ids)
                  if source else (work.partition_id,))
        for scope in scopes:
            unit = decode_operator_unit(dict(schema=UNIT_SCHEMA, run_id=run_id, action_id=action_id,
                plan_revision=physical.plan_revision, occurrence_id=occurrence,
                partition_id=work.partition_id, scope_kind=template['scope_kind'], scope_id=scope), bounds=bounds)
            result[operator_unit_id(unit, bounds=bounds)] = unit
    if len(result) > bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Independent restore exceeds its original unit window')
    return result


def decode_operator_restore(value, *, bounds):
    """Validate bounded references and exact replay selections without I/O."""
    from .dataflow_codec import _validate_payload
    value = _Budget(bounds).copy(value)
    birth = value.get('schema') == BIRTH_SCHEMA
    routed = value.get('schema') in (ROUTED_SCHEMA, BIRTH_SCHEMA)
    _fields(value, ('schema', 'run_id', 'action_id', 'attempt', 'fence', 'plan_id',
                    'plan_revision', 'work_id', 'work_digest', 'units', 'replay', *(['upstream'] if routed else []),
                    *(['dispatch_birth'] if birth else [])))
    if value['schema'] not in SCHEMAS:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown independent work restore carrier')
    for key in ('run_id', 'action_id', 'fence'):
        _id(value[key])
    for key in ('plan_id', 'work_id', 'work_digest'):
        _digest(value[key])
    _uint(value['attempt'], positive=True); _uint(value['plan_revision'])
    if birth:
        _fields(value['dispatch_birth'], ('allocation_id', 'boot_id'))
        for key in ('allocation_id', 'boot_id'):
            _id(value['dispatch_birth'][key])
    if type(value['units']) is not dict or not value['units'] or len(value['units']) > bounds.max_pending_events:
        raise DataflowError('INVALID_CONTRACT', 'Independent restore requires bounded original units')
    upstream = value.get('upstream', {})
    if (type(upstream) is not dict or len(upstream) + len(value['units']) > bounds.max_pending_events
            or set(upstream).intersection(value['units'])):
        raise DataflowError('FENCED', 'Independent restore changed its bounded foreign upstream set')
    selected_units = {**value['units'], **upstream}
    for key, selected in selected_units.items():
        _fields(selected, ('unit', 'version', 'issued_version', 'reference'))
        unit = decode_operator_unit(selected['unit'], bounds=bounds)
        if (operator_unit_id(unit, bounds=bounds) != key
                or any(unit[name] != value[name] for name in ('run_id', 'action_id', 'plan_revision'))):
            raise DataflowError('FENCED', 'Independent restore changed its original unit identity')
        _uint(selected['version']); _uint(selected['issued_version'])
        if selected['issued_version'] < selected['version'] or bool(selected['version']) != (selected['reference'] is not None):
            raise DataflowError('FENCED', 'Independent restore lost its confirmed or issued version')
        if selected['reference'] is not None:
            _validate_payload(selected['reference'], 'ArtifactRef')
            if selected['reference']['media_type'] not in MANIFEST_MEDIA_TYPES:
                raise DataflowError('FENCED', 'Independent restore requires its typed original head')
    if type(value['replay']) is not list or len(value['replay']) > bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Independent replay exceeds its original selection window')
    occupied = {}
    for item in value['replay']:
        if value['schema'] != SCHEMA:
            from .operator_replay_index import replay_forest
            _fields(item, ('stream', 'roots'))
            output = decode_operator_output(dict(stream=item['stream'], coverage=[], segments=[]), bounds=bounds)
            stream = operator_stream_id(output['stream'])
            if output['stream']['producer_unit_id'] not in selected_units or stream in occupied:
                raise DataflowError('FENCED', 'Independent restore changed or repeated a replay stream')
            replay_forest(item['roots'], bounds=bounds)
            occupied[stream] = True
            continue
        _fields(item, ('stream', 'descriptor', 'missing'))
        _fields(item['descriptor'], ('segment_id', 'coverage', 'selection', 'material'))
        output = decode_operator_output(dict(stream=item['stream'], coverage=item['descriptor']['coverage'],
            segments=[item['descriptor']]), bounds=bounds)
        missing = decode_operator_ranges(item['missing'], bounds=bounds)
        if (not missing or output['stream']['producer_unit_id'] not in selected_units
                or not operator_ranges_contain(output['coverage'], missing, bounds=bounds)):
            raise DataflowError('FENCED', 'Independent replay changed its selected original range')
        stream = operator_stream_id(output['stream'])
        prior = occupied.get(stream, ())
        if operator_ranges_difference(missing, prior, bounds=bounds) != missing:
            raise DataflowError('FENCED', 'Independent replay repeats its selected original range')
        occupied[stream] = merge_operator_ranges((*prior, *missing), bounds=bounds)
    return _freeze(value)


def validate_operator_restore(value, *, assignment, physical, graph, work, bounds):
    """Authenticate a carrier against the current original granted work."""
    from .dataflow_codec import wire_digest
    value = decode_operator_restore(value, bounds=bounds)
    names = ('run_id', 'action_id', 'attempt', 'fence', 'plan_id', 'plan_revision')
    if (any(value[name] != getattr(assignment, name) for name in names)
            or value['work_id'] != work.work_id
            or value['work_digest'] != wire_digest(work, 'PartitionWork', bounds)
            or {key: item['unit'] for key, item in value['units'].items()} != work_units(
                physical, work, run_id=assignment.run_id, action_id=assignment.action_id, bounds=bounds)):
        raise DataflowError('FENCED', 'Independent restore differs from its current assigned work')
    if value['schema'] == BIRTH_SCHEMA and value['dispatch_birth'] != {
            'allocation_id': assignment.lease.allocation_id, 'boot_id': assignment.lease.boot_id}:
        raise DataflowError('FENCED', 'Independent dispatch carrier belongs to another physical birth')
    from .operator_routes import incoming_units
    expected = incoming_units(physical, work, run_id=assignment.run_id,
        action_id=assignment.action_id, bounds=bounds)
    if {key: item['unit'] for key, item in value.get('upstream', {}).items()} != expected:
        raise DataflowError('FENCED', 'Independent restore changed its sealed foreign producers')
    from .operator_routes import input_stream
    own = {item['unit']['occurrence_id']: key for key, item in value['units'].items()}
    edges = {edge.edge_id: edge for edge in graph.edges}
    exchanges = {spec.edge_id: spec for spec in physical.exchanges}
    for item in value['replay']:
        stream = item['stream']
        edge = edges.get(stream['edge_id'])
        if edge is None or edge.consumer not in own:
            raise DataflowError('FENCED', 'Independent replay is outside its original consumer work')
        upstream = value.get('upstream', {}).get(stream['producer_unit_id'])
        if edge.producer not in own and (upstream is None
                or upstream['unit']['occurrence_id'] != edge.producer):
            raise DataflowError('FENCED', 'Independent replay changed its original upstream owner')
        original = (dict(producer_unit_id=own[edge.producer], edge_id=edge.edge_id,
            output_port=edge.output_port, target_partition=work.partition_id, route_epoch=0)
            if edge.producer in own else input_stream(physical, edge, exchanges[edge.edge_id],
                run_id=assignment.run_id, action_id=assignment.action_id,
                partition=work.partition_id, bounds=bounds,
                producer_partition=upstream['unit']['partition_id']))
        if stream != original:
            raise DataflowError('FENCED', 'Independent replay changed its sealed logical stream')
        root_limit = physical.operator_checkpoint['units'][edge.producer]['limits'].get('replay_root_count')
        if root_limit is not None and 'roots' in item and len(item['roots']) > root_limit:
            raise DataflowError('FENCED', 'Independent replay exceeds its proved original output extent')
    return value


def operator_restore_roots(value, *, bounds, media_type=None):
    """Expose every selected original head and replay segment to typed GC."""
    value = decode_operator_restore(value, bounds=bounds)
    if media_type is not None and media_type != MEDIA_TYPES[SCHEMAS.index(value['schema'])]:
        raise DataflowError('FENCED', 'Independent restore changed its material format version')
    refs = [selected['reference'] for table in (value['units'], value.get('upstream', {}))
            for selected in table.values() if selected['reference'] is not None]
    if value['schema'] != SCHEMA:
        refs.extend(root['reference'] for item in value['replay'] for root in item['roots'])
    else:
        refs.extend(item['descriptor']['material'] for item in value['replay'])
    return tuple(ArtifactRef(**thaw_json(ref)) for ref in refs)


def operator_restore_owner(value):
    """Derive the unique original dispatch owner for typed recovery cleanup."""
    from .recovery_contract import identity
    birth = value.get('dispatch_birth')
    if birth is not None:
        return identity(['operator-phase-restore-v1', value['run_id'], value['action_id'], value['attempt'],
            value['work_id'], birth['allocation_id'], birth['boot_id']])
    return identity(['operator-work-restore-v1', value['run_id'], value['action_id'], value['attempt'], value['work_id']])
