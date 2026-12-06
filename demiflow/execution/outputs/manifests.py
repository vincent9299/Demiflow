"""Closed output metadata owned by 12; identities do not grant commit authority.

New work, cumulative output and delta output have distinct v4 shapes. The
historical v3 reader remains separate. Bodies stay in the original segment
trees; these contracts contain only bounded references and range coordinates.
"""
from dataclasses import asdict

from demiflow.execution.contracts.dataflow import ArtifactRef, BlockPartition, PartitionWork, _ident, _sha256
from demiflow.execution.contracts.dataflow_errors import DataflowError

WORK_SCHEMA = 'demiflow.dataflow_sink_manifest.v4'
COMBINED_SCHEMA = 'demiflow.dataflow_sink_combined.v4'
PUBLICATION_SCHEMA = 'demiflow.dataflow_sink_publication.v4'
MANIFEST_MEDIA = 'application/x-demiflow-sink-manifest-v4'
PUBLICATION_MEDIA = 'application/x-demiflow-sink-publication-v4'

_WORK_FIELDS = {'schema', 'action_id', 'sink_id', 'work_id', 'stage_id', 'partition_id',
                'chunk', 'rows', 'bytes', 'columns', 'schema_ref', 'non_mapping_values', 'partitions'}
_COMBINED_FIELDS = {'schema', 'kind', 'action_id', 'sink_id', 'partitions', 'total_rows',
                    'total_bytes', 'columns', 'schema_ref', 'non_mapping_values', 'delta_ref', 'final'}
_PART_FIELDS = {'partition_id', 'rows', 'bytes', 'data_ref', 'block_partition'}


def work_manifest_format_bound(*, bounds, partitions, columns_bytes, columns_nodes):
    """Compose the closed v4 terminal metadata with its input owner's limits.

    Each typed reference needs at most 8192 encoded bytes, including longest
    legal key/media escaping. The envelope has one schema reference and the
    original work/chunk identities; each partition adds one data reference,
    a block tag and int63 totals. Bodies and forest indexes are separate 14
    owners. Column limits must describe the complete original schema, never
    a sample row or the current observed number of columns.
    """
    from ..contracts.completion_bounds import control_value_format_bound
    if (type(partitions) is not int or not 0 < partitions <= bounds.max_partitions
            or type(columns_bytes) is not int or not 0 <= columns_bytes <= bounds.max_control_bytes
            or type(columns_nodes) is not int or not 0 <= columns_nodes <= 65536):
        raise DataflowError('INVALID_CONTRACT', 'Terminal format requires complete original partition and column limits')
    proof = control_value_format_bound(encoded_bytes=16384 + 10240 * partitions + columns_bytes,
        nodes=64 + 32 * partitions + columns_nodes)
    if proof is None or proof.encoded_bytes > bounds.max_control_bytes:
        return None
    return proof


def _fail(message):
    raise DataflowError('INVALID_CONTRACT', message)


def _fields(value, expected):
    if type(value) is not dict or set(value) != expected:
        _fail('Output manifest fields are not closed')


def _count(value):
    if type(value) is not int or not 0 <= value < 2**63:
        _fail('Output count must be a nonnegative int63')


def _ref(value):
    if type(value) is not dict or set(value) != {'store_id', 'key', 'digest', 'size_bytes', 'media_type'}:
        _fail('Output root requires an exact ArtifactRef')
    return ArtifactRef(**value)


def _bounded(value, bounds):
    from demiflow.execution.contracts.record_codec import _json_shape
    from demiflow.execution.contracts.recovery_contract import document
    _json_shape(value, bounds.max_control_bytes)
    document(value, bounds.max_control_bytes)


def chunk_coordinates(chunk):
    if chunk is None:
        return None
    return {key: getattr(chunk, key) for key in ('domain_id', 'split_ordinal', 'chunk_ordinal')}


def _chunk(value):
    if value is None:
        return
    _fields(value, {'domain_id', 'split_ordinal', 'chunk_ordinal'})
    _sha256(value['domain_id'], 'output domain')
    _count(value['split_ordinal'])
    _count(value['chunk_ordinal'])


def _format(value):
    columns = value['columns']
    if columns is not None and (type(columns) is not list or any(type(name) is not str for name in columns)
                                or len(set(columns)) != len(columns)):
        _fail('Output columns must be distinct strings')
    if type(value['non_mapping_values']) is not bool:
        _fail('Output row format must be an explicit boolean')
    if value['schema_ref'] is not None:
        from demiflow.execution.contracts.record_schema import SCHEMA_MEDIA_TYPE
        if _ref(value['schema_ref']).media_type != SCHEMA_MEDIA_TYPE:
            _fail('Output schema requires its actual schema reference')
    if value['non_mapping_values'] and (columns is not None or value['schema_ref'] is not None):
        _fail('Non-mapping output cannot claim an Arrow row schema')


def _parts(value, *, bounds, combined):
    parts = value['partitions']
    if type(parts) is not list or not 1 <= len(parts) <= bounds.max_partitions:
        _fail('Output partitions exceed their original logical partition bound')
    seen = set()
    for part in parts:
        _fields(part, _PART_FIELDS | ({'frontier'} if combined else set()))
        _ident(part['partition_id'], 'output logical partition')
        if part['partition_id'] in seen:
            _fail('Output logical partition is duplicated')
        seen.add(part['partition_id'])
        _count(part['rows'])
        _count(part['bytes'])
        _ref(part['data_ref'])
        if part['block_partition'] is not None:
            _fields(part['block_partition'], {'occurrence_id', 'index', 'count'})
            tag = BlockPartition(**part['block_partition'])
            if tag.count > bounds.max_partitions:
                _fail('Output block layout exceeds its sealed partition bound')
        if combined:
            frontier = part['frontier']
            _fields(frontier, {'work_id', 'stage_id', 'chunk'})
            if frontier['work_id'] is None:
                if frontier['stage_id'] is not None or frontier['chunk'] is not None:
                    _fail('Compressed output cannot invent a partial work identity')
            else:
                _sha256(frontier['work_id'], 'output work')
                _ident(frontier['stage_id'], 'output stage')
                _chunk(frontier['chunk'])
    names = ('total_rows', 'total_bytes') if combined else ('rows', 'bytes')
    for name, part_name in zip(names, ('rows', 'bytes')):
        _count(value[name])
        if sum(part[part_name] for part in parts) != value[name]:
            _fail('Output partition totals differ from their manifest')
    if value[names[0]] > bounds.max_output_rows:
        raise DataflowError('BUDGET_EXCEEDED', 'Output manifest exceeds the original output row bound')


def validate_work_shape(value, *, bounds):
    """Validate material syntax only; this is never work/commit authentication."""
    _fields(value, _WORK_FIELDS)
    if value['schema'] != WORK_SCHEMA:
        _fail('Output work requires its exact versioned schema')
    for field in ('action_id', 'sink_id', 'stage_id', 'partition_id'):
        _ident(value[field], 'output ' + field)
    _sha256(value['work_id'], 'output work')
    _chunk(value['chunk'])
    _format(value)
    _parts(value, bounds=bounds, combined=False)
    _bounded(value, bounds)
    return value


def validate_work_manifest(value, *, action_id, sink_id, expected_work, bounds):
    """Verify the exact authenticated work passed by 03/13, without reading a body."""
    validate_work_shape(value, bounds=bounds)
    _ident(action_id, 'output action')
    _ident(sink_id, 'output sink')
    if type(expected_work) is not PartitionWork:
        _fail('Output validation requires the original typed work')
    # 03/13 authenticated this work against the sealed action and revision.
    # This layer compares that identity verbatim and does not mint a work ID.
    expected = dict(schema=WORK_SCHEMA, action_id=action_id, sink_id=sink_id,
        work_id=expected_work.work_id, stage_id=expected_work.stage_id,
        partition_id=expected_work.partition_id, chunk=chunk_coordinates(expected_work.chunk))
    if any(value[key] != item for key, item in expected.items()):
        raise DataflowError('FENCED', 'Output manifest differs from its authenticated original work')
    return value


def build_work_manifest(*, action_id, sink_id, work, partitions, columns, schema_ref,
                        non_mapping_values, bounds):
    """Freeze the original worker's terminal descriptors into the sole v4 shape."""
    if type(work) is not PartitionWork or type(partitions) is not list or not 1 <= len(partitions) <= bounds.max_partitions:
        _fail('Output construction requires typed work and bounded partitions')
    parts = []
    for part in partitions:
        if (type(part) is not dict or not (_PART_FIELDS - {'block_partition'}) <= set(part)
                or set(part) - _PART_FIELDS):
            _fail('Terminal writer returned an invalid partition')
        _count(part['rows'])
        _count(part['bytes'])
        parts.append({**part, 'block_partition': part.get('block_partition')})
    if schema_ref is not None and type(schema_ref) is not ArtifactRef:
        _fail('Terminal schema must be its original ArtifactRef')
    value = dict(schema=WORK_SCHEMA, action_id=action_id, sink_id=sink_id,
        work_id=work.work_id, stage_id=work.stage_id, partition_id=work.partition_id,
        chunk=chunk_coordinates(work.chunk), rows=sum(part['rows'] for part in parts),
        bytes=sum(part['bytes'] for part in parts), columns=columns,
        schema_ref=asdict(schema_ref) if schema_ref is not None else None,
        non_mapping_values=non_mapping_values, partitions=parts)
    return validate_work_manifest(value, action_id=action_id, sink_id=sink_id, expected_work=work, bounds=bounds)


def validate_combined_manifest(value, *, action_id, sink_id, bounds, kind=None):
    _fields(value, _COMBINED_FIELDS)
    if (value['schema'] != COMBINED_SCHEMA or value['kind'] not in {'cumulative', 'delta'}
            or kind is not None and value['kind'] != kind
            or value['action_id'] != action_id or value['sink_id'] != sink_id):
        raise DataflowError('FENCED', 'Combined output differs from its original action, sink or scope')
    _ident(action_id, 'output action')
    _ident(sink_id, 'output sink')
    if type(value['final']) is not bool:
        _fail('Combined output final must be a boolean')
    if value['kind'] == 'delta':
        if value['delta_ref'] is not None or value['final']:
            _fail('Delta output cannot link another delta or claim final publication')
    elif value['delta_ref'] is None or _ref(value['delta_ref']).media_type != MANIFEST_MEDIA:
        _fail('Cumulative output requires its actual delta manifest')
    _format(value)
    _parts(value, bounds=bounds, combined=True)
    _bounded(value, bounds)
    return value


def validate_publication(value, *, action_id, sink_id, bounds):
    _fields(value, {'schema', 'sink_id', 'commit_id', 'manifest'})
    if value['schema'] != PUBLICATION_SCHEMA or value['sink_id'] != sink_id:
        raise DataflowError('FENCED', 'Output wrapper differs from its original sink')
    _ident(value['commit_id'], 'output commit')
    validate_combined_manifest(value['manifest'], action_id=action_id, sink_id=sink_id,
                               bounds=bounds, kind='cumulative')
    _bounded(value, bounds)
    return value


def output_material(value, *, media_type, bounds):
    """Closed 12 metadata for the original 14 typed-closure visitor.

    Merely tracing this document does not qualify its self-reported identity
    as a work or an ACK. 03/13 authenticate those before consuming its facts.
    """
    if type(value) is not dict:
        _fail('Output material must be a closed metadata document')
    if media_type == PUBLICATION_MEDIA:
        inner = value.get('manifest')
        if type(inner) is not dict:
            _fail('Output publication has no cumulative manifest')
        validate_publication(value, action_id=inner.get('action_id'), sink_id=value.get('sink_id'), bounds=bounds)
        return inner
    if media_type != MANIFEST_MEDIA:
        _fail('Output material media type is not recognized')
    if value.get('schema') == WORK_SCHEMA:
        return validate_work_shape(value, bounds=bounds)
    return validate_combined_manifest(value, action_id=value.get('action_id'), sink_id=value.get('sink_id'), bounds=bounds)


def output_material_refs(value):
    """Visit only an already validated output shape, never arbitrary JSON."""
    for part in value['partitions']:
        yield _ref(part['data_ref'])
    if value['schema_ref'] is not None:
        yield _ref(value['schema_ref'])
    if value.get('delta_ref') is not None:
        yield _ref(value['delta_ref'])


def legacy_output_material_refs(value, *, media_type, bounds):
    """Project only the original v3 writer's named material slots, without IO.

    Original producers are WorkerGraphRunner before/after bec33989 (single
    data_ref or logical partitions), and outputs/sinks.py before 56aa4231
    (combined manifest and its publication envelope). Scalar results are
    business values even when their dictionaries resemble ArtifactRef.
    Unknown shapes refuse complete GC; this does not alter confirmed readers.
    """
    from demiflow.execution.contracts.errors import UnprovenGC
    from demiflow.execution.contracts.record_schema import SCHEMA_MEDIA_TYPE
    try:
        _bounded(value, bounds)
        if media_type == 'application/x-demiflow-sink-publication-v3':
            _fields(value, {'schema', 'sink_id', 'commit_id', 'manifest'})
            if value['schema'] != 'demiflow.dataflow_sink_publication.v3':
                _fail('Unknown original publication version')
            _ident(value['commit_id'], 'historical output commit')
            _ident(value['sink_id'], 'historical output sink')
            if (type(value['manifest']) is not dict or value['manifest'].get('sink_id') != value['sink_id']
                    or value['manifest'].get('schema') != 'demiflow.dataflow_sink_combined.v3'):
                _fail('Historical publication changed its original combined sink')
            value = value['manifest']
        elif media_type != 'application/x-demiflow-sink-manifest-v3':
            _fail('Unknown historical output material media')
        if type(value) is not dict:
            _fail('Historical output material is not a document')
        combined = value.get('schema') == 'demiflow.dataflow_sink_combined.v3'
        if combined:
            required = {'schema', 'sink_id', 'partitions', 'total_rows', 'total_bytes', 'columns'}
            optional = {'schema_ref'}
        elif value.get('schema') == 'demiflow.dataflow_sink_manifest.v3':
            required = {'schema', 'sink_id', 'partition_id', 'rows', 'bytes', 'columns'}
            required.add('partitions' if 'partitions' in value else 'data_ref')
            optional = {'schema_ref', 'non_mapping_values', 'scalar'}
            _ident(value.get('partition_id'), 'historical work partition')
        else:
            _fail('Unknown historical output manifest version')
        if not required <= set(value) or set(value) - required - optional:
            _fail('Historical output manifest fields are not closed')
        _ident(value['sink_id'], 'historical output sink')
        columns = value['columns']
        if columns is not None and (type(columns) is not list
                or any(type(name) is not str for name in columns) or len(set(columns)) != len(columns)):
            _fail('Historical output columns differ from the original declaration')
        if not combined:
            from demiflow.execution.contracts.dataflow_codec import sink_non_mapping_values
            sink_non_mapping_values(value)
        rows_key, bytes_key = ('total_rows', 'total_bytes') if combined else ('rows', 'bytes')
        _count(value[rows_key])
        _count(value[bytes_key])
        if value[rows_key] > bounds.max_output_rows:
            _fail('Historical output rows exceed the original trace bound')
        parts = value.get('partitions')
        if parts is None:
            parts = [{key: value[key] for key in ('partition_id', 'rows', 'bytes', 'data_ref')}]
        if type(parts) is not list or len(parts) > bounds.max_partitions:
            _fail('Historical output partitions exceed the original trace bound')
        roots, seen, partitions = [], set(), set()
        def add(item):
            ref = _ref(item)
            if ref not in seen:
                if len(roots) >= bounds.max_nodes:
                    _fail('Historical output roots exceed the original trace bound')
                roots.append(ref)
                seen.add(ref)
            return ref
        for part in parts:
            required = {'partition_id', 'rows', 'bytes', 'data_ref'} | ({'scalar'} if combined else set())
            if type(part) is not dict or not required <= set(part) or set(part) - required - {'block_partition'}:
                _fail('Historical output partition fields are not closed')
            _ident(part['partition_id'], 'historical logical partition')
            if part['partition_id'] in partitions:
                _fail('Historical output repeats an original logical partition')
            partitions.add(part['partition_id'])
            _count(part['rows'])
            _count(part['bytes'])
            if 'block_partition' in part:
                _fields(part['block_partition'], {'occurrence_id', 'index', 'count'})
                if BlockPartition(**part['block_partition']).count > bounds.max_partitions:
                    _fail('Historical block layout exceeds its original bound')
            add(part['data_ref'])
        if (sum(part['rows'] for part in parts), sum(part['bytes'] for part in parts)) != (
                value[rows_key], value[bytes_key]):
            _fail('Historical output totals differ from original partitions')
        if value.get('schema_ref') is not None and add(value['schema_ref']).media_type != SCHEMA_MEDIA_TYPE:
            _fail('Historical schema has no original schema material')
        return tuple(roots)
    except (KeyError, TypeError, ValueError, DataflowError) as error:
        raise UnprovenGC('Historical output requires a recognized bounded material shape') from error
