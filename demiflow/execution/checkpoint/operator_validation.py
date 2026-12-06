"""Authenticate saved local boundaries using 14 before 15 confirms them.

Pure value relationships live in 16. This unit verifies original saved bytes
and segment selections; it never synthesizes missing material by computation.
"""
from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import (
    MANIFEST_MEDIA, decode_operator_manifest, decode_operator_segment,
    operator_segment_id, validate_operator_transition, validate_operator_segment_selection,
)
from demiflow.execution.storage.streams import read_document


def validate_saved_operator_manifest(reference, *, store, bounds, unit_spec=None, node=None):
    """Read an immutable head and prove each new segment's exact selection.

    The caller retains the typed material closures before using this result in
    a confirmation transaction. Reading bytes alone cannot confirm progress.
    """
    if reference.media_type != MANIFEST_MEDIA:
        raise DataflowError('INVALID_CONTRACT', 'Local confirmation requires its typed manifest')
    value = decode_operator_manifest(read_document(reference, store, bounds), bounds=bounds)
    if unit_spec is not None:
        adapter = unit_spec['state_adapter']
        required = {'runtime'} | ({adapter} if adapter in ('kernel', 'terminal') else set())
        if set(value['state_refs']) != required:
            raise DataflowError('FENCED', 'Operator snapshot differs from its sealed state adapter')
        if adapter == 'kernel':
            from ..kernels.operator import IMAGE_MEDIA_TYPE
            image = value['state_refs']['kernel']
            if image['media_type'] != IMAGE_MEDIA_TYPE or image['size_bytes'] > unit_spec['limits']['image_bytes']:
                raise DataflowError('BUDGET_EXCEEDED', 'Operator state exceeds its sealed image format or limit')
    runtime = _runtime(value, store=store, bounds=bounds)
    if (unit_spec is not None and unit_spec['state_adapter'] == 'source'
            and (runtime is None or 'source_window_usage' not in runtime)):
        raise DataflowError('FENCED', 'Sealed source checkpoint omits its original stopped grant use')
    if runtime is not None:
        from ..contracts.operator_runtime import validate_operator_runtime_head
        validate_operator_runtime_head(runtime, value, bounds=bounds)
    terminal = _terminal(value, store=store, bounds=bounds)
    if terminal is not None:
        if (runtime is None or terminal['rows'] != runtime['metrics']['rows_output']
                or node is not None and (node.kind != 'terminal' or terminal['sink_id'] !=
                    node.kernel.configuration.get('sink_id', node.kernel.kind))
                or unit_spec is not None and terminal['stage_id'] != unit_spec['stage_id']):
            raise DataflowError('FENCED', 'Terminal state differs from its original runner or sealed sink')
    # Keep only the current segment's bounded position map live. Multiple
    # routes may share a segment body; their selections stay independently exact.
    for output in value['outputs']:
        for descriptor in output['segments']:
            reference = ArtifactRef(**descriptor['material'])
            segment = decode_operator_segment(read_document(reference, store, bounds), bounds=bounds)
            if (operator_segment_id(segment, bounds=bounds) != descriptor['segment_id']
                    or segment['producer_unit_id'] != output['stream']['producer_unit_id']
                    or segment['output_port'] != output['stream']['output_port']):
                raise DataflowError('CORRUPT_ARTIFACT', 'Saved segment has another original producer')
            validate_operator_segment_selection(segment, descriptor, bounds=bounds)
            from demiflow.execution.storage.operator_records import OperatorRecords
            records = OperatorRecords(store, ArtifactRef(**segment['records_ref']), bounds=bounds, verify=False)
            count = 0
            try:
                for record in records:
                    count += 1
                    del record
            finally:
                records.close()
            if count != len(segment['positions']):
                raise DataflowError('CORRUPT_ARTIFACT', 'Position map differs from its original record count')
    return value


def _runtime(manifest, *, store, bounds):
    from ..contracts.operator_runtime import MEDIA, decode_operator_runtime
    raw = manifest['state_refs'].get('runtime')
    if raw is None:
        return None
    reference = ArtifactRef(**raw)
    if reference.media_type != MEDIA:
        raise DataflowError('CORRUPT_ARTIFACT', 'Operator runtime state requires its original typed carrier')
    return decode_operator_runtime(read_document(reference, store, bounds), bounds=bounds)


def saved_source_window_usage(manifest, *, store, bounds):
    """Read exact stopped grants from original source material, without refund.

    Only 13 calls 07 after validating this immutable candidate. Missing fields
    remain distinguishable from a source that legitimately consumed no grant.
    """
    if manifest['candidate']['unit']['scope_kind'] != 'source':
        return None
    runtime = _runtime(manifest, store=store, bounds=bounds)
    if runtime is None or 'source_window_usage' not in runtime:
        return None
    from ..contracts.execution_shares import decode_source_window_usage
    return decode_source_window_usage(thaw_json(runtime['source_window_usage']), bounds=bounds)


def _terminal(manifest, *, store, bounds):
    from ..outputs.manifests import MANIFEST_MEDIA, validate_work_shape
    from ..contracts.record_codec import decode_metadata
    raw = manifest['state_refs'].get('terminal')
    if raw is None:
        return None
    reference = ArtifactRef(**raw)
    if reference.media_type != MANIFEST_MEDIA:
        raise DataflowError('CORRUPT_ARTIFACT', 'Terminal state requires its original typed work manifest')
    raw = read_document(reference, store, bounds, _maximum=bounds.max_control_bytes)
    value = validate_work_shape(decode_metadata(raw, bounds), bounds=bounds)
    unit, origin = manifest['candidate']['unit'], manifest['candidate']['origin']
    if (unit['scope_kind'] == 'source' or value['work_id'] != origin['work_id']
            or value['action_id'] != unit['action_id'] or value['partition_id'] != unit['partition_id']
            or (unit['scope_kind'] == 'chunk') != (value['chunk'] is not None)):
        raise DataflowError('FENCED', 'Terminal state changed its original candidate work')
    return value


def validate_saved_operator_runtime_transition(previous, current, *, store, bounds):
    """Read original immutable runner states outside the confirmation transaction."""
    from ..contracts.operator_runtime import validate_operator_runtime_head
    old = None if previous is None else _runtime(previous, store=store, bounds=bounds)
    new = _runtime(current, store=store, bounds=bounds)
    if previous is not None and (old is None) != (new is None):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Operator runtime protocol changed between local versions')
    if new is not None:
        validate_operator_runtime_head(new, current, bounds=bounds, previous=old)
    old_terminal = None if previous is None else _terminal(previous, store=store, bounds=bounds)
    new_terminal = _terminal(current, store=store, bounds=bounds)
    if previous is not None and (old_terminal is None) != (new_terminal is None):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Terminal state adapter changed between local versions')
    if old_terminal is not None:
        from ..outputs.ranges import verify_prefix
        if any(old_terminal[name] != new_terminal[name] for name in
               ('sink_id', 'work_id', 'stage_id', 'partition_id', 'chunk')):
            raise DataflowError('FENCED', 'Terminal continuation changed its original output identity')
        if old_terminal['rows'] and any(old_terminal[name] != new_terminal[name]
                for name in ('columns', 'schema_ref', 'non_mapping_values')):
            raise DataflowError('CORRUPT_ARTIFACT', 'Terminal continuation changed its confirmed output format')
        parts = {part['partition_id']: part for part in new_terminal['partitions']}
        for before in old_terminal['partitions']:
            after = parts.get(before['partition_id'])
            if after is None or before['block_partition'] != after['block_partition']:
                raise DataflowError('CORRUPT_ARTIFACT', 'Terminal continuation dropped its confirmed block layout')
            verify_prefix(before, after, store=store, bounds=bounds, schema_ref=new_terminal['schema_ref'])
