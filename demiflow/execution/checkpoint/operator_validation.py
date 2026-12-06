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


def validate_saved_operator_manifest(reference, *, store, bounds):
    """Read an immutable head and prove each new segment's exact selection.

    The caller retains the typed material closures before using this result in
    a confirmation transaction. Reading bytes alone cannot confirm progress.
    """
    if reference.media_type != MANIFEST_MEDIA:
        raise DataflowError('INVALID_CONTRACT', 'Local confirmation requires its typed manifest')
    value = decode_operator_manifest(read_document(reference, store, bounds), bounds=bounds)
    runtime = _runtime(value, store=store, bounds=bounds)
    if runtime is not None:
        from ..contracts.operator_runtime import validate_operator_runtime_head
        validate_operator_runtime_head(runtime, value, bounds=bounds)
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


def validate_saved_operator_runtime_transition(previous, current, *, store, bounds):
    """Read original immutable runner states outside the confirmation transaction."""
    from ..contracts.operator_runtime import validate_operator_runtime_head
    old = None if previous is None else _runtime(previous, store=store, bounds=bounds)
    new = _runtime(current, store=store, bounds=bounds)
    if previous is not None and (old is None) != (new is None):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Operator runtime protocol changed between local versions')
    if new is not None:
        validate_operator_runtime_head(new, current, bounds=bounds, previous=old)
