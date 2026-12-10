"""Original fixed-write decisions survive the receipt/local-head gap.

One bounded state artifact is retained by the existing write declaration.
The existing membership bind returns its original batch manifest on replay.
State uses the original storage IO; recovery adds no query round, global save
round or second publication authority.
"""
import json

from ..contracts import state_codec
from ..contracts.dataflow import ArtifactRef, stage_resident_bytes
from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import admit_workspace, retained_record_bytes

STATE_MEDIA = 'application/vnd.demiflow.write-selection-state.v1'
STATE_SCHEMA = 'demiflow.write-selection-state.v1'


def _coordinates(spec, services, ordinal):
    return dict(schema=STATE_SCHEMA, run=services.assignment.run_id, action=services.assignment.action_id,
        node=spec.configuration['occurrence_id'], work=services.work.work_id,
        partition=services.work.partition_id, ordinal=ordinal)


def selection_workspace(bounds):
    """Bound measured decision copying by the original state and batch windows.

    The encoded state ceiling does not promise arbitrary Python/native copy
    amplification. Larger actual images fail before publication instead of
    reserving a worst-case multiple for every small predicate.
    """
    return 65536 + bounds.max_state_bytes + bounds.max_batch_bytes


def _admission(records, services, spec):
    held = sum(retained_record_bytes(record, services.bounds) for record in records)
    window = selection_workspace(services.bounds)
    def admit(size):
        if (size > window or held + services.bounds.max_state_bytes + size
                > spec.profile.requests['memory_bytes']):
            raise DataflowError('BUDGET_EXCEEDED', 'Write predicate copy exceeds its original business window')
        admit_workspace(held + size, services.bounds,
                        resident_bytes=stage_resident_bytes(services.assignment))
    return admit


def save_selection_state(spec, records, *, services, ordinal, snapshot):
    """Freeze the drained predicate before publishing its selected batch."""
    admit = _admission(records, services, spec)
    workspace = selection_workspace(services.bounds)
    admit(workspace)  # The hook and its original detached copy coexist.
    value = dict(_coordinates(spec, services, ordinal), state=snapshot())
    state_codec.measure(value, max_bytes=services.bounds.max_state_bytes, workspace_bytes=workspace)
    raw = state_codec.dumps(value, max_bytes=services.bounds.max_state_bytes, admit=admit)
    return services.store.put(iter((raw,)), max_bytes=len(raw), media_type=STATE_MEDIA)


def restore_selection(spec, records, reference, *, services, ordinal, restore):
    """Use only the batch returned by its authenticated exact-membership bind."""
    from .write_batches import STATEFUL_BATCH_SCHEMA, _FIELDS
    bounds, admit = services.bounds, _admission(records, services, spec)
    if (type(reference) is not ArtifactRef or reference.media_type != 'application/json'
            or reference.size_bytes > bounds.max_control_bytes):
        raise DataflowError('CORRUPT_ARTIFACT', 'Write replay has no original batch manifest')
    admit(32 * reference.size_bytes + 4096)
    batch = json.loads(b''.join(services.store.read(reference, max_bytes=bounds.max_control_bytes)))
    if (type(batch) is not dict or set(batch) != _FIELDS | {'selection_state'}
            or batch['schema'] != STATEFUL_BATCH_SCHEMA or batch['finish'] is not False
            or type(batch['rows']) is not int or batch['rows'] != len(records)
            or type(batch['selected']) is not list
            or any(type(i) is not int or not 0 <= i < len(records) for i in batch['selected'])
            or batch['selected'] != sorted(set(batch['selected']))):
        raise DataflowError('CORRUPT_ARTIFACT', 'Write replay changed its original selected members')
    ref = ArtifactRef(**batch['selection_state'])
    if ref.media_type != STATE_MEDIA or ref.size_bytes > bounds.max_state_bytes:
        raise DataflowError('CORRUPT_ARTIFACT', 'Write replay has no bounded predicate state')
    admit(3 * ref.size_bytes + 4096)
    raw = b''.join(services.store.read(ref, max_bytes=bounds.max_state_bytes))
    admit(state_codec.image_decode_workspace(raw))
    value = state_codec.loads(raw, max_bytes=bounds.max_state_bytes)
    expected = _coordinates(spec, services, ordinal)
    if (type(value) is not dict or set(value) != set(expected) | {'state'}
            or any(value[key] != item for key, item in expected.items())):
        raise DataflowError('FENCED', 'Write predicate state belongs to another original batch')
    restore(value['state'])
    chosen = set(batch['selected'])
    return [i in chosen for i in range(len(records))]
