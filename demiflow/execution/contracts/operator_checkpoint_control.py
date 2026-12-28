"""Independent save requests on the original authenticated journal channel.

Admission precedes physical save. The saved request also confirms a ready
local version; only unmet dependencies need confirm retries. Waiting for a producer never occupies a journal thread or the
Worker's Saver. A reply is a fact about this exact candidate, not a global cut.
"""
from typing import NamedTuple
from collections.abc import Mapping

from demiflow.resources.contracts import is_plain_mapping

from .dataflow import ArtifactRef, PartitionWork, thaw_json
from .dataflow_errors import DataflowError
from .local_boundary import _Budget, _digest, _freeze, _uint
from .operator_checkpoint import MANIFEST_MEDIA_TYPES, _candidate
from .recovery_contract import identity as document_identity


CONTROL_SCHEMA = 'demiflow.operator_checkpoint_control.v1'
CONTROL_KIND = 'operator_checkpoint'


def operator_checkpoint_control_bound(*, work_wire_bytes, canonical_work_wire=False):
    """Bound one local candidate and its original RPC reconstruction copies.

    The wire envelope/event add 18 value nodes to the 25-node base request.
    Register adds one string; saved adds a six-node ArtifactRef; captured adds
    a 15-node two-grant usage array and one bool: at most 59 nodes, rounded to
    64. Keys/table/proxy shells are included in the shared per-node charge.

    4096 bytes cover the base fields (13 ASCII identifiers <=128 characters,
    four digests, fixed keys/literals and int63s). Saved adds <=8192 bytes for
    a ref including a maximally escaped 1024-character key. Captured's two
    closed grants also fit that allowance. Only register carries work_wire.
    encode_wire emits compact UTF-8 JSON with control characters already
    escaped. Nesting it escapes only quotes/backslashes, at most doubling
    its bytes; other UTF-8 bytes are unchanged. Historical proofs retain
    their sixfold arbitrary-string bound. Neither coexists with the saved ref. Six
    resident copies still include descriptors, validation and encoding work.
    """
    from .completion_bounds import control_value_format_bound
    _uint(work_wire_bytes, positive=True)
    if type(canonical_work_wire) is not bool:
        raise DataflowError('INVALID_CONTRACT', 'Work wire proof requires an explicit canonical encoding choice')
    expansion = 2 if canonical_work_wire else 6
    return control_value_format_bound(encoded_bytes=max(12288, 4096 + expansion * work_wire_bytes), nodes=64)


def validate_operator_checkpoint_control(value, *, identity=None):
    """Check the closed envelope and its original work before dispatch.

    Full candidate and nested work validation additionally uses runtime Bounds
    in ``decode_operator_checkpoint_control``. This check is also used by the
    WorkerEvent constructor, before the original wire codec runs.
    """
    if not is_plain_mapping(value):
        raise DataflowError('INVALID_CONTRACT', 'Operator checkpoint control requires an inline mapping')
    phase = value.get('phase')
    extra = ({'work_wire'} if phase == 'register' else {'manifest_ref'} if phase == 'saved'
             else {'source_window_usage', 'source_done'} if phase == 'captured' else set())
    if (phase not in ('register', 'captured', 'saved', 'confirm') or value.get('schema') != CONTROL_SCHEMA
            or set(value) != {'schema', 'phase', 'operation_id', 'sequence', 'candidate'} | extra):
        raise DataflowError('INVALID_CONTRACT', 'Operator checkpoint control has unexpected fields')
    _digest(value['operation_id']); _uint(value['sequence'], positive=True)
    candidate = value['candidate']
    if (not is_plain_mapping(candidate) or not is_plain_mapping(candidate.get('unit'))
            or not is_plain_mapping(candidate.get('origin'))):
        raise DataflowError('INVALID_CONTRACT', 'Operator checkpoint control requires its original candidate')
    if identity is not None:
        if identity.get('schema') != 'demiflow.dataflow_event.v4' or identity.get('payload_ref') is not None:
            raise DataflowError('FENCED', 'Operator checkpoint control requires its original inline work event')
        original = {**candidate['origin'], **{key: candidate['unit'].get(key)
                    for key in ('run_id', 'plan_revision')}}
        if any(identity.get(key) != original.get(key) for key in (
                'run_id', 'plan_revision', 'attempt', 'fence', 'work_id',
                'assignment_epoch', 'allocation_id', 'boot_id')):
            raise DataflowError('FENCED', 'Operator checkpoint control changed its original candidate owner')
    if phase == 'register' and type(value['work_wire']) is not str:
        raise DataflowError('INVALID_CONTRACT', 'Operator registration requires the original work wire')
    if phase == 'saved':
        ref = value['manifest_ref']
        if (not is_plain_mapping(ref)
                or set(ref) != {'digest', 'key', 'store_id', 'size_bytes', 'media_type'}
                or ArtifactRef(**dict(ref)).media_type not in MANIFEST_MEDIA_TYPES):
            raise DataflowError('INVALID_CONTRACT', 'Saved operator control requires its typed original manifest')
    if phase == 'captured':
        from .execution_shares import _validate_source_window_usage
        _validate_source_window_usage(value['source_window_usage'], frozen=True)
        if (candidate['unit'].get('scope_kind') != 'source' or len(value['source_window_usage']) > 2
                or type(value['source_done']) is not bool):
            raise DataflowError('FENCED', 'Stopped source use requires its original source unit')


class DecodedCheckpointRequest(NamedTuple):
    """Immutable per-dispatch facts. Live authorization still belongs to the journal."""

    request: Mapping
    work: PartitionWork | None


def decode_operator_checkpoint_control(value, *, bounds, identity=None):
    """Detach a bounded request; do not grant work, memory, storage or commit."""
    return decode_operator_checkpoint_request(value, bounds=bounds, identity=identity).request


def decode_operator_checkpoint_request(value, *, bounds, identity=None):
    """Return the same admitted request and its already decoded original work."""
    value = _Budget(bounds, durable=False).copy(value)
    validate_operator_checkpoint_control(value, identity=identity)
    # The complete request was already detached and byte/shape-admitted.
    # Validate its private nested candidate in place; another full copy adds
    # no protection against mutation or a different runtime bound.
    candidate = _candidate(value['candidate'])
    work = None
    if value['phase'] == 'register':
        from .dataflow_codec import decode_wire
        work = decode_wire(value['work_wire'].encode(), type_name='PartitionWork', bounds=bounds)
        if (work.work_id != candidate['origin']['work_id']
                or work.partition_id != candidate['unit']['partition_id']):
            raise DataflowError('FENCED', 'Operator registration changed its original work')
    return DecodedCheckpointRequest(_freeze(value), work)


def operator_checkpoint_receipt(*, operation_id, candidate_id, phase, status):
    """Build a small receipt from identities of an already admitted request.

    This pure value grants nothing. The receiver still checks it against its
    complete original request; no candidate or work is reconstructed here.
    """
    _digest(operation_id); _digest(candidate_id)
    allowed = {'register': {'registered'}, 'captured': {'captured'},
               'saved': {'saved', 'waiting', 'confirmed'}, 'confirm': {'waiting', 'confirmed'}}
    if (type(phase) is not str or phase not in allowed
            or type(status) is not str or status not in allowed[phase]):
        raise DataflowError('INVALID_CONTRACT', 'Operator checkpoint reply has another phase')
    return dict(schema=CONTROL_SCHEMA, operation_id=operation_id, candidate_id=candidate_id, status=status)


def operator_checkpoint_reply(request, status, *, bounds):
    """Return a small exact-candidate receipt, including explicit dependency wait."""
    request = decode_operator_checkpoint_control(request, bounds=bounds)
    return operator_checkpoint_receipt(operation_id=request['operation_id'],
        candidate_id=document_identity(thaw_json(request['candidate'])), phase=request['phase'], status=status)


def decode_operator_checkpoint_reply(value, request, *, bounds):
    """Authenticate the response to one original asynchronous request."""
    value = _Budget(bounds, durable=False).copy(value)
    if type(value) is not dict or set(value) != {'schema', 'operation_id', 'candidate_id', 'status'}:
        raise DataflowError('INVALID_CONTRACT', 'Operator checkpoint reply has unexpected fields')
    expected = operator_checkpoint_reply(request, value['status'], bounds=bounds)
    if value != expected:
        raise DataflowError('FENCED', 'Operator checkpoint reply differs from its original request')
    return _freeze(value)
