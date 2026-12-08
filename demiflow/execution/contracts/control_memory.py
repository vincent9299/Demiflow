"""Pure memory demand for the existing bounded control representations.

This is an engine-owned object/encoding bound, not a process RSS measurement.
No arbitrary Mapping methods, serializers, user objects or business callbacks
are invoked. Unsupported reply contracts return None rather than a guessed
average or an allocation based on the current queue being empty.
"""
from dataclasses import dataclass
from functools import lru_cache
import math
import sys
from types import MappingProxyType

from demiflow.resources.contracts import _plain_mapping

from .dataflow import WorkerEvent
from .dataflow_errors import DataflowError
from .completion_bounds import (CompletionMemberLimit, CompletionFormatBound,
    work_completion_format_bound, validate_work_completion_limits)


def control_frame_memory(raw):
    """Bound parse plus frozen DTO coexistence using the original codec scan.

    The reader already owns its fixed raw/read-ahead window. This charge is
    acquired before json.loads and remains attached to the returned event until
    its actual receiver transfers or releases it. Two original parse workspaces
    cover the mutable wire object and its immutable platform reconstruction.
    """
    if type(raw) not in (bytes, bytearray):
        raise DataflowError('INVALID_CONTRACT', 'Control frame memory needs original encoded bytes')
    from .recovery_contract import MAX_DOCUMENT_BYTES
    if len(raw) > MAX_DOCUMENT_BYTES:
        raise DataflowError('BUDGET_EXCEEDED', 'Control frame exceeds its original envelope')
    from .record_codec import raw_workspace
    return 4096 + 2 * raw_workspace(raw, typed=False)


def json_memory(value, *, maximum):
    """Bound retained strict JSON before thawing or encoding another copy.

    256 bytes per scalar/container and 128 bytes per mapping/sequence entry
    cover Python object/table growth; strings additionally use four bytes per
    codepoint and integers their actual magnitude. The original 32-level,
    65536-node control contract is preserved. Count keys as retained objects,
    not as free metadata. The walk uses only a bounded recursion stack.
    """
    nodes = 0

    def visit(item, depth):
        nonlocal nodes
        nodes += 1
        if nodes > 65536 or depth > 32:
            raise DataflowError('BUDGET_EXCEEDED', 'Control memory exceeds structural bound')
        kind = type(item)
        size = 256
        if kind is str:
            size += 4 * len(item)
        elif kind is int:
            size += 2 * ((item.bit_length() + 7) // 8)
        elif kind is float and not math.isfinite(item):
            raise DataflowError('INVALID_CONTRACT', 'Control memory requires finite numbers')
        elif kind is bool or kind is float or item is None:
            pass
        elif kind is dict or kind is MappingProxyType:
            if kind is MappingProxyType and _plain_mapping(item) is None:
                raise DataflowError('INVALID_CONTRACT', 'Control memory requires a builtin mapping backing')
            size += 128 * len(item)
            for key, child in item.items():
                if type(key) is not str:
                    raise DataflowError('INVALID_CONTRACT', 'Control memory requires strict JSON keys')
                size += 256 + 4 * len(key) + visit(child, depth + 1)
                if size > maximum:
                    break
        elif kind is tuple or kind is list:
            size += 128 * len(item)
            for child in item:
                size += visit(child, depth + 1)
                if size > maximum:
                    break
        else:
            raise DataflowError('INVALID_CONTRACT', 'Control memory requires a known JSON representation')
        if size > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Control object exceeds its original resident budget')
        return size

    if type(maximum) is not int or maximum < 1:
        raise ValueError('Control memory requires a finite positive budget')
    try:
        return visit(value, 0)
    finally:
        visit = None


@dataclass(frozen=True)
class ControlMemory:
    """Original request, processing copies and reserved reply held through ACK."""
    retained_bytes: int
    workspace_bytes: int
    reply_bytes: int
    completion: bool = False

    @property
    def peak_bytes(self):
        return self.retained_bytes + self.workspace_bytes + self.reply_bytes


# Driver error replies preserve the existing 32-node/4-depth failure vocabulary.
# Each node has at most 16 KiB path text, 8 KiB traceback, 4 KiB URL and a 2 KiB
# message. Include UTF-32 strings, dictionary shells, frozen/thawed copies and
# bounded JSON encoding coexistence. This is not the raw frame byte ceiling.
FAILURE_REPLY_BYTES = 32 * (4096 + 4 * (16384 + 8000 + 4096 + 2048)) * 3


SMALL_REPLY_BYTES = 64 << 10


def control_completion(kind, payload):
    """Classify existing return/cleanup representations, never grant authority.

    Only closed platform commands borrow the protected return lane. Business
    ordering notifications (including work_finished/work_released) stay FIFO.
    Their real owners still authenticate the original scope and effect facts.
    """
    if kind in {'request_share_return', 'request_share_cancel', 'execution_share_return', 'child_process_retired'}:
        return True
    if _plain_mapping(payload) is None:
        return False
    if kind == 'artifact':
        from .dataflow_kinds import ARTIFACT_CLEANUP_KINDS
        return payload.get('kind') in ARTIFACT_CLEANUP_KINDS
    if kind == 'effect':
        return payload.get('kind') in {'confirm', 'unknown', 'release_unsent'}
    if kind == 'ack':
        return payload.get('phase') in {'consumer', 'producer_released', 'producer_handed_off'}
    return False


def journal_request_memory(event, *, maximum, shared_failures=False):
    """Query proven small-reply journal commands; None means unproven shape.

    Artifact storage/content and effect results are references under these
    contracts. Domain native commands and configuration projection need their
    owner's distinct closed shape proof and are deliberately not guessed here.
    The caller still performs its original authentication and validation.
    """
    if type(event) is not WorkerEvent or event.payload is None:
        return None
    payload = event.payload
    if event.kind == 'reserve':
        if set(payload) - {'operation_id', 'amounts'} or 'amounts' not in payload:
            return None
        completion = False
    elif event.kind == 'artifact':
        from .dataflow import _ARTIFACT_KINDS
        from .dataflow_codec import _ARTIFACT_SCOPE_FIELDS
        from .dataflow_kinds import ARTIFACT_CLEANUP_KINDS
        required = {'operation_id', 'kind', 'owner'}
        allowed = required | {'ref', 'size_bytes'}
        if event.work_id is not None:
            required = allowed = allowed | _ARTIFACT_SCOPE_FIELDS
            allowed = allowed | {'kernel_scope', 'operator_candidate_id'}
        if (not required <= payload.keys() <= allowed or type(payload['kind']) is not str
                or payload['kind'] not in _ARTIFACT_KINDS):
            return None
        completion = control_completion(event.kind, payload)
    elif event.kind == 'artifact_read':
        from .artifact_read import validate_artifact_read
        validate_artifact_read(payload, identity=vars(event))
        # One fixed inode/ref tuple or six int63 charge counters; no material.
        completion = False
    elif event.kind == 'operator_checkpoint':
        from .operator_checkpoint_control import validate_operator_checkpoint_control
        validate_operator_checkpoint_control(payload, identity=vars(event))
        # Verification can wait for serial operation memory or real disk I/O.
        # Keep the reserved return worker free for actual staging/share cleanup.
        completion = False
    elif event.kind == 'effect':
        from .dataflow import _EFFECT_KINDS
        required = {'operation_id', 'kind', 'effect_id', 'actor_id', 'request_digest'}
        if (not required <= payload.keys() <= required | {'payload_ref', 'budget'}
                or type(payload['kind']) is not str or payload['kind'] not in _EFFECT_KINDS):
            return None
        completion = control_completion(event.kind, payload)
    elif event.kind in {'child_process_intent', 'child_process_birth', 'bind_child_request_scope', 'child_process_retired'}:
        from .worker_process import validate_child_process_control
        validate_child_process_control(event.kind, payload, identity=vars(event))
        completion = event.kind == 'child_process_retired'
    else:
        return None
    body = json_memory(payload, maximum=maximum)
    # Existing identity strings, event/queue/index shells. A request remains in
    # pending_payloads after dispatch while its result and temporary encodings
    # coexist. Four copies cover thaw, validation and encoding, not four queues.
    retained = body + 8192
    # Reserve/effect/artifact successful replies contain only fixed scalar
    # fields and at most two original bounded ArtifactRefs. Their encoding,
    # immutable copy and outgoing frame fit 64 KiB. Failures use one original
    # shared workspace; returns grow only their independent original hold.
    reply = SMALL_REPLY_BYTES if shared_failures else FAILURE_REPLY_BYTES
    return ControlMemory(retained, 4 * body, reply, completion)


_CONTROL_BUILTINS = frozenset((str, bytes, int, bool, type(None), float, dict,
                              MappingProxyType, tuple, list, set, frozenset))


@lru_cache(maxsize=1)
def _control_shapes():
    """One closed schema table; never retain a measured owner or its values.

    Imports stay lazy because the original wire codec also uses these bounds.
    The schema is fixed by platform code, not runtime/business registration.
    """
    from dataclasses import fields
    from .dataflow_codec import _WIRE_TYPES
    from demiflow.resources.contracts import ResourceProfile
    from .request_budget import RequestBudgetDeclaration
    from .dataflow import ExternalContent
    from .execution_shares import SourceWindowGrant, SourceWindowUsage
    from .source_native import SourceNativeIdentity
    from .whole_finite_input import WholeFiniteSeal
    from .memory_retirement import MemoryRetirementFact
    from .whole_registration import WholeInputRegistration
    from .kernel_spill import KernelSpillScope
    from .worker_process import ChildProcessBirth, ChildExitProof, ProcessIORequirements
    from demiflow.secrets import Secret
    allowed = {entry[0] for entry in _WIRE_TYPES.values()} | {
        ResourceProfile, RequestBudgetDeclaration, ExternalContent, Secret,
        SourceWindowGrant, SourceWindowUsage,
        CompletionMemberLimit, CompletionFormatBound, SourceNativeIdentity,
        WholeFiniteSeal, MemoryRetirementFact, WholeInputRegistration, KernelSpillScope, ChildProcessBirth, ChildExitProof, ProcessIORequirements,
    }
    return MappingProxyType({kind: tuple(field.name for field in fields(kind)) for kind in allowed})


def owned_control_memory(value, *, maximum, unique=False, retained_only=False):
    """Pure resident bound for original platform DTOs and internal containers.

    This walks existing objects, never encodes/thaws them and never calls a
    business object's methods. Internal owner maps may use tuple identity keys;
    those are counted just like their values. Repeated references are charged
    independently for copy admission. ``unique`` measures an already retained
    owner graph: aliases are one actual allocation, and the identity walk's
    own bounded dictionary/ID workspace is included in the returned charge.
    ``retained_only`` projects the actual owner after that walk has exited.
    The walk's full peak must still fit maximum before this projection.
    """
    shapes = _control_shapes()
    nodes = 0
    if type(unique) is not bool:
        raise ValueError('Control residency mode must be explicit')
    if type(retained_only) is not bool or retained_only and not unique:
        raise ValueError('Retained-only control measurement requires unique ownership')
    seen = {} if unique else None

    def visit(item, depth):
        nonlocal nodes
        nodes += 1
        if nodes > 65536 or depth > 48:
            raise DataflowError('BUDGET_EXCEEDED', 'Control metadata exceeds its closed structural budget')
        kind = type(item)
        # Inspect exact closed types before sizeof: an unknown object's
        # __sizeof__ is a business callback, not a memory proof.
        if kind not in _CONTROL_BUILTINS and kind not in shapes:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Control owner has no closed resident shape')
        if seen is not None:
            identity = id(item)
            if identity in seen:
                return 0
            # Bound the traversal workspace before adding an identity. The
            # dict slot and retained integer ID together fit this allowance.
            if 256 + 128 * (len(seen) + 1) > maximum:
                raise DataflowError('BUDGET_EXCEEDED', 'Control identity walk exceeds original resident room')
            seen[identity] = None
        size = sys.getsizeof(item) + 128 if seen is not None else 256
        if kind is str:
            if seen is None:
                size += 4 * len(item)
        elif kind is bytes:
            if seen is None:
                size += len(item)
        elif kind is int:
            if seen is None:
                size += 2 * ((item.bit_length() + 7) // 8)
        elif kind is bool or item is None:
            pass
        elif kind is float:
            if not math.isfinite(item):
                raise DataflowError('INVALID_CONTRACT', 'Control metadata requires finite numbers')
        elif kind is dict or kind is MappingProxyType:
            if kind is MappingProxyType:
                backing = _plain_mapping(item)
                if backing is None:
                    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Control owner has unknown mapping backing')
                # Inspect and charge the actual builtin table, including sparse
                # capacity. Shared backing is counted once in unique mode.
                size += visit(backing, depth)
            else:
                if seen is None:
                    size = max(size + 128 * len(item), sys.getsizeof(item))
                for key, child in item.items():
                    size += visit(key, depth + 1) + visit(child, depth + 1)
                    if size > maximum:
                        break
        elif kind is tuple or kind is list or kind is set or kind is frozenset:
            if seen is None:
                size = max(size + 128 * len(item), sys.getsizeof(item))
            for child in item:
                size += visit(child, depth + 1)
                if size > maximum:
                    break
        elif kind in shapes:
            if seen is not None:
                try:
                    attributes = object.__getattribute__(item, '__dict__')
                except AttributeError:
                    pass  # Slotted DTO storage is already part of its shell.
                else:
                    if type(attributes) is not dict:
                        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Control DTO has unknown attribute storage')
                    size += sys.getsizeof(attributes)
            for field in shapes[kind]:
                size += (128 if seen is None else 0) + visit(object.__getattribute__(item, field), depth + 1)
                if size > maximum:
                    break
        else:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Control owner has no closed resident shape')
        if size > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Control metadata exceeds original resident room')
        return size

    if type(maximum) is not int or maximum <= 0:
        raise ValueError('Control metadata requires its original byte ceiling')
    try:
        result = visit(value, 0) + (256 if seen is not None else 0)
        if result > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Control metadata exceeds original resident room')
        if retained_only:
            # Only this function's bounded identity workspace exits below.
            # Every DTO/container/backing-dict allocation remains charged.
            result -= 256 + 128 * len(seen)
        return result
    finally:
        # Recursive closures otherwise retain their identity workspace until
        # cyclic GC. This completed measurement has no future consumer.
        visit = None
        if seen is not None:
            seen.clear()
