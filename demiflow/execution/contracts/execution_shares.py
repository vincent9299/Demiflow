"""Passive D12 execution limits and control values; granting belongs to 07.

These values do not authenticate a worker or count live calls. In particular,
WorkerBinding is a process-local projection made by the original authority,
and ExecutionSlots is a live worker port which never enters a checkpoint.
"""
from collections.abc import Mapping
from dataclasses import dataclass, fields
import re
from types import MappingProxyType
from typing import Protocol

from .dataflow_errors import DataflowError
from .recovery_contract import RecoveryContractError, document, identifier, identity
from .request_shares import ShareWait

_MAX_INT = 2**63 - 1
_MAX_MEMBERS = 65536


def _invalid(message):
    return DataflowError('INVALID_CONTRACT', 'Execution control: ' + message)


def _integer(value, minimum=1):
    if type(value) is not int or not minimum <= value <= _MAX_INT:
        raise _invalid('integer outside its finite range')
    return value


def _identifier(value):
    try:
        return identifier(value)
    except RecoveryContractError:
        raise _invalid('invalid identifier') from None


def _sequence(value):
    if type(value) is not str or re.fullmatch(r'[1-9][0-9]{0,18}', value) is None:
        raise _invalid('operation sequence must be canonical and positive')
    _integer(int(value))
    return value


def _digest(value):
    if type(value) is not str or re.fullmatch(r'[0-9a-f]{64}', value) is None:
        raise _invalid('invalid original work or occurrence identity')
    return value


@dataclass(frozen=True)
class ExecutionLimits:
    """Effective per-replica cap and optional run-wide node and group limits.

    ``replica`` is already resolved by the SDK; ``None`` means no shared
    declaration, never an unlimited zero. A group names the run's fixed table.
    """
    replica: int
    node: int | None = None
    group: str | None = None

    def __post_init__(self):
        _integer(self.replica)
        if self.node is not None:
            _integer(self.node)
        if self.group is not None:
            _identifier(self.group)


@dataclass(frozen=True)
class ExecutionGrant:
    """Slots granted to one physical allocation/boot and canonical declaration.

    The quota epoch belongs to the run attempt, not the current work epoch.
    A grant holds all applicable node and group capacity jointly.
    """
    grant_id: str
    quota_epoch: int
    holder: tuple[str, str]
    declaration_id: str
    slots: int

    def __post_init__(self):
        _sequence(self.grant_id)
        _integer(self.quota_epoch)
        if type(self.holder) not in (tuple, list) or len(self.holder) != 2:
            raise _invalid('holder requires allocation and boot')
        object.__setattr__(self, 'holder', tuple(_identifier(item) for item in self.holder))
        _identifier(self.declaration_id)
        _integer(self.slots)


SOURCE_WINDOW_GRANT_SCHEMA = 'demiflow.source_window_grant.v1'


@dataclass(frozen=True)
class SourceWindowGrant:
    """Source allowance from 07, scoped by the enclosing original work binding.

    This passive value neither authenticates that binding nor returns capacity.
    Its bytes count accepted Record.encoded_bytes, not resident or forest bytes.
    Unavailable capacity is ShareWait; it is never represented by a zero grant.
    """
    grant_id: str
    rows: int
    bytes: int

    def __post_init__(self):
        _sequence(self.grant_id)
        _integer(self.rows)
        _integer(self.bytes)


@dataclass(frozen=True)
class SourceWindowUsage:
    """Stopped use of one original grant; not a commit or permission to refund.

    Capture and natural completion may freeze this fact before a cut exists.
    The original checkpoint owner must prove coverage before 07 accepts an ACK.
    """
    grant: SourceWindowGrant
    consumed_rows: int
    consumed_bytes: int

    def __post_init__(self):
        if type(self.grant) is not SourceWindowGrant:
            raise _invalid('source usage requires its original typed grant')
        _integer(self.consumed_rows, minimum=0)
        _integer(self.consumed_bytes, minimum=0)
        if self.consumed_rows > self.grant.rows or self.consumed_bytes > self.grant.bytes:
            raise _invalid('source usage exceeds its original grant')


def freeze_source_window_usage(values):
    """Freeze original stopped grants without interpreting missing history."""
    if type(values) not in (tuple, list) or len(values) > _MAX_MEMBERS:
        raise _invalid('source usage requires an explicit bounded sequence')
    seen = set()
    for value in values:
        if type(value) is not SourceWindowUsage or value.grant.grant_id in seen:
            raise _invalid('source usage repeats a grant or has an unknown value')
        seen.add(value.grant.grant_id)
    return tuple(values)


def _validate_source_window_usage(values, *, frozen=False):
    """Pure closed durable grammar, shared by the frontier and wire codec."""
    from demiflow.resources.contracts import _plain_mapping
    if type(values) not in ((list, tuple) if frozen else (list,)) or len(values) > _MAX_MEMBERS:
        raise _invalid('source usage requires an explicit bounded array')
    seen = set()
    for value in values:
        value = _plain_mapping(value) if frozen else value
        if type(value) is not dict or set(value) != {'grant', 'consumed_rows', 'consumed_bytes'}:
            raise _invalid('source usage fields are not closed')
        grant = _plain_mapping(value['grant']) if frozen else value['grant']
        if type(grant) is not dict or set(grant) != {'grant_id', 'rows', 'bytes'}:
            raise _invalid('source usage requires the original grant fields')
        _sequence(grant['grant_id'])
        if grant['grant_id'] in seen:
            raise _invalid('source usage repeats a grant')
        seen.add(grant['grant_id'])
        for field in ('rows', 'bytes'):
            _integer(grant[field])
            used = _integer(value['consumed_' + field], minimum=0)
            if used > grant[field]:
                raise _invalid('source usage exceeds its original grant')


def encode_source_window_usage(values, *, bounds):
    """Encode stopped usage inside an explicitly versioned durable carrier."""
    if type(values) not in (tuple, list) or len(values) > bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Source usage exceeds original pending-event bound')
    values = freeze_source_window_usage(values)
    from .dataflow_codec import _project_field
    payload = _project_field(values, ('source_usage',), bounds=bounds)
    _validate_source_window_usage(payload)
    return payload


def decode_source_window_usage(payload, *, bounds):
    """Read original frozen facts; this creates no grant or refund authority."""
    if type(payload) is not list or len(payload) > bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Source usage exceeds original pending-event bound')
    _validate_source_window_usage(payload)
    _bounded(payload, bounds)
    return _construct_source_window_usage(payload)


def _construct_source_window_usage(payload):
    return tuple(SourceWindowUsage(SourceWindowGrant(**item['grant']),
                 item['consumed_rows'], item['consumed_bytes']) for item in payload)


def source_window_usage_bounds(grant_count, *, bounds):
    """Bound the closed usage array from an original owner's maximum count.

    This is neither a lease count nor a default overlap policy. The caller
    proves how many stopped grants its original capture may retain and adds
    its enclosing frontier/event/completion fields and simultaneous copies.
    No array proportional to that count is built while testing the candidate.
    """
    from .dataflow_codec import _check_bounds, _WIRE_MAX_NODES
    from .record_codec import _json_shape
    from .control_memory import json_memory
    _check_bounds(bounds)
    _integer(grant_count, minimum=0)
    if grant_count > min(_MAX_MEMBERS, bounds.max_pending_events):
        return None
    maximum = _MAX_INT
    item = dict(grant=dict(grant_id=str(maximum), rows=maximum, bytes=maximum),
                consumed_rows=maximum, consumed_bytes=maximum)
    nodes = [0]
    try:
        item_bytes = _json_shape(item, bounds.max_control_bytes, count=nodes)[0] if grant_count else 0
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            return None
        raise
    if 1 + grant_count * nodes[0] > _WIRE_MAX_NODES or grant_count and bounds.max_depth < 3:
        return None
    encoded_bytes = 2 + grant_count * item_bytes + max(0, grant_count - 1)
    if encoded_bytes > min(bounds.max_control_bytes, bounds.max_state_bytes):
        return None
    # The original control bound includes parsed map keys, covering both the
    # JSON tree and typed DTO fields. Charge all leaves without alias discounts
    # and use its actual sequence shell/slot costs, not encoded byte expansion.
    resident_bytes = json_memory([], maximum=_MAX_INT) + grant_count * (
        json_memory([item], maximum=_MAX_INT) - json_memory([], maximum=_MAX_INT))
    return MappingProxyType(dict(encoded_bytes=encoded_bytes, resident_bytes=resident_bytes))


def source_unit_window_bound(*, bounds):
    """Bound one source unit's two grants and at most two frozen boundaries.

    Grant IDs are finite decimal sequences. The same original usage grammar
    covers grants, stopped-use facts and their bounded local indexes. Six
    copies include prospective install/freeze metadata; this grants no credit.
    """
    from .completion_bounds import control_value_format_bound
    usage = source_window_usage_bounds(2, bounds=bounds)
    if usage is None:
        return None
    return control_value_format_bound(encoded_bytes=4096 + usage['encoded_bytes'], nodes=64)


@dataclass(frozen=True)
class WorkerBinding:
    """Original authority's current-work identity projection, not a credential.

    Only 15's authenticated submission path may supply this to 07. Its allowed
    occurrences come from the sealed physical lease and current logical work.
    It is deliberately absent from the wire whitelist.
    """
    run_id: str
    attempt: int
    fence: str
    action_id: str
    allocation_id: str
    boot_id: str
    work_id: str
    assignment_epoch: int
    occurrences: tuple[str, ...]

    def __post_init__(self):
        for name in ('run_id', 'fence', 'action_id', 'allocation_id', 'boot_id'):
            _identifier(getattr(self, name))
        _integer(self.attempt)
        _integer(self.assignment_epoch)
        _digest(self.work_id)
        if type(self.occurrences) not in (tuple, list) or not 0 < len(self.occurrences) <= _MAX_MEMBERS:
            raise _invalid('allowed occurrences must be a bounded nonempty list')
        members = tuple(_digest(item) for item in self.occurrences)
        if len(set(members)) != len(members):
            raise _invalid('duplicate allowed occurrence')
        object.__setattr__(self, 'occurrences', members)


@dataclass(frozen=True)
class WorkerExecutionNoticeBinding:
    """Notice identity only, never an authenticated WorkerBinding for 07.

    The wire carries one optional occurrence, not the sealed allowed-occurrence
    set. The receiver must compare these coordinates with its current work or
    the original grant before acting; this value establishes no ownership.
    """
    run_id: str
    attempt: int
    fence: str
    action_id: str
    allocation_id: str
    boot_id: str
    work_id: str
    assignment_epoch: int

    def __post_init__(self):
        for name in ('run_id', 'fence', 'action_id', 'allocation_id', 'boot_id'):
            _identifier(getattr(self, name))
        _integer(self.attempt)
        _integer(self.assignment_epoch)
        _digest(self.work_id)


@dataclass(frozen=True)
class ExecutionShareRequest:
    """Ask for additional slots over the original authenticated control stream."""
    declaration_id: str
    desired: int
    operation_id: str
    quota_epoch: int

    def __post_init__(self):
        _identifier(self.declaration_id)
        _integer(self.desired)
        _sequence(self.operation_id)
        _integer(self.quota_epoch)


@dataclass(frozen=True)
class ExecutionShareReturn:
    """Return slots already disabled locally and free of actual live callbacks."""
    grant_id: str
    idle_slots: int
    operation_id: str
    quota_epoch: int

    def __post_init__(self):
        _sequence(self.grant_id)
        _integer(self.idle_slots)
        _sequence(self.operation_id)
        _integer(self.quota_epoch)


@dataclass(frozen=True)
class ExecutionDemand:
    """Latest bounded work demand; desired is total slots, not an increment."""
    quota_epoch: int
    declaration_id: str
    revision: int
    reason: str
    desired: int

    def __post_init__(self):
        _integer(self.quota_epoch)
        _identifier(self.declaration_id)
        _integer(self.revision)
        if type(self.reason) is not str or self.reason not in ('ready', 'input_wait', 'output_blocked', 'share_wait'):
            raise _invalid('unknown execution demand reason')
        _integer(self.desired, minimum=0)


@dataclass(frozen=True)
class ExecutionShareReclaim:
    """Request idle-slot retirement; the message itself does not free capacity."""
    quota_epoch: int
    grant_id: str
    dimensions: tuple[str, ...] = ('concurrency',)
    control_kind: str = 'execution'

    def __post_init__(self):
        _integer(self.quota_epoch)
        _sequence(self.grant_id)
        if type(self.dimensions) not in (tuple, list) or tuple(self.dimensions) != ('concurrency',):
            raise _invalid('execution reclaim only accepts concurrency')
        if self.control_kind != 'execution':
            raise _invalid('wrong reclaim authority')
        object.__setattr__(self, 'dimensions', ('concurrency',))


@dataclass(frozen=True)
class ExecutionShareWakeup:
    """Retry the original waiting control operation; this notice grants nothing."""
    quota_epoch: int
    operation_id: str

    def __post_init__(self):
        _integer(self.quota_epoch)
        _sequence(self.operation_id)


class ExecutionSlots(Protocol):
    """Worker-owned local admission over existing replica and granted shared slots."""

    def try_begin(self, occurrence_id: str) -> str | None:
        """Admit a real invocation locally, or return None without doing work."""
        ...

    def finish(self, permit_id: str) -> None:
        """Retire a known permit after actual callback and owned work have ended."""
        ...

    def callbacks_idle(self, occurrence_id: str) -> bool:
        """Observe actual callback/child exit for a sealed local occurrence.

        This local safe-point fact neither returns a grant nor authorizes a
        new invocation. The caller must separately stop input admission.
        """
        ...


def freeze_control_bindings(value):
    """Copy build-token to canonical-declaration bindings, without assigning IDs."""
    if not isinstance(value, Mapping) or len(value) > _MAX_MEMBERS:
        raise _invalid('control bindings must be a bounded mapping')
    return MappingProxyType({_identifier(key): _identifier(item) for key, item in value.items()})


def freeze_control_replay(value):
    """Freeze original topology positions, declaration IDs and resolved limits."""
    if value is None:
        return None
    if type(value) not in (tuple, list) or len(value) > _MAX_MEMBERS:
        raise _invalid('control replay must be a bounded list')
    result, seen = [], set()
    for item in value:
        if type(item) not in (tuple, list) or len(item) != 3:
            raise _invalid('control replay needs topology index, declaration and limits')
        index, declaration, limits = item
        _integer(index, minimum=0)
        _identifier(declaration)
        if index in seen or type(limits) is not ExecutionLimits:
            raise _invalid('duplicate replay position or invalid limits')
        seen.add(index)
        result.append((index, declaration, limits))
    return tuple(result)


def freeze_execution_progress(value):
    """Freeze the compiler's cohort-to-declaration minimum-call proof."""
    if not isinstance(value, Mapping) or len(value) > _MAX_MEMBERS:
        raise _invalid('execution progress must be a bounded mapping')
    result, count = {}, 0
    for cohort, minimums in value.items():
        _identifier(cohort)
        if not isinstance(minimums, Mapping):
            raise _invalid('execution progress cohort must be a mapping')
        count += len(minimums)
        if count > _MAX_MEMBERS:
            raise _invalid('execution progress has too many declarations')
        result[cohort] = MappingProxyType({_identifier(key): _integer(slots) for key, slots in minimums.items()})
    return MappingProxyType(result)


def execution_cohort_id(stage_ids):
    """Name one original residency cohort by its unordered sealed stage members."""
    if type(stage_ids) not in (tuple, list) or not 0 < len(stage_ids) <= _MAX_MEMBERS:
        raise _invalid('cohort needs a bounded nonempty stage list')
    if any(type(stage) is not str or re.fullmatch(r'[A-Za-z0-9_.:\-]{1,128}', stage) is None
           for stage in stage_ids) or len(set(stage_ids)) != len(stage_ids):
        raise _invalid('cohort stages must be valid and unique')
    return identity(['execution-cohort-v1', sorted(stage_ids)])


_COMMANDS = {'execution_share_request': ExecutionShareRequest,
             'execution_share_return': ExecutionShareReturn,
             'execution_demand': ExecutionDemand, 'share_reclaim': ExecutionShareReclaim,
             'execution_share_wakeup': ExecutionShareWakeup}


def _plain(value):
    return {part.name: list(item) if type(item := getattr(value, part.name)) is tuple else item
            for part in fields(value)}


def _bounded(payload, bounds):
    try:
        document(payload, maximum=bounds.max_control_bytes)
    except RecoveryContractError:
        raise DataflowError('BUDGET_EXCEEDED', 'Execution control exceeds its wire envelope') from None


def _fields(payload, kind):
    if not isinstance(payload, Mapping) or payload.keys() != {part.name for part in fields(kind)}:
        raise _invalid('unknown or missing control field')
    return dict(payload)


def encode_source_window_grant(value, *, bounds):
    """Encode the explicit source_credit version on the original resume route.

    Work/run identity and the full control envelope remain the caller's existing
    authenticated route. None is handled by that caller as absence of a grant.
    """
    if type(value) is not SourceWindowGrant:
        raise _invalid('source credit requires a typed positive grant')
    payload = {'schema': SOURCE_WINDOW_GRANT_SCHEMA, 'grant_id': value.grant_id,
               'rows': value.rows, 'bytes': value.bytes}
    _bounded(payload, bounds)
    return payload


def decode_source_window_grant(payload, *, bounds):
    """Reject old local-cap dictionaries; they cannot prove a run grant."""
    if (type(payload) is not dict or set(payload) != {'schema', 'grant_id', 'rows', 'bytes'}
            or type(payload['schema']) is not str or payload['schema'] != SOURCE_WINDOW_GRANT_SCHEMA):
        raise _invalid('source credit requires its explicit grant schema and exact fields')
    # Fixed fields and bounded primitive validators run before any encoding.
    # No arbitrary Mapping hooks or nested object can reach the JSON writer.
    value = SourceWindowGrant(payload['grant_id'], payload['rows'], payload['bytes'])
    _bounded(payload, bounds)
    return value


def encode_execution_share_payload(value, *, bounds):
    """Encode one closed control payload, without live ports or authority objects."""
    if type(value) not in _COMMANDS.values():
        raise _invalid('unknown control command')
    payload = _plain(value)
    _bounded(payload, bounds)
    return payload


def decode_execution_share_payload(kind, payload, *, bounds):
    """Validate a control envelope; identity and actual ownership remain with 15/07."""
    command = _COMMANDS.get(kind) if type(kind) is str else None
    if command is None:
        raise _invalid('unknown control command')
    value = command(**_fields(payload, command))
    encode_execution_share_payload(value, bounds=bounds)
    return value


def encode_execution_share_reply(value, *, bounds):
    """Encode a positive grant or the existing ShareWait, never a zero grant."""
    if type(value) not in (ExecutionGrant, ShareWait):
        raise _invalid('unknown control reply')
    payload = _plain(value)
    _bounded(payload, bounds)
    return payload


def decode_execution_share_reply(payload, *, bounds):
    """Decode only the exact grant or wait shape under the existing byte bound."""
    if not isinstance(payload, Mapping):
        raise _invalid('control reply must be a mapping')
    kind = ShareWait if 'reason' in payload else ExecutionGrant
    value = kind(**_fields(payload, kind))
    encode_execution_share_reply(value, bounds=bounds)
    return value


_WORKER_NOTICE_IDENTITIES = tuple(part.name for part in fields(WorkerExecutionNoticeBinding))
_WORKER_NOTICE_FIELDS = frozenset(_WORKER_NOTICE_IDENTITIES) | {'kind', 'occurrence_id', 'command'}
_WORKER_NOTICE_KINDS = {ExecutionShareReclaim: 'share_reclaim',
                        ExecutionShareWakeup: 'execution_share_wakeup'}


def _notice_occurrence(occurrence_id, notice):
    if occurrence_id is not None:
        return _digest(occurrence_id)
    if type(notice) is not ExecutionShareReclaim:
        raise _invalid('only execution reclaim cleanup may omit its occurrence')
    return None


def encode_worker_execution_share_notice(binding, occurrence_id, notice, *, bounds):
    """Encode a notice using the original authenticated work projection.

    A missing occurrence is only a reclaim cleanup notice, never permission to
    start calls. This projection does not serialize the allowed-occurrence set.
    """
    if type(binding) is not WorkerBinding or type(notice) not in _WORKER_NOTICE_KINDS:
        raise _invalid('Worker notice requires an original binding and execution notice')
    occurrence_id = _notice_occurrence(occurrence_id, notice)
    if occurrence_id is not None and occurrence_id not in binding.occurrences:
        raise _invalid('Worker notice occurrence is outside its original work')
    projection = WorkerExecutionNoticeBinding(**{
        name: getattr(binding, name) for name in _WORKER_NOTICE_IDENTITIES})
    payload = {**_plain(projection), 'kind': _WORKER_NOTICE_KINDS[type(notice)],
               'occurrence_id': occurrence_id,
               'command': encode_execution_share_payload(notice, bounds=bounds)}
    _bounded(payload, bounds)
    return payload


def decode_worker_execution_share_notice(value, *, bounds):
    """Return (notice identity, optional occurrence, reclaim or wakeup).

    The identity is WorkerExecutionNoticeBinding, not WorkerBinding, and must
    never be supplied to 07's authenticated dispatch. The worker owns the full
    comparison against its current work or the original grant's work/boot.
    """
    if (not isinstance(value, Mapping) or value.keys() != _WORKER_NOTICE_FIELDS
            or type(value['kind']) is not str or value['kind'] not in _WORKER_NOTICE_KINDS.values()):
        raise _invalid('unknown or missing Worker execution notice field')
    binding = WorkerExecutionNoticeBinding(**{name: value[name] for name in _WORKER_NOTICE_IDENTITIES})
    notice = decode_execution_share_payload(value['kind'], value['command'], bounds=bounds)
    occurrence_id = _notice_occurrence(value['occurrence_id'], notice)
    payload = {**_plain(binding), 'kind': value['kind'], 'occurrence_id': occurrence_id,
               'command': encode_execution_share_payload(notice, bounds=bounds)}
    _bounded(payload, bounds)
    return binding, occurrence_id, notice
