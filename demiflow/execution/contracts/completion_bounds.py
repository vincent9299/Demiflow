"""Whole WorkCompletion format proof, composed from 09's finite member limits.

No plan inspection or business/member inference lives here. A member byte/node
bound covers a singleton array (sequence fields), singleton object including
its original key (mapping fields), or the original optional boundary reference.
09 proves/enforces these limits before generating members; this module also
checks the resulting DTO before wire projection. Unknown means unprovable.
"""
from dataclasses import dataclass
from types import MappingProxyType

from .dataflow_errors import DataflowError

COMPLETION_FIELDS = frozenset({'sources', 'operator_states', 'channels', 'buffers',
                             'effects', 'sinks', 'boundary_ref', 'source_window_usage', 'work_satisfaction'})
COMPLETION_FIELDS_V4=(COMPLETION_FIELDS-{'work_satisfaction'})|{'work_satisfactions'}
_SCHEMAS = {'demiflow.work_completion.v2', 'demiflow.work_completion.v3','demiflow.work_completion.v4','demiflow.work_completion.v5'}


@dataclass(frozen=True)
class CompletionMemberLimit:
    count: int
    encoded_bytes: int
    nodes: int

    def __post_init__(self):
        for name in ('count', 'encoded_bytes', 'nodes'):
            value = getattr(self, name)
            if type(value) is not int or not 0 <= value < 2**63:
                raise DataflowError('INVALID_CONTRACT', 'Completion limits require finite nonnegative int63')
        if self.count and (self.encoded_bytes < 1 or self.nodes < 1):
            raise DataflowError('INVALID_CONTRACT', 'Nonempty completion members require complete format limits')


@dataclass(frozen=True)
class CompletionFormatBound:
    encoded_bytes: int
    decoded_resident_bytes: int
    encode_peak_bytes: int
    decode_peak_bytes: int

    @property
    def peak_bytes(self):
        return max(self.encode_peak_bytes, self.decode_peak_bytes)


def _limits(limits, schema):
    from demiflow.resources.contracts import _plain_mapping
    if limits is None:
        return None
    wanted=COMPLETION_FIELDS_V4 if schema.endswith(('.v4','.v5')) else COMPLETION_FIELDS
    if schema.endswith(('.v4','.v5')) and limits is not None and 'work_satisfactions' not in limits:return None
    if schema not in _SCHEMAS or _plain_mapping(limits) is None or set(limits) not in (wanted, wanted - {'work_satisfaction'}):
        raise DataflowError('INVALID_CONTRACT', 'Whole completion proof requires its exact version and all fields')
    if not schema.endswith(('.v4','.v5')) and 'work_satisfaction' not in limits:
        limits = {**limits,'work_satisfaction':CompletionMemberLimit(0,0,0)}
    for value in limits.values():
        if value is not None and type(value) is not CompletionMemberLimit:
            raise DataflowError('INVALID_CONTRACT', 'Completion proof members must be finite format limits or unknown')
    if any(value is None for value in limits.values()):
        return None
    if not schema.endswith(('.v4','.v5')) and (limits['work_satisfaction'].count > 1 or schema.endswith('.v2') and limits['work_satisfaction'].count):
        raise DataflowError('INVALID_CONTRACT','Work satisfaction requires one current completion member')
    if limits['boundary_ref'].count != 1:
        raise DataflowError('INVALID_CONTRACT', 'Whole completion requires exactly one original boundary')
    if schema.endswith('.v2') and limits['source_window_usage'].count:
        raise DataflowError('INVALID_CONTRACT', 'Historical completion cannot infer source usage')
    return limits


def control_value_format_bound(*, encoded_bytes, nodes, copies=6):
    """Closed JSON/DTO residency from complete byte and value-node ceilings.

    The original control meter charges 256 per value, at most 256 for its map
    key and 128 for its table slot. Frozen mappings add at most one 256-byte
    proxy shell per mapping value: <=896 per value. 1024 also covers traversal
    identities and DTO shells. Four bytes per encoded byte bound UTF-32 text
    (keys included) and integer storage. Raw buffers are separate below.
    Keep all six original reconstruction/validation copies by default.
    """
    for value in (encoded_bytes, nodes, copies):
        if type(value) is not int or value < 0:
            raise DataflowError('INVALID_CONTRACT', 'Control format needs finite nonnegative ceilings')
    if nodes > 65536 or max(encoded_bytes, copies) >= 2**63:
        return None
    resident = 1024 * nodes + 4 * encoded_bytes
    peak = copies * resident + 4 * encoded_bytes
    if peak >= 2**63:
        return None
    return CompletionFormatBound(encoded_bytes, resident, peak, peak)


def work_completion_format_bound(limits, *, schema='demiflow.work_completion.v3'):
    """Return finite whole-format maxima, or None for an unknown member proof.

    4096 bytes/32 value nodes cover the closed outer frame, 9 identifiers of at
    most 128 ASCII characters, 2 digests, 3 int63s, literals and field shells.
    There are at most 26 payload fields plus the three-field wire envelope.
    Member subtrees are charged separately, including their container shells.
    Singleton member bounds include their own keys/container punctuation.
    The shared control format proof counts key/value, container/DTO shells and
    text independently of raw ownership. Six resident copies cover
    original DTO, projection, validation, mutable parse, freeze and traversal;
    four raw copies cover JSON text, bytes and frame/encoding workspaces.
    This deliberately bounds coexistence, never just the final encoded frame.
    """
    limits = _limits(limits, schema)
    if limits is None:
        return None
    encoded = 4096 + sum(limit.count * limit.encoded_bytes for limit in limits.values())
    nodes = 32 + sum(limit.count * limit.nodes for limit in limits.values())
    return control_value_format_bound(encoded_bytes=encoded, nodes=nodes)


def validate_work_completion_limits(completion, limits, *, bounds):
    """Check the actual original members without serializing/copying payloads.

    This is an additional receive/generation guard, never a replacement for
    09 enforcing its member proof before allocating the objects.
    """
    from .dataflow import WorkCompletion
    from .dataflow_codec import _Projection, _dto, _R, _JM
    if type(completion) is not WorkCompletion or completion.chunk is not None:
        raise DataflowError('INVALID_CONTRACT', 'Whole completion proof requires its original whole DTO')
    limits = _limits(limits, completion.schema)
    if limits is None or work_completion_format_bound(limits, schema=completion.schema) is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Whole completion member limits are not proven')
    for name in limits:
        value, limit = getattr(completion, name), limits[name]
        mapping = name != 'work_satisfaction' and type(value) in (dict, MappingProxyType)
        values = value.items() if mapping else (() if value is None else
            ((None, value),) if name in ('boundary_ref','work_satisfaction') else enumerate(value))
        count = len(value) if mapping or type(value) in (tuple, list) else int(value is not None)
        if count > limit.count:
            raise DataflowError('BUDGET_EXCEEDED', 'Completion member count exceeds its original proof: ' + name)
        for key, member in values:
            projection = _Projection(bounds, emit=False, exact_only=True)
            spec = _dto('SourceCursor') if name == 'sources' else _JM if name == 'channels' else _R
            if name == 'work_satisfactions':
                projection.sequence((member,),lambda item,depth:projection.field(item,_JM,depth),1)
            elif name == 'work_satisfaction':
                projection.field(member, _JM, 1)
            elif name == 'source_window_usage':
                projection.field((member,), ('source_usage',), 1)
            elif name == 'boundary_ref':
                projection.field(member, _R, 1)
            elif mapping:
                projection.fixed(((key, (member, spec)),), 1)
            else:
                projection.sequence((member,), lambda item, depth: projection.field(item, spec, depth), 1)
            if projection.size > limit.encoded_bytes or projection.nodes > limit.nodes:
                raise DataflowError('BUDGET_EXCEEDED', 'Completion member exceeds its original format proof: ' + name)
    return work_completion_format_bound(limits, schema=completion.schema)
