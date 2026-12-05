"""Local memory-W retirement facts; no ACK, refund or second recovery ledger."""
from dataclasses import dataclass, InitVar
from types import MappingProxyType

from .dataflow_errors import DataflowError
from .bounded_values import copied, limits
from .local_boundary import _freeze

LEGACY_SCHEMA = 'demiflow.memory_retirement.v1'
SCHEMA = 'demiflow.memory_retirement.v2'
_CUSTODY = {'work_id','domain_id','chunk','source','sink_id','total_rows','consumed_range',
            'read_rows','end_of_output','complete','manifest','held','prepared'}


def retirement_window(*, bounds, policies):
    """Byte-bounded custody inside the original control/state ceilings.

    Retirement releases execution W without claiming an ACK. The next cut
    must still hold and validate that exact custody. Bound both its count and
    its complete resident bytes before transfer; a full window requests the
    existing cut and leaves the next original work held. The byte allowance
    reserves room for eight construction/validation copies, beside the cut's
    ordinary format proof. It creates no account or grant.
    """
    count = bounds.max_pending_events if any(
        cp.handoff_mode == 'memory_incremental' for cp in policies.values()) else 0
    return count, min(bounds.max_control_bytes, bounds.max_state_bytes) // 32


@dataclass(frozen=True)
class MemoryRetirementFact:
    """03 retains the original source and 12 custody while only execution W exits.

    ``output_custody`` is the actual 12 query result, including its original source
    chunk (typed or the existing WorkChunk wire projection). Its manifest remains
    opaque to 16; 12/13 prove its material and ACK.
    A source_owner name, complete flag or source_ref alone proves no recovery.
    This local type is deliberately absent from the persistent wire registry.
    """
    schema: str
    action_id: str
    plan_id: str
    plan_revision: int
    domain_id: str
    chunk: object
    terminal_work_id: str
    source_work_id: str
    allocation_id: str
    boot_id: str
    assignment_epoch: int
    source_owner: str
    source_ref: object
    output_custody: object
    terminal_work: object = None
    terminal_completion: object = None
    terminal_binding: object = None
    bounds: InitVar[object] = None

    def __post_init__(self, bounds):
        from .dataflow import WorkChunk, ArtifactRef, _ident, _sha256, _int
        from .control_memory import owned_control_memory
        from demiflow.resources.contracts import _plain_mapping
        b = limits(bounds)
        # Measure original typed objects before making any custody copy.
        peak = 6 * owned_control_memory(self, maximum=b.max_resident_bytes)
        if peak > b.max_resident_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Memory retirement copy exceeds its original control workspace')
        if self.schema not in (SCHEMA,LEGACY_SCHEMA) or type(self.chunk) is not WorkChunk:
            raise DataflowError('INVALID_CONTRACT', 'Retirement requires its original typed chunk/version')
        for name in ('action_id','allocation_id','boot_id','source_owner'): _ident(getattr(self,name),name)
        for name in ('plan_id','domain_id','terminal_work_id','source_work_id'): _sha256(getattr(self,name),name)
        _int(self.plan_revision,'plan_revision',maximum=2**63-1)
        _int(self.assignment_epoch,'assignment_epoch',minimum=1,maximum=2**63-1)
        if self.domain_id != self.chunk.domain_id or self.source_ref is not None and type(self.source_ref) is not ArtifactRef:
            raise DataflowError('FENCED', 'Retirement changed original source/domain material')
        if self.schema==SCHEMA:
            from .terminal_prefix import validate_terminal_member_identity
            binding=validate_terminal_member_identity(self.terminal_work,self.terminal_completion,
                terminal_binding=self.terminal_binding,bounds=b)
            terminal=self.terminal_completion
            if (self.terminal_work.work_id!=self.terminal_work_id or terminal.action_id!=self.action_id
                    or terminal.plan_id!=self.plan_id or terminal.plan_revision!=self.plan_revision
                    or self.terminal_work.chunk is None or any(getattr(self.terminal_work.chunk,k)!=getattr(self.chunk,k)
                    for k in ('domain_id','split_ordinal','chunk_ordinal','start_cursor','end_cursor','last_in_split'))):
                raise DataflowError('FENCED','Retirement terminal evidence changed original source coordinates')
            object.__setattr__(self,'terminal_binding',binding)
        elif any(v is not None for v in (self.terminal_work,self.terminal_completion,self.terminal_binding)):
            raise DataflowError('INVALID_CONTRACT','Legacy retirement cannot acquire new terminal evidence')
        custody = self.output_custody
        if _plain_mapping(custody) is None or set(custody) != _CUSTODY:
            raise DataflowError('INVALID_CONTRACT', 'Retirement needs the complete original output_custody result')
        source = custody['source']
        if type(source) is not WorkChunk:
            # 12 returns the original wire projection installed by
            # append_publication. Decode that existing grammar, not a new
            # output schema or a replacement chunk invented by the caller.
            from .dataflow_codec import _validate_payload, _construct_payload
            source = copied(source,bounds=b)
            _validate_payload(source,'WorkChunk',wire_schema='demiflow.runtime_wire.v6')
            source = _construct_payload(source,'WorkChunk',wire_schema='demiflow.runtime_wire.v6')
        value = copied({k:v for k,v in custody.items() if k != 'source'}, bounds=b)
        coordinates = dict(domain_id=self.domain_id,split_ordinal=self.chunk.split_ordinal,
                           chunk_ordinal=self.chunk.chunk_ordinal)
        # 12 may hold a different downstream body for the same original source
        # range. Compare coordinates/cursors, never substitute that body for it.
        if (value['work_id'] != self.terminal_work_id or value['domain_id'] != self.domain_id
                or value['chunk'] != coordinates or any(getattr(source,k) != getattr(self.chunk,k) for k in
                    ('domain_id','split_ordinal','chunk_ordinal','start_cursor','end_cursor','last_in_split'))):
            raise DataflowError('FENCED', 'Output custody changed its original work/source range')
        _ident(value['sink_id'],'sink_id')
        for key in ('total_rows','read_rows'): _int(value[key],key,maximum=2**63-1)
        span = value['consumed_range']
        if (type(span) is not list or len(span)!=2 or any(type(n) is not int or not 0<=n<2**63 for n in span)
                or not 0<=span[0]<=span[1]==value['total_rows'] or value['read_rows'] != value['total_rows']
                or value['complete'] is not True or value['end_of_output'] is not True
                or value['held'] not in ('reader','accepted')):
            raise DataflowError('FENCED', 'Memory W retirement requires fully consumed original output custody')
        if type(value['manifest']) is not dict or type(value['prepared']) is not list or len(value['prepared'])>b.max_pending_events:
            raise DataflowError('INVALID_CONTRACT', 'Output custody metadata is not bounded')
        seen=set()
        for prepared in value['prepared']:
            if type(prepared) is not list or len(prepared)!=3:
                raise DataflowError('INVALID_CONTRACT', 'Prepared custody requires original cut/start/end')
            cut,start,end=prepared;_sha256(cut,'prepared cut')
            _int(start,'start',maximum=value['total_rows']);_int(end,'end',minimum=start,maximum=value['total_rows'])
            if cut in seen:raise DataflowError('FENCED','Prepared custody repeats its original cut')
            seen.add(cut)
        result=dict(_freeze(value));result['source']=source
        object.__setattr__(self,'output_custody',MappingProxyType(result))


def freeze_memory_retirements(values, *, bounds):
    """Admit a bounded local handoff batch; 13 separately verifies source owners.

    No compression, cursor advance or ACK happens here. Duplicate original
    domain positions are rejected, including conflicting replay within a batch.
    """
    from .control_memory import owned_control_memory
    if type(values) not in (tuple,list) or len(values)>bounds.max_pending_events or any(type(v) is not MemoryRetirementFact for v in values):
        raise DataflowError('INVALID_CONTRACT','Memory retirements require a bounded original fact sequence')
    if 2*owned_control_memory(values,maximum=bounds.max_resident_bytes)>bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED','Retirement handoff exceeds its original workspace')
    keys=[(v.domain_id,v.chunk.split_ordinal,v.chunk.chunk_ordinal) for v in values]
    if len(set(keys))!=len(keys):raise DataflowError('FENCED','Retirement repeats an original domain position')
    return tuple(values)
