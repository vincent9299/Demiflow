"""Original-journal native batch boundaries; no effect result or retry authority.

Timing chooses a fresh batch once. Its record IDs and payload digests are bound
before invoking native effects, so a new attempt can replay the same boundary
without repeating confirmed model requests or regrouping a published write.
"""
import hashlib
from demiflow.execution.contracts.dataflow_kinds import (
    NATIVE_BATCH_SCHEMA as SCHEMA, native_batch_operation_id, validate_native_batch_membership,
)
from demiflow.execution.contracts.dataflow import NativeJournalCommand
from demiflow.execution.contracts.dataflow_errors import DataflowError

from demiflow.execution.contracts.recovery_contract import document


def member(record, bounds):
    from demiflow.execution.contracts.record_codec import encode_document
    raw=encode_document(record,bounds)
    return [record.record_id,hashlib.sha256(raw).hexdigest()]


def select_replay_batch(records, expected, bounds, *, indices=False):
    """Restore the original effect order without weakening payload/multiplicity.

    Concurrent upstream calls may finish in a different order on replay. Keep
    their original records in the kernel's bounded pending batch until every
    recorded member is present; later-batch rows stay pending. ``indices``
    returns original positions so checkpoint tokens follow duplicate members
    without inferring membership from Record identity. No new journal.
    """
    from collections import defaultdict, deque
    positions = defaultdict(deque)
    for index, (record_id, _) in enumerate(expected):
        positions[record_id].append(index)
    selected = [None] * len(expected)
    for index, record in enumerate(records):
        slots = positions.get(record.record_id)
        if slots:
            slot = slots.popleft()
            if member(record, bounds) != expected[slot]:
                raise DataflowError('INCOMPATIBLE_HISTORY',
                    'Native replay batch changed original record membership or payload')
            selected[slot] = index
    if any(index is None for index in selected):
        return None
    if indices:
        return tuple(selected)
    used = set(selected)
    return tuple(records[index] for index in selected), [r for i, r in enumerate(records) if i not in used]


class NativeBatchMembership:
    def __init__(self,services,node,partition, *, write_selection_replay=False):
        from demiflow.execution.contracts.dataflow import PartitionWork
        if type(write_selection_replay) is not bool:
            raise DataflowError('INVALID_CONTRACT', 'Write membership replay must be boolean')
        work, epoch = getattr(services, 'work', None), getattr(services, 'assignment_epoch', None)
        if (type(work) is not PartitionWork or work.partition_id != partition
                or type(epoch) is not int or not 0 < epoch < 2**63):
            raise DataflowError('INVALID_CONTRACT', 'Native membership requires its original work and epoch')
        self.services,self.node,self.partition=services,node,partition
        self._work_binding = (work, epoch)
        self._cached=(-1,None)
        self._write_selection_replay = write_selection_replay

    def _check_request(self, ordinal):
        if type(ordinal) is not int or not 0 <= ordinal < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Native membership ordinal must be a nonnegative int63')
        epoch = getattr(self.services, 'assignment_epoch', None)
        if (type(epoch) is not int
                or (getattr(self.services, 'work', None), epoch) != self._work_binding):
            raise DataflowError('FENCED', 'Native membership lost its original work binding')

    def _request(self,ordinal,members=None):
        self._check_request(ordinal)
        services=self.services
        request={'schema':SCHEMA,'work_id':self._work_binding[0].work_id,
                 'partition':self.partition,'ordinal':ordinal,'members':members}
        validate_native_batch_membership(request, bounds=services.bounds)
        op=native_batch_operation_id(action_id=services.assignment.action_id,
            node_id=self.node,work_id=request['work_id'],partition=self.partition,ordinal=ordinal,
            operation='read' if members is None else 'bind')
        raw=document(request,services.bounds.max_control_bytes)
        ref=services.store.put(iter([raw]),max_bytes=len(raw),media_type='application/json')
        options = {'write_selection_replay': True} if self._write_selection_replay and members is not None else {}
        reply=services.journal.native_request(NativeJournalCommand(op,'batch_membership',
            services.assignment.action_id,self.node,hashlib.sha256(raw).hexdigest(),ref,None,None,options))
        if reply.operation_id!=op or reply.value_ref is not None:
            raise DataflowError('INTERNAL_PROTOCOL','Batch membership returned an unrelated fact')
        from demiflow.execution.contracts.dataflow import thaw_json
        value=thaw_json(reply.value)
        replay = None
        if options:
            from demiflow.execution.contracts.dataflow import ArtifactRef
            if type(value) is not dict or set(value) != {'members', 'write_selection'}:
                raise DataflowError('INTERNAL_PROTOCOL', 'Write membership reply has another format')
            replay = ArtifactRef(**value['write_selection']) if value['write_selection'] is not None else None
            value = value['members']
        validate_native_batch_membership({**request, 'members':value}, bounds=services.bounds)
        return value, replay

    def expected(self,ordinal):
        self._check_request(ordinal)
        if self._cached[0]!=ordinal:
            value, _ = self._request(ordinal)
            self._cached=(ordinal,value)
        return self._cached[1]

    def bind(self,ordinal,records):
        self._check_request(ordinal)
        value=[member(record,self.services.bounds) for record in records]
        bound, replay=self._request(ordinal,value)
        if bound!=value:
            raise DataflowError('INCOMPATIBLE_HISTORY','Native batch membership differs')
        self._cached=(ordinal,bound)
        return replay
