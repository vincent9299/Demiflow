"""A stable authenticated work, not an assignment epoch, identifies a batch."""
from types import SimpleNamespace as Value
from dataclasses import replace
import pytest
from demiflow.execution.contracts import dataflow_kinds as contract
from demiflow.execution.contracts.dataflow import NativeJournalCommand, ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.dataflow_authority import batch_membership_request
from test_module_15_typed_closures import stored

pytestmark = pytest.mark.skipif(not hasattr(contract, 'native_batch_key'), reason='requires original M16 batch v2 contract')


def test_same_work_replays_cross_work_isolates_and_changed_members_fail(tmp_path):
    with stored(tmp_path) as (journal, _, bounds):
        node = identity('node'); work1, work2 = identity('work1'), identity('work2')
        service = Value(_batch_nodes={node: {'partitions':('p',), 'max_batch':4}}, _bounds=bounds,
            _action=Value(action_id='action',context=Value(limits=journal.recovery_identity()['limits'])),
            _journal=journal,_fence='fence',control_memory_port=lambda:None)
        def call(work, members, authenticated=None):
            value = dict(schema=contract.NATIVE_BATCH_SCHEMA, work_id=work, partition='p',ordinal=0,members=members)
            operation = contract.native_batch_operation_id(action_id='action',node_id=node,work_id=work,
                partition='p',ordinal=0,operation='read' if members is None else 'bind')
            cmd = NativeJournalCommand(operation,'batch_membership','action',node,identity(value),
                ArtifactRef('a'*64,1,'store','key','application/json'),None,None,{})
            return batch_membership_request(service,cmd,value,partition_id='p',work_id=authenticated or work)
        first = [[identity('record1'),identity('payload1')]]
        second = [[identity('record2'),identity('payload2')]]
        assert call(work1,first) == call(work1,first)
        call(work2,second)
        assert tuple(tuple(pair) for pair in call(work1,None).value) == tuple(map(tuple,first))
        assert tuple(tuple(pair) for pair in call(work2,None).value) == tuple(map(tuple,second))
        with pytest.raises(DataflowError, match='authenticated stable work'):
            call(work1,first,authenticated=work2)
        with pytest.raises(DataflowError, match='changed original'):
            call(work1,second)
        with journal._connection() as db:
            assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='native_batch_count'").fetchone() == (2,)


def test_original_v1_members_remain_readable_but_cannot_bind_new_work(tmp_path):
    with stored(tmp_path) as (journal,_,bounds):
        node=identity('node');schema=contract.NATIVE_BATCH_LEGACY_SCHEMA
        service=Value(_batch_nodes={node:{'partitions':('p',),'max_batch':4}},_bounds=bounds,
            _action=Value(action_id='action',context=Value(limits=journal.recovery_identity()['limits'])),
            _journal=journal,_fence='fence',control_memory_port=lambda:None)
        members=[['original-record-id',identity('payload')]]
        key=identity([schema,'action',node,'p',0])
        journal.bind_source('fence',key,dict(schema=schema,action='action',node=node,partition='p',ordinal=0,members=members))
        value=dict(schema=schema,partition='p',ordinal=0,members=None)
        command=NativeJournalCommand(identity([schema,'action',node,'p',0,'read']),'batch_membership','action',node,
            identity(value),ArtifactRef('a'*64,1,'store','key','application/json'),None,None,{})
        result=batch_membership_request(service,command,value,partition_id='p',work_id=identity('work'))
        assert tuple(map(tuple,result.value))==tuple(map(tuple,members))
        with pytest.raises(DataflowError):
            batch_membership_request(service,command,{**value,'members':members},partition_id='p',work_id=identity('work'))
