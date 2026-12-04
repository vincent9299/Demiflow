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


def test_actual_m09_membership_through_authenticated_m15_worker_dispatch(tmp_path):
    from dataclasses import asdict
    import time
    from demiflow.execution.contracts.dataflow import WorkerLease, PartitionWork, WorkerEvent, NativeJournalReply, thaw_json
    from demiflow.execution.contracts.dataflow_codec import worker_rpc_id
    from demiflow.execution.journal.dataflow_authority import DriverJournalService
    from demiflow.execution.kernels.batch_membership import NativeBatchMembership, member
    from test_runtime_v3_k import rec
    with stored(tmp_path) as (journal,store,bounds):
        context=Value(journal=journal,fence='fence',attempt=1,ref=Value(run_id='run'),
                      limits=journal.recovery_identity()['limits'])
        service=DriverJournalService(Value(context=context,action_id='action'),store=store,bounds=bounds)
        node=identity('original-node')
        service._batch_nodes={node:{'partitions':('p',),'max_batch':4}}
        commands=[]
        def worker(name,work_name,epoch):
            lease=WorkerLease(name,'boot-'+name,'stage',('p',),'host','endpoint',
                ArtifactRef('a'*64,0,'store','grant','application/json'),int(time.time()*1000)+60000)
            work=PartitionWork('demiflow.partition_work.v1',identity(work_name),'stage','p',(),())
            service.register_worker(lease,(node,),work=work,assignment_epoch=epoch)
            def send(command):
                commands.append(command)
                payload=dict(operation_id=command.operation_id,operation=command.operation,
                    action_id=command.action_id,node_id=command.node_id,request_key=command.request_key,
                    request_ref=asdict(command.request_ref),value_ref=None,reservation=None,options=thaw_json(command.options))
                op=worker_rpc_id(run_id='run',action_id='action',attempt=1,fence='fence',allocation_id=name,
                    boot_id=lease.boot_id,work_id=work.work_id,assignment_epoch=epoch,kind='native_request',payload=payload)
                event=WorkerEvent('demiflow.dataflow_event.v4','native_request',op,'run',1,'fence',name,
                    lease.boot_id,0,'scope',1,None,payload,work.work_id,epoch)
                response=service.dispatch(event)
                if response.status!='ok':raise DataflowError(response.error_code,str(response.payload))
                reply=thaw_json(response.payload)
                return NativeJournalReply(reply['operation_id'],reply['value'],None)
            value=Value(work=work,assignment_epoch=epoch,assignment=Value(action_id='action'),
                bounds=bounds,store=store,journal=Value(native_request=send))
            return NativeBatchMembership(value,node,'p'),send
        try:
            first,send_first=worker('one','work1',1)
            other,send_other=worker('two','work2',1)
            retry,_=worker('retry','work1',8)
            a,b=rec({'value':1}),rec({'value':2})
            first.bind(0,(a,)); original_command=commands[-1]
            assert retry.expected(0)==[member(a,bounds)]
            with pytest.raises(DataflowError,match='authenticated stable work'):
                send_other(original_command)
            assert other.expected(0) is None
            other.bind(0,(b,))
            assert first.expected(0)==[member(a,bounds)]
            assert other.expected(0)==[member(b,bounds)]
            with journal._connection() as db:
                assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='native_batch_count'").fetchone()==(2,)
        finally:service.close(deadline_ms=1000)
