"""Real 13 -> 16 -> 15 range registration; received frontier is a named seam."""
from dataclasses import replace
from copy import deepcopy
import time

import pytest

from demiflow.execution.contracts.dataflow import WorkerLease, ArtifactRef, thaw_json
from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import checkpoint_storage_key, checkpoint_logical_unit_id
from demiflow.execution.pipeline.run_context import RunAction
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from test_runtime_v3_artifact_accounting import store_fixture
from test_module_13_input_gap_contracts import gap_fixture


def test_production_capture_v2_same_range_retries_and_disjoint_native_receipts(tmp_path,monkeypatch):
    owner,pending,works,boundary,binding,first,saved,holds,_=gap_fixture(monkeypatch,producer_rows=3)
    work=works['c']
    with store_fixture(tmp_path) as (run,store,port):
        declaration={'kind':'take','arguments':{'limit':3}}
        run.journal.bind_execution_action(run.fence,'action',declaration)
        action=RunAction(run,'action',declaration)
        service=DriverJournalService(action,store=store,bounds=owner._physical.bounds)
        grant=ArtifactRef(identity('gap-grant'),1,store.store_id,identity('gap-grant'),'application/octet-stream')
        lease=WorkerLease('later-allocation','later-boot',work.stage_id,(work.partition_id,),
            'host','endpoint',grant,int(time.time()*1000)+60000)
        service.register_worker(lease,('receiver',),work=work,assignment_epoch=4)
        try:
            owner._action,owner._fence=action,run.fence
            pending.captures.pop(first.capture_id)
            unit=checkpoint_logical_unit_id(plan_revision=owner._physical.plan_revision,
                stage_id=work.stage_id,partition_id=work.partition_id)
            root=dict(schema='demiflow.checkpoint_storage.v1',run_id=run.ref.run_id,action_id='action',
                attempt=run.attempt,fence=run.fence,cut_id=pending.request.cut_id,
                plan_id=owner._physical.plan_id,plan_revision=owner._physical.plan_revision,
                physical_digest=owner._physical.plan_id,reserved_bytes=65536,
                logical_units=[dict(unit_id=unit,stage_id=work.stage_id,partition_id=work.partition_id)])
            pending.storage_key=run.journal.register_checkpoint_storage(run.fence,binding=root,bounds=owner._physical.bounds)
            def register(gap):
                return owner._register_material_capture(pending,(work.stage_id,work.partition_id),{work.work_id:work},
                    {work.work_id:('later-allocation','later-boot',4)},gap)
            first=register(binding)
            assert register(deepcopy(binding))==first
            assert first.native_binding['schema']=='demiflow.checkpoint_capture.v2'
            second_binding=deepcopy(binding)
            second_binding['start_range']['blocks'][0]['rows']=[[2,3]]
            second=register(second_binding)
            assert second.capture_id!=first.capture_id and register(second_binding)==second
            assert run.journal.source_binding(first.capture_id)==thaw_json(first.native_binding)
            assert run.journal.source_binding(second.capture_id)==thaw_json(second.native_binding)
            changed=thaw_json(first.native_binding);changed['request_digest']=identity('wrong same identity')
            with pytest.raises(DataflowError,match='Immutable checkpoint capture'):
                run.journal.register_checkpoint_capture(run.fence,cut_key=pending.storage_key,
                    capture_key=first.capture_id,binding=changed,bounds=owner._physical.bounds)
            from demiflow.execution.journal.checkpoint_gap_receipts import validate_saved
            events={}
            for registration,gap_binding in ((first,binding),(second,second_binding)):
                gap=thaw_json(saved.payload['gap']);gap['coverage']=gap_binding['start_range']
                if registration is second:gap['recovery']['materials'][0]['block_row_start']=2
                event=replace(saved,run_id=run.ref.run_id,attempt=run.attempt,fence=run.fence,
                    scope_id=runtime_scope_id(owner._physical.plan_id,run.attempt),controller_epoch=run.attempt,
                    payload=dict(thaw_json(saved.payload),capture_id=registration.capture_id,gap=gap))
                events[registration.capture_id]=event
                assert validate_saved(root,registration.native_binding,registration.capture_id,event,
                    bounds=owner._physical.bounds)>0
            run.journal.close_checkpoint_storage(run.fence,cut_key=pending.storage_key,bounds=owner._physical.bounds)
            assert not run.journal.retire_checkpoint_storage(run.fence,cut_key=pending.storage_key,
                bounds=owner._physical.bounds)  # Closing is not a saver receipt.
            assert run.journal.retire_checkpoint_storage(run.fence,cut_key=pending.storage_key,
                bounds=owner._physical.bounds,gap_receipts=events)
            assert run.journal.source_binding(first.capture_id) is None
            assert run.journal.source_binding(second.capture_id) is None
        finally:
            service.close(deadline_ms=1000)
