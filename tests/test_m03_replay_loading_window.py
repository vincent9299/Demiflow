"""The actual sealed-plan replay uses the same run control account and deadline."""
import time
from demiflow import data
from demiflow.execution.action_driver.control_residency import verify_replay_programs
from test_module_09_chunk_input_proof import prepared, identity_row


def test_real_saved_plan_verification_has_original_loading_hold(tmp_path, monkeypatch):
    with prepared(tmp_path,data.range(2), limits={'memory_bytes':256*1024**2},
            options={'fusion':True,'max_active_workers':1,'default_partitions':1}) as execution:
        from demiflow.execution.seal import plan
        original=plan.verify_action_programs
        seen=[]
        deadline=time.monotonic()+20
        def checked(action,graph,physical,sealed,**kwargs):
            assert 0 < kwargs['loading_bytes'] <= physical.bounds.max_control_bytes
            assert kwargs['deadline']==deadline
            seen.append(kwargs['loading_bytes'])
            return original(action,graph,physical,sealed,**kwargs)
        monkeypatch.setattr(plan,'verify_action_programs',checked)
        execution.close()  # Replay starts after the previous actual consumers retire.
        execution.retire_control_observations()
        from demiflow.execution.storage.staging import DriverArtifactPort
        from demiflow.execution.storage.objects import RunArtifactStore
        port=DriverArtifactPort(execution._action,bounds=execution._bounds)
        store=RunArtifactStore(root=execution._store.root,store_id=execution._store.store_id,
            journal=port,bounds=execution._bounds)
        try:
            result=verify_replay_programs(execution._action,execution._graph,execution._physical,
                execution._sealed,store=store,bounds=execution._bounds,deadline=deadline)
        finally:
            store.close()
        assert seen and isinstance(result,tuple) and len(result)==2


def test_replay_fixture_original_tight_budget_is_not_silently_expanded(tmp_path):
    import pytest
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    # This explicit 4 MiB row / 32 MiB state / 64 MiB control declaration
    # exceeds 256 MiB after the complete mandatory fixed-instance inventory.
    with pytest.raises(DataflowError, match='resident budget|Original control reservation') as error:
        with prepared(tmp_path,data.range(2).map(identity_row),
                limits={'memory_bytes':256*1024**2},
                options={'max_active_workers':1,'default_partitions':1}):
            pytest.fail('Original complete floor must remain refused')

    assert error.value.code == 'RESOURCE_INFEASIBLE'
