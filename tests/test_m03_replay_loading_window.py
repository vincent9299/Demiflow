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


def test_replay_fixture_original_budget_uses_bounded_handoff_without_expansion(tmp_path):
    # Complete fixed fees now participate in transport selection. The same
    # 256 MiB declaration can stage its original finite source; a prior refusal
    # is not an invariant when a fully proved legal layout exists.
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    with prepared(tmp_path, data.range(2).map(identity_row),
            limits={'memory_bytes':256*1024**2},
            options={'max_active_workers':1,'default_partitions':1}) as execution:
        physical = execution._physical
        assert physical.bounds.max_resident_bytes == 256*1024**2
        assert physical.bounds.max_control_bytes == 64*1024**2
        assert len(physical.stages) == 3
        assert any(edge.mode != 'memory_incremental' for edge in physical.exchanges)
        validate_physical_dataflow(execution._graph, physical)
