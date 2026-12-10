"""Original Ray process-unit birth and bounded observation on its actual node."""
import os
from pathlib import Path
import time

from demiflow.resources.process_unit import ManagedProcessUnit, process_identity, _save
from demiflow.resources.process_observation import machine_identity, visibility, unit_lock_status


class RayAllocationUnit:
    """Retain the allocation's real inode through actor and child lifetimes."""
    def __init__(self, launch, spec_hash, boot_id, *, deadline):
        config=launch['dataflow_v3']
        self.unit=ManagedProcessUnit(Path(config['cache'])/'ray-units')
        scope,allocation=launch['scope_id'],launch['allocation_id']
        self.fd,lock=self.unit.acquire_unit(scope,allocation,spec_hash,deadline=deadline)
        try:
            parent=process_identity(os.getpid())
            directory=self.unit.directory(scope,allocation)
            _save(directory/'ray-process.json',dict(identity={**parent,'unit':lock},spec_hash=spec_hash,boot_id=boot_id))
            visible=visibility()
            self.fact=dict(schema='demiflow.allocation_process_unit.v1',host_id=config['host_id'],
                machine_id=machine_identity(),host_boot_id=visible['boot_id'],pid_namespace=visible['pid_namespace'],
                process=parent,unit=lock,evidence_ref=str(directory/'unit.lock'))
        except BaseException:
            self.close()  # Constructor has never admitted a business child.
            raise

    def close(self):
        """Release only the actor's own descriptor after its local runtime closed."""
        if self.fd is not None:
            os.close(self.fd)
            self.fd=None


def observe_unit(fact, *, spec_hash, boot_id, node_id, deadline=None):
    """Read one original node/unit; missing or foreign evidence is unknown."""
    import ray
    from .guarded_process import _read
    if ray.get_runtime_context().get_node_id()!=node_id:
        return dict(released=False,reason='different_node')
    visible=visibility()
    if (fact['machine_id'],fact['host_boot_id'],fact['pid_namespace'])!=(machine_identity(),visible['boot_id'],visible['pid_namespace']):
        return dict(released=False,reason='different_observation_domain')
    path=Path(fact['evidence_ref'])
    if not path.is_absolute() or path.name!='unit.lock' or path.resolve()!=path:
        return dict(released=False,reason='different_original_path')
    try:
        original=_read(path.parent/'ray-process.json')
        if (original['spec_hash'],original['boot_id'],original['identity'])!=(
                spec_hash,boot_id,dict(fact['process'],unit=fact['unit'])):
            return dict(released=False,reason='different_original_birth')
        until=min(time.monotonic()+.25, deadline) if deadline is not None else time.monotonic()+.25
        while True:
            released=unit_lock_status(path,fact['unit'])=='released'
            if released or time.monotonic()>=until:
                break
            time.sleep(min(.01,until-time.monotonic()))
    except Exception:
        return dict(released=False,reason='unavailable_original_evidence')
    return dict(released=released,reason='original_unit_released' if released else 'original_unit_held')


def verify_child(fact, allocation, body, bounds, *, node_id, deadline=None):
    """Observe child evidence on the original Ray node using its existing unit."""
    import ray
    from ..contracts.dataflow import Bounds
    from ..contracts.worker_process import decode_child_process_fact
    from .child_facts import verify_local_child
    if ray.get_runtime_context().get_node_id()!=node_id:
        return dict(verified=False)
    # Fixed root/scope/allocation layout was produced by RayAllocationUnit.
    path=Path(fact['evidence_ref'])
    unit=ManagedProcessUnit(path.parents[2])
    limits=Bounds(**bounds)
    birth=decode_child_process_fact(body['birth'],bounds=limits) if body['birth'] is not None else None
    proof=decode_child_process_fact(body['exit_proof'],bounds=limits) if body['exit_proof'] is not None else None
    try:
        verify_local_child(unit,allocation,intent_id=body['intent_id'],birth=birth,exit_proof=proof,
            bounds=limits,deadline=min(time.monotonic()+body['remaining_s'],deadline) if deadline is not None else time.monotonic()+body['remaining_s'])
    except Exception:
        return dict(verified=False)
    return dict(verified=True)
