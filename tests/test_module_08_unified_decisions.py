"""Original admission facts cross the actual 16/15 public contracts."""
import hashlib
import json
from dataclasses import asdict, replace
from types import SimpleNamespace as NS

import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds


def test_pure_carrier_declaration_equals_actual_transport_window(monkeypatch):
    from demiflow.execution.hosts.configuration import control_carrier_requirements, driver_control_raw_window
    from demiflow.execution.hosts.worker_bootstrap import LocalControlConnector
    monkeypatch.setattr(LocalControlConnector, '__init__', lambda *a,**k: pytest.fail('passive query opened connector'))
    for provider, mode in [('local','thread'),('local',None),('native_remote',None),('ray_core',None)]:
        policy=make('RuntimePolicy',provider=provider,worker_mode=mode)
        spec=control_carrier_requirements(policy,bounds=make_bounds())
        assert spec['raw_window_bytes']==driver_control_raw_window(policy)
        assert spec['operation_bytes']==0
        with pytest.raises(TypeError):spec['raw_window_bytes']=0
    assert control_carrier_requirements({'worker_mode':'process'},bounds=make_bounds()) is None
    class ActiveMapping(dict):
        def get(self,*args):pytest.fail('passive query invoked a user hook')
    assert control_carrier_requirements(ActiveMapping(provider='local'),bounds=make_bounds()) is None


def binding_case():
    from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
    a=make('WorkerAssignment',restore_refs=(),attempt=1,bounds=make_bounds())
    endpoint=NS(_scope_id=runtime_scope_id(a.plan_id,a.attempt),_allocation_id=a.lease.allocation_id,
        _boot_id=a.lease.boot_id,_physical_binding=None,_original_grant=None)
    from demiflow.execution.scheduler.control_budget import ControlBudget
    budget=ControlBudget(capacity_bytes=8<<20,completion_bytes=1<<20)
    endpoint._control_residency=NS(acquire=lambda size,**kw:budget.acquire(('binding',),size,**kw))
    required=dict(cpu_millis=100,memory_bytes=1024,scratch_bytes=64,
        accelerators=[dict(type='gpu',count=1)],custom={'model':dict(unit='slots',amount=2)})
    grant=dict(composition_id='c'*64,resource_profile={'requests':required})
    raw=json.dumps(grant).encode();a=replace(a,lease=replace(a.lease,grant_ref=replace(a.lease.grant_ref,
        digest=hashlib.sha256(raw).hexdigest(),size_bytes=len(raw))))
    observation=dict(spec_hash='d'*64,observation=dict(observation_revision=1,
        effective_resources={**required,'memory_bytes':2048}))
    return endpoint,a,grant,raw,observation


def test_actual_normalization_keeps_original_grant_and_equal_binding_replay():
    from demiflow.execution.hosts.physical_binding import original_grant,bind_observation
    from demiflow.execution.contracts.worker import bind_worker_payload,validate_payload
    e,a,g,raw,o=binding_case();original_grant(e,a,g,raw)
    bind_observation(e,a,o,g['resource_profile']);bound=e._physical_binding
    assert bound['effective_resources']['memory_bytes']==2048
    assert e._original_grant['resource_profile']['requests']['memory_bytes']==1024
    assert bound['grant_ref']==asdict(a.lease.grant_ref)
    o['observation']['observation_revision']=2
    bind_observation(e,a,o,g['resource_profile']);assert e._physical_binding is bound
    a=replace(a,physical_binding=bound)
    for kind,payload in [('Restore',dict(assignment_ref=a.action_id,restore_point=None,state_refs=[])),
                         ('Activate',dict(grant_ref='grant',controller_epoch=a.attempt,operation_id='activate')),
                         ('VerifyArtifactAndCapabilities',dict(artifact_manifest_ref={'manifest_id':'code','sha256':'e'*64},required_capabilities=[]))]:
        message=bind_worker_payload(kind,payload,assignment=a);validate_payload(kind,message)
        from demiflow.execution.contracts.dataflow import thaw_json
        assert message['physical_binding']==thaw_json(bound)
    o['observation']['effective_resources']['memory_bytes']=4096
    with pytest.raises(DataflowError,match='FENCED'):bind_observation(e,a,o,g['resource_profile'])


@pytest.mark.parametrize('dimension',['memory_bytes','scratch_bytes','accelerators','custom'])
def test_composition_shortfall_or_wrong_birth_cannot_create_fact(dimension):
    from demiflow.execution.hosts.physical_binding import original_grant,bind_observation
    e,a,g,raw,o=binding_case();original_grant(e,a,g,raw)
    o['observation']['effective_resources'][dimension]=[] if dimension=='accelerators' else {} if dimension=='custom' else 1
    with pytest.raises(DataflowError,match='RESOURCE_INFEASIBLE'):bind_observation(e,a,o,g['resource_profile'])
    assert e._physical_binding is None


def test_restore_ack_requires_the_original_installed_index():
    from demiflow.execution.hosts.restore_binding import verify_restore_receipt
    a=make('WorkerAssignment',restore_refs=(),attempt=1,bounds=make_bounds())
    verify_restore_receipt(a,dict(kind='Restored',state='READY',state_checksums=[]))
    for receipt in [None,dict(kind='Restored',state='READY',state_checksums=['wrong']),dict(kind='Restored',state='RESTORING',state_checksums=[])]:
        with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):verify_restore_receipt(a,receipt)


def test_unknown_binding_stops_before_verify_or_business_loading():
    from demiflow.execution.hosts.endpoints import _EndpointBase
    endpoint=object.__new__(_EndpointBase)
    endpoint._physical_binding=None
    endpoint._send_k3=lambda *a,**k:pytest.fail('unknown binding reached Worker loading')
    with pytest.raises(DataflowError,match='INCOMPATIBLE_HISTORY'):
        endpoint._activate_assignment(None,None,None,deadline=0)


def test_recovery_admission_precedes_any_journal_or_provider_io():
    from demiflow.execution.hosts.execution_recovery import recover_execution_resources
    from demiflow.resources.contracts import ResourceError
    import time
    journal=NS()
    with pytest.raises(ResourceError,match='credit'):
        recover_execution_resources(journal,{},'fence',deadline=time.monotonic()+1,
            file_slots=lambda n:pytest.fail('FD before credit'),control_memory=lambda n:None,max_bytes=16<<20)


def test_recovery_retries_keep_the_original_pending_probe_and_accounts(monkeypatch):
    from demiflow.execution.hosts import ray_endpoints
    from demiflow.execution.hosts.execution_recovery import _recovery_probe_connector
    from demiflow.execution.hosts.physical_probe import ProbeAccounts
    class Connector:
        bind_probe_accounts=ray_endpoints.DataflowRayConnector.bind_probe_accounts
        def __init__(self,**kwargs):self._probe_accounts=None;self.pending=object()
    monkeypatch.setattr(ray_endpoints,'DataflowRayConnector',Connector)
    journal=NS();accounts=ProbeAccounts(lambda n:None,lambda n:None,16<<20)
    first=_recovery_probe_connector(NS(journal=journal),accounts,1000)
    # A new recovery provider must not discard the old future or submit anew.
    retry=_recovery_probe_connector(NS(journal=journal),accounts,900)
    assert retry is first and retry.pending is first.pending
    retry=_recovery_probe_connector(NS(journal=journal),replace(accounts,max_bytes=8<<20),900)
    assert retry is first and retry.pending is first.pending
    with pytest.raises(DataflowError,match='FENCED'):
        _recovery_probe_connector(NS(journal=journal),replace(accounts,control_memory=lambda n:None),900)


def test_real_execution_config_drives_the_passive_carrier_without_host_io():
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from demiflow.execution.hosts.configuration import control_carrier_requirements
    assert control_carrier_requirements(ExecutionConfig(worker_mode='thread'),bounds=make_bounds())['raw_window_bytes']==0
    assert control_carrier_requirements(ExecutionConfig(),bounds=make_bounds())['raw_window_bytes']>0
    assert control_carrier_requirements(ExecutionConfig(worker_host_ref='declared-host'),bounds=make_bounds()) is None


def test_named_control_carrier_requires_explicit_original_host_facts():
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from demiflow.execution.hosts.configuration import control_carrier_requirements
    from demiflow.execution.contracts.dataflow import HostDescriptor
    config = ExecutionConfig(worker_host_ref='declared-host', worker_mode='process')
    native = HostDescriptor('native', 'native_remote', 'revision', ('local',), {}, ())
    ray = HostDescriptor('ray', 'ray_core', 'revision', ('local',), {}, ())
    bounds = make_bounds()
    for host in (native, ray):
        result = control_carrier_requirements(config, bounds=bounds, hosts=(host,))
        assert result == control_carrier_requirements(
            dict(provider=host.provider, worker_mode='process'), bounds=bounds)
        assert result['raw_window_bytes'] > 0
    assert control_carrier_requirements(config, bounds=bounds) is None
    assert control_carrier_requirements(config, bounds=bounds, hosts=(native, ray)) is None
    assert control_carrier_requirements(config, bounds=bounds, hosts=(native, native)) is None


def test_real_small_run_recovery_uses_its_original_account(tmp_path):
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.scheduler.driver_control import control_base_capacity
    with RunContext.start(tmp_path/'small-run',limits={'memory_bytes':32<<20}) as run:
        assert run._driver_control_budget.capacity_bytes==control_base_capacity(run._run_control_bounds)==4<<20
        assert run._driver_control_budget.available()<4<<20
        assert not any(run._driver_control_budget.usage().values())



def test_actual_binding_growth_refusal_keeps_original_grant_and_retries():
    from demiflow.execution.hosts.physical_binding import original_grant,bind_observation,retire_binding
    e,a,g,raw,o=binding_case()
    original_grant(e,a,g,raw)
    held=e._binding_hold
    budget=held._budget
    original_size=held.size
    occupied=budget.acquire(('other-owner',),budget.capacities['control']-original_size)
    with pytest.raises(DataflowError,match='Actual binding awaits'):
        bind_observation(e,a,o,g['resource_profile'])
    assert e._physical_binding is None and e._original_grant is g
    assert e._binding_hold is held and held.size==original_size and not held.released
    occupied.release()
    bind_observation(e,a,o,g['resource_profile'])
    assert held.size>original_size and e._physical_binding is not None
    retire_binding(e)
    assert held.released and not budget.usage()['control']
