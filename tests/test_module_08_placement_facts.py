"""Placement consumes physical birth and original device/capacity facts."""
from dataclasses import asdict, replace
import sys
import time
from types import SimpleNamespace

import pytest

from demiflow.resources.capacity import LocalCapacityPool
from demiflow.resources.contracts import ResourceError, ResourceProfile, WorkerLaunchSpec, WorkerRequest, RESOURCE_PROTOCOL_VERSION
from demiflow.resources.device_pool import DevicePool
from demiflow.resources.local import LocalResourceProvider
from demiflow.resources.process_unit import ManagedProcessUnit
from demiflow.execution.hosts.endpoints import DataflowLocalConnector, _EndpointBase
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.training_provider_io import job_scratch_capacity
from test_module_08_host_resources import _stop_endpoint
from test_module_08_child_unit import _provider


def test_static_device_and_scratch_queries_keep_original_domain_without_reserving(tmp_path):
    pool=LocalCapacityPool(tmp_path/'capacity',capacity={'cpu_millis':2000,'memory_bytes':4096,'scratch_bytes':8192})
    devices=DevicePool(tmp_path/'devices',inventory={'devices':[dict(device_id='gpu-0',type='gpu',memory_bytes=16384)]})
    provider=LocalResourceProvider(pool,ManagedProcessUnit(tmp_path/'units'),device_pool=devices)
    profile=ResourceProfile(requests={'cpu_millis':1000,'memory_bytes':2048,'accelerators':[{'type':'gpu','count':1}]},
                            requirements={'accelerator_memory_bytes':8192})
    assert provider.worker_argv('local')==(sys.executable,'-B','-m','demiflow.execution.hosts.worker_bootstrap')
    with pytest.raises(ResourceError): provider.worker_argv('unknown')
    assert provider.device_host_feasible('local',profile)
    devices.reserve('busy','a'*64,[{'type':'gpu','count':1}],deadline_ms=1000,device_memory_bytes=16384)
    assert provider.device_host_feasible('local',profile)  # Static, even while fully occupied.
    assert not provider.device_host_feasible('local',replace(profile,requirements={'accelerator_memory_bytes':16385}))
    with pytest.raises(ResourceError): provider.device_host_feasible('foreign',profile)
    assert job_scratch_capacity(SimpleNamespace(provider=provider))==8192
    assert pool.snapshot()['charged']=={'cpu_millis':0,'memory_bytes':0,'scratch_bytes':0}
    no_devices=LocalResourceProvider(pool,provider.unit)
    assert not no_devices.device_host_feasible('local',profile)
    absent=LocalResourceProvider(LocalCapacityPool(tmp_path/'no-scratch',capacity={'cpu_millis':1000,'memory_bytes':4096}),provider.unit)
    assert job_scratch_capacity(SimpleNamespace(provider=absent)) is None


def _checks(provider, observed, scope='scope', allocation='allocation', boot='boot'):
    verify=provider.verifies_running_observation
    assert verify(scope,allocation,boot,observed,work_authority=False)
    assert not verify(scope,allocation,boot,observed,work_authority=True)
    assert not verify(scope,allocation,boot,{**observed,'observation':'STALE_UNKNOWN'},work_authority=False)
    assert not verify(scope,allocation,boot,{**observed,'effective_resources':{'cpu_millis':1,'memory_bytes':1}},work_authority=False)
    with pytest.raises((ResourceError, DataflowError)) as error:
        verify(scope,allocation,'foreign-boot',observed,work_authority=False)
    assert error.value.code == 'FENCED'


def test_real_thread_birth_is_not_work_authority_until_original_k3_confirmation(tmp_path, monkeypatch):
    class Shell:
        def __init__(self,*_): pass
        def close(self): pass
    provider, control, immutable=_provider(tmp_path,monkeypatch,Shell)
    observed=provider.ensure_present('allocation',immutable,deadline=time.monotonic()+3)
    control.units['allocation'].ready.result(timeout=3)
    try:
        _checks(provider,observed)
        provider.confirm_running_observation('scope','allocation','boot',observed)
        assert provider.verifies_running_observation('scope','allocation','boot',observed,work_authority=True)
    finally:
        assert provider.ensure_absent(dict(scope_id='scope',allocation_id='allocation'),1000)['cleanup']=='CONFIRMED'
    assert not provider.verifies_running_observation('scope','allocation','boot',observed,work_authority=True)


def _local_process(tmp_path, *, device_pool=None, accelerators=()):
    control=DataflowLocalConnector()
    bounds=_stop_endpoint(_EndpointBase,'allocation',None)._services.bounds
    # The physical test process keeps the inherited socket alive. It does not
    # execute business; K3 authentication is recorded explicitly below.
    control._staged['allocation']={'boot_id':'boot','dataflow_v3':{'entrypoint':'dataflow_worker_v3','bounds':asdict(bounds)}}
    control._expected_boots['allocation']='boot'
    provider=LocalResourceProvider(LocalCapacityPool(tmp_path/'capacity',capacity={'cpu_millis':2000,'memory_bytes':4096}),
                                   ManagedProcessUnit(tmp_path/'units'),control=control,device_pool=device_pool)
    launch=WorkerLaunchSpec(artifact_refs={'plan':{'digest':'0'*64,'location':'file:///tmp/plan'}},entrypoint='worker',
        argv=(sys.executable,'-B','-c','import time; time.sleep(30)'),bootstrap_ref='bootstrap',access_refs={},
        runtime_protocol_version=RESOURCE_PROTOCOL_VERSION)
    requests={'cpu_millis':1000,'memory_bytes':1024,**({'accelerators':list(accelerators)} if accelerators else {})}
    request=WorkerRequest('worker','allocation',ResourceProfile(requests=requests),launch,1000).to_dict()
    normalized=provider.describe_and_normalize({},None,request)
    immutable=dict(scope_id='scope',request=request,binding={},spec_hash=normalized['spec_hash'],effective=normalized['effective'])
    return provider,control,immutable


def test_real_local_process_requires_original_socket_boot_and_provider_capacity(tmp_path):
    provider,control,immutable=_local_process(tmp_path)
    observed=provider.ensure_present('allocation',immutable,deadline=time.monotonic()+3)
    try:
        _checks(provider,observed)
        provider.confirm_running_observation('scope','allocation','boot',observed)
        assert not provider.verifies_running_observation('scope','allocation','boot',observed,work_authority=True)
        control.confirm_worker_birth(provider,'scope','allocation','boot',observed)
        assert provider.verifies_running_observation('scope','allocation','boot',observed,work_authority=True)
        control.driver_socks['allocation'].close()
        assert not provider.verifies_running_observation('scope','allocation','boot',observed,work_authority=True)
    finally:
        assert provider.ensure_absent(dict(scope_id='scope',allocation_id='allocation',provider_uid=observed['provider_uid']),3000)['cleanup']=='CONFIRMED'


def test_real_local_process_with_a_device_is_proved_by_the_capacity_and_device_ledgers(tmp_path):
    devices=DevicePool(tmp_path/'devices',inventory={'devices':[dict(device_id='gpu-0',type='gpu',memory_bytes=16384)]})
    provider,control,immutable=_local_process(tmp_path,device_pool=devices,accelerators=[{'type':'gpu','count':1}])
    observed=provider.ensure_present('allocation',immutable,deadline=time.monotonic()+3)
    verify=provider.verifies_running_observation
    try:
        effective=observed['effective_resources']
        # The capacity ledger records CPU and memory; the device belongs to the device ledger.
        assert effective=={'cpu_millis':1000,'memory_bytes':1024,'accelerators':[{'type':'gpu','count':1}]}
        assert provider.pool.record('allocation')['effective']=={'cpu_millis':1000,'memory_bytes':1024}
        assert devices.reservation_view('allocation')['devices']==[dict(device_id='gpu-0',type='gpu',memory_bytes=16384)]
        _checks(provider,observed)
        # An observation is not its own proof of devices: it must agree with the device ledger.
        more={**observed,'effective_resources':{**effective,'accelerators':[{'type':'gpu','count':2}]}}
        none={**observed,'effective_resources':{key:value for key,value in effective.items() if key!='accelerators'}}
        assert not verify('scope','allocation','boot',more,work_authority=False)
        assert not verify('scope','allocation','boot',none,work_authority=False)
        provider.confirm_running_observation('scope','allocation','boot',observed)
        control.confirm_worker_birth(provider,'scope','allocation','boot',observed)
        assert verify('scope','allocation','boot',observed,work_authority=True)
    finally:
        assert provider.ensure_absent(dict(scope_id='scope',allocation_id='allocation',provider_uid=observed['provider_uid']),3000)['cleanup']=='CONFIRMED'
    # After the confirmed exit the device ledger holds nothing for this allocation.
    assert devices.reservation_view('allocation') is None
    assert not verify('scope','allocation','boot',observed,work_authority=False)
