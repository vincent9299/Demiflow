"""Original Ray actor identity, temporary outages, and partial cleanup."""
from pathlib import Path
import tempfile
import time
import uuid
import threading

import demiflow
import pytest

ray = pytest.importorskip('ray')
from ray.exceptions import ActorUnavailableError
from _ray_resource_shell import ResourceShellConnector
from test_u4_resources_ray_device import _plain_request, _immutable
from demiflow.resources.contracts import ResourceError
from demiflow.resources.ray import RayResourceProvider
from demiflow.execution.hosts.ray_endpoints import DataflowRayConnector


@ray.remote(max_restarts=0,max_task_retries=0)
class OriginalUnitShell:
    def __init__(self,launch,spec,boot):
        from demiflow.execution.hosts.ray_unit import RayAllocationUnit
        self.spec,self.boot=spec,boot
        self.node=ray.get_runtime_context().get_node_id()
        launch={**launch,'scope_id':'scope','dataflow_v3':dict(cache=launch['cache'],host_id='ray-'+self.node)}
        self.unit=RayAllocationUnit(launch,spec,boot,deadline=time.monotonic()+5)

    def identity(self):
        return dict(spec_hash=self.spec,boot_id=self.boot,process_unit=self.unit.fact,node_id=self.node)

    def close(self):
        self.unit.close()

    def stopped_guardian(self):
        import os,signal,sys
        from demiflow.resources.process_observation import allocation_unit,descendants
        from demiflow.resources.process_group import spawn_command
        from demiflow.resources.process_unit import process_identity
        with allocation_unit(self.unit.fd):
            process=spawn_command([sys.executable,'-B','-c','import time; time.sleep(30)'],
                cwd='/tmp',env=dict(os.environ),shutdown_timeout_s=1)
        until=time.monotonic()+3
        children=descendants(process.pid)
        while not children and time.monotonic()<until:
            time.sleep(.02)
            children=descendants(process.pid)
        assert children
        original=process_identity(process.pid)
        os.kill(process.pid,signal.SIGSTOP)
        return dict(guardian=original,children=[dict(pid=pid,start=value['start']) for pid,value in children.items()])


class OriginalUnitConnector(ResourceShellConnector):
    def __init__(self):
        super().__init__()
        self._physical_probes={}
        self._probe_accounts=None
        import threading
        self._physical_probe_lock=threading.RLock()
        self._unit_root=tempfile.TemporaryDirectory(prefix='m08-ray-unit-')
        from demiflow.execution.storage.objects import RunArtifactStore
        from demiflow.execution.scheduler.control_budget import ControlBudget
        from test_runtime_v3_x import make_bounds
        from dataclasses import replace
        bounds=replace(make_bounds(),max_resident_bytes=16<<20)
        self.probe_store=RunArtifactStore(root=Path(self._unit_root.name)/'store',store_id='store',journal=None,bounds=bounds)
        self.probe_control=ControlBudget(capacity_bytes=bounds.max_resident_bytes,completion_bytes=1<<20)
        self.bind_probe_accounts(file_slots=self.probe_store.file_slots,
            control_memory=lambda size:self.probe_control.acquire(('original-probe',uuid.uuid4().hex),size),
            max_bytes=bounds.max_resident_bytes)
    def stage(self,allocation_id,launch):
        super().stage(allocation_id,launch)
        self._staged[allocation_id].update(cache=self._unit_root.name,allocation_id=allocation_id)
    def host_class(self):
        return OriginalUnitShell
    bind_probe_accounts=DataflowRayConnector.bind_probe_accounts
    _physical_probe=DataflowRayConnector._physical_probe
    _physical_probe_until=DataflowRayConnector._physical_probe_until
    observe_process_unit=DataflowRayConnector.observe_process_unit


@ray.remote(max_restarts=0, max_task_retries=0)
class OriginalRenewalShell:
    """RPC fixture delegates every confirmation to the real 08/09 application."""
    def __init__(self, lease, bounds):
        from types import SimpleNamespace as NS
        from demiflow.execution.worker.runtime import WorkerJournalClient
        from demiflow.execution.hosts.dataflow_worker_host import HostedDataflowWorker
        self.client = WorkerJournalClient(transport=None, lease=lease, bounds=bounds, action_id='action')
        self.client._grant_doc = dict(run_id='run', attempt=1, fence='fence')
        self.host = HostedDataflowWorker.__new__(HostedDataflowWorker)
        self.host._runtime = NS(receive=self.client.renew_lease)
        self.host._mailbox = NS(_bounds=bounds)
        self.calls = 0
    def renew_control(self, command):
        self.calls += 1
        time.sleep(.1)
        return self.host.renew_control(command)
    def count(self):
        return self.calls

pytestmark = pytest.mark.ray


@pytest.fixture(scope='module', autouse=True)
def cluster():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])
    assert not ray.is_initialized()
    with tempfile.TemporaryDirectory(prefix='df-m08-ray-', dir='/tmp') as root:
        ray.init(num_cpus=2, include_dashboard=False, logging_level='ERROR',
                 object_store_memory=80 * 1024**2, namespace='m08-' + uuid.uuid4().hex, _temp_dir=root)
        try:
            yield
        finally:
            ray.shutdown()


@pytest.fixture
def actor():
    allocation, scope, boot = uuid.uuid4().hex, 'scope', uuid.uuid4().hex
    connector = OriginalUnitConnector()
    connector.stage(allocation, {'boot_id': boot})
    provider = RayResourceProvider(connector, provision_timeout_s=10)
    immutable = _immutable(provider, scope, allocation, _plain_request(allocation))
    observed = provider.ensure_present(allocation, immutable, deadline=time.monotonic() + 15)
    assert observed['phase'] == 'RUNNING'
    exact = {'allocation_id': allocation, 'scope_id': scope, 'boot_id': boot,
             'provider_uid': observed['provider_uid']}
    try:
        yield provider, immutable, exact
    finally:
        assert provider.ensure_absent(exact, 10000)['cleanup'] == 'CONFIRMED'
        assert connector.probe_control.usage()['control']==0
        assert connector.probe_store.open_file_slots==0
        connector.probe_store.close()


def test_temporary_actor_unavailability_never_forgets_or_refunds(actor, monkeypatch):
    provider, immutable, exact = actor
    allocation = exact['allocation_id']
    original = provider._actors[allocation]
    def unavailable(*args, **kwargs):
        raise ActorUnavailableError('temporary transport loss', original[0]._actor_id.binary())
    with monkeypatch.context() as patch:
        patch.setattr(ray, 'get', unavailable)
        patch.setattr(ray, 'kill', lambda *args, **kwargs: None)
        observed = provider.ensure_present(allocation, immutable, deadline=time.monotonic() + 1)
        assert observed['observation'] == 'STALE_UNKNOWN'
        assert provider.inspect(exact['scope_id'], None, deadline=time.monotonic() + 1)['allocations'][0]['observation'] == 'STALE_UNKNOWN'
        assert provider.ensure_absent(exact, 100)['cleanup'] == 'UNCONFIRMED'
    assert provider._actors[allocation] == original
    assert allocation in provider._owned and allocation in provider._validated
    assert allocation not in provider._deaths
    assert ray.get(original[0].identity.remote(), timeout=2)['boot_id'] == exact['boot_id']


def test_physical_probe_timeout_keeps_original_future_fd_and_control_hold(actor, monkeypatch):
    from ray.exceptions import GetTimeoutError
    provider, immutable, exact = actor
    connector = provider._control
    allocation = exact['allocation_id']
    original = ray.get(provider._actors[allocation][0].identity.remote(), timeout=2)
    args, kwargs = [original['process_unit']], dict(spec_hash=original['spec_hash'], boot_id=original['boot_id'])
    def lost_reply(*args, **kwargs):
        raise GetTimeoutError('original observation reply not received')
    with monkeypatch.context() as patch:
        patch.setattr(ray, 'get', lost_reply)
        assert connector._physical_probe(allocation, 'unit', args, kwargs,
            node_id=original['node_id'], deadline=time.monotonic()+5) is None
    pending = connector._physical_probes[allocation]
    assert pending['future'] is not None
    assert connector.probe_control.usage()['control'] > 0
    assert connector.probe_store.open_file_slots == 8
    accounts = connector._probe_accounts
    connector.bind_probe_accounts(file_slots=accounts.file_slots,
        control_memory=accounts.control_memory, max_bytes=accounts.max_bytes//2)
    assert connector._physical_probes[allocation] is pending
    result = connector._physical_probe(allocation, 'unit', args, kwargs,
        node_id=original['node_id'], deadline=time.monotonic()+5)
    assert result['released'] is False
    assert not connector._physical_probes
    assert connector.probe_control.usage()['control'] == connector.probe_store.open_file_slots == 0


def test_physical_probe_without_original_credit_never_submits(actor, monkeypatch):
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    provider, immutable, exact = actor
    connector = provider._control
    original = connector._probe_accounts
    def submitted(*args, **kwargs):
        pytest.fail('Original accounts must be admitted before any Ray task')
    try:
        with monkeypatch.context() as patch:
            patch.setattr(ray, 'remote', submitted)
            connector._probe_accounts = None
            with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
                connector._physical_probe(exact['allocation_id'], 'unit', [], {}, node_id='original', deadline=time.monotonic()+1)
            connector._probe_accounts = replace(original, control_memory=lambda size: None)
            with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
                connector._physical_probe(exact['allocation_id'], 'unit', [], {}, node_id='original', deadline=time.monotonic()+1)
        assert not connector._physical_probes and connector.probe_store.open_file_slots == 0
    finally:
        connector._probe_accounts = original


def test_concurrent_physical_probe_waits_under_original_deadline_before_admission(actor):
    from concurrent.futures import ThreadPoolExecutor
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    provider, immutable, exact = actor
    connector = provider._control
    with ThreadPoolExecutor(max_workers=1) as executor:
        with connector._physical_probe_lock:
            waiting = executor.submit(connector._physical_probe, exact['allocation_id'], 'unit', [], {},
                node_id='original', deadline=time.monotonic()+.03)
            with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
                waiting.result(timeout=2)
            assert not connector._physical_probes
            assert connector.probe_control.usage()['control'] == connector.probe_store.open_file_slots == 0


def test_actual_ray_renewal_keeps_original_rpc_and_reply_budget_until_retirement():
    from collections import deque
    from dataclasses import replace
    from types import SimpleNamespace as NS
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from demiflow.execution.hosts.ray_endpoints import RayHostEndpoint
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_c import make
    from test_runtime_v3_x import make_bounds
    bounds = make_bounds()
    lease = make('WorkerLease', expires_at_ms=int(time.time()*1000)+30000)
    remote = OriginalRenewalShell.remote(lease, bounds)
    assert ray.get(remote.count.remote(), timeout=10) == 0
    budget = ControlBudget(capacity_bytes=32<<20, completion_bytes=2<<20, ingress_bytes=16<<20)
    execution = NS(_action=NS(action_id='action'), _polled_events=deque(), **{name:{} for name in _RETAINED_FIELDS})
    execution._chunk_gc_cursor = None
    residency = DriverControlResidency(execution, budget)
    endpoint = RayHostEndpoint.__new__(RayHostEndpoint)
    endpoint._lease, endpoint._lease_renewal = lease, None
    endpoint._stop_pending = endpoint._pending_pull = None
    endpoint._pending_work_send = endpoint._pending_k3_command = None
    endpoint._activated = True
    endpoint._closed_flag = endpoint._cleanup_completed = False
    endpoint._assignment = NS(run_id='run', attempt=1, fence='fence')
    endpoint._allocation_id, endpoint._boot_id, endpoint._scope_id = lease.allocation_id, lease.boot_id, 'scope'
    endpoint._services, endpoint._control_residency, endpoint._events = NS(bounds=bounds), residency, deque()
    endpoint._connector = NS(_actor=lambda allocation: remote)
    endpoint.deliver_pending_journal_replies = lambda: None
    endpoint._pull_ready = lambda **kwargs: ()
    renewed = replace(lease, expires_at_ms=lease.expires_at_ms+10000)
    try:
        with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
            endpoint.renew_lease(renewed, deadline_ms=20)
        assert endpoint._lease == lease and budget.usage()['ingress'] > 0
        endpoint.renew_lease(renewed, deadline_ms=5000)
        assert endpoint._lease == renewed and ray.get(remote.count.remote(), timeout=2) == 1
        assert budget.usage()['ingress'] > 0
        ray.kill(remote, no_restart=True)
        # Explicit cleanup fixture: the endpoint does not acquire this proof by
        # interpreting a completed renewal as physical exit.
        endpoint._cleanup_completed = True
        endpoint._state = NS(read_allocation=lambda *args: dict(cleanup='CONFIRMED', boot_id=lease.boot_id))
        endpoint._receive_buffers_retired, endpoint._frame_admission = False, None
        endpoint._capture_confirmations = {}
        endpoint._work_inputs_hold = endpoint._work_whole_inputs = None
        endpoint.retire_receive_buffers(deadline_ms=2000)
        assert endpoint._lease_renewal is None and budget.usage()['ingress'] == 0
    finally:
        ray.kill(remote, no_restart=True)
        residency.close()


def test_actor_death_does_not_refund_original_unit_with_live_guardian(actor):
    import signal
    from demiflow.resources.process_unit import _signal_birth
    provider,_,exact=actor
    allocation=exact['allocation_id']
    handle=provider._actors[allocation][0]
    physical=ray.get(handle.stopped_guardian.remote(),timeout=5)
    guardian=physical['guardian']
    try:
        assert provider.ensure_absent(exact,2000)['cleanup']=='UNCONFIRMED'
        assert allocation in provider._actors and allocation in provider._owned
        assert not provider._deaths[allocation].get('unit_released',False)
    finally:
        _signal_birth(guardian['pid'],guardian['start'],signal.SIGCONT)
        # Core may kill the actor's guardian before its subreaper can drain.
        # Cleanup only these actual test births, never a fresh PID snapshot.
        for child in physical['children']:
            _signal_birth(child['pid'],child['start'],signal.SIGTERM)
        until=time.monotonic()+10
        while provider.ensure_absent(exact,1000)['cleanup']!='CONFIRMED':
            assert time.monotonic()<until
            time.sleep(.02)


def test_legacy_parent_only_needs_actual_complete_zero_inventory():
    allocation,boot=uuid.uuid4().hex,uuid.uuid4().hex
    connector=ResourceShellConnector()
    connector.stage(allocation,{'boot_id':boot})
    provider=RayResourceProvider(connector,provision_timeout_s=10)
    immutable=_immutable(provider,'scope',allocation,_plain_request(allocation))
    observed=provider.ensure_present(allocation,immutable,deadline=time.monotonic()+10)
    exact=dict(scope_id='scope',allocation_id=allocation,boot_id=boot,provider_uid=observed['provider_uid'])
    assert provider.ensure_absent(exact,2000)['cleanup']=='UNCONFIRMED'
    provider._child_inventory=lambda *_: dict(coverage='legacy_unknown',total_count=0)
    assert provider.ensure_absent(exact,1000)['cleanup']=='UNCONFIRMED'
    provider._child_inventory=lambda *_: dict(coverage='complete_v3',total_count=0)
    assert provider.ensure_absent(exact,1000)['cleanup']=='CONFIRMED'


def test_ray_placement_requires_original_birth_capacity_and_k3(actor):
    provider, immutable, exact = actor
    allocation, scope, boot = exact['allocation_id'], exact['scope_id'], exact['boot_id']
    observed = provider.ensure_present(allocation, immutable, deadline=time.monotonic()+3)
    verify = provider.verifies_running_observation
    assert verify(scope, allocation, boot, observed, work_authority=False)
    assert not verify(scope, allocation, boot, observed, work_authority=True)
    provider.confirm_running_observation(scope, allocation, boot, observed)
    assert verify(scope, allocation, boot, observed, work_authority=True)
    assert not verify(scope, allocation, boot, {**observed, 'observation':'STALE_UNKNOWN'}, work_authority=True)
    assert not verify(scope, allocation, boot, {**observed, 'effective_resources':{'cpu_millis':1,'memory_bytes':1}}, work_authority=True)
    with pytest.raises(ResourceError):
        verify('foreign-scope', allocation, boot, observed, work_authority=False)


def test_partial_device_cleanup_retains_exact_death_proof_and_handle(actor, monkeypatch):
    provider, immutable, exact = actor
    allocation = exact['allocation_id']
    original = provider._actors[allocation]
    def unsettled(*args, **kwargs):
        raise ResourceError('CLEANUP_UNCONFIRMED', 'device ledger lock expired')
    with monkeypatch.context() as patch:
        patch.setattr(provider, '_release_devices', unsettled)
        with pytest.raises(ResourceError, match='device ledger'):
            provider.ensure_absent(exact, 10000)
    proof = provider._deaths[allocation]['proof']
    assert provider._actors[allocation] == original
    assert allocation in provider._owned and allocation in provider._validated
    assert provider.ensure_absent({**exact, 'boot_id': 'another'}, 1000)['cleanup'] == 'UNCONFIRMED'
    result = provider.ensure_absent(exact, 1000)
    assert result['cleanup'] == 'CONFIRMED' and result['evidence_ref'] == proof
    assert allocation not in provider._actors and allocation not in provider._owned


def test_name_lookup_timeout_retains_one_original_operation(monkeypatch):
    allocation, boot = uuid.uuid4().hex, uuid.uuid4().hex
    connector = OriginalUnitConnector()
    connector.stage(allocation, {'boot_id': boot})
    provider = RayResourceProvider(connector, provision_timeout_s=10)
    immutable = _immutable(provider, 'scope', allocation, _plain_request(allocation))
    actual_get_actor = ray.get_actor
    release, entered = threading.Event(), threading.Event()
    calls = []

    def delayed(name, *, namespace):
        calls.append((name, namespace))
        entered.set()
        assert release.wait(5)
        return actual_get_actor(name, namespace=namespace)

    with monkeypatch.context() as patch:
        patch.setattr(ray, 'get_actor', delayed)
        started = time.monotonic()
        try:
            with pytest.raises(ResourceError, match='still outstanding'):
                provider.ensure_present(allocation, immutable, deadline=started + .05)
            assert time.monotonic() - started < .5 and entered.is_set()
            pending = provider._pending_lookup
            with pytest.raises(ResourceError, match='still outstanding'):
                provider.ensure_present(allocation, immutable, deadline=time.monotonic() + .02)
            with pytest.raises(ResourceError, match='not been consumed'):
                provider._lookup_actor('another', namespace=ray.get_runtime_context().namespace,
                                       deadline=time.monotonic() + .02)
            assert provider._pending_lookup is pending and len(calls) == 1
            assert allocation not in provider._actors and allocation not in provider._never_created
        finally:
            release.set()
            provider._pending_lookup[2].join(5)
    observed = provider.ensure_present(allocation, immutable, deadline=time.monotonic() + 10)
    assert observed['phase'] == 'RUNNING' and len(calls) == 1 and provider._pending_lookup is None
    assert provider.ensure_absent({'scope_id': 'scope', 'allocation_id': allocation,
        'boot_id': boot, 'provider_uid': observed['provider_uid']}, 10000)['cleanup'] == 'CONFIRMED'


def test_ray_stop_timeout_retains_reply_and_original_mailbox_pull():
    from types import SimpleNamespace
    from test_module_08_host_resources import _stop_endpoint
    from demiflow.execution.hosts.ray_endpoints import RayHostEndpoint
    from demiflow.execution.contracts.dataflow_errors import DataflowError

    @ray.remote(num_cpus=.1, max_restarts=0, max_task_retries=0)
    class StopShell:
        def __init__(self):
            self.calls = []
        def count(self):
            return len(self.calls)
        def handle(self, message, **kwargs):
            self.calls.append(message['operation_id'])
            time.sleep(.15)
            return {'receipt': {'kind': 'DrainProof'}}
        def pull_events(self, limit, **kwargs):
            return []

    actor = StopShell.remote()
    assert ray.get(actor.count.remote(), timeout=5) == 0
    endpoint = _stop_endpoint(RayHostEndpoint, 'allocation', SimpleNamespace(_actor=lambda _: actor))
    try:
        endpoint.begin_stop(reason='close', cancel=False, deadline=time.monotonic() + 1)
        pending = endpoint._stop_pending
        with pytest.raises(DataflowError, match='deadline'):
            endpoint.finish_stop(deadline=time.monotonic() + .02)
        pull = endpoint._pending_pull
        assert pending['future'] is not None and pull is not None and not endpoint._cleanup_completed
        endpoint.begin_stop(reason='close', cancel=False, deadline=time.monotonic() + 1)
        assert endpoint._stop_pending is pending and endpoint._pending_pull is pull
        endpoint.finish_stop(deadline=time.monotonic() + 2)
        assert endpoint._cleanup_completed and endpoint._pending_pull is None
        assert ray.get(actor.count.remote(), timeout=2) == 1
    finally:
        ray.kill(actor, no_restart=True)


def test_ray_connection_borrows_original_job_and_refuses_import_only_intent(monkeypatch):
    from dataclasses import replace
    from demiflow.execution.hosts.ray_connection import (
        observe_ray_connection, validate_ray_connection, connect_ray_core)
    from demiflow.execution.hosts.pipeline_deployment import PipelineWorkerDeployment
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    binding = PipelineWorkerDeployment('installed', 'v3', 'ray_core', ray.get_runtime_context().namespace)
    with connect_ray_core(namespace=binding.namespace, deployment=binding) as connection:
        assert connection.deployment is binding
        assert validate_ray_connection(connection) is connection
        assert connection.node is ray._private.worker.global_worker.node
        with pytest.raises(DataflowError, match='differs'):
            validate_ray_connection(replace(connection, job_id='another'))
    assert ray.is_initialized() and ray.get_runtime_context().get_job_id() == connection.job_id
    with monkeypatch.context() as patch:
        patch.setattr(ray, 'is_initialized', lambda: False)
        patch.setattr(ray, 'init', lambda **kwargs: pytest.fail('legacy observation must not connect'))
        with pytest.raises(DataflowError, match='original connected driver'):
            observe_ray_connection()


def test_ray_inventory_uses_bounded_original_core_request():
    from test_module_08_host_resources import _stop_endpoint
    from demiflow.execution.hosts.endpoints import _EndpointBase
    from demiflow.execution.hosts.configuration import _ray_nodes
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    bounds = _stop_endpoint(_EndpointBase, 'allocation', None)._services.bounds
    rows = _ray_nodes(deadline=time.monotonic() + 3, bounds=bounds)
    node = next(row for row in rows if row['NodeID'] == ray.get_runtime_context().get_node_id())
    assert node['Alive'] and node['Resources']['CPU'] == 2 and node['Resources']['memory'] > 0
    with pytest.raises(DataflowError, match='deadline'):
        _ray_nodes(deadline=time.monotonic() - 1, bounds=bounds)


def test_ray_runtime_probe_observes_target_installed_code(tmp_path):
    from contextlib import closing
    from types import SimpleNamespace
    from test_module_08_host_resources import _stop_endpoint
    from demiflow.execution.hosts.endpoints import _EndpointBase
    from demiflow.execution.hosts.domain_probe import invoke_probe, request
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.lease import ObjectLease, record_protocol
    from demiflow.execution.seal.program_identity import platform_identity
    bounds = _stop_endpoint(_EndpointBase, 'allocation', None)._services.bounds
    with closing(ObjectLease(tmp_path, create=True, exclusive=True)) as lease:
        record_protocol(tmp_path, lease.identity)
    host = SimpleNamespace(provider='ray_core', host_id='ray-' + ray.get_runtime_context().get_node_id())
    with closing(RunArtifactStore(root=tmp_path, store_id='store', journal=None, bounds=bounds)) as store:
        observed = invoke_probe(host, request('runtime', {}, bounds), store=store,
                                bounds=bounds, deadline=time.monotonic() + 5)
        assert observed['complete'] and observed['host_id'] == host.host_id
        browser = invoke_probe(host, request('browser_network', {}, bounds), store=store,
            bounds=bounds, deadline=time.monotonic()+5)
        assert browser['complete'] and browser['result']=={'browser_network':None}
        assert observed['result'] == {'runtime_revision': platform_identity()}


def test_collector_requires_the_original_connected_ray_node(tmp_path, monkeypatch):
    from test_module_08_host_resources import _collector_binding
    from demiflow.execution.hosts.store_capabilities import collector_host_id
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    actual = 'ray-' + ray.get_runtime_context().get_node_id()
    binding = _collector_binding(tmp_path, provider='ray_core', hosts=('a-foreign-host', actual))
    assert collector_host_id(binding, deadline=time.monotonic() + 1) == actual
    absent = _collector_binding(tmp_path, provider='ray_core', hosts=('a-foreign-host',))
    with pytest.raises(DataflowError, match='Actual collector'):
        collector_host_id(absent, deadline=time.monotonic() + 1)
    with monkeypatch.context() as patch:
        patch.setattr(ray, 'is_initialized', lambda: False)
        patch.setattr(ray, 'init', lambda **kwargs: pytest.fail('collector must not reconnect'))
        with pytest.raises(DataflowError, match='original connected driver'):
            collector_host_id(binding, deadline=time.monotonic() + 1)


def test_ray_stop_settles_original_late_k3_without_reissuing():
    from types import SimpleNamespace
    from test_module_08_host_resources import _stop_endpoint
    from demiflow.execution.hosts.ray_endpoints import RayHostEndpoint
    from demiflow.execution.contracts.dataflow_errors import DataflowError

    @ray.remote(num_cpus=.1, max_restarts=0, max_task_retries=0)
    class SlowShell:
        def __init__(self):
            self.calls = []
        def commands(self):
            return self.calls
        def handle(self, message, **kwargs):
            self.calls.append(message['operation_id'])
            time.sleep(.1)
            return {'receipt': {'kind': 'DrainProof'}}
        def pull_events(self, limit, **kwargs):
            return []

    actor = SlowShell.remote()
    assert ray.get(actor.commands.remote(), timeout=5) == []
    endpoint = _stop_endpoint(RayHostEndpoint, 'allocation', SimpleNamespace(_actor=lambda _: actor))
    try:
        with pytest.raises(DataflowError, match='timed out'):
            endpoint._send_k3_until('Quiesce', {'operation_id': 'quiesce', 'deadline_ms': 20},
                                    deadline=time.monotonic() + .02)
        original = endpoint._pending_k3_command
        assert original['future'] is not None
        with pytest.raises(DataflowError, match='still owns'):
            endpoint._send_k3_until('Quiesce', {'operation_id': 'quiesce', 'deadline_ms': 20},
                                    deadline=time.monotonic() + .02)
        endpoint.begin_stop(reason='close', cancel=False, deadline=time.monotonic() + 2)
        endpoint.finish_stop(deadline=time.monotonic() + 2)
        assert endpoint._cleanup_completed and endpoint._pending_k3_command is None
        commands = ray.get(actor.commands.remote(), timeout=2)
        assert len(commands) == 2 and commands[0] == original['envelope']['operation_id']
    finally:
        ray.kill(actor, no_restart=True)


@pytest.mark.parametrize('operation', ['k3', 'transport'])
def test_ray_terminal_error_consumes_original_receive_frame_before_stop(operation):
    from types import SimpleNamespace as NS
    from test_module_08_host_resources import _stop_endpoint
    from test_module_08_control_failure_cleanup import original_account
    from demiflow.execution.hosts.ray_endpoints import RayHostEndpoint

    @ray.remote(num_cpus=.1, max_restarts=0, max_task_retries=0)
    class ErrorBoundary:
        def ready(self): return True
        def handle(self, message, *, encoded=False, **kwargs):
            from demiflow.execution.worker.runtime import WorkerRuntime
            from demiflow.execution.contracts.recovery_contract import document
            class Boundary(WorkerRuntime):
                def __init__(self): self._v3_executor = None
                def handle(self, command, *, now_ms):
                    if command['kind'] == 'Verify':
                        raise ValueError('original Ray startup failure')
                    return dict(kind='DrainProof')
                def close(self): pass
            result = Boundary().handle_host_command(message)
            return document(result) if encoded else result
        def receive(self, command, *, encoded=False):
            from demiflow.execution.contracts.dataflow_failures import failure_payload
            from demiflow.execution.contracts.recovery_contract import document
            if not encoded:
                raise ValueError('original Ray transport failure')
            return document(dict(error=failure_payload(ValueError('original Ray transport failure'))))
        def pull_events(self, limit, *, encoded=False):
            return b'' if encoded else []

    actor = ErrorBoundary.remote()
    assert ray.get(actor.ready.remote(), timeout=5)
    endpoint = _stop_endpoint(RayHostEndpoint, 'allocation', NS(_actor=lambda _: actor))
    budget, residency = original_account(endpoint)
    baseline = budget.usage()
    try:
        for _ in range(3):
            with pytest.raises(ValueError, match='original Ray .* failure'):
                if operation == 'k3':
                    endpoint._send_k3_until('Verify', {}, deadline=time.monotonic()+3)
                else:
                    endpoint._transport_rpc(dict(kind='bind_transport', operation_id=uuid.uuid4().hex),
                                            deadline=time.monotonic()+3)
            assert not residency._frames and endpoint._pending_k3_command is None
            assert budget.usage() == baseline
        endpoint.begin_stop(reason='failed', cancel=True, deadline=time.monotonic()+3)
        endpoint.finish_stop(deadline=time.monotonic()+3)
        assert endpoint._cleanup_completed and budget.usage() == baseline
    finally:
        ray.kill(actor, no_restart=True)
        residency.close()
    assert not any(budget.usage().values())


def test_ray_browser_capability_with_original_probe_startup_allowance(tmp_path):
    # Separate positive scenario: the helper declares32MiB before its exec.
    # The original4MiB runtime-probe test above still grants no capability.
    from contextlib import closing
    from dataclasses import replace
    from types import SimpleNamespace
    from demiflow.execution.hosts.domain_probe import invoke_probe, request
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.lease import ObjectLease, record_protocol
    from test_runtime_v3_x import make_bounds
    bounds=replace(make_bounds(),max_resident_bytes=32<<20)
    from demiflow.execution.contracts.control_memory import json_memory
    # execute_probe retains the authenticated request twice before helper exec.
    retained=json_memory(request('browser_network',{},bounds),maximum=bounds.max_resident_bytes)
    bounds=replace(bounds,max_resident_bytes=bounds.max_resident_bytes+2*retained)
    with closing(ObjectLease(tmp_path,create=True,exclusive=True)) as lease:
        record_protocol(tmp_path,lease.identity)
    host=SimpleNamespace(provider='ray_core',host_id='ray-'+ray.get_runtime_context().get_node_id())
    with closing(RunArtifactStore(root=tmp_path,store_id='store',journal=None,bounds=bounds)) as store:
        result=invoke_probe(host,request('browser_network',{},bounds),store=store,
            bounds=bounds,deadline=time.monotonic()+5)
        assert result['complete'] and result['result']=={'browser_network':'isolated_http_v1'}
        assert store.open_file_slots==0
