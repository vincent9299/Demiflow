"""Bind actual host providers, capacity probes and runtime memory safeguards."""
from __future__ import annotations

import hashlib
import math
from pathlib import Path
from typing import TYPE_CHECKING
from demiflow.execution.contracts.dataflow import DataLocation, DomainProof
from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields as _ref_dict
from demiflow.execution.contracts.recovery_contract import identifier
if TYPE_CHECKING:
    from demiflow.execution.contracts.dataflow import ArtifactRef, ArtifactStore

import os
import time
from demiflow.execution.contracts.dataflow import Bounds, HostDescriptor, RuntimePolicy
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.contracts.recovery_contract import identity


def resource_scope_binding(resources, policy, *, attempt):
    """Runtime cleanup coordinates, deliberately outside sealed plan identity."""
    binding = {'provider': policy.provider}
    # A sealed local plan continued under another provider has no local pool to name. Record the
    # provider alone, as before these coordinates existed, so that the provider check that follows
    # refuses the continuation with INCOMPATIBLE_HISTORY instead of this lookup failing first.
    pool = getattr(resources.provider, 'pool', None)
    if policy.provider == 'local' and pool is not None:
        binding.update(worker_mode='thread' if policy.worker_mode == 'thread' else 'process',
                       capacity_root=str(pool.root))
    elif policy.provider == 'native_remote':
        binding.update(worker_host_ref=resources.provider.deployment_ref, native_attempt=attempt)
    elif policy.provider == 'ray_core':
        binding.update(resources.provider.deployment_binding())
    if policy.provider in {'local', 'ray_core'}:
        from demiflow.execution.hosts.devices import device_configuration
        from demiflow.execution.contracts.recovery_contract import identity
        devices, _ = device_configuration(policy.provider)
        if devices is not None:
            binding['device_authority'] = identity(devices.authority())
    return binding

def driver_resources(action: "RunAction", policy: RuntimePolicy, *, deployment, store=None, bounds=None, deadline):
    from demiflow.resources.manager import ManagerBounds, ResourceManager
    from demiflow.execution.hosts.run_state import RunResourceState
    run = action.context
    from demiflow.resources.capacity import inherited_envelope, _check_deadline
    _check_deadline(deadline, required=True)
    host = run.worker_host
    if (deployment is not host.control or host.provider != policy.provider
            or host.execution_binding != run.execution_binding):
        raise DataflowError('FENCED', 'Resource provider differs from the original admitted host')
    from .pipeline_deployment import PipelineWorkerDeployment
    from .native_deployment import NativeWorkerDeployment
    if policy.provider == 'ray_core':
        from .ray_connection import validate_ray_connection
        validate_ray_connection(deployment)
    elif policy.provider == 'local':
        if type(deployment) is not PipelineWorkerDeployment or deployment.provider != 'local':
            raise DataflowError('FENCED', 'Local provider lacks its original installed deployment')
    if run.resource_envelope != inherited_envelope():
        raise DataflowError('FENCED', 'Run resource envelope differs from the original inherited allocation')
    root = run.directory.with_name(run.directory.name + "-driver-resources")
    state = RunResourceState(run.journal)
    if policy.provider == "native_remote":
        from demiflow.execution.hosts.native_provider import NativeWorkerProvider
        if type(deployment) is PipelineWorkerDeployment:
            deployment = deployment.native
        if type(deployment) is not NativeWorkerDeployment or store is None or bounds is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Native Worker services require a trusted bound deployment')
        topology = getattr(run, '_native_worker_topology', None)
        if topology is None:
            topology = deployment.open_run(run, store=store, policy=policy, bounds=bounds, deadline=deadline)
            run._native_worker_topology = topology
            sessions = topology[0]
            # The next action shares the original per-host controller.
            # Reconnected cleanup sessions replace entries in this map.
            def close_topology():
                for session in sessions.values():
                    session.close()

            def finish_topology():
                deadline = time.monotonic() + run.limits['cancel_grace_s']
                for host_id, session in sessions.items():
                    if session.closed:
                        session = sessions[host_id] = session.reconnect(deadline=deadline)
                    session.finish_attempt(deadline=deadline)

            run._finish_worker_hosts = finish_topology
            run._journal_connections.callback(close_topology)
        sessions, hosts, argv = topology
        provider = NativeWorkerProvider(sessions, argv, hosts=hosts, deployment_ref=deployment.reference,
                                        control_timeout_ms=policy.control_timeout_ms)
        from .child_facts import register_provider
        register_provider(host,provider)
        return ResourceManager(provider, state, bounds=ManagerBounds()), None, 0
    from demiflow.execution.hosts.devices import device_configuration
    devices, device_topology = device_configuration(policy.provider)
    job_resources, job_gpu = None, 0
    if policy.provider == "local":
        from demiflow.execution.hosts.capacity import local_capacity
        from demiflow.resources.capacity import LocalCapacityPool
        from demiflow.resources.local import LocalResourceProvider
        from demiflow.resources.process_unit import ManagedProcessUnit
        from demiflow.execution.hosts.endpoints import DataflowLocalConnector
        domain, capacity = local_capacity()
        pool = LocalCapacityPool(domain / "capacity", capacity=capacity)
        unit = ManagedProcessUnit(root / "units")
        job_gpu = len(devices.inventory) if devices is not None else 0
        def job_resources(scope_id):
            provider = LocalResourceProvider(pool, unit, device_pool=devices)
            return ResourceManager(provider, RunResourceState(run.journal, operation_scope=scope_id))
        if policy.worker_mode == "thread":
            from demiflow.resources.thread import ThreadResourceProvider
            from demiflow.execution.hosts.thread import DataflowThreadConnector
            provider = ThreadResourceProvider(pool, root / "thread-units", control=DataflowThreadConnector())
        else:
            provider = LocalResourceProvider(pool, unit, control=DataflowLocalConnector(), device_pool=devices)
    elif policy.provider == "ray_core":
        from demiflow.execution.hosts.ray_endpoints import DataflowRayConnector, require_ray_core
        require_ray_core()
        from demiflow.resources.ray import RayResourceProvider
        provider = RayResourceProvider(
            DataflowRayConnector(command_timeout_s=policy.control_timeout_ms / 1000.0,
                                 device_topology=device_topology), device_pool=devices,
            allocation_reader=state.read_allocation_identity)
        if bounds is not None:
            provider._child_inventory=lambda scope,allocation: state.child_process_inventory(scope,allocation,bounds=bounds)
    else:
        raise DataflowError("INVALID_CONTRACT", "unsupported provider: " + str(policy.provider))
    from .child_facts import register_provider
    register_provider(host,provider)
    return ResourceManager(provider, state, bounds=ManagerBounds()), job_resources, job_gpu

def original_job_resources(run, scope_id):
    """Reopen the resource domain recorded by this run, for original-job observation."""
    from demiflow.resources.capacity import LocalCapacityPool
    from demiflow.resources.local import LocalResourceProvider
    from demiflow.resources.manager import ResourceManager
    from demiflow.resources.process_unit import ManagedProcessUnit
    from demiflow.execution.hosts.capacity import local_capacity
    from demiflow.execution.hosts.devices import device_configuration
    from demiflow.execution.hosts.run_state import RunResourceState
    state = RunResourceState(run.journal, operation_scope=scope_id)
    domain, capacity = local_capacity()
    units = run.directory.with_name(run.directory.name + '-driver-resources') / 'units'
    devices, _ = device_configuration('local')
    return ResourceManager(LocalResourceProvider(LocalCapacityPool(domain / 'capacity', capacity=capacity),
                        ManagedProcessUnit(units), device_pool=devices), state)

def _peer_hosts(control, provider, hosts, ray_addresses):
    """Intersect current provider observations with the original installation."""
    from .pipeline_deployment import PipelineWorkerDeployment
    from .ray_connection import RayCoreConnection, validate_ray_connection
    from ..contracts.transport import PeerControlHost
    ray = type(control) is RayCoreConnection
    binding = control.deployment if ray else control
    if type(binding) is not PipelineWorkerDeployment or binding.peer_control_network is None:
        return ()
    if ray:
        validate_ray_connection(control)
    domain, pairs = binding.peer_control_network
    permitted = dict(pairs)
    peers = []
    for host in hosts:
        key = host.host_id
        if key not in permitted or host.provider != binding.provider:
            continue
        if ray:
            if ray_addresses.get(key) != permitted[key]:
                continue
            peer = PeerControlHost(key, domain, permitted[key], key.removeprefix('ray-'), host.runtime_revision)
        else:
            peer = provider.peer_control_host(key)
        if (peer and peer.domain == domain and peer.ipv4 == permitted[key]
                and peer.runtime_revision == host.runtime_revision):
            peers.append(peer)
    return tuple(peers) if len(peers) >= 2 else ()


def driver_hosts(action: "RunAction", policy: RuntimePolicy, store: RunArtifactStore,
                  bounds: Bounds, *, provider=None, deadline_ms,
                  read_domain_proof, record_domain_proof, peer_facts_out=None) -> tuple[HostDescriptor, ...]:
    if type(deadline_ms) is not int or deadline_ms <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'Host preparation has no remaining deadline')
    if not callable(read_domain_proof) or not callable(record_domain_proof):
        raise DataflowError('INVALID_CONTRACT', 'Host preparation requires original domain fact callbacks')
    deadline = time.monotonic() + deadline_ms / 1000
    run = action.context
    from demiflow.execution.seal.program_identity import platform_identity
    from .domain_probe import remaining
    remaining(deadline)
    revision = platform_identity()
    ray_addresses = {}
    remaining(deadline)
    if policy.provider == "local":
        from demiflow.execution.hosts.capacity import local_capacity
        _, capacity = local_capacity()
        from demiflow.execution.hosts.devices import gpu_capacity
        capacity = {**capacity, 'gpu': 0 if policy.worker_mode == 'thread' else gpu_capacity('local')}
        hosts = (HostDescriptor(
            host_id="local", provider="local", runtime_revision=revision,
            store_domains=(policy.store_id,),
            logical_resources={key: float(value) for key, value in capacity.items()},
            isolation_capabilities=("cpu-map", "stream")),)
    elif policy.provider == "ray_core":
        hosts = _ray_hosts(policy, revision, provider=provider, deadline=deadline, bounds=bounds,
                           addresses=ray_addresses)
    elif policy.provider == "native_remote":
        if provider is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Native hosts require prior deployment authentication')
        hosts = provider.hosts
    else:
        raise DataflowError("INVALID_CONTRACT", "unsupported provider: " + str(policy.provider))
    from dataclasses import replace
    if (not hosts or len(hosts) > bounds.max_partitions
            or any(type(host) is not HostDescriptor for host in hosts)
            or len({host.host_id for host in hosts}) != len(hosts)):
        raise DataflowError('INVALID_CONTRACT', 'Prepared hosts exceed original unique membership bounds')
    collector = None
    if store.reclamation_binding is not None:
        from .store_capabilities import collector_host_id
        from .domain_probe import _OriginalCollectorProbe
        actual = collector_host_id(store.reclamation_binding, deadline=deadline)
        if not any(host.host_id == actual for host in hosts):
            descriptor = HostDescriptor(host_id=actual, provider=policy.provider,
                runtime_revision=revision, store_domains=(store.store_id,),
                logical_resources={}, isolation_capabilities=())
            collector = _OriginalCollectorProbe(descriptor, store.reclamation_binding)
    verified = []
    for host in hosts:
        from .browser_capability import observe_browser_network
        host = replace(host, browser_network=observe_browser_network(host, store=store,
            bounds=bounds, deadline=deadline, provider=provider))
        if host.provider == 'ray_core':
            from .domain_probe import invoke_probe, request
            observed = invoke_probe(host, request('runtime', {}, bounds), store=store,
                                    bounds=bounds, deadline=deadline, provider=provider)
            value = observed.get('result')
            if (observed.get('complete') is not True or type(value) is not dict
                    or set(value) != {'runtime_revision'} or type(value['runtime_revision']) is not str
                    or len(value['runtime_revision']) != 64
                    or any(char not in '0123456789abcdef' for char in value['runtime_revision'])):
                raise DataflowError('CODE_MISMATCH', 'Ray host has no observed installed runtime revision')
            host = replace(host, runtime_revision=value['runtime_revision'])
        verified.append(_prepare_host_domain(host, probe=host, store=store, bounds=bounds,
            deadline=deadline, provider=provider, read_domain_proof=read_domain_proof,
            record_domain_proof=record_domain_proof, shared_memory=True))
    if collector is not None:
        _prepare_host_domain(collector.descriptor, probe=collector, store=store, bounds=bounds,
            deadline=deadline, provider=provider, read_domain_proof=read_domain_proof,
            record_domain_proof=record_domain_proof, shared_memory=False)
    if policy.provider == 'ray_core' and provider is not None:
        # Keep the original bounded host inventory for passive bootstrap
        # queries. Looking up argv must neither call Ray nor observe new hosts.
        provider._placement_host_ids = frozenset(host.host_id for host in verified)
    if peer_facts_out is not None and policy.provider != 'local':
        peer_facts_out.extend(_peer_hosts(run.worker_host.control, provider, verified, ray_addresses))
    return tuple(verified)


def _prepare_host_domain(host, *, probe, store, bounds, deadline, provider,
                         read_domain_proof, record_domain_proof, shared_memory):
    from dataclasses import replace
    from .domain_probe import remaining
    remaining(deadline)
    original = read_domain_proof(host)
    remaining(deadline)
    challenge, prior = _original_domain_challenge(host, original, store=store,
                                                  bounds=bounds, deadline=deadline)
    proof = verify_host_domain(probe, store=store, challenge=challenge, bounds=bounds,
                              deadline=deadline, provider=provider)
    shared = False
    if shared_memory:
        from .shared_capability import observe_host_shared_memory
        shared = observe_host_shared_memory(probe, store=store, bounds=bounds,
                                           deadline=deadline, provider=provider)
    if prior is not None and prior != proof:
        raise DataflowError('FENCED', 'Observed host domain differs from its immutable original proof')
    host = replace(host, shared_memory=shared,
        online_reclamation_domains=(store.store_id,) if proof.online_reclamation else ())
    remaining(deadline)
    recorded = record_domain_proof(host, challenge, proof)
    remaining(deadline)
    if recorded is not None:
        raise DataflowError('INVALID_CONTRACT', 'Original domain recorder returned another authority')
    store._preparing_host_challenges.pop(host.host_id, None)
    return host


def _original_domain_challenge(host, original, *, store, bounds, deadline):
    """Keep an unrecorded challenge through retries; reuse durable original facts."""
    import secrets
    from .domain_probe import remaining
    from ..storage.lease import protocol_identity
    from ..contracts.dataflow import ArtifactRef
    remaining(deadline)
    pending = getattr(store, '_preparing_host_challenges', None)
    if pending is None:
        store._preparing_host_challenges = pending = {}
    prior = None
    challenge = pending.get(host.host_id)
    if original is not None:
        if (type(original) is not tuple or len(original) != 2
                or type(original[0]) is not ArtifactRef or type(original[1]) is not DomainProof):
            raise DataflowError('INVALID_CONTRACT', 'Original host domain fact requires its closed typed pair')
        saved, prior = original
        with store.file_slots(1):
            namespace = identity([store.store_id, list(protocol_identity(store.root) or ())])
        if (saved.store_id != store.store_id or saved.key != saved.digest or saved.size_bytes != 32
                or saved.media_type != 'application/octet-stream'
                or prior.host_id != host.host_id or prior.store_id != store.store_id
                or prior.challenge_digest != saved.digest or prior.namespace_digest != namespace
                or not prior.durable or challenge is not None and challenge != saved):
            raise DataflowError('FENCED', 'Original host domain fact differs from its host, root or challenge')
        challenge = saved
    if host.host_id not in pending and len(pending) >= bounds.max_partitions + 1:
        raise DataflowError('BUDGET_EXCEEDED', 'Original host challenges exceed preparation membership')
    if challenge is None:
        remaining(deadline)
        challenge = store.put(iter([secrets.token_bytes(32)]), max_bytes=32,
                              media_type='application/octet-stream')
    pending[host.host_id] = challenge
    remaining(deadline)
    return challenge, prior

def _ray_nodes(*, deadline, bounds):
    """Observe Core's node inventory with one bounded original GCS request."""
    from demiflow.execution.hosts.ray_endpoints import require_ray_core
    from .domain_probe import remaining
    ray = require_ray_core()
    if not ray.is_initialized():
        raise DataflowError("UNSUPPORTED_CAPABILITY", "Ray Core cluster is not initialized")
    from ray._private.grpc_utils import init_grpc_channel
    from ray._private.gcs_utils import _GRPC_OPTIONS
    from ray.core.generated.gcs_service_pb2 import GetAllNodeInfoRequest
    from ray.core.generated.gcs_service_pb2_grpc import NodeInfoGcsServiceStub
    from ray.core.generated.gcs_pb2 import GcsNodeInfo
    import grpc
    node = ray._private.worker.global_worker.node
    options = [(key, value) for key, value in _GRPC_OPTIONS if key != 'grpc.max_receive_message_length']
    options.append(('grpc.max_receive_message_length', min(bounds.max_control_bytes, bounds.max_resident_bytes)))
    try:
        with init_grpc_channel(node.gcs_address, options=options) as channel:
            response = NodeInfoGcsServiceStub(channel).GetAllNodeInfo(
                GetAllNodeInfoRequest(limit=bounds.max_partitions + 1, state_filter=GcsNodeInfo.ALIVE),
                timeout=remaining(deadline) / 1000)
    except grpc.RpcError as error:
        code = ('DEADLINE_EXCEEDED' if error.code() == grpc.StatusCode.DEADLINE_EXCEEDED else
                'BUDGET_EXCEEDED' if error.code() == grpc.StatusCode.RESOURCE_EXHAUSTED else 'UNKNOWN_EFFECT')
        raise DataflowError(code, 'Original Ray node observation did not complete') from error
    remaining(deadline)
    if node is not ray._private.worker.global_worker.node:
        raise DataflowError('FENCED', 'Ray connection changed during host observation')
    if response.status.code:
        raise DataflowError('UNKNOWN_EFFECT', 'Original Ray node inventory is unavailable')
    if len(response.node_info_list) > bounds.max_partitions:
        raise DataflowError('BUDGET_EXCEEDED', 'Ray host inventory exceeds the original host bound')
    return tuple({'Alive': item.state == GcsNodeInfo.ALIVE, 'NodeID': item.node_id.hex(),
                  'Resources': dict(item.resources_total),
                  'Address': getattr(item, 'node_manager_address', None)} for item in response.node_info_list)


def _ray_hosts(policy: RuntimePolicy, revision: str, *, provider=None, deadline, bounds, addresses=None) -> tuple[HostDescriptor, ...]:
    hosts = []
    for node in _ray_nodes(deadline=deadline, bounds=bounds):
        if not node.get("Alive"):
            continue
        resources = node.get('Resources', {})
        if any(type(resources.get(key)) not in (int, float)
               or not math.isfinite(resources[key]) or resources[key] < 0
               for key in ('CPU', 'memory')):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Ray host lacks observed CPU or memory capacity')
        if resources['CPU'] == 0 or resources['memory'] == 0:
            continue
        host_id = "ray-" + node["NodeID"]
        if addresses is not None:
            addresses[host_id] = node.get('Address')
        admitted_gpus = provider.device_host_capacity(host_id) if provider is not None else 0
        hosts.append(HostDescriptor(
            host_id=host_id, provider="ray_core", runtime_revision=revision,
            store_domains=(policy.store_id,),
            logical_resources={"cpu_millis": float(resources['CPU']) * 1000,
                               "memory_bytes": float(resources['memory']),
                               "gpu": min(float(resources.get('GPU', 0)), admitted_gpus)},
            isolation_capabilities=("cpu-map", "stream")))
    if not hosts:
        raise DataflowError("RESOURCE_INFEASIBLE", "no alive Ray Core host is available")
    return tuple(hosts)


def validate_local_read_access(graph, hosts):
    """Check sealed filesystem requirements against actual provider placement.

    Local thread/process providers share the driver's filesystem namespace.
    Other providers currently have no independent path-access probe. Artifact
    reachability and a source runtime domain do not establish filesystem access.
    This check performs no file read, source snapshot, or business callback.
    """
    from demiflow.execution.contracts.filesystem_access import local_read_roots
    required = False
    for node in graph.nodes:
        if 'local_read_roots' in node.kernel.configuration:
            local_read_roots(node.kernel.configuration['local_read_roots'])
            required = True
    if required and (not hosts or any(host.provider != 'local' for host in hosts)):
        raise DataflowError('UNSUPPORTED_CAPABILITY',
            'Local filesystem reads require an actual provider path-access proof; '
            'remote and Ray workers have no such proof')


def source_access_domains(hosts, snapshots, *, store, bounds, deadline_ms, access_bindings=None, provider=None):
    """Prove actual source access, separately from artifact and output domains.

    Connector declarations are deployment supplied, never executable factories.
    Files and Lance always need a complete probe on each admitted host.
    """
    from dataclasses import replace
    from types import MappingProxyType
    from collections.abc import Mapping
    from .domain_probe import invoke_probe, request
    from ..sources.access import source_access_scope
    from ..contracts.dataflow import thaw_json
    from ..contracts.dataflow_codec import encode_wire
    from ..contracts.control_memory import json_memory
    import json
    if type(deadline_ms) is not int or not 0 < deadline_ms < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'Source access needs one finite positive deadline')
    deadline = time.monotonic() + deadline_ms / 1000
    if (not hosts or len(hosts) > bounds.max_partitions or len(snapshots) > bounds.max_nodes
            or len({host.host_id for host in hosts}) != len(hosts)
            or len({snapshot.source_id for snapshot in snapshots}) != len(snapshots)):
        raise DataflowError('INVALID_CONTRACT', 'Source access membership exceeds its original unique bounds')
    access_bindings = {} if access_bindings is None else access_bindings
    if not isinstance(access_bindings, Mapping) or set(access_bindings) - {s.source_id for s in snapshots}:
        raise DataflowError('INVALID_CONTRACT', 'Access declaration differs from original source membership')
    json_memory(thaw_json(access_bindings), maximum=bounds.max_resident_bytes)
    domains = {}
    granted = {host.host_id: set(host.source_domains) for host in hosts}
    for snapshot in snapshots:
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Source access preparation deadline expired')
        declared = access_bindings.get(snapshot.source_id)
        probe_failures = []
        allowed = set(host.host_id for host in hosts)
        if declared is not None:
            if not isinstance(declared, Mapping) or set(declared) != {'domain_id', 'host_ids', 'binding_digest'}:
                raise DataflowError('INVALID_CONTRACT', 'Source deployment binding fields differ')
            identifier(declared['domain_id'])
            members = declared['host_ids']
            if (type(members) not in (list, tuple) or not members or len(members) > len(hosts)
                    or list(members) != sorted(set(members)) or set(members) - allowed
                    or declared['binding_digest'] != identity([snapshot.source_id, declared['domain_id'], list(members)])):
                raise DataflowError('FENCED', 'Source deployment binding is not closed over original source and hosts')
            allowed = set(members)
        if snapshot.kind == 'range':
            domain = identity(['source-runtime-access-v1', 'range'])
            permitted = tuple(host for host in hosts if host.runtime_revision and host.host_id in allowed)
        elif snapshot.kind in ('items', 'materialized'):
            if snapshot.manifest_ref is not None:
                if snapshot.manifest_ref.store_id != store.store_id or not store.inspect(snapshot.manifest_ref):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Source access requires its actual frozen material')
            domain = identity(['source-artifact-access-v1', store.store_id])
            permitted = tuple(host for host in hosts if host.runtime_revision and store.store_id in host.store_domains
                              and host.host_id in allowed)
        elif snapshot.kind in ('file', 'lance'):
            domain = source_access_scope(snapshot, store=store, bounds=bounds)
            payload = json.loads(encode_wire(snapshot, type_name='SourceSnapshot', bounds=bounds))
            permitted = []
            for host in hosts:
                if host.host_id not in allowed or store.store_id not in host.store_domains:
                    continue
                result = invoke_probe(host, request('source', payload, bounds), store=store, bounds=bounds,
                    deadline=deadline, provider=provider, retain_ref=snapshot.manifest_ref)
                facts = result.get('result', {})
                if (result.get('complete') is True and facts.get('complete') is True
                        and facts.get('source_id') == snapshot.source_id and facts.get('access_scope_digest') == domain
                        and facts.get('snapshot_digest') == identity(thaw_json(snapshot.immutable_identity))):
                    permitted.append(host)
                else:
                    probe_failures.append(result.get('code'))
        elif declared is not None:
            domain = declared['domain_id']
            permitted = tuple(host for host in hosts if host.host_id in allowed and host.runtime_revision)
        else:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Connector has no original deployment access binding')
        if not permitted:
            # An observed frozen-source mismatch is different from missing
            # deployment access. Only unanimous actual probes establish this;
            # one unavailable host must not be relabelled as changed content.
            if probe_failures and all(code == 'SOURCE_CHANGED' for code in probe_failures):
                raise DataflowError('SOURCE_CHANGED',
                    'Original source differs on every probed eligible host',
                    context={'source_id': snapshot.source_id})
            raise DataflowError('RESOURCE_INFEASIBLE', 'No original host proves this source access')
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Source access preparation deadline expired')
        domains[snapshot.source_id] = domain
        for host in hosts:
            granted[host.host_id].discard(domain)
        for host in permitted:
            granted[host.host_id].add(domain)
    return (tuple(replace(host, source_domains=tuple(sorted(granted[host.host_id]))) for host in hosts),
            MappingProxyType(domains))


class NativeBudgetGuard:
    """Bounded local sampling; failures stop only this owned execution.

    Threads share their host process, so RSS is a conservative whole-process
    observation. Sampling cannot prevent a third-party allocation between polls.
    """
    def __init__(self, limits):
        self.limits = dict(limits or {})
        self._next = 0.0
        self.peak_rss_bytes = 0

    def check(self):
        if not {'max_rss_bytes', 'cgroup_headroom_bytes'} & self.limits.keys():
            return
        now = time.monotonic()
        if now < self._next:
            return
        self._next = now + .1
        if 'max_rss_bytes' in self.limits:
            from demiflow.resources.process_observation import _read
            fields = _read('/proc/self/stat', maximum=8192).decode().rsplit(')', 1)[1].split()
            rss = int(fields[21]) * os.sysconf('SC_PAGE_SIZE')
            self.peak_rss_bytes = max(self.peak_rss_bytes, rss)
            if rss > self.limits['max_rss_bytes']:
                raise DataflowError('BUDGET_EXCEEDED', 'native host sampled RSS exceeds max_rss_bytes')
        if 'cgroup_headroom_bytes' in self.limits:
            from demiflow.execution.hosts.capacity import sample_cgroup_memory
            memory = sample_cgroup_memory()
            if memory and memory[0] + self.limits['cgroup_headroom_bytes'] >= memory[1]:
                raise DataflowError('RESOURCE_INFEASIBLE', 'native host lacks declared cgroup headroom')


def verify_host_domain(host, *, store, challenge, bounds, deadline=None, deadline_ms=None, provider=None):
    """Prove target reads, writes and optional locks in the original store."""
    from dataclasses import replace
    from .domain_probe import invoke_probe, request, verify_host_write
    from .reclamation import _probe_reclamation_domain
    from ..contracts.dataflow import thaw_json
    if deadline is None:
        duration = bounds.timeout_ms if deadline_ms is None else deadline_ms
        if type(duration) is not int or not 0 < duration < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Host proof needs a finite positive deadline')
        deadline = time.monotonic() + duration / 1000
    identifier(host.host_id)
    if store.store_id not in host.store_domains:
        raise DataflowError('INVALID_CONTRACT', 'Host cannot reach the declared store domain')
    verify_host_write(host, store=store, challenge=challenge, bounds=bounds,
                      deadline=deadline, provider=provider)
    result = invoke_probe(host, request('read', _ref_dict(challenge), bounds), store=store, bounds=bounds,
                          deadline=deadline, provider=provider, retain_ref=challenge)
    if result.get('complete') is not True or result['result'] != dict(digest=challenge.digest):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Host could not read the original artifact challenge')
    proof = DomainProof(host_id=host.host_id, store_id=store.store_id, challenge_digest=challenge.digest,
        namespace_digest=identity([store.store_id, result['root_v2']]), durable=True)
    try:
        online = _probe_reclamation_domain(host, store=store, challenge=challenge, bounds=bounds,
                                           deadline=deadline, provider=provider)
    except DataflowError as error:
        if error.code not in {'DEADLINE_EXCEEDED', 'BUDGET_EXCEEDED', 'RESOURCE_INFEASIBLE', 'UNSUPPORTED_CAPABILITY'}:
            raise
        online = False
    if online:
        proof = replace(proof, online_reclamation=True, **thaw_json(store.reclamation_binding))
    return proof


from .store_capabilities import store_reclamation_binding, external_content_namespace


def verify_external_content_domain(host, *, declaration, challenge_ref, store, bounds, deadline, provider=None):
    """Observe the sealed persistent provider using its original immutable nonce."""
    from dataclasses import asdict
    from demiflow.objects import ObjectRef, validate_external_content_declaration
    from .domain_probe import invoke_probe, request, remaining
    if type(challenge_ref) is not ObjectRef:
        raise DataflowError('INVALID_CONTRACT', 'External proof requires its original ObjectRef challenge')
    try:
        original = validate_external_content_declaration(declaration)
    except (TypeError, ValueError) as error:
        raise DataflowError('INVALID_CONTRACT', 'External proof requires its sealed provider declaration') from error
    remaining(deadline)
    with store.file_slots(3):
        namespace = external_content_namespace(original['store_identity'], deadline=deadline)
    payload = dict(provider=original['provider'], store_identity=dict(original['store_identity']),
                   challenge_ref=asdict(challenge_ref))
    observed = invoke_probe(host, request('external_read', payload, bounds), store=store,
                            bounds=bounds, deadline=deadline, provider=provider)
    if (observed.get('complete') is not True or observed.get('result') != {
            'namespace_digest': namespace, 'challenge_digest': challenge_ref.sha256}):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Host could not prove the original external content domain')
    with store.file_slots(3):
        if external_content_namespace(original['store_identity'], deadline=deadline) != namespace:
            raise DataflowError('FENCED', 'Driver external root changed during its host proof')
    remaining(deadline)
    return DomainProof(host_id=host.host_id, store_id=original['store_identity']['store_id'],
        challenge_digest=challenge_ref.sha256, namespace_digest=namespace, durable=True)


def _publication_observer(store, *, deadline, provider):
    """Identify the current participant without manufacturing an executable host."""
    from .store_capabilities import collector_host_id, _driver_provider_identity
    from .domain_probe import _OriginalCollectorProbe, _OriginalDriverProbe, _check_driver_probe
    from ..seal.program_identity import platform_identity
    if provider is not None:
        kind, host_id, origin = _driver_provider_identity(provider, deadline=deadline)
        observer = _OriginalDriverProbe(provider, kind, host_id, origin, store.store_id)
        _check_driver_probe(observer, store, deadline=deadline)
        return observer
    binding = store.reclamation_binding
    actual = collector_host_id(binding, deadline=deadline)
    descriptor = HostDescriptor(host_id=actual, provider=binding['root_identity']['provider_id'],
        runtime_revision=platform_identity(), store_domains=(store.store_id,),
        logical_resources={}, isolation_capabilities=())
    return _OriginalCollectorProbe(descriptor, binding)


def current_publication_host(*, worker_host, deadline):
    """Observe this Driver through its run's original admitted Worker host.

    ``worker_host`` is borrowed from the live RunContext, not reconstructed
    from a provider name. The returned host ID is a physical observation only;
    the journal still authenticates the original scope, target and domain proof.
    This neither allocates a provider nor requires artifact GC capability.
    ``deadline`` is the caller's original finite monotonic deadline.
    """
    from ..contracts.dataflow import WorkerHostRef
    from .domain_probe import remaining
    from .pipeline_deployment import PipelineWorkerDeployment, resolve_run_worker
    from .native_deployment import NativeWorkerDeployment
    if (type(deadline) not in (int, float) or not math.isfinite(deadline)
            or deadline <= 0):
        raise DataflowError('INVALID_CONTRACT', 'Driver observation requires its original finite deadline')
    remaining(deadline)
    if type(worker_host) is not WorkerHostRef:
        raise DataflowError('FENCED', 'Publication requires the original admitted Worker host')
    worker_host.__post_init__()
    control = worker_host.control
    if worker_host.provider == 'ray_core':
        from .ray_connection import validate_ray_connection
        connection = validate_ray_connection(control)
        if connection.deployment is None:
            if worker_host.deployment_ref is not None:
                raise DataflowError('FENCED', 'Publication connection lost its original deployment')
        elif (type(connection.deployment) is not PipelineWorkerDeployment
                or connection.deployment.provider != 'ray_core'
                or resolve_run_worker(worker_host.deployment_ref) is not connection.deployment):
            raise DataflowError('FENCED', 'Publication connection differs from its original deployment')
        import ray
        host_id = 'ray-' + ray.get_runtime_context().get_node_id()
        validate_ray_connection(connection)
    else:
        original = resolve_run_worker(worker_host.deployment_ref)
        provider = ('native_remote' if type(original) is NativeWorkerDeployment
                    else original.provider if type(original) is PipelineWorkerDeployment else None)
        if control is not original or provider != worker_host.provider:
            raise DataflowError('FENCED', 'Publication differs from the original installed Worker host')
        if provider == 'local':
            host_id = 'local'
        elif provider == 'native_remote':
            from demiflow.resources.process_observation import machine_identity
            host_id = identity(['demiflow-native-host-v1', machine_identity()])
        else:
            raise DataflowError('FENCED', 'Publication has no original installed Worker host')
    remaining(deadline)
    return host_id


def verify_external_publication_domain(*, declaration, challenge_ref, store, bounds, deadline, provider=None):
    """Prove this actual Driver can read the originally declared persistent root.

    The original installed provider identifies the participant. An existing
    collector binding is additionally checked, but is not a prerequisite for
    ordinary publication. The nonce and full content proof remain external.
    """
    observer = _publication_observer(store, deadline=deadline, provider=provider)
    return verify_external_content_domain(observer, declaration=declaration,
        challenge_ref=challenge_ref, store=store, bounds=bounds, deadline=deadline, provider=provider)


def _publication_worker_host(store, *, worker_host, deadline):
    from .store_capabilities import collector_host_id
    host_id = current_publication_host(worker_host=worker_host, deadline=deadline)
    binding = store.reclamation_binding
    if binding is not None:
        if (binding['root_identity']['provider_id'] != worker_host.provider
                or collector_host_id(binding, deadline=deadline) != host_id):
            raise DataflowError('FENCED', 'Publication observer differs from its original collector binding')
    return host_id


def verify_owned_content_domain(*, resource, store, bounds, deadline, provider=None, worker_host=None):
    """Observe the actual Driver and one registered run object's physical root.

    No new nonce is written: the original charged owner marker is inspected.
    Pass either the original admitted ``worker_host`` or installed ``provider``;
    conflicting inputs are rejected. Both paths preserve the caller's finite
    deadline, namespace/FD checks and optional original collector binding.
    The returned proof grants no GC authority. Registration, typed material
    ownership and reclamation remain with 14/15.
    """
    import hashlib
    from .domain_probe import _check_collector_probe, _check_driver_probe, _OriginalDriverProbe, remaining
    from .store_capabilities import owned_content_namespace
    from ..storage.object_resources import owner_bytes
    from ..contracts.record_codec import admit_workspace
    if provider is not None and worker_host is not None:
        raise DataflowError('INVALID_CONTRACT', 'Publication requires one original host authority')
    if worker_host is not None:
        host_id = _publication_worker_host(store, worker_host=worker_host, deadline=deadline)
    else:
        observer = _publication_observer(store, deadline=deadline, provider=provider)
        host_id = observer.host_id
    admit_workspace(8192, bounds)
    # Root + marker remain open while a second no-follow walk checks the path.
    with store.file_slots(4):
        namespace = owned_content_namespace(resource, deadline=deadline)
    if worker_host is not None:
        if _publication_worker_host(store, worker_host=worker_host, deadline=deadline) != host_id:
            raise DataflowError('FENCED', 'Publication observer lost its original Driver identity')
    else:
        check = _check_driver_probe if type(observer) is _OriginalDriverProbe else _check_collector_probe
        check(observer, store, deadline=deadline)
    remaining(deadline)
    return DomainProof(host_id=host_id, store_id=resource['root_id'],
        challenge_digest=hashlib.sha256(owner_bytes(resource)).hexdigest(),
        namespace_digest=namespace, durable=True)


def verify_child_process_fact(*, worker_host, allocation, intent_id, birth=None, exit_proof=None, bounds, deadline):
    """Verify original child birth/tree exit through the admitted provider connection."""
    from .child_facts import verify_child_process_fact as verify
    return verify(worker_host=worker_host,allocation=allocation,intent_id=intent_id,birth=birth,
                  exit_proof=exit_proof,bounds=bounds,deadline=deadline)


def resolve_data_location(ref: "ArtifactRef", *, host: "HostDescriptor", store: "ArtifactStore") -> DataLocation:
    identifier(ref.digest)
    if store.store_id not in host.store_domains:
        raise DataflowError("INVALID_CONTRACT", "host cannot reach the artifact domain")
    temporary_locator = None
    # No ray.put occurred. A digest-shaped fake ObjectRef is not a location.
    if not store.inspect(ref):
        raise DataflowError("UNKNOWN_EFFECT", "durable artifact is not readable on this host")
    return DataLocation(domain=store.store_id, temporary_locator=temporary_locator, durable_ref=ref)



def instance_control_requirements(graph, stages, *, bounds):
    """Project08's actual physical lifecycle costs without probing a host."""
    from .instance_control import instance_control_requirements as project
    return project(graph, stages, bounds=bounds)


def control_carrier_requirements(execution, *, bounds, hosts=()):
    """Expose the passive original transport specification to 04/03 callers."""
    from .control_carrier import control_carrier_requirements as project
    return project(execution, bounds=bounds, hosts=hosts)


def driver_control_raw_window(policy):
    """Read the same original transport specification used by passive planning."""
    from .control_carrier import requirements
    value = requirements(policy.provider, policy.worker_mode)
    if value is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Unknown original control carrier')
    return value['raw_window_bytes']
