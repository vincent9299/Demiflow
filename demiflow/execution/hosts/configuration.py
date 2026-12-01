"""Bind actual host providers, capacity probes and runtime memory safeguards."""
from __future__ import annotations

import hashlib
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
    return binding

def driver_resources(action: "RunAction", policy: RuntimePolicy, *, store=None, bounds=None):
    from demiflow.resources.manager import ManagerBounds, ResourceManager
    from demiflow.execution.hosts.run_state import RunResourceState
    run = action.context
    root = run.directory.with_name(run.directory.name + "-driver-resources")
    state = RunResourceState(run.journal)
    if policy.provider == "native_remote":
        from demiflow.execution.hosts.native_provider import NativeWorkerProvider
        deployment = getattr(run, '_native_worker_deployment', None)
        if deployment is None or store is None or bounds is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Native Worker services require a trusted bound deployment')
        topology = getattr(run, '_native_worker_topology', None)
        if topology is None:
            topology = deployment.open_run(run, store=store, policy=policy, bounds=bounds)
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
    else:
        raise DataflowError("INVALID_CONTRACT", "unsupported provider: " + str(policy.provider))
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

def driver_hosts(action: "RunAction", policy: RuntimePolicy, store: RunArtifactStore,
                  bounds: Bounds, *, provider=None) -> tuple[HostDescriptor, ...]:
    run = action.context
    revision = run.journal.recovery_identity()["platform_revision"]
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
        hosts = _ray_hosts(policy, revision, provider=provider)
    elif policy.provider == "native_remote":
        if provider is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Native hosts require prior deployment authentication')
        return provider.hosts
    else:
        raise DataflowError("INVALID_CONTRACT", "unsupported provider: " + str(policy.provider))
    challenge_bytes = identity({"run_id": run.ref.run_id, "store_id": policy.store_id}).encode()
    challenge = store.put(iter([challenge_bytes]), max_bytes=len(challenge_bytes),
                          media_type="application/octet-stream")
    verified = []
    for host in hosts:
        proof = verify_host_domain(host, store=store, challenge=challenge, bounds=bounds)
        if host.provider == 'local':
            from dataclasses import replace
            from demiflow.execution.hosts.reclamation import local_reclamation_proof
            from demiflow.execution.contracts.dataflow import thaw_json
            from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
            try:
                binding = local_reclamation_proof(action, host, store=store, bounds=bounds,
                    deadline_ms=min(bounds.timeout_ms, policy.control_timeout_ms))
            except ExecutionBudgetExceeded:
                binding = None  # Optional capability never borrows more than the original allowance.
            except DataflowError as error:
                if error.code == 'DEADLINE_EXCEEDED':
                    # An optional capability's shorter control deadline is not
                    # the run's execution deadline. Preserve actual run stop.
                    run.check_stop()
                elif error.code not in ('UNSUPPORTED_CAPABILITY', 'BUDGET_EXCEEDED'):
                    raise
                binding = None
            if binding is not None:
                proof = replace(proof, online_reclamation=True, **thaw_json(binding))
                run.journal.bind_source(run.fence, identity(['artifact-reclamation-binding-v1', store.store_id]),
                                        thaw_json(binding))
                host = replace(host, online_reclamation_domains=(store.store_id,))
        verified.append(host)
    return tuple(verified)

def _ray_hosts(policy: RuntimePolicy, revision: str, *, provider=None) -> tuple[HostDescriptor, ...]:
    from demiflow.execution.hosts.ray_endpoints import require_ray_core
    ray = require_ray_core()
    if not ray.is_initialized():
        raise DataflowError("UNSUPPORTED_CAPABILITY", "Ray Core cluster is not initialized")
    hosts = []
    for node in ray.nodes():
        if not node.get("Alive"):
            continue
        host_id = "ray-" + node["NodeID"]
        admitted_gpus = provider.device_host_capacity(host_id) if provider is not None else 0
        hosts.append(HostDescriptor(
            host_id=host_id, provider="ray_core", runtime_revision=revision,
            store_domains=(policy.store_id,),
            logical_resources={"cpu_millis": float(node.get("Resources", {}).get("CPU", 1)) * 1000,
                               "memory_bytes": float(node.get("Resources", {}).get("memory", 1024 ** 3)),
                               "gpu": min(float(node.get("Resources", {}).get("GPU", 0)), admitted_gpus)},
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


def source_access_domains(hosts, snapshots, *, store, bounds, deadline_ms, access_bindings=None):
    """Prove source access separately from artifact readability on actual hosts.

    Range needs the already verified runtime. Frozen literal/materialized
    inputs use that runtime and the already probed artifact namespace; a
    manifest, when present, must actually exist. No reader, connector factory,
    SQL statement or business callback is executed by this declaration query.

    Unsupported access proofs are explicit: callers may keep their established
    whole path, but may not claim a chunk/source-domain proof from that fallback.
    File/Lance and connector deployment probes must supply their full original
    access evidence before they can enter this closed capability set.
    """
    from dataclasses import replace
    from types import MappingProxyType
    if type(deadline_ms) is not int or not 0 < deadline_ms < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'Source access needs one finite positive deadline')
    deadline = time.monotonic() + deadline_ms / 1000
    if (not hosts or len(hosts) > bounds.max_partitions or len(snapshots) > bounds.max_nodes
            or len({host.host_id for host in hosts}) != len(hosts)
            or len({snapshot.source_id for snapshot in snapshots}) != len(snapshots)):
        raise DataflowError('INVALID_CONTRACT', 'Source access membership exceeds its original unique bounds')
    if access_bindings:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Connector deployment access requires its original provider probe')
    supported = {'range', 'items', 'materialized'}
    if any(snapshot.kind not in supported for snapshot in snapshots):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Source access has no complete provider probe for this source kind')
    domains = {}
    granted = {host.host_id: set(host.source_domains) for host in hosts}
    for snapshot in snapshots:
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Source access preparation deadline expired')
        if snapshot.kind == 'range':
            domain = identity(['source-runtime-access-v1', 'range'])
            permitted = tuple(host for host in hosts if host.runtime_revision)
        else:
            if snapshot.manifest_ref is not None:
                if snapshot.manifest_ref.store_id != store.store_id or not store.inspect(snapshot.manifest_ref):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Source access requires its actual frozen material')
            domain = identity(['source-artifact-access-v1', store.store_id])
            permitted = tuple(host for host in hosts if host.runtime_revision and store.store_id in host.store_domains)
        if not permitted:
            raise DataflowError('RESOURCE_INFEASIBLE', 'No original host proves this source access')
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Source access preparation deadline expired')
        domains[snapshot.source_id] = domain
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


def verify_host_domain(host: "HostDescriptor", *, store: "ArtifactStore",
                       challenge: "ArtifactRef", bounds: "Bounds") -> DomainProof:
    identifier(host.host_id)
    if store.store_id not in host.store_domains:
        raise DataflowError("INVALID_CONTRACT", "host cannot reach the store domain")
    if host.provider == 'ray_core':
        import ray
        from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
        if not host.host_id.startswith('ray-'):
            raise DataflowError('INVALID_CONTRACT', 'Ray host lacks an actual node identity')
        task = ray.remote(num_cpus=0, max_retries=0)(_probe_read_domain).options(
            scheduling_strategy=NodeAffinitySchedulingStrategy(host.host_id[4:], soft=False))
        future = task.remote(str(store.root), store.store_id, _ref_dict(challenge),
                             bounds.max_control_bytes)
        try:
            proof = ray.get(future, timeout=bounds.timeout_ms / 1000)
        except Exception as exc:
            ray.cancel(future, force=True)
            raise DataflowError('RESOURCE_INFEASIBLE',
                'Ray host cannot prove access to the sealed runtime and durable store') from exc
        if proof['node_id'] != host.host_id[4:]:
            raise DataflowError('CODE_MISMATCH', 'Remote node differs from its declaration')
        if proof['digest'] != challenge.digest:
            raise DataflowError('CORRUPT_ARTIFACT', 'Remote read-domain challenge differs')
    raw = b"".join(store.read(challenge, max_bytes=bounds.max_spill_bytes))
    if hashlib.sha256(raw).hexdigest() != challenge.digest:
        raise DataflowError("INVALID_CONTRACT", "challenge bytes differ from the declared digest")
    if not store.inspect(challenge):
        raise DataflowError("UNKNOWN_EFFECT", "challenge is not durably present")
    namespace_digest = identity({"store_id": store.store_id, "host_id": host.host_id,
                                 "domains": list(host.store_domains)})
    return DomainProof(host_id=host.host_id, store_id=store.store_id,
                       challenge_digest=challenge.digest, namespace_digest=namespace_digest, durable=True)

def _probe_read_domain(root, store_id, challenge, max_bytes):
    """Executed on the specified Ray node without creating a run or journal."""
    import ray
    from demiflow.execution.storage.objects import _no_symlink
    if challenge['key'] != challenge['digest'] or challenge['size_bytes'] > max_bytes:
        raise ValueError('Unsupported read-domain challenge')
    identifier(store_id)
    identifier(challenge['digest'])
    path = Path(root) / store_id / 'objects' / challenge['key']
    _no_symlink(path)
    with path.open('rb') as stream:
        raw = stream.read(max_bytes + 1)
    if len(raw) != challenge['size_bytes']:
        raise ValueError('Remote challenge size differs')
    return {'node_id': ray.get_runtime_context().get_node_id(),
            'digest': hashlib.sha256(raw).hexdigest()}

def resolve_data_location(ref: "ArtifactRef", *, host: "HostDescriptor", store: "ArtifactStore") -> DataLocation:
    identifier(ref.digest)
    if store.store_id not in host.store_domains:
        raise DataflowError("INVALID_CONTRACT", "host cannot reach the artifact domain")
    temporary_locator = None
    # No ray.put occurred. A digest-shaped fake ObjectRef is not a location.
    if not store.inspect(ref):
        raise DataflowError("UNKNOWN_EFFECT", "durable artifact is not readable on this host")
    return DataLocation(domain=store.store_id, temporary_locator=temporary_locator, durable_ref=ref)


def driver_control_raw_window(policy):
    """Original carrier's indivisible driver receive window, before any read.

    Local process reads grow in original 64 KiB pieces. Native and Ray pulls
    transfer one original bounded aggregate and must reserve it before pulling.
    Same-process delivery transfers already immutable objects without a raw copy.
    """
    if policy.provider == 'local':
        if policy.worker_mode == 'thread':
            return 0
        from .worker_bootstrap import _CONTROL_READ_CHUNK
        return _CONTROL_READ_CHUNK + 4
    if policy.provider == 'native_remote':
        from .remote_session import MAX_FRAME_BYTES, MAX_WORKER_CONTROL_BYTES
        return MAX_FRAME_BYTES + MAX_WORKER_CONTROL_BYTES
    if policy.provider == 'ray_core':
        from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
        # One original pending mailbox pull can coexist with its K3 reply.
        return 2 * MAX_DOCUMENT_BYTES
    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Unknown original control carrier')
