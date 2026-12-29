"""Assemble one action's driver services on its existing journal and store."""
from __future__ import annotations

import time
from demiflow.execution.contracts.dataflow import Bounds, DriverServices, RuntimePolicy
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.staging import DriverArtifactPort
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.hosts.configuration import driver_resources, driver_hosts


def admitted_worker_host(request):
    """Authenticate the one live run admission before deriving its provider."""
    from demiflow.execution.contracts.dataflow import WorkerHostRef
    from demiflow.execution.contracts.recovery_contract import identity
    run = request.action.context
    host = request.worker_host_ref
    binding = (run.ref.run_id, run.attempt, run.fence,
               identity(run.execution.durable_value() if run.execution is not None else None))
    if (type(host) is not WorkerHostRef or host is not run.worker_host
            or host.execution_binding != run.execution_binding
            or host.execution_binding != binding):
        raise DataflowError('FENCED', 'Action host is not the original admitted run binding')
    return host


def _domain_proof_callbacks(action, store, bounds, *, deadline):
    """Persist only 08's real observations in the original fenced source facts."""
    import json
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow import ArtifactRef, DomainProof
    from demiflow.execution.contracts.dataflow_codec import (
        artifact_reference_fields, decode_wire_document, encode_wire,
    )
    from demiflow.execution.contracts.record_codec import admit_workspace, decode_metadata
    from demiflow.execution.contracts.recovery_contract import document, identity
    from demiflow.execution.hosts.endpoints import _startup_remaining
    run = action.context

    def key(host):
        return identity(['artifact-domain-proof-v1', action.action_id, store.store_id, host.host_id])

    def reserve_raw(size):
        if type(size) is not int or not 0 <= size <= bounds.max_control_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Original domain proof exceeds its control envelope')
        # Startup precedes the graph's control subdivision. Bound this one
        # original SQL read before transfer; do not create a second account.
        admit_workspace(4096 + 6 * size, bounds)

    def decode(raw):
        encoded = raw.encode('utf-8') if type(raw) is str else raw
        reserve_raw(len(encoded))
        return decode_metadata(encoded, bounds, retained=4096 + 6 * len(encoded))

    reader = SimpleNamespace(reserve_raw=reserve_raw, decode=decode)

    def read(host):
        _startup_remaining(deadline)
        value = run.journal.source_binding(key(host), memory_admission=reader)
        _startup_remaining(deadline)
        if value is None:
            return None
        if (type(value) is not dict or set(value) != {
                'schema', 'action_id', 'store_id', 'host_id', 'challenge_ref', 'proof'}
                or (value['schema'], value['action_id'], value['store_id'], value['host_id']) != (
                    'demiflow.artifact_domain_proof.v1', action.action_id, store.store_id, host.host_id)
                or type(value['challenge_ref']) is not dict or set(value['challenge_ref']) != {
                    'digest', 'size_bytes', 'store_id', 'key', 'media_type'}):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Original domain proof has different fixed coordinates')
        challenge = ArtifactRef(**value['challenge_ref'])
        proof = decode_wire_document(value['proof'], type_name='DomainProof', bounds=bounds)
        validate(host, challenge, proof)
        return challenge, proof

    def validate(host, challenge, proof):
        if (type(challenge) is not ArtifactRef or type(proof) is not DomainProof
                or challenge.size_bytes != 32 or challenge.store_id != store.store_id
                or (proof.host_id, proof.store_id, proof.challenge_digest) != (
                    host.host_id, store.store_id, challenge.digest)):
            raise DataflowError('FENCED', 'Domain proof differs from its original host and challenge')

    def record(host, challenge, proof):
        _startup_remaining(deadline)
        validate(host, challenge, proof)
        prior = read(host)
        if prior is not None and prior != (challenge, proof):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Original host domain capability changed')
        value = dict(schema='demiflow.artifact_domain_proof.v1', action_id=action.action_id,
            store_id=store.store_id, host_id=host.host_id,
            challenge_ref=artifact_reference_fields(challenge),
            proof=json.loads(encode_wire(proof, type_name='DomainProof', bounds=bounds)))
        document(value, bounds.max_control_bytes)
        _startup_remaining(deadline)
        run.journal.bind_source(run.fence, key(host), value)
        _startup_remaining(deadline)

    return read, record


def make_driver_services(action: "RunAction", *, policy: RuntimePolicy, bounds: Bounds,
                         deployment, exchange_shared_min_bytes: int = 1 << 20, deadline=None,
                         purpose='execute') -> DriverServices:
    """Assemble original owners for execution or confirmed-result verification.

    confirmed_results opens only the original store and action journal service.
    Its resources field is absent (None), hosts are empty and it cannot grant
    work; 13 must still authenticate a final result before 03 exposes a reader.
    """
    from .dataflow import _retain_cleanup_error
    if not isinstance(policy, RuntimePolicy):
        raise DataflowError("INVALID_CONTRACT", "policy must be a RuntimePolicy")
    if not isinstance(bounds, Bounds):
        raise DataflowError("INVALID_CONTRACT", "bounds must be a Bounds")
    if purpose not in ('execute', 'confirmed_results'):
        raise DataflowError('INVALID_CONTRACT', 'Unknown driver service purpose')
    if type(exchange_shared_min_bytes) is not int or not 0 < exchange_shared_min_bytes < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'exchange_shared_min_bytes must be a positive int63')
    if deadline is None:
        deadline = time.monotonic() + min(bounds.timeout_ms, policy.control_timeout_ms) / 1000
    from demiflow.execution.hosts.endpoints import _startup_remaining
    _startup_remaining(deadline)
    run = action.context
    port = DriverArtifactPort(action, bounds=bounds)
    store = RunArtifactStore(root=run.directory / ".dataflow-store", store_id=policy.store_id,
                             journal=port, bounds=bounds)
    journal_service = None
    try:
        if purpose == 'confirmed_results':
            journal_service = DriverJournalService(action, store=store, bounds=bounds)
            return DriverServices(action=action, journal_service=journal_service, store=store,
                resources=None, policy=policy, bounds=bounds, hosts=(),
                clock_ms=lambda: int(time.time() * 1000),
                exchange_shared_min_bytes=exchange_shared_min_bytes)
        from demiflow.execution.hosts.configuration import store_reclamation_binding
        from demiflow.execution.contracts.recovery_contract import identity
        from demiflow.execution.contracts.dataflow import thaw_json
        if action.replaying and run.journal.source_binding(action.action_id + "-dataflow-sealed") is not None:
            from dataclasses import replace
            from demiflow.execution.seal.plan import load_dataflow
            _, physical, _ = load_dataflow(run.directory, action.action_id, store=store, bounds=bounds)
            policy = replace(policy, worker_mode=physical.policy.worker_mode)
        resources, job_resources, job_gpu = driver_resources(action, policy,
            deployment=deployment, store=store, bounds=bounds, deadline=deadline)
        binding = store_reclamation_binding(store, provider=resources.provider)
        binding_key = identity(['artifact-reclamation-binding-v1', store.store_id])
        original_binding = run.journal.source_binding(binding_key)
        plain_binding = None if binding is None else thaw_json(binding)
        if original_binding is not None and original_binding != plain_binding:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Original store provider capability declaration changed')
        if binding is not None:
            final = RunArtifactStore(root=store.root, store_id=store.store_id, journal=port,
                                     bounds=bounds, reclamation_binding=binding)
            try:
                store.close()
            except BaseException as failure:
                try:
                    final.close()
                except BaseException as cleanup:
                    _retain_cleanup_error(failure, cleanup, 'Replacement store cleanup also failed: ')
                raise
            store = final
        from demiflow.execution.hosts.endpoints import _startup_remaining
        read_proof, record_proof = _domain_proof_callbacks(action, store, bounds, deadline=deadline)
        peers = []
        hosts = driver_hosts(action, policy, store, bounds, provider=resources.provider,
                             deadline_ms=_startup_remaining(deadline),
                             read_domain_proof=read_proof, record_domain_proof=record_proof, peer_facts_out=peers)
        _startup_remaining(deadline)
        if binding is not None:
            # A prior database declaration is not today's host visibility proof.
            run.journal.bind_source(run.fence, binding_key, plain_binding)
        journal_service = DriverJournalService(action, store=store, bounds=bounds,
                                               request_shares=run.get_request_shares(bounds=bounds))
        return DriverServices(action=action, journal_service=journal_service, store=store,
                              resources=resources, policy=policy, bounds=bounds, hosts=hosts,
                              peer_control_hosts=tuple(peers),
                              clock_ms=lambda: int(time.time() * 1000), job_resources=job_resources, job_gpu=job_gpu,
                              diagnostics=getattr(run.execution, 'diagnostics', ()),
                              diagnostic_buffer_bytes=getattr(run.execution, 'diagnostic_buffer_bytes', 0),
                              exchange_shared_min_bytes=exchange_shared_min_bytes)
    except BaseException as failure:
        cleanups = [store.close]
        if journal_service is not None:
            cleanups.insert(0, lambda: journal_service.close(deadline_ms=bounds.timeout_ms))
        for close in cleanups:
            try:
                close()
            except BaseException as cleanup:
                _retain_cleanup_error(failure, cleanup, 'Driver service cleanup also failed: ')
        raise


def resolve_action_runtime(request):
    """Intersect the frozen action settings with the run and per-action ceilings."""
    host = admitted_worker_host(request)
    execution = request.execution
    if host.provider != 'local' and execution.worker_mode_explicit and execution.worker_mode == 'thread':
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Thread mode requires a local Worker deployment')
    options = {}
    if execution.workers is not None:
        options['max_active_workers'] = execution.workers
    if execution.memory_bytes is not None:
        options['memory_bytes'] = execution.memory_bytes
    if execution.default_partitions is not None:
        options['default_partitions'] = execution.default_partitions
    run = request.action.context
    if execution.limits is None:
        # Internal callers may construct a request and supply policy separately.
        # The SDK path always snapshots the active limits at admission.
        limits = dict(run.limits)
        explicit = set(run.explicit_limits)
    else:
        limits = dict(execution.limits)
        explicit = set(execution.explicit_limits)
    mode = select_worker_mode(request.source, request.plan, execution,
                              provider=host.provider, limits=limits)
    if mode is not None:
        options['worker_mode'] = mode
    from demiflow.execution.contracts.dataflow import EXECUTION_LIMITS, execution_ceilings
    ceilings = execution_ceilings(request.arguments.get(EXECUTION_LIMITS))
    from demiflow.execution.scheduler.native_limits import resolve_action_limits
    return resolve_action_limits(options=options, limits=limits, explicit=explicit, ceilings=ceilings,
        declared=dict(execution.native_resources) if execution.native_resources is not None else None,
        native_inherited=execution.native_resources_inherited,
        provider=host.provider)


def select_worker_mode(source, plan, execution, *, provider, limits):
    """Select a mode from passive declarations; grant no host execution rights."""
    if provider != 'local':
        return None
    if execution.worker_mode_explicit:
        return execution.worker_mode
    from demiflow.planning.dataflow_compile import expand_relational_inputs
    from demiflow.data.plan import MapOp, BoundMapOp
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    _, bounds = resolve_runtime_policy({}, limits, provider='local')
    pending = [(source, plan, ())]
    count = 0
    while pending:
        source, plan, path = pending.pop()
        count += 1 + len(plan.operations)
        if count > bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'thread mode selection exceeds graph budget')
        for operation in plan.operations:
            stream = operation.stream_options if isinstance(operation, (MapOp, BoundMapOp)) else None
            if stream is not None and stream.execution == 'thread':
                return 'thread'
        pending.extend((b.source, b.plan, b.path) for b in expand_relational_inputs(source, path=path, bounds=bounds))
    return execution.worker_mode or 'process'
