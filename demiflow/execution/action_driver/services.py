"""Assemble one action's driver services on its existing journal and store."""
from __future__ import annotations

import time
from demiflow.execution.contracts.dataflow import Bounds, DriverServices, RuntimePolicy
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.staging import DriverArtifactPort
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.hosts.configuration import driver_resources, driver_hosts


def make_driver_services(action: "RunAction", *, policy: RuntimePolicy, bounds: Bounds,
                         exchange_shared_min_bytes: int = 1 << 20) -> DriverServices:
    if not isinstance(policy, RuntimePolicy):
        raise DataflowError("INVALID_CONTRACT", "policy must be a RuntimePolicy")
    if not isinstance(bounds, Bounds):
        raise DataflowError("INVALID_CONTRACT", "bounds must be a Bounds")
    if type(exchange_shared_min_bytes) is not int or not 0 < exchange_shared_min_bytes < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'exchange_shared_min_bytes must be a positive int63')
    run = action.context
    port = DriverArtifactPort(action, bounds=bounds)
    store = RunArtifactStore(root=run.directory / ".dataflow-store", store_id=policy.store_id,
                             journal=port, bounds=bounds)
    journal_service = None
    try:
        if action.replaying and run.journal.source_binding(action.action_id + "-dataflow-sealed") is not None:
            from dataclasses import replace
            from demiflow.execution.seal.plan import load_dataflow
            _, physical, _ = load_dataflow(run.directory, action.action_id, store=store, bounds=bounds)
            policy = replace(policy, worker_mode=physical.policy.worker_mode)
        resources, job_resources, job_gpu = driver_resources(action, policy, store=store, bounds=bounds)
        hosts = driver_hosts(action, policy, store, bounds, provider=resources.provider)
        if hosts and all(store.store_id in host.online_reclamation_domains for host in hosts):
            from demiflow.execution.contracts.recovery_contract import identity
            binding = run.journal.source_binding(identity(['artifact-reclamation-binding-v1', store.store_id]))
            if binding is None:
                raise DataflowError('FENCED', 'Verified reclamation hosts lack their original capability binding')
            # Preparation owns this idle bootstrap writer; all challenge I/O
            # has ended. Reopen through the original constructor so the physical
            # root and read-only capability property are bound together.
            store.close()
            store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id=policy.store_id,
                                     journal=port, bounds=bounds, reclamation_binding=binding)
        journal_service = DriverJournalService(action, store=store, bounds=bounds,
                                               request_shares=getattr(run, 'request_shares', None))
        return DriverServices(action=action, journal_service=journal_service, store=store,
                              resources=resources, policy=policy, bounds=bounds, hosts=hosts,
                              clock_ms=lambda: int(time.time() * 1000), job_resources=job_resources, job_gpu=job_gpu,
                              diagnostics=getattr(run.execution, 'diagnostics', ()),
                              diagnostic_buffer_bytes=getattr(run.execution, 'diagnostic_buffer_bytes', 0),
                              exchange_shared_min_bytes=exchange_shared_min_bytes)
    except BaseException as failure:
        try:
            if journal_service is not None:
                journal_service.close(deadline_ms=bounds.timeout_ms)
            store.close()
        except BaseException as cleanup:
            failure.add_note('Driver store cleanup failed: ' + str(cleanup))
        raise


def resolve_action_runtime(request):
    """Intersect the frozen action settings with the run and per-action ceilings."""
    execution = request.execution
    if request.provider != 'local' and execution.worker_mode_explicit and execution.worker_mode == 'thread':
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
    mode = select_worker_mode(request, limits)
    if mode is not None:
        options['worker_mode'] = mode
    from demiflow.execution.contracts.dataflow import EXECUTION_LIMITS, execution_ceilings
    ceilings = execution_ceilings(request.arguments.get(EXECUTION_LIMITS))
    aggregate_sizes = None
    if request.kind == 'aggregate' and not request.action.replaying:
        batch_rows = limits['batch_rows']
        aggregate_sizes = (
            execution.block_size if execution.block_size is not None else batch_rows,
            batch_rows, execution.batch_rows if execution.batch_rows is not None else batch_rows,
        )
    from demiflow.execution.scheduler.native_limits import resolve_action_limits
    return resolve_action_limits(options=options, limits=limits, explicit=explicit, ceilings=ceilings,
        declared=dict(execution.native_resources) if execution.native_resources is not None else None,
        native_inherited=execution.native_resources_inherited, aggregate_sizes=aggregate_sizes,
        provider=request.provider)


def select_worker_mode(request, limits):
    """Explicit streaming thread scopes select a local host unless overridden."""
    if request.provider != 'local':
        return None
    execution = request.execution
    if execution.worker_mode_explicit:
        return execution.worker_mode
    from demiflow.planning.dataflow_compile import expand_relational_inputs, expand_operation_inputs
    from demiflow.data.plan import AsyncMapOp, MapOp, BoundMapOp
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    _, bounds = resolve_runtime_policy({}, limits, provider='local')
    pending = [(request.source, request.plan, ())]
    count = 0
    while pending:
        source, plan, path = pending.pop()
        count += 1 + len(plan.operations)
        if count > bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'thread mode selection exceeds graph budget')
        for operation in plan.operations:
            stream = operation.stream_options if isinstance(operation, (MapOp, BoundMapOp)) else None
            if (stream is not None and stream.execution == 'thread'
                    or isinstance(operation, AsyncMapOp) and operation.execution == 'thread'):
                return 'thread'
            pending.extend((b.source, b.plan, b.path) for b in
                           expand_operation_inputs(operation, path=path, bounds=bounds))
        pending.extend((b.source, b.plan, b.path) for b in expand_relational_inputs(source, path=path, bounds=bounds))
    return execution.worker_mode or 'process'
