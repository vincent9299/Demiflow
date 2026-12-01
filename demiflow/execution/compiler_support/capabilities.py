"""Capabilities implementation."""
from __future__ import annotations

VERSION = "demiflow_execution_capabilities_v1"


def checkpoint_storage_requirement(graph, stages, *, bounds, exchanges=(), residency=None,
                                   policy=None, splits=()):
    """Ask the checkpoint owner for a passive storage bound, or no proof.

    Only declared graph, placement and limits cross this compile boundary.
    No coordinator, run journal, store or worker is created by this query.
    """
    from demiflow.execution.checkpoint.coordinator import checkpoint_storage_bound
    return checkpoint_storage_bound(graph, stages, bounds=bounds,
        exchanges=exchanges, residency=residency, policy=policy, splits=splits)


def checkpoint_capture_memory(graph, stage, *, bounds, splits, stages=(), exchanges=(), policy=None):
    """Ask the Worker owner for simultaneous capture/save space, or no proof.

    The original owner derives this from its formats and enforced windows;
    the compiler consumes the result without reaching live execution objects.
    """
    from demiflow.execution.worker.checkpoint_budget import CheckpointMemory, capture_memory_bound
    if len(stages) > 1 and policy is not None:
        from demiflow.execution.worker.checkpoint_budget import work_snapshot_bounds
        works = work_snapshot_bounds(graph, stages, exchanges=exchanges,
            splits=splits, policy=policy, bounds=bounds)
        if works is None:
            return None
        # Prefix works keep their original whole/spool memory. Only the
        # topology-qualified suffix owns a new asynchronous capture/saver.
        return works[stage.stage_id].memory if stage.stage_id in works else CheckpointMemory(0, 0)
    return capture_memory_bound(graph, stage, bounds=bounds, splits=splits)


def checkpoint_business_minimum(*, bounds):
    """Ask 12 for ordinary completion space, outside checkpoint authority."""
    from demiflow.execution.outputs.sinks import completion_business_minimum
    return completion_business_minimum(bounds=bounds)


def check_action(kind, arguments=None):
    """Shared declaration/runtime gate; no alternate checkpoint execution path."""
    arguments = arguments or {}
    retired = (kind in {'open_checkpoint', 'read_checkpoint', 'checkpoint',
                       'checkpoint_async', 'checkpoint_lance', 'checkpoint_lance_async',
                       'stream_checkpoint', 'operator_checkpoint'} or
               kind in {'run_stream', 'async_map', 'batch_map'}
               and (arguments.get('checkpoint') is not None
                    or arguments.get('checkpoint_operator') is not None
                    or arguments.get('checkpoint_lease_s', 300.0) != 300.0))
    return {'version': VERSION, 'supported': not retired,
            'reason': (f'Explicit checkpoint orchestration is retired: {kind}; native run recovery has one protocol; '
                       'stage outputs require their P3 adapters') if retired else None}

def require_action(kind, arguments=None):
    """Apply the same capability gate to native entry points before any work."""
    capability = check_action(kind, arguments)
    if not capability['supported']:
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        raise RecoveryContractError(capability['reason'])


def minimum_record_storage(*, bounds):
    """Ask the original segment format for one ordinary retained record extent."""
    from demiflow.execution.storage.segments import record_tail_storage_bound
    return record_tail_storage_bound(bounds=bounds)
