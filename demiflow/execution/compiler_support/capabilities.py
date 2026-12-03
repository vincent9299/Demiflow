"""Capabilities implementation."""
from __future__ import annotations

VERSION = "demiflow_execution_capabilities_v1"


def closed_range_record_bounds(*, bounds, policy):
    """Reuse the Worker owner's original no-material Record/codec grammar."""
    from demiflow.execution.worker.checkpoint_budget import _closed_row_sizes
    frame, body, codec, _ = _closed_row_sizes(bounds=bounds, policy=policy,
                                             block_partition=False, material_refs=0)
    # The complete state_codec fragment is independently capped by the actual
    # batch window. Material memory includes codec coexistence, not just bytes.
    return max(frame, bounds.max_batch_bytes), body + codec


def whole_source_wave_widths(stages, snapshots):
    """Read the original scheduler's passive source-work launch capability."""
    if not snapshots:
        return {}
    from demiflow.execution.scheduler.residency import whole_source_wave_widths as query
    return query(tuple(stages), tuple(snapshots))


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
    if kind == 'require':
        return {'version': VERSION, 'supported': False,
                'reason': 'require is retired; use ordinary Python validation in the original run'}
    retired = kind in {'open_checkpoint', 'read_checkpoint', 'checkpoint',
                       'checkpoint_async', 'checkpoint_lance', 'checkpoint_lance_async',
                       'stream_checkpoint', 'operator_checkpoint',
                       'run_stream', 'async_map', 'batch_map'}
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


def chunk_source_metadata(snapshots, splits, *, bounds):
    """Read the original source grammar proof without opening any reader."""
    from demiflow.execution.sources.source_readers import source_chunk_metadata_bounds
    sources = {snapshot.source_id: snapshot for snapshot in snapshots}
    result = []
    for split in splits:
        source = sources.get(split.source_id)
        if source is None:
            return None
        proof = source_chunk_metadata_bounds(source, split, bounds=bounds)
        if proof is None:
            return None
        result.append(proof)
    return tuple(result) if result else None


def materialized_record_materials_bound(source):
    """Ask the original source owner for its closed inline Record grammar."""
    from demiflow.execution.sources.materialized_input import materialized_record_materials_bound as bound
    return bound(source)


def chunk_requirements(graph, stages, *, exchanges, snapshots, splits, policy, bounds, chunk_policy):
    """Compose the existing Worker, checkpoint and terminal owner proofs.

    Values are passive format/workspace facts. Neither this query nor the
    compiler acquires a run scope, creates a saver or grants a live allowance.
    """
    from demiflow.execution.worker.checkpoint_budget import work_snapshot_bounds, chunk_snapshot_overhead
    from demiflow.execution.checkpoint.coordinator import checkpoint_storage_bound
    from demiflow.execution.outputs.sinks import chunk_terminal_supported
    if not chunk_terminal_supported(graph):
        return None
    args = dict(exchanges=exchanges, splits=splits, policy=policy, bounds=bounds, chunk_policy=chunk_policy)
    works = work_snapshot_bounds(graph, stages, **args)
    overhead = chunk_snapshot_overhead(graph, stages, sources=snapshots, **args)
    storage = checkpoint_storage_bound(graph, stages, sources=snapshots, **args)
    if works is None or overhead is None or storage is None:
        return None
    return works, overhead, storage


def validate_source_request_policy(reference):
    """Refuse unproved SDK request control before snapshot, identity or open.

    Arrow/file, Lance, SQL and custom Datasource readers currently have no
    platform adapter for actual attempts. A user capability flag or a named
    policy cannot manufacture that ability. None keeps their original paths.
    """
    if reference is not None:
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
        try:
            identifier(reference)
        except RecoveryContractError:
            raise DataflowError('INVALID_CONTRACT', 'Source request_policy is not a valid named reference') from None
        raise DataflowError('UNSUPPORTED_CAPABILITY',
            'This source connector has no controlled_attempts adapter for request_policy')
