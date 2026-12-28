"""Capabilities implementation."""
from __future__ import annotations

VERSION = "demiflow_execution_capabilities_v1"


from contextlib import contextmanager


@contextmanager
def compilation_proofs():
    """Scope 05/06/09's bounded immutable size proofs to one pure compilation."""
    from demiflow.execution.seal.loading import compilation_loading_proofs
    from demiflow.execution.sources.chunk_metadata import compilation_source_proofs
    from demiflow.execution.worker.operator_plan import compilation_budget_proofs
    from demiflow.execution.worker.physical_composition import compilation_inventory_proofs
    with (compilation_source_proofs(), compilation_loading_proofs(),
          compilation_budget_proofs(), compilation_inventory_proofs()):
        yield


def operator_checkpoint_unit_limits(graph, *, stages, exchanges, sources, splits, policy, bounds,
                                    output_rows=16, output_segments=8, restore_proof=True, expansion_proof=False,
                                    payload_proof=False, sealed_payload_bytes=None, demand_proof=False, close_proof=False,
                                    format_capacity_bytes=None, state_capacity_proof=False, image_capacity_proof=False,
                                    finite_replay_proof=False, input_capacity_proof=False, spool_index_proof=False,
                                    value_dependency_proof=False, attempt_only_proof=False, run_close_proof=False, progress_revision=0):
    """Read complete original state/format owner limits without running them."""
    from demiflow.execution.worker.operator_plan import operator_checkpoint_limits
    return operator_checkpoint_limits(graph, stages=stages, exchanges=exchanges, sources=sources,
        splits=splits, policy=policy, bounds=bounds, output_rows=output_rows, output_segments=output_segments,
        restore_proof=restore_proof, expansion_proof=expansion_proof, payload_proof=payload_proof,
        sealed_payload_bytes=sealed_payload_bytes,
        demand_proof=demand_proof, close_proof=close_proof,
        format_capacity_bytes=format_capacity_bytes, state_capacity_proof=state_capacity_proof,
        image_capacity_proof=image_capacity_proof, finite_replay_proof=finite_replay_proof,
        input_capacity_proof=input_capacity_proof, spool_index_proof=spool_index_proof,
        value_dependency_proof=value_dependency_proof, attempt_only_proof=attempt_only_proof,
        run_close_proof=run_close_proof,
        progress_revision=progress_revision)


def operator_checkpoint_stage_memory(units, *, groups=()):
    """Read 09's sum of live unit owners and its one physical Saver peak."""
    from demiflow.execution.worker.operator_budget import operator_stage_memory
    return operator_stage_memory(units, groups=groups)


def operator_checkpoint_verification_memory(unit_limits, *, bounds, unit_counts=None, restore_memberships=None):
    """Read 13's immutable verification peak for the original serial O lane."""
    from demiflow.execution.checkpoint.operator_validation import operator_verification_memory
    return operator_verification_memory(unit_limits, bounds=bounds, unit_counts=unit_counts,
        restore_memberships=restore_memberships)


def operator_checkpoint_storage_floor(*, bounds):
    """Return the minimum space for one terminal and its ordinary completion."""
    from demiflow.execution.checkpoint.operator_storage_budget import terminal_manifest_reservation
    return terminal_manifest_reservation(bounds=bounds) + checkpoint_business_minimum(bounds=bounds)


def operator_checkpoint_storage_requirement(unit_limits, **kwargs):
    """Read 13/14's next-candidate material bound for the original plan P."""
    from demiflow.execution.checkpoint.operator_storage_budget import operator_checkpoint_storage
    return operator_checkpoint_storage(unit_limits, **kwargs)


def closed_range_record_bounds(snapshot, *, bounds, policy):
    """Compose the original source payload and Worker Record/codec proofs."""
    from dataclasses import replace
    from demiflow.execution.sources.chunk_metadata import source_inline_payload_bound
    from demiflow.execution.kernels.operator import finite_spool_record_bound
    from demiflow.execution.worker.checkpoint_budget import _closed_row_sizes
    payload = source_inline_payload_bound(snapshot, bounds=bounds)
    if payload is None:
        return None
    # This restricts the same closed grammar by a hard original source fact.
    # Runtime bounds and selected grants stay unchanged; metadata is not
    # reduced to the source payload. The Worker owner retains its full bound.
    _, body, codec, _ = _closed_row_sizes(bounds=replace(bounds, max_row_bytes=payload),
        policy=policy, block_partition=False, material_refs=0)
    record = finite_spool_record_bound(bounds=bounds, policy=policy, payload_bytes=payload)
    if record > bounds.max_batch_bytes:
        return None
    return record, body + codec, payload


def whole_source_wave_widths(stages, snapshots):
    """Read the original scheduler's passive source-work launch capability."""
    if not snapshots:
        return {}
    from demiflow.execution.scheduler.residency import whole_source_wave_widths as query
    return query(tuple(stages), tuple(snapshots))


def finite_input_residency(spec, *, input_bounds, bounds, memory_bytes, policy):
    """Read the original finite kernel's retention and finish-work proof."""
    from demiflow.execution.operator_bindings.operator_residency import finite_input_residency as query
    return query(spec, input_bounds=input_bounds, bounds=bounds,
                 memory_bytes=memory_bytes, policy=policy)


def checkpoint_storage_requirement(graph, stages, *, bounds, sources, exchanges=(), residency=None,
                                   policy=None, splits=()):
    """Ask the checkpoint owner for a passive storage bound, or no proof.

    Only the declared graph, original source snapshots, placement and limits
    cross this compile boundary; native formats cannot be inferred from kind.
    No coordinator, run journal, store or worker is created by this query.
    """
    from demiflow.execution.checkpoint.coordinator import checkpoint_storage_bound
    return checkpoint_storage_bound(graph, stages, bounds=bounds,
        exchanges=exchanges, residency=residency, policy=policy, splits=splits, sources=sources)


def checkpoint_capture_memory(graph, stage, *, bounds, splits, sources, stages=(), exchanges=(), policy=None):
    """Ask the Worker owner for simultaneous capture/save space, or no proof.

    The original owner derives this from sealed sources, formats and windows;
    the compiler consumes the result without reaching live execution objects.
    """
    from demiflow.execution.worker.checkpoint_budget import CheckpointMemory, capture_memory_bound
    if len(stages) > 1 and policy is not None:
        from demiflow.execution.worker.checkpoint_budget import work_snapshot_bounds
        works = work_snapshot_bounds(graph, stages, exchanges=exchanges,
            splits=splits, sources=sources, policy=policy, bounds=bounds)
        if works is None:
            return None
        # Prefix works keep their original whole/spool memory. Only the
        # topology-qualified suffix owns a new asynchronous capture/saver.
        return works[stage.stage_id].memory if stage.stage_id in works else CheckpointMemory(0, 0)
    return capture_memory_bound(graph, stage, bounds=bounds, splits=splits)


def measured_checkpoint_workspace_target(*, bounds):
    """Read 09's optional allocation target, never an asynchronous proof."""
    from demiflow.execution.worker.checkpoint_budget import measured_checkpoint_workspace_target as query
    return query(bounds=bounds)


def checkpoint_business_minimum(*, bounds):
    """Ask 12 for ordinary completion space, outside checkpoint authority."""
    from demiflow.execution.outputs.sinks import completion_business_minimum
    return completion_business_minimum(bounds=bounds)


def whole_completion_bound(graph, physical, *, stage, work):
    """Compose the original member and format owners without creating a hold.

    The work is an immutable declaration from the same original plan. This
    query neither authorizes its inputs nor constructs any execution service.
    V5 includes the bounded R4 origins and demand-edge evidence in the
    original work_satisfactions member.09 proves that complete envelope;16
    owns its encoding/decoding coexistence. Never fall back to the cheaper
    historical format when a current proof is missing.
    Unknown members remain unknown through the format proof.
    """
    from demiflow.execution.worker.checkpoint_budget import work_completion_member_limits
    from demiflow.execution.contracts.completion_bounds import work_completion_format_bound
    return _checked_completion_format(work_completion_format_bound(work_completion_member_limits(
        graph, physical, stage=stage, work=work), schema='demiflow.work_completion.v5'))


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


def chunk_requirements(graph, stages, *, exchanges, snapshots, splits, policy, bounds,
                       chunk_policy=None, chunk_policies=None):
    """Compose the existing Worker, checkpoint and terminal owner proofs.

    Values are passive format/workspace facts. Neither this query nor the
    compiler acquires a run scope, creates a saver or grants a live allowance.
    """
    from demiflow.execution.worker.checkpoint_budget import work_snapshot_bounds, chunk_snapshot_overhead
    from demiflow.execution.checkpoint.coordinator import checkpoint_storage_bound
    from demiflow.execution.outputs.sinks import chunk_terminal_supported
    from demiflow.execution.contracts.dataflow import ChunkPolicy
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from collections.abc import Mapping
    if chunk_policy is not None and chunk_policies is not None:
        raise DataflowError('INVALID_CONTRACT', 'Chunk proof accepts one domain policy form')
    if chunk_policies is None:
        if type(chunk_policy) is not ChunkPolicy:
            raise DataflowError('INVALID_CONTRACT', 'Chunk proof requires original typed policies')
        chunk_policies = {chunk_policy.domain_id: chunk_policy}
    if (not isinstance(chunk_policies, Mapping) or not chunk_policies
            or any(type(value) is not ChunkPolicy or key != value.domain_id
                   for key, value in chunk_policies.items())):
        raise DataflowError('INVALID_CONTRACT', 'Chunk proof requires a nonempty original domain map')
    for chunk in chunk_policies.values():
        if not chunk_terminal_supported(graph, occurrences=chunk.occurrences):
            return None
    args = dict(exchanges=exchanges, splits=splits, sources=snapshots,
                policy=policy, bounds=bounds, chunk_policies=chunk_policies)
    works = work_snapshot_bounds(graph, stages, **args)
    overhead = chunk_snapshot_overhead(graph, stages, **args)
    storage = checkpoint_storage_bound(graph, stages, **args)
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


def driver_control_retained_bound(graph, physical, *, bounds):
    """Read 03's original dispatch/registry/handler coexistence proof."""
    from demiflow.execution.action_driver.control_residency import driver_control_retained_bound as query
    value = query(graph, physical, bounds=bounds)
    if value is not None and (type(value) is not int or not 0 <= value < 2**63):
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        raise DataflowError('INVALID_CONTRACT', 'Driver retained bound must be nonnegative int63 or unknown')
    return value


def chunk_completion_bound(graph, physical, *, stage):
    """Read 09's complete chunk format from its original member proof."""
    from demiflow.execution.worker import checkpoint_budget
    query = getattr(checkpoint_budget, 'chunk_completion_bound', None)
    if query is None:
        return None
    return _checked_completion_format(query(graph, physical, stage=stage))


def _checked_completion_format(value):
    """Keep the same complete 16 format proof for whole and chunk consumers.

    Format owners count actual encode/decode/freeze coexistence. The compiler
    neither copies their formula nor adds another copy allowance to that peak.
    Unknown stays unknown; malformed or overflowing facts cannot authorize C.
    """
    from demiflow.execution.contracts.completion_bounds import CompletionFormatBound
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    if value is None:
        return None
    if (type(value) is not CompletionFormatBound or any(type(amount) is not int
            or not 0 < amount < 2**63 for amount in (value.encoded_bytes,
                value.decoded_resident_bytes, value.encode_peak_bytes, value.decode_peak_bytes))
            or value.peak_bytes < max(value.encoded_bytes, value.decoded_resident_bytes)):
        raise DataflowError('INVALID_CONTRACT', 'Completion requires its complete int63 format proof')
    return value


def source_frame_storage_bound(*, source_record_metadata_bytes, bounds):
    """Consume the same complete durable F0 as the original source reader."""
    from demiflow.execution.worker.checkpoint_budget import source_frame_storage_bound as query
    return query(source_record_metadata_bytes=source_record_metadata_bytes, bounds=bounds)
