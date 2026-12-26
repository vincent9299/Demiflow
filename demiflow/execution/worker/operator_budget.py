"""Passive finite windows for one logical unit and the original shared Saver.

All inputs are declarations from the format/source/kernel owners. This module
does not inspect a live operator, divide its state grant among neighbors, or
create memory accounts. Unknown image/cursor formats remain unsupported.
"""
from ..contracts.completion_bounds import control_value_format_bound
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import operator_input_progress_bound


def manifest_events(input_streams, input_ranges, pending_inputs, output_streams, output_ranges, output_segments):
    """Count the combined envelope, including all five output range arrays."""
    return (input_streams + 2 * input_ranges + 2 * pending_inputs + output_streams
            + 5 * output_ranges + output_segments + 1)


def operator_unit_memory(*, bounds, input_streams, input_ranges, pending_inputs,
                         output_streams, output_rows, output_ranges, output_segments,
                         row_bytes, row_codec_bytes, image_bytes, image_workspace_bytes,
                         work_wire_bytes, cursor_bytes=0, cursor_nodes=0, source_window=False,
                         state_capture_bytes=0, state_save_bytes=0, restore_proof=True, remote_inputs=0,
                         extra_state_refs=0, output_body_bytes=None, bounded_replay_ranges=False,
                         replay_roots=None, metadata_copies=6, dense_output_metadata=False, indexed_replay=False,
                         progress_revision=0):
    """Compose complete declared limits, preserving each image's full size.

    Input progress uses 16's existing six-copy proof. A stream descriptor has
    at most eight identifiers/integers and bounded range arrays; a segment has
    its original five-field ArtifactRef, ID, coverage and selection. The output
    range/segment ceilings apply to all streams combined, including fan-out.
    Native parents are charged by ``row_bytes`` without alias discounts.

    The result is an additional Worker window beside its business owners.
    The caller supplies state and cursor proofs, not observed sample sizes.
    """
    output_body_bytes = row_bytes if output_body_bytes is None else output_body_bytes
    counts = (input_streams, input_ranges, pending_inputs, output_streams, output_rows,
              output_ranges, output_segments, cursor_nodes, remote_inputs, extra_state_refs)
    sizes = (row_bytes, row_codec_bytes, image_bytes, image_workspace_bytes, cursor_bytes, work_wire_bytes,
             state_capture_bytes, state_save_bytes, output_body_bytes)
    if (type(source_window) is not bool or type(restore_proof) is not bool
            or type(bounded_replay_ranges) is not bool
            or type(metadata_copies) is not int or metadata_copies not in (5, 6)
            or type(dense_output_metadata) is not bool or type(indexed_replay) is not bool
            or any(type(v) is not int or not 0 <= v <= bounds.max_pending_events for v in counts)
            or any(type(v) is not int or not 0 <= v <= bounds.max_resident_bytes for v in sizes)
            or not output_rows or not row_bytes or not row_codec_bytes
            or not 0 < work_wire_bytes <= bounds.max_control_bytes
            or image_bytes > bounds.max_state_bytes
            or bool(cursor_bytes) != bool(cursor_nodes)
            or bool(image_bytes) != bool(image_workspace_bytes)):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Operator window requires complete original format limits')
    if manifest_events(input_streams, input_ranges, pending_inputs, output_streams,
                       output_ranges, output_segments) > bounds.max_pending_events:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Operator manifest ranges exceed the original combined envelope')
    progress = operator_input_progress_bound(streams=input_streams, ranges=input_ranges,
        pending=pending_inputs, bounds=bounds, revision=progress_revision)
    from ..contracts.execution_shares import source_unit_window_bound
    source = source_unit_window_bound(bounds=bounds) if source_window else None
    if source_window and source is None:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Source unit lacks its original grant metadata proof')

    def control(encoded, nodes, *, copies=6):
        proof = control_value_format_bound(encoded_bytes=encoded, nodes=nodes, copies=copies)
        if (proof is None or proof.encoded_bytes > min(bounds.max_control_bytes, bounds.max_state_bytes)
                or proof.peak_bytes > bounds.max_resident_bytes):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Operator metadata has no complete original workspace')
        return proof

    if dense_output_metadata:
        from ..contracts.operator_checkpoint import dense_operator_output_bound
        from ..contracts.completion_bounds import CompletionFormatBound
        coverage = dense_operator_output_bound(streams=output_streams, segments=0, ranges=0)
        spool = dense_operator_output_bound(streams=output_streams,
            segments=output_segments, ranges=output_ranges, copies=metadata_copies)
        # Candidate, input progress, runtime, source and extra state references
        # retain their old proof. Replace only the closed output subtree.
        base = control(8192 + 8192 * extra_state_refs + progress.encoded_bytes + cursor_bytes
            + (0 if source is None else source.encoded_bytes),
            128 + 32 * (input_streams + output_streams) + 6 * (input_ranges + pending_inputs)
            + 32 * extra_state_refs + cursor_nodes + (64 if source_window else 0),
            copies=metadata_copies)
        metadata = CompletionFormatBound(base.encoded_bytes + spool.encoded_bytes,
            base.decoded_resident_bytes + spool.decoded_resident_bytes,
            base.peak_bytes + spool.peak_bytes, base.peak_bytes + spool.peak_bytes)
        if metadata.encoded_bytes > min(bounds.max_control_bytes, bounds.max_state_bytes):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Dense output metadata exceeds its original document limit')
    else:
        # Each range is two int63 endpoints (<=43 encoded bytes). At most two
        # range arrays per retained output/segment are live while merging.
        # Keep the exact original arithmetic for previously admitted owners.
        coverage = control(4096 + 4096 * output_streams + 128 * output_ranges,
                           32 + 32 * output_streams + 6 * output_ranges)
        spool = control(coverage.encoded_bytes + 4096 * output_segments,
                        32 + 32 * output_streams + 6 * output_ranges + 32 * output_segments)
        metadata = control(8192 + 8192 * extra_state_refs + progress.encoded_bytes + spool.encoded_bytes + cursor_bytes
            + (0 if source is None else source.encoded_bytes),
            128 + 32 * (input_streams + output_streams) + 6 * (input_ranges + pending_inputs + output_ranges)
            + 32 * (output_segments + extra_state_refs) + cursor_nodes + (64 if source_window else 0),
            copies=metadata_copies)
    # The current metadata decoder validates its private parse in place.
    # A merge can retain caller values, checked old/new values, the merged
    # shell, and the final mutable/frozen conversion: at most five complete
    # trees. Encoding has only caller + checked + thawed trees; raw JSON text
    # and bytes remain in the independent four-byte envelope. v1-v11 keep
    # their six-copy arithmetic. Coverage/spool progress keeps its own proof.
    # Candidate, slot and one asynchronous RPC coexist until confirmation.
    # Registration embeds the original work wire as a JSON string; its worst
    # escape expansion follows the sealed proof revision. The closed candidate/event/ref grammar adds
    # <=64 value nodes. Existing mailbox capacity remains independently
    # enforced; this hold covers the new local owners and codec copies too.
    from ..contracts.operator_checkpoint_control import operator_checkpoint_control_bound
    request = operator_checkpoint_control_bound(work_wire_bytes=work_wire_bytes,
        canonical_work_wire=progress_revision >= 3)
    if request is None or request.encoded_bytes > min(bounds.max_control_bytes, bounds.max_state_bytes):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Operator request exceeds its original control format window')
    control_bytes = 4096 + request.peak_bytes
    snapshot = 4096 + 2 * coverage.peak_bytes
    spool_bytes = 4096 + 2 * spool.peak_bytes
    if dense_output_metadata:
        # Old and incoming stream shells coexist, but their combined segment
        # and range counts are admitted before writing. They do not each own
        # another full segment allowance. Merging makes no JSON text buffer.
        snapshot = 4096 + 12 * coverage.decoded_resident_bytes
        merging = dense_operator_output_bound(streams=2 * output_streams,
            segments=output_segments, ranges=output_ranges)
        spool_bytes = 4096 + 6 * merging.decoded_resident_bytes
    # The output owner enforces both bytes and rows before retaining a Record.
    # Keep capacity for one largest legal row, with descriptors for the full
    # small-row window. The count is a ceiling, not a promise that all maximum
    # size rows fit together. This permits asynchronous coalescing without
    # reserving output_rows copies of the worst-case payload.
    output = 4096 + (output_body_bytes + output_rows * (256 + 256 * output_streams)
        + 4096 * output_streams if output_streams else 0)
    # Fused delivery holders can outlive this producer's output capture. The
    # original graph continuation admits their actual business occupancy;
    # reserve its one-slot-per-edge FIFO beside the independent output buffer.
    # Do not depend on Record/native alias discounts for this passive proof.
    handoff = 4096 + output_streams * (2048 + row_bytes + 4096)
    capture = 4096 + output + image_bytes + metadata.peak_bytes + state_capture_bytes
    save = 4096 + max(row_codec_bytes, state_save_bytes) + metadata.peak_bytes
    result = dict(input_streams=input_streams, input_ranges=input_ranges, pending_inputs=pending_inputs,
        output_streams=output_streams, output_rows=output_rows, output_ranges=output_ranges,
        output_segments=output_segments, progress_bytes=progress.peak_bytes,
        work_wire_bytes=work_wire_bytes, control_bytes=control_bytes,
        source_window_bytes=0 if source is None else 4096 + source.peak_bytes,
        output_bytes=output, handoff_bytes=handoff,
        snapshot_metadata_bytes=snapshot, spool_metadata_bytes=spool_bytes,
        image_bytes=image_bytes, image_workspace_bytes=image_workspace_bytes,
        capture_bytes=capture, save_bytes=save)
    if progress_revision:
        result['progress_revision'] = progress_revision
    if restore_proof:
        from ..contracts.operator_replay_index import PAGE_ITEMS, MAX_ROOTS
        if replay_roots is not None and (type(replay_roots) is not int or not 0 < replay_roots <= MAX_ROOTS):
            raise DataflowError('INVALID_CONTRACT', 'Replay carrier requires its proved finite root count')
        roots = MAX_ROOTS if replay_roots is None else replay_roots
        # The carrier keeps one selected-unit description and at most one
        # logarithmic forest per output stream. Runtimes contain scalar
        # counters/EOI memberships and the original bounded source-use window.
        carrier = control(8192 + output_streams * (4096 + 4096 * roots)
            + remote_inputs * (8192 + 4096 * roots),
            64 + output_streams * (32 + 32 * roots) + remote_inputs * (64 + 32 * roots))
        runtime = control(8192 + 4096 * (input_streams + output_streams)
            + (0 if source is None else source.encoded_bytes),
            64 + 32 * (input_streams + output_streams) + (64 if source_window else 0))
        # A page can repeat one wide segment description for different exact
        # intervals. Do not assume that eight entries share their containers.
        # 13 verifies every physical segment contains at most output_rows
        # positions. A descriptor therefore has at most that many coverage
        # and selection intervals, even when the entire candidate has many
        # segments. Keep eight copies, but do not assign all candidate ranges
        # to each of those individual descriptors.
        # 13 also checks the aggregate coverage/selection range ceiling.
        # One descriptor cannot exceed that already authenticated total.
        # Remote pages belong to the upstream unit, so its range ceiling
        # cannot be inferred from this consumer's own output allowance.
        ranges = (min(output_rows, output_ranges) if bounded_replay_ranges
            and not remote_inputs else output_rows)
        page = control(4096 + PAGE_ITEMS * (8192 + 128 * ranges),
                       64 + PAGE_ITEMS * (64 + 6 * ranges)) if output_streams or remote_inputs else None
        def cold_decode(proof):
            # The actual cold reader admits six raw_workspace passes. Even
            # with non-ASCII metadata that scanner uses <=9 encoded bytes +
            # 1024 bytes per value, plus 512 fixed bytes. The common control
            # proof already has six node trees and 28 encoded-byte copies;
            # add the remaining 26 and fixed scratch before physical reads.
            return 6 * proof.decoded_resident_bytes + 30 * proof.encoded_bytes + 4096
        # Installed values retain one head, runtime and carrier. SourceCursor
        # detaches its offset/pending refs; state/reference DTOs and lookup
        # shells also coexist. Bound those projections explicitly instead of
        # retaining six complete codec generations for the whole work lifetime.
        projections = control(8192 + cursor_bytes + 8192 * extra_state_refs, 64 + cursor_nodes + 32 * extra_state_refs)
        result['restore_metadata_bytes'] = 4096 + sum(proof.decoded_resident_bytes
            for proof in (metadata, runtime, carrier, projections))
        result['restore_carrier_workspace_bytes'] = cold_decode(carrier)
        result['restore_workspace_bytes'] = 4096 + max(cold_decode(metadata), cold_decode(runtime),
            cold_decode(carrier), 0 if page is None else cold_decode(page) + row_codec_bytes + cold_decode(metadata))
        if indexed_replay and page is not None:
            # A dispatch page can retain an indexed output while that output
            # walks one additional leaf and logarithmic summary stack. Both
            # codecs coexist; preserve historical proofs for older plans.
            result['restore_workspace_bytes'] += cold_decode(page) + 4096 * MAX_ROOTS
        if replay_roots is not None:
            result['replay_root_count'] = replay_roots
    if any(value > bounds.max_resident_bytes for key, value in result.items() if key.endswith('_bytes')):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Operator capture and save exceed the original resident ceiling')
    return result


def terminal_snapshot_memory(*, bounds, partitions, columns_bytes, columns_nodes, scalar_frames=False):
    """Keep the full frozen forest and original v4 manifest codec beside it.

    This is one terminal's state, not a share of the state limit divided by
    other operators. The declared forest count and column grammar come from
    the original input/layout owners; unknown formats have no proof.
    """
    from dataclasses import replace
    from ..outputs.manifests import work_manifest_format_bound
    from ..storage.block_capture import forest_seal_storage_bound
    from .checkpoint_budget import CheckpointMemory
    manifest = work_manifest_format_bound(bounds=bounds, partitions=partitions,
        columns_bytes=columns_bytes, columns_nodes=columns_nodes)
    if manifest is None:
        return None
    # One already prepared reference may coexist with the frozen forest.
    reference = control_value_format_bound(encoded_bytes=8192, nodes=16)
    captured = bounds.max_state_bytes + reference.decoded_resident_bytes + 4096
    if scalar_frames:
        from ..storage.block_capture import scalar_forest_capture_bound
        forest = scalar_forest_capture_bound(bounds=bounds, partitions=partitions,
            columns_bytes=columns_bytes, columns_nodes=columns_nodes)
        if forest is None:
            return None
        captured = min(captured, forest + reference.decoded_resident_bytes + 4096)
    index = min(bounds.max_control_bytes,
        forest_seal_storage_bound(bounds=replace(bounds, max_partitions=partitions)))
    scratch = 2 * min(65536, max(0, (bounds.max_batch_bytes - 1) // 2)) + 512
    saving = 2 * captured + 2 * index + scratch + manifest.peak_bytes
    if max(captured, saving) > bounds.max_resident_bytes:
        return None
    return CheckpointMemory(captured, saving)


def operator_stage_memory(units, *, groups=()):
    """Sum simultaneous local owners and share only the one physical Saver."""
    if type(units) not in (tuple, list) or len(units) > 65536:
        raise DataflowError('INVALID_CONTRACT', 'Operator stage requires a bounded original unit inventory')
    result = dict(resident_bytes=sum(value['progress_bytes'] + value['output_bytes'] + value['handoff_bytes']
        + value['snapshot_metadata_bytes'] + value['spool_metadata_bytes'] + value['control_bytes']
        + value['source_window_bytes'] for value in units),
        capture_bytes=max((value['capture_bytes'] for value in units), default=0),
        save_bytes=max((max(value['save_bytes'], value['image_workspace_bytes']) for value in units), default=0))
    used = set()
    for group in groups:
        if (len(group) < 2 or len(set(group)) != len(group)
                or any(type(index) is not int or not 0 <= index < len(units) or index in used for index in group)):
            raise DataflowError('FENCED', 'Atomic capture groups must name disjoint original unit indices')
        used.update(group)
        # All immutable captures coexist; physical writers still run serially.
        result['capture_bytes'] = max(result['capture_bytes'], sum(units[i]['capture_bytes'] for i in group))
    if any('restore_metadata_bytes' in value for value in units):
        if any(not {'restore_metadata_bytes', 'restore_workspace_bytes', 'restore_carrier_workspace_bytes'} <= value.keys()
               for value in units):
            raise DataflowError('FENCED', 'Operator stage mixes incompatible restore owner proofs')
        # Replay can drive new computation and captures. Keep its page and all
        # installed metadata beside both business and the original Saver.
        result['restore_bytes'] = sum(value['restore_metadata_bytes'] for value in units) + max(
            max((value['restore_workspace_bytes'] for value in units), default=0),
            sum(value['restore_carrier_workspace_bytes'] for value in units))
    return result
