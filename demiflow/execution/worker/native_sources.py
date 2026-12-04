"""Bounded whole-source handoffs over the original reader and row identities."""
import time

from ..contracts.dataflow_errors import DataflowError


def advance_native_source(runner, source, split_id, reader, *, max_records, deadline):
    supported = getattr(reader, 'supports_native_batches', None)
    if supported is None:
        return None
    known = getattr(runner, '_native_source_readers', None)
    if known is None:
        known = runner._native_source_readers = set()
    if split_id not in known:
        if not supported():
            return None
        known.add(split_id)
    available_rows, available_bytes = runner._source_window.available()
    rows = min(max_records, available_rows, runner._source_quantum if runner._source_overlap else
               runner._source_quantum - runner._source_rows_since_cut)
    terminal = direct_native_terminal(runner, source)
    if terminal is not None and runner._limit is not None:
        rows = min(rows, max(0, runner._limit - runner._terminal_rows))
    # The actual logical Record bytes still decide acceptance. The hard row
    # ceiling limits how much of a native parent can be read on this credit.
    rows = min(rows, max(1, available_bytes // runner.bounds.max_row_bytes))
    window = runner._checkpoint_window
    if window is not None:
        rows = min(rows, window.spec.admission_units)
    if rows <= 0 or available_bytes <= 0 or time.monotonic() >= deadline:
        return 0
    reservations = runner._reserve_checkpoint_entry((source, None), rows=rows)
    if window is not None and reservations is None:
        return 0
    try:
        runner._start_input_handoff(reader, source,
            lambda owner: _native_rows(runner, owner, source, split_id, rows,
                                      min(available_bytes, runner.bounds.max_batch_bytes), reservations))
    except BaseException:
        for reservation in reversed(reservations or ()):
            window.undo_empty(reservation)
        raise
    return runner._advance_input_handoff(max_records=max_records, deadline=deadline)


def _native_rows(runner, owner, source, split_id, rows, size, reservations):
    from .arrow_output import native_source_records
    from .checkpoint_window import growth_scope
    from ..contracts.record_codec import admit_workspace, retained_records_bytes
    from ..pipeline.run_context import source_run_scope
    remaining = list(reservations or ())
    try:
        with source_run_scope(runner.e._source_run):
            batch = owner.reader.next_arrow_batch(rows, size)
        if batch is None:
            runner._finish_source_split(split_id, source)
            return 1
        pending = owner.reader.pending_native
        if pending is None or pending.row_count != batch.num_rows or pending.row_count > rows:
            raise DataflowError('FENCED', 'Native source lost its original pending slice')
        records = native_source_records(pending, bounds=runner.bounds,
            admit=lambda size: runner._frame_call(admit_workspace, size, runner.bounds))
        if records is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Admitted native source lacks its original layout proof')
        owner.native_records = records
        owner.native_bytes = retained_records_bytes(records, runner.bounds)
        runner._frame_call(admit_workspace, 0, runner.bounds)
        runner._source_window.accept_slice(len(records), sum(record.encoded_bytes for record in records))
        runner._frame_metadata_bytes = None
        terminal = direct_native_terminal(runner, source)
        if terminal is not None:
            yield from _accept_source_leaf(runner, owner, pending, records,
                source=source, terminal=terminal, remaining=remaining)
            if not runner._source_overlap and runner._source_rows_since_cut >= runner._source_quantum:
                runner._source_checkpoint_paused = runner._paused = True
                runner._flush_metrics()
            return
        for record in records:
            owner.record = record
            reservation = remaining.pop(0) if remaining else None
            owner.reservation, owner.empty = reservation, False
            with growth_scope(reservation):
                yield from runner._output_steps(source, record)
            # Only an actually transferred prefix leaves the original reader.
            owner.reader.acknowledge_native_rows(1)
            if reservation is not None:
                reservation.release()
                owner.reservation = None
            owner.record = None
            runner._source_rows_since_cut += 1
            yield 1
        if not runner._source_overlap and runner._source_rows_since_cut >= runner._source_quantum:
            runner._source_checkpoint_paused = runner._paused = True
            runner._flush_metrics()
    finally:
        # Unread/unsent rows stay with 05's pending capture on failure.
        for reservation in reversed(remaining):
            runner._checkpoint_window.undo_empty(reservation)
        owner.native_records = ()
        owner.native_bytes = 0


def direct_native_terminal(runner, source):
    """An unchanged source body may retain its original native identity leaf."""
    edges = tuple(runner._outgoing.get(source, ()))
    if len(edges) != 1 or edges[0].edge_id in runner._closed_outputs:
        return None
    terminal = runner.e._node_specs.get(edges[0].consumer)
    if (terminal is None or terminal.kind != 'terminal' or runner._work_binding[0].chunk is not None
            or terminal.kernel.kind not in ('take', 'take_all', 'iter_rows', 'iter_batches')):
        return None
    return terminal.occurrence_id


def _accept_source_leaf(runner, owner, pending, records, *, source, terminal, remaining):
    """12 labels exact05 identities;14 owns this original body before source ACK."""
    from ..outputs.arrow_rows import source_batch_leaf
    from ..contracts.record_codec import admit_workspace
    from .checkpoint_window import growth_scope
    identities = tuple(pending.identity_at(index) for index in range(pending.row_count))
    if not identities:
        return
    maximum = runner._terminal_spec.configuration.get('arguments', {}).get('max_rows')
    if (runner._terminal_spec.kind == 'take_all' and maximum is not None
            and runner._terminal_rows + len(records) > maximum):
        raise ValueError(f'Dataset contains more than the take_all limit of {maximum} rows')
    runner._next_metric(source, 'rows_output', len(records))
    runner._next_metric(terminal, 'rows_output', len(records))
    if runner._track_input_progress:
        runner._next_metric(terminal, 'rows_input', len(records))
    packed = source_batch_leaf(pending.rows, identities, bounds=runner.bounds)
    runner._frame_call(admit_workspace, 0, runner.bounds)
    if runner._terminal_schema_ref is None:
        runner._terminal_schema_ref = identities[0].schema_ref
        runner._set_terminal_columns(pending.rows.schema, schema=True)
    runner._terminal_blocks.append_arrow_batch(packed, durable=False)
    runner._terminal_rows, runner._terminal_bytes = runner._terminal_blocks.rows, runner._terminal_blocks.bytes
    # Publication still owns its ordinary per-row checkpoint reservation.
    # No native body encoding, replacement IDs, or fictitious durable ref.
    for record in records:
        owner.record = record
        reservation = remaining.pop(0) if remaining else None
        owner.reservation, owner.empty = reservation, False
        with growth_scope(reservation):
            runner._publish(record)
        owner.reader.acknowledge_native_rows(1)
        if reservation is not None:
            reservation.release()
            owner.reservation = None
        runner._metrics[source]['rows_output'] = runner._next_metric(source, 'rows_output', 1)
        runner._metrics[terminal]['rows_output'] = runner._next_metric(terminal, 'rows_output', 1)
        runner._note_input(terminal, 1)
        runner._dirty_metrics.update((source, terminal))
        runner._source_rows_since_cut += 1
        owner.record = None
        yield 1
    if runner._limit is not None and runner._terminal_rows >= runner._limit:
        runner._finish_node(terminal)
        runner._close_inputs(terminal)
