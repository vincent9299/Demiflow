"""Aggregate implementation."""
from __future__ import annotations

from collections.abc import Mapping


def retains_input_materials(aggregates):
    """Only the exact native row/count result proves no retained input value.

    An arbitrary aggregate can return a value from any earlier input. Its
    dependency union is bounded by the same ordinary output Record contract.
    """
    from demiflow.data.aggregate import Count, _zero_int
    return any(type(aggregate) is not Count or aggregate._zero_factory is not _zero_int
               or any(hasattr(Count, name) for name in vars(aggregate)) for aggregate in aggregates)


def _merge_block(aggregates, states, rows, *, max_bytes, workspace):
    """Charge each partial together with the current state before user merge code runs."""
    from demiflow.execution.contracts import state_codec

    for index, aggregate in enumerate(aggregates):
        partial = aggregate.aggregate_partial(rows)
        state_codec.measure([states, partial], max_bytes=max_bytes, workspace_bytes=workspace)
        state_codec.dumps([states, partial], max_bytes=max_bytes)
        merged = aggregate.merge_states(states[index], partial)
        state_codec.measure([states, partial, merged], max_bytes=max_bytes, workspace_bytes=workspace)
        states[index] = merged
        del partial, merged
        state_bytes, _ = state_codec.measure(states, max_bytes=max_bytes, workspace_bytes=workspace)
        state_codec.dumps(states, max_bytes=max_bytes)
    return state_bytes

def _integer_block_columns(aggregates, states):
    """Inspect the native lifecycle without depending on its instance layout.

    These classes are pinned by the original program seal. A subclass or an
    instance shadowing a class attribute can run arbitrary callback code.
    """
    from demiflow.data.aggregate import Count, Sum
    columns, sums = [], []
    for aggregate, state in zip(aggregates, states):
        kind = type(aggregate)
        if kind not in (Count, Sum) or any(hasattr(kind, name) for name in vars(aggregate)):
            return None
        if type(aggregate.ignore_nulls) is not bool:
            return None
        if state is not None and (type(state) is not int or state.bit_length() > 64):
            return None
        column = aggregate.get_target_column()
        if column is not None:
            if type(column) is not str:
                return None
            columns.append(column)
            if kind is Sum:
                sums.append(column)
    return columns, sums

def _exact_integer_row(row, columns, sums):
    if not isinstance(row, Mapping) or any(column not in row for column in columns):
        return False
    for column in sums:
        value = row[column]
        if value is not None and (type(value) not in (int, bool) or value.bit_length() > 64):
            return False
    return True


def _finalize_node_empty(aggregate, state):
    from demiflow.data import aggregate as api

    kind = type(aggregate)
    defaults = {
        api.Count: api._zero_int, api.Sum: api._zero_int, api.Min: api._positive_infinity,
        api.Max: api._negative_infinity, api.Mean: api._zero_mean,
        api.Std: api._zero_std, api.AbsMax: api._zero_int,
    }
    if (kind in defaults and aggregate._zero_factory is defaults[kind]
            and not any(hasattr(kind, name) for name in vars(aggregate))):
        return 0 if kind is api.Count else None
    return aggregate.finalize_state(state)


def aggregate_records(program, read_records, *, bounds, resident_bytes, batch_rows, workspace, batch_eligible, call_codec, node_empty=False):
    """Reduce the durable input in order under its original worker grant.

    Only exact, unmodified Count/Sum implementations may batch. Integers are
    associative; after a float (or any other non-integral summand), even a run
    of integers must fold against the previous state one row at a time.
    """
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from contextlib import closing

    aggregates = program if isinstance(program, tuple) else (program,)
    states = [a.initial_state() for a in aggregates]
    state_bytes, _ = state_codec.measure(states, max_bytes=bounds.max_state_bytes, workspace_bytes=workspace)
    max_rows = min(batch_rows,
                   bounds.max_pending_events, bounds.max_output_rows)
    eligible = _integer_block_columns(aggregates, states) if batch_eligible and max_rows > 1 else None
    batchable = eligible is not None
    columns, sums = eligible if batchable else ((), ())
    state_room = state_bytes
    if batchable:
        # Any prefix (and a whole partial) sums no more than max_output_rows
        # signed 64-bit magnitudes plus its initial integer. Size the larger
        # representation with the original codec before buffering input.
        worst = -(1 << (65 + bounds.max_output_rows.bit_length()))
        try:
            # Match initial_states' list capacity as well as its length.
            _, state_room = state_codec.measure([[worst for _ in states], worst, worst],
                max_bytes=bounds.max_state_bytes, workspace_bytes=workspace)
        except DataflowError as error:
            if error.code != 'BUDGET_EXCEEDED':
                raise
            batchable = False
    block = []
    payload = retained = 0
    seen = False

    def flush():
        nonlocal payload, retained, state_bytes
        if block:
            state_bytes = _merge_block(aggregates, states, tuple(block),
                                       max_bytes=bounds.max_state_bytes, workspace=state_room)
            block.clear()
        payload = retained = 0

    from demiflow.execution.contracts.record_codec import resident_limit
    grant = resident_limit(bounds, resident_bytes)

    def codec_call(function, *args, retained_input=0, **kwargs):
        # Every admission below is side-effect free until the checked
        # allocation. If the pending block occupies the last room, fold it
        # exactly once, then retry the same input/offset.
        nonlocal batchable
        reserve = state_room if batchable else state_bytes
        try:
            return call_codec(function, *args, retained=grant - workspace + retained + reserve + retained_input, **kwargs)
        except DataflowError as error:
            if not batchable or error.code != 'BUDGET_EXCEEDED' or 'codec_workspace_bytes' not in error.context:
                raise
            peak = error.context['codec_workspace_bytes'] - (grant - workspace + retained + reserve)
        flush()
        if peak > workspace - state_room:
            # An indivisible frame can reclaim the optional block scratch too.
            batchable = False
        reserve = state_room if batchable else state_bytes
        return call_codec(function, *args, retained=grant - workspace + reserve + retained_input, **kwargs)

    with closing(read_records(codec_call=codec_call)) as records:
        for row, size, record_room, reader_room in records:
            seen = True
            if batchable and not _exact_integer_row(row, columns, sums):
                flush()
                batchable = False
            if batchable:
                # The already admitted decode workspace bounds the thawed
                # row. List growth and both temporary Sum column lists coexist.
                charge = record_room + 64
                if block and (payload + size > bounds.max_batch_bytes
                              or reader_room + retained + charge + state_room > workspace):
                    flush()
                if reader_room + charge + state_room <= workspace:
                    block.append(row)
                    retained += charge
                    payload += size
                    if len(block) == max_rows:
                        flush()
                    del row
                    continue
            # The public singleton callback sees the same thawed value and
            # order as older cuts; it may observe row boundaries or mutate it.
            state_bytes = _merge_block(aggregates, states, (row,), max_bytes=bounds.max_state_bytes,
                                       workspace=workspace - reader_room - record_room)
            del row
    flush()
    values = {a.name: (_finalize_node_empty(a, value) if node_empty and not seen else a.finalize_state(value))
              for a, value in zip(aggregates, states)}
    state_codec.measure(values, max_bytes=bounds.max_state_bytes,
                        workspace_bytes=workspace - state_bytes)
    return values
