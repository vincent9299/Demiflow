"""Aggregate implementation."""
from __future__ import annotations

import pickle
from collections.abc import Iterator, Mapping
from typing import Any
from demiflow.execution.contracts.dataflow import AggregateState
from demiflow.execution.contracts.dataflow_errors import DataflowError

AGGREGATE_STATE_VERSION = "demiflow-aggregate-state-v3"
AGGREGATE_STATE_MEDIA_TYPE = "application/x-demiflow-aggregate-state-v3"

def _aggregate_error(code, message, **context):
    return DataflowError(code, message, context=context)


def _builtin_aggregate(entry: Mapping[str, Any]) -> Any:
    from demiflow.data import aggregate as agg

    kind = entry.get("builtin")
    on = entry.get("on")
    ignore_nulls = entry.get("ignore_nulls", kind != "count")
    alias_name = entry.get("alias_name")
    if kind == "count":
        return agg.Count(on=on, ignore_nulls=ignore_nulls, alias_name=alias_name)
    if kind == "sum":
        return agg.Sum(on=on, ignore_nulls=ignore_nulls, alias_name=alias_name)
    if kind == "min":
        return agg.Min(on=on, ignore_nulls=ignore_nulls, alias_name=alias_name)
    if kind == "max":
        return agg.Max(on=on, ignore_nulls=ignore_nulls, alias_name=alias_name)
    if kind == "mean":
        return agg.Mean(on=on, ignore_nulls=ignore_nulls, alias_name=alias_name)
    if kind == "std":
        return agg.Std(on=on, ddof=entry.get("ddof", 1), ignore_nulls=ignore_nulls, alias_name=alias_name)
    if kind == "abs_max":
        return agg.AbsMax(on=on, ignore_nulls=ignore_nulls, alias_name=alias_name)
    raise _aggregate_error("INVALID_CONTRACT", "unknown builtin aggregate", builtin=str(kind))

def _state_size(state: Any, max_state: int) -> int:
    raw = pickle.dumps(state, protocol=pickle.HIGHEST_PROTOCOL)
    if max_state > 0 and len(raw) > max_state:
        raise _aggregate_error("BUDGET_EXCEEDED", "aggregate state exceeds max_state_bytes", size=len(raw))
    return len(raw)

def _merge_block(aggregates, states, rows, *, max_bytes, workspace):
    """Charge each partial together with the current state before user merge code runs."""
    from demiflow.execution.contracts import state_codec

    for index, aggregate in enumerate(aggregates):
        partial = aggregate.aggregate_partial(rows)
        state_codec.measure([states, partial], max_bytes=max_bytes, workspace_bytes=workspace)
        state_codec.dumps([states, partial], max_bytes=max_bytes)
        states[index] = aggregate.merge_states(states[index], partial)
        del partial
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

def resolve_aggregates(configuration, programs) -> tuple[Any, ...]:
    from demiflow.data.aggregate import AggregateFnV2

    if 'aggregates' not in configuration:
        raise _aggregate_error('INVALID_CONTRACT', 'kernel configuration missing field', field='aggregates')
    entries = configuration['aggregates']
    if not isinstance(entries, (list, tuple)) or not entries:
        raise _aggregate_error("INVALID_CONTRACT", "aggregates must be a non-empty list")
    aggregates = []
    for entry in entries:
        if not isinstance(entry, Mapping):
            raise _aggregate_error("INVALID_CONTRACT", "aggregate entry must be a mapping")
        if "program" in entry:
            program = programs.get(entry["program"])
            if program is None or program.kind != "aggregate":
                raise _aggregate_error("INVALID_CONTRACT", "aggregate program not staged", program=str(entry["program"]))
            value = program.value
        else:
            value = _builtin_aggregate(entry)
        if not isinstance(value, AggregateFnV2):
            raise _aggregate_error("INVALID_CONTRACT", "aggregate must be an AggregateFnV2")
        aggregates.append(value)
    names = [aggregate.name for aggregate in aggregates]
    if len(names) != len(set(names)):
        raise _aggregate_error("INVALID_CONTRACT", "duplicate aggregate names", names=names)
    return tuple(aggregates)

def _store_states(states: list[Any], count: int, store) -> AggregateState:
    raw = pickle.dumps(states, protocol=pickle.HIGHEST_PROTOCOL)
    ref = store.put(
        iter([raw]), max_bytes=len(raw), media_type=AGGREGATE_STATE_MEDIA_TYPE
    )
    return AggregateState(
        kind="aggregate", schema_version=AGGREGATE_STATE_VERSION, state_ref=ref, count=count
    )

def load_aggregate_states(state: AggregateState, store, max_state) -> list[Any]:
    if state.kind != "aggregate" or state.schema_version != AGGREGATE_STATE_VERSION:
        raise _aggregate_error("INCOMPATIBLE_HISTORY", "aggregate state schema mismatch", version=state.schema_version)
    ref = state.state_ref
    limit = max_state
    data = b"".join(store.read(ref, max_bytes=limit if limit > 0 else ref.size_bytes))
    return pickle.loads(data)

def accumulate_partial(records, *, aggregates, bounds, store, check_stop, read_row):
    """Original K013 state fold over bound rows and intermediate artifact store."""
    max_state = bounds.max_state_bytes
    states = [aggregate.initial_state() for aggregate in aggregates]
    sizes = [_state_size(state, max_state) for state in states]
    count = 0
    block_rows = min(8192, max(1, bounds.max_batch_bytes // max(1, bounds.max_row_bytes)))
    block: list[dict[str, Any]] = []

    def consume() -> None:
        nonlocal count
        rows = tuple(block)
        for index, aggregate in enumerate(aggregates):
            partial = aggregate.aggregate_partial(rows)
            partial_size = _state_size(partial, max_state)
            if max_state > 0 and sizes[index] + partial_size > max_state:
                raise _aggregate_error("BUDGET_EXCEEDED", "aggregate merge coexistence exceeds max_state_bytes")
            merged = aggregate.merge_states(states[index], partial)
            sizes[index] = _state_size(merged, max_state)
            states[index] = merged
        count += len(rows)

    for record in records:
        check_stop()
        block.append(read_row(record))
        if len(block) >= block_rows:
            consume()
            block = []
    if block:
        consume()
    return _store_states(states, count, store)

def merge_partials(partials, *, aggregates, bounds, store, check_stop):
    """Original deterministic digest-order fold of admitted partial states."""
    max_state = bounds.max_state_bytes
    collected = list(partials)
    collected.sort(key=lambda state: state.state_ref.digest)
    states = [aggregate.initial_state() for aggregate in aggregates]
    sizes = [_state_size(state, max_state) for state in states]
    count = 0
    for partial in collected:
        check_stop()
        incoming = load_aggregate_states(partial, store, bounds.max_state_bytes)
        if len(incoming) != len(aggregates):
            raise _aggregate_error("INCOMPATIBLE_HISTORY", "partial aggregate arity mismatch")
        for index, aggregate in enumerate(aggregates):
            new = incoming[index]
            new_size = _state_size(new, max_state)
            if max_state > 0 and sizes[index] + new_size > max_state:
                raise _aggregate_error("BUDGET_EXCEEDED", "aggregate merge coexistence exceeds max_state_bytes")
            merged = aggregate.merge_states(states[index], new)
            sizes[index] = _state_size(merged, max_state)
            states[index] = merged
        count += partial.count
    return _store_states(states, count, store)

def finalize_aggregate_values(state, aggregates, *, store, max_state):
    """Original aggregate lifecycle and empty semantics before terminal publication."""
    states = load_aggregate_states(state, store, max_state)
    if len(states) != len(aggregates):
        raise _aggregate_error("INCOMPATIBLE_HISTORY", "aggregate state arity mismatch")
    if state.count == 0:
        return None
    result = {}
    for aggregate, accumulator in zip(aggregates, states):
        result[aggregate.name] = aggregate.finalize_state(accumulator)
    return result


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
            _, state_room = state_codec.measure([[worst for _ in states], worst],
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
