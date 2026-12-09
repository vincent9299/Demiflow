"""Worker kernel invocation, scoped effects and bounded record assembly.

The worker owns invocation positions, cancellation, state/observation callbacks
and output record admission. Pure key and batch computation lives in operators;
the versioned record encoding and conversion budgets live in contracts.

Resource accounting: ``encoded_bytes`` is the byte length of the versioned
data-only row codec (``application/vnd.demiflow.record.v3``). It bounds wire/spool size,
not process RSS; Arrow logical bytes and decoded Python objects are accounted
separately where they coexist (see ``invoke_batch``).
"""
from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from demiflow.execution.kernels.operator import OperatorInstancePool

from demiflow.execution.contracts.record_codec import dumps_row as _dumps_row, loads_row as _loads_row, row_bytes as _row_bytes, input_row_bytes as _input_row_bytes
from demiflow.execution.storage.streams import materialize_row as _materialize_row
from demiflow.operators.arrow_batches import batch_to_rows as _batch_to_rows, rows_to_batch as _rows_to_batch
from demiflow.operators.ordering import shuffle_key_bytes as _shuffle_key_bytes
from demiflow.execution.contracts.record_codec import record_identity as _hash_id
from demiflow.execution.contracts.dataflow import stage_resident_bytes
from demiflow.execution.kernels.concurrent_calls import invoke_callback

import json
from collections.abc import Iterator, Mapping
from typing import Any

from demiflow.execution.contracts.dataflow import (
    ArtifactRef,
    CallableInstance,
    Kernel,
    KernelSpec,
    Record,
    RuntimeServices,
    thaw_record_value,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_kinds import kinds_with

ROW_MEDIA_TYPE = "application/vnd.demiflow.record.v3"
RECORD_MEDIA_TYPE = "application/x-demiflow-record-v1"

RECORD_DOMAIN = "dataflow-record-v3"

_MISSING = object()


def _err(code: str, message: str, **context: Any) -> DataflowError:
    return DataflowError(code, message, context=context)


def _check_stop(services: RuntimeServices) -> None:
    services.check_stop()


def _cfg(spec: KernelSpec, key: str, default: Any = _MISSING) -> Any:
    value = spec.configuration.get(key, _MISSING)
    if value is _MISSING:
        if default is _MISSING:
            raise _err("INVALID_CONTRACT", "kernel configuration missing field", field=key)
        return default
    return value


def _occurrence(spec: KernelSpec) -> str:
    value = _cfg(spec, "occurrence_id")
    if not isinstance(value, str) or not value:
        raise _err("INVALID_CONTRACT", "occurrence_id must be a non-empty string")
    return value


def _seed(spec: KernelSpec, services: RuntimeServices) -> int:
    value = spec.configuration.get("seed")
    if value is None:
        per_node = services.constants.get('constants', {}).get(_occurrence(spec), {})
        value = per_node.get('seed', per_node.get('random_seed', services.constants.get('random_seed')))
    if isinstance(value, bool) or not isinstance(value, int):
        raise _err("INVALID_CONTRACT", "a resolved integer seed is required")
    return value

















def _measured_input(record, services, retained):
    from demiflow.execution.contracts.record_codec import admit_row_copies
    if record.inline is not None:
        size = admit_row_copies(record.inline, services.bounds, resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)), retained=retained)
        return _materialize_row(record, store=services.store, bounds=services.bounds, assignment=getattr(services, 'assignment', None)), retained + 2 * size
    value = _materialize_row(record, store=services.store, bounds=services.bounds, assignment=getattr(services, 'assignment', None), measured=True, retained=retained)
    size = admit_row_copies(value, services.bounds, resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)), retained=retained)
    return value, retained + size


def _output_record(
    record_id: str,
    source_position: Mapping[str, Any],
    row: object,
    sequence: int,
    services: RuntimeServices,
    *, schema_ref=None, retained=None, material_refs=(), block_partition=None,
) -> Record:
    from demiflow.execution.contracts.buffer_layout import BufferRowRef
    if retained is not None:
        from demiflow.execution.contracts.record_codec import admit_row_copies, admit_workspace, metadata_bytes
        if type(row) is BufferRowRef:
            # The unchanged backing is already held by this invocation. Admit
            # only the new Record/projection shells, never a fictitious body copy.
            admit_workspace(1024 + metadata_bytes(row.field_map), services.bounds,
                resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)), retained=retained)
        else:
            admit_row_copies(row, services.bounds, resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)), retained=retained)
    from demiflow.execution.contracts.record_codec import _typed_shape
    from demiflow.execution.contracts.dataflow import thaw_json
    # Construct and freeze through the original validating constructor first.
    # This local shell cannot escape until its exact immutable body is measured.
    output = Record(
        record_id=record_id,
        source_position=thaw_json(source_position),
        payload_ref=None,
        inline=row,
        encoded_bytes=0,
        sequence=sequence,
        schema_ref=schema_ref,
        block_partition=block_partition,
        material_refs=material_refs,
        _transport_hold=row.block.owner if type(row) is BufferRowRef else None,
    )
    size = _typed_shape(output.inline, services.bounds.max_row_bytes, need='encoded')[0]
    object.__setattr__(output, 'encoded_bytes', size)
    output._body_facts.typed_bytes = size
    return output



def logical_work_record_id(services, *parts):
    """Bind synthesized finite outputs to logical work, never its retry epoch."""
    work = getattr(services, 'work', None)
    if work is None:
        raise _err('FENCED', 'Finite output identity requires its original logical work')
    return _hash_id([RECORD_DOMAIN, 'logical-work-v1', work.work_id, *parts])


def invocation_output_bound(spec: KernelSpec, *, bounds, input_rows=1):
    """Whole invocation (rows, encoded payload bytes), without calling user code.

    This describes the actual branches below, not a resident output slot or a
    sampled cardinality. Zero in the cumulative output limits means unlimited.
    Finite algorithms have a different, per-row streaming budget and therefore
    do not acquire a whole invocation proof from this function.
    """
    if type(input_rows) is not int or input_rows <= 0:
        raise _err('INVALID_CONTRACT', 'An invocation bound needs its complete positive input membership')
    if any(port.requirement != 'incremental' for port in spec.inputs):
        return None
    from demiflow.execution.operator_bindings.checkpoint import pending_image_capability
    pending = pending_image_capability(spec)
    if pending is not None:
        if input_rows > pending['input_rows']:
            return None
        size = pending['output_rows'] * bounds.max_row_bytes
        return pending['output_rows'], min(spec.output_bound_bytes, size) if spec.output_bound_bytes > 0 else size
    kind, cfg = spec.kind, spec.configuration
    if cfg.get('completion_barrier') == 'ordered_fixed_write':
        return input_rows, input_rows * bounds.max_row_bytes
    scalar = kind in ('union', 'FilterOp', 'LimitOp', 'RandomSampleOp', 'SelectColumnsOp',
                      'DropColumnsOp', 'RenameColumnsOp')
    scalar = scalar or kind in ('MapOp', 'BoundMapOp') and (
        not cfg.get('streaming_map') or cfg.get('row_result') == 'mapping')
    if scalar:
        # These paths preserve or construct one bounded Record. They do not
        # all call _OutputBudget, so a smaller spec.output_bound_bytes is not a
        # substitute for the max_row_bytes actually enforced on that Record.
        return (1, bounds.max_row_bytes) if input_rows == 1 else None
    unary = kind in ('FlatMapOp', 'MapOp', 'BoundMapOp', 'DeduplicateOp',
        'AgentMapOp', 'prompt', 'agent', 'fetch',
        'VectorSearchOp', 'SearchWebOp')
    batch = kind in ('MapBatchesOp', 'embedding', 'EmbeddingMapOp')
    if not (batch or unary and input_rows == 1):
        return None
    rows, size = bounds.max_output_rows, spec.output_bound_bytes
    if rows <= 0 or size <= 0:
        return None
    return rows, min(size, rows * bounds.max_row_bytes)


class _OutputBudget:
    """Pre-yield output row/byte admission; never truncates (C06)."""

    def __init__(self, spec: KernelSpec, services: RuntimeServices, *, streaming=False) -> None:
        self._max_rows = services.bounds.max_output_rows
        self._max_bytes = spec.output_bound_bytes
        self._streaming = streaming
        self._rows = 0
        self._bytes = 0

    def charge(self, record: Record) -> None:
        self._rows += 1
        self._bytes += record.encoded_bytes
        if self._max_rows > 0 and self._rows > self._max_rows:
            raise _err("BUDGET_EXCEEDED", "output row budget exceeded", rows=self._rows)
        # Finite relational scopes stream successive rows through bounded
        # channels; their resident output allowance is not a lifetime byte cap.
        # UDF expansion/batches retain the cumulative per-invocation allowance.
        admitted = record.encoded_bytes if self._streaming else self._bytes
        if self._max_bytes > 0 and admitted > self._max_bytes:
            raise _err("BUDGET_EXCEEDED", "output byte budget exceeded", bytes=admitted)


def _invocation_scope(instance, records, spec, *, ordinal=None, materials=None):
    from demiflow.execution.worker.row_scope import RowScope
    from demiflow.execution.kernels.concurrent_calls import INVOCATION_SCOPE, INVOCATION_ORDINAL
    if not records:
        raise _err('INVALID_CONTRACT', 'Invocation requires bounded nonempty members')
    explicit = INVOCATION_SCOPE.get()
    scope = getattr(instance, 'native_scope', None)
    if explicit is not None:
        occurrence = explicit
        call_ordinal = INVOCATION_ORDINAL.get()
        if call_ordinal is None:
            raise _err('INCOMPATIBLE_HISTORY', 'Pending invocation lacks its original ordinal')
    elif scope is not None:
        call_ordinal = instance.native_call_ordinal
        occurrence = _hash_id(['dataflow-call-v3', *scope, call_ordinal])
        instance.native_call_ordinal += 1
    else:
        # Direct trusted kernel calls have no managed instance. Their caller
        # must pass the ordinal to distinguish repeated identical batches.
        call_ordinal = 0 if ordinal is None else ordinal
        occurrence = _hash_id(['dataflow-call-v3', _occurrence(spec),
                               [record.record_id for record in records], call_ordinal])
    if materials is None:
        materials = tuple(dict.fromkeys(ref for record in records for ref in record.material_refs))
    return RowScope(occurrence, material_refs=materials,
                    record_ids=tuple(record.record_id for record in records), ordinal=call_ordinal)


class _ScopedIterator:
    """Restore call context only while business next/close actually executes."""
    def __init__(self, iterator, scope):
        self.iterator, self.scope = iterator, scope

    def __iter__(self):
        return self

    def _run(self, function):
        from demiflow.execution.worker.row_scope import set_row_scope
        with set_row_scope(self.scope):
            return function()

    def __next__(self):
        return self._run(self.iterator.__next__)

    def close(self):
        close = getattr(self.iterator, 'close', None)
        if close is not None:
            return self._run(close)


def _invoke_scoped(instance, value, records, spec, *, scope=None):
    from demiflow.execution.worker.row_scope import set_row_scope
    from demiflow.execution.operator_bindings.work import bind_invocation
    scope = scope or _invocation_scope(instance, records, spec)
    with set_row_scope(scope):
        bind_invocation(instance, record_ids=scope.record_ids, ordinal=scope.ordinal)
        if spec.configuration.get('material_output'):
            from demiflow.execution.operator_bindings.material_result import invoke_material_result
            result = invoke_material_result(invoke_callback, instance, value)
        else:
            result = invoke_callback(instance, value)
        return _ScopedIterator(result, scope) if isinstance(result, Iterator) else result


def _business_miss(exc, cfg):
    from demiflow.execution.contracts.control_errors import RuntimeContractError
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.execution.contracts.control_errors import ServiceStopped
    from demiflow.execution.contracts.dataflow_failures import failure_code
    # Only the callback deadline class certifies that cancellation drained;
    # ordinary control/budget/unknown-effect failures can never become a miss.
    from demiflow.execution.kernels import async_instance
    callback_timeout = getattr(async_instance, 'CallbackDeadlineExceeded', None)
    if (callback_timeout is not None and isinstance(exc, callback_timeout)
            and cfg.get('hard_timeout') is not None):
        names = {cls.__module__ + '.' + cls.__qualname__ for cls in TimeoutError.__mro__}
        return 'TimeoutError' if set(cfg.get('catch', ())) & names else 'hard_timeout'
    if failure_code(exc) == 'UNKNOWN_EFFECT':
        return None
    remaining = 32

    def business_only(error, depth):
        nonlocal remaining
        if remaining <= 0:
            return False
        remaining -= 1
        if (not isinstance(error, Exception)
                or isinstance(error, (RuntimeContractError, DataflowError,
                                      RecoveryContractError, ServiceStopped))):
            return False
        if isinstance(error, BaseExceptionGroup):
            children = BaseExceptionGroup.exceptions.__get__(error)
            if depth >= 4 or len(children) > 16:
                return False
            return all(business_only(child, depth + 1) for child in children)
        return True

    if not business_only(exc, 0):
        return None
    admitted = set(cfg.get('catch', ()))
    names = {cls.__module__ + '.' + cls.__qualname__ for cls in type(exc).__mro__}
    return type(exc).__name__ if admitted & names else None


def _observed_call(function, *args, observe=None, **kwargs):
    """Time only a preselected call; diagnostics never retain a business body."""
    if observe is None:
        return function(*args, **kwargs)
    import asyncio
    import time
    started, error_kind = time.perf_counter_ns(), 0
    try:
        return function(*args, **kwargs)
    except BaseException as exc:
        error_kind = (3 if isinstance(exc, (asyncio.CancelledError, GeneratorExit))
                      else 2 if isinstance(exc, TimeoutError) else 1)
        raise
    finally:
        try:
            observe(time.perf_counter_ns() - started, error_kind)
        except Exception:
            pass  # Only the optional sampling callback is contained here.


def invoke_unary(
    spec: KernelSpec,
    record: Record,
    *,
    instance: CallableInstance,
    services: RuntimeServices,
    schemas=None,
    observe=None,
    state_bytes=None,
) -> Iterator[Record]:
    """K002: per-row map/filter/flat_map/column/sample/limit semantics."""
    _check_stop(services)
    kind = spec.kind
    cfg = spec.configuration
    if kind == 'LimitOp':
        yield record
        return
    from demiflow.execution.contracts.buffer_layout import BufferRowRef
    if kind in ('SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp') and type(record.inline) is BufferRowRef:
        from demiflow.operators.relational import select_columns, drop_columns, rename_columns
        from demiflow.execution.contracts.record_codec import retained_record_bytes
        if kind == 'SelectColumnsOp':
            row = select_columns(record.inline, tuple(_cfg(spec, 'columns')))
        elif kind == 'DropColumnsOp':
            row = drop_columns(record.inline, set(_cfg(spec, 'columns')))
        else:
            row = rename_columns(record.inline, _cfg(spec, 'names'))
        if schemas is None:
            from demiflow.execution.storage.record_schema import RecordSchemas
            schemas = RecordSchemas(services)
        # project() composes onto the original backing; schema projection uses
        # current input names so repeated renames retain the same typed fields.
        current = dict(record.inline.field_map or ((key, key) for key in record.inline))
        by_source = {value: key for key, value in current.items()}
        fields = row.field_map or tuple((key, key) for key in row)
        schema_ref = schemas.project(record.schema_ref,
            columns=[by_source[source] for _, source in fields], names=[name for name, _ in fields])
        if (row is record.inline and record.block_partition is None
                and record.payload_ref is None and schema_ref == record.schema_ref):
            # An identity projection creates neither a body nor a Record shell.
            # Keep the current row limit and complete original schema identity;
            # changed partitions still use the ordinary output below.
            from demiflow.execution.contracts.record_codec import record_body_facts
            record_body_facts(record, services.bounds, need='encoded')
            yield record
            return
        retained = retained_record_bytes(record, services.bounds) + (state_bytes() if state_bytes else 0)
        yield _output_record(record.record_id, record.source_position, row, record.sequence, services,
            schema_ref=schema_ref, retained=retained, material_refs=record.material_refs)
        return
    if kind in ('SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp') and record.payload_ref is not None:
        from demiflow.execution.contracts.record_codec import ARROW_MEDIA_TYPES
        from demiflow.execution.storage.arrow_payload import batch_cache
        from demiflow.operators.relational import project_columns
        if record.payload_ref.media_type in ARROW_MEDIA_TYPES:
            cache = batch_cache(services.store, services.bounds, assignment=getattr(services, 'assignment', None))
            batch, _ = cache.locate(record)
            projection = project_columns(batch.schema.names, kind, cfg)
            if projection is not None:
                if schemas is None:
                    from demiflow.execution.storage.record_schema import RecordSchemas
                    schemas = RecordSchemas(services)
                projected = cache.project(record, *projection, schemas)
                if projected is not None:
                    yield projected
                    return
    low_memory = getattr(services, 'measured_workspace', False)
    input_bytes = 0
    if low_memory or state_bytes is not None:
        initial_state = state_bytes() if state_bytes else 0
        row, retained = _measured_input(record, services, initial_state)
        input_bytes = retained - initial_state
    else:
        row = _materialize_row(record, store=services.store, bounds=services.bounds, assignment=getattr(services, 'assignment', None))

    def output_record(*args, material_refs=record.material_refs, **kwargs):
        current = state_bytes() if state_bytes else 0
        retained = input_bytes + current if low_memory or state_bytes is not None else None
        return _output_record(*args, **kwargs, retained=retained, material_refs=material_refs)

    position = record.source_position
    sequence = record.sequence
    if schemas is None:
        from demiflow.execution.storage.record_schema import RecordSchemas
        schemas = RecordSchemas(services)

    if kind in ("MapOp", "BoundMapOp") and not cfg.get("streaming_map"):
        result = _observed_call(_invoke_scoped, instance, row, (record,), spec, observe=observe)
        from demiflow.operators.arrow_batches import map_row
        result = map_row(result)
        yield output_record(record.record_id, position, result, sequence, services)
    elif kind == "FilterOp":
        selected = _observed_call(_invoke_scoped, instance, row, (record,), spec, observe=observe)
        if state_bytes is not None:
            from demiflow.execution.contracts.record_codec import admit_workspace
            admit_workspace(state_bytes(), services.bounds, resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)), retained=input_bytes)
        if selected:
            yield record
    elif kind == "FlatMapOp":
        occurrence = _occurrence(spec)
        values = _observed_call(_invoke_scoped, instance, row, (record,), spec, observe=observe)
        from demiflow.operators.arrow_batches import flat_map_iterator, flat_map_row
        iterator = flat_map_iterator(values)
        budget = _OutputBudget(spec, services)
        try:
            for index, item in enumerate(iterator):
                _check_stop(services)
                item = flat_map_row(item)
                child_id = _hash_id([RECORD_DOMAIN, record.record_id, occurrence, index])
                out = output_record(child_id, position, item, sequence, services)
                budget.charge(out)
                yield out
            if state_bytes is not None:
                from demiflow.execution.contracts.record_codec import admit_workspace
                admit_workspace(state_bytes(), services.bounds, resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)), retained=input_bytes)
        finally:
            close = getattr(iterator, "close", None)
            if close is not None:
                close()
    elif kind in ("MapOp", "BoundMapOp", "DeduplicateOp", "AgentMapOp",
                  "prompt", "agent", "fetch", "VectorSearchOp", "SearchWebOp"):
        one_row = cfg.get('row_result') == 'mapping'
        try:
            result = _observed_call(_invoke_scoped, instance, row, (record,), spec, observe=observe)
        except Exception as exc:
            if _business_miss(exc, cfg) is None:
                raise
            return
        from demiflow.execution.contracts.dataflow import MaterialOutput
        materials = record.material_refs
        if cfg.get('material_output'):
            if type(result) is not MaterialOutput:
                raise _err('INVALID_CONTRACT', 'Sealed adapter did not supply its typed material result')
            materials = tuple(dict.fromkeys((*materials, *result.material_refs)))
            result = result.value
        elif type(result) is MaterialOutput:
            raise _err('INVALID_CONTRACT', 'Ordinary callback cannot attach runtime materials')
        if one_row:
            from demiflow.operators.arrow_batches import map_row

            yield output_record(record.record_id, position, map_row(result), sequence, services, material_refs=materials)
            return
        if result is None:
            return
        rows = iter((result,)) if isinstance(result, Mapping) else iter(result)
        budget = _OutputBudget(spec, services)
        try:
            for index, out_row in enumerate(rows):
                _check_stop(services)
                from demiflow.operators.arrow_batches import async_map_row
                out_row = async_map_row(out_row)
                child = record.record_id if index == 0 else _hash_id([RECORD_DOMAIN, record.record_id, _occurrence(spec), index])
                out = output_record(child, position, out_row, sequence, services, material_refs=materials)
                budget.charge(out)
                yield out
        finally:
            close = getattr(rows, 'close', None)
            if close is not None:
                close()
    elif kind == "SelectColumnsOp":
        columns = tuple(_cfg(spec, "columns"))
        from demiflow.operators.relational import select_columns
        projected = select_columns(row, columns)
        yield output_record(record.record_id, position, projected, sequence, services,
                             schema_ref=schemas.project(record.schema_ref, columns=columns))
    elif kind == "DropColumnsOp":
        columns = tuple(_cfg(spec, "columns"))
        from demiflow.operators.relational import drop_columns
        kept = drop_columns(row, columns)
        yield output_record(record.record_id, position, kept, sequence, services,
                             schema_ref=schemas.project(record.schema_ref, columns=tuple(kept)))
    elif kind == "RenameColumnsOp":
        names = _cfg(spec, "names")
        from demiflow.operators.relational import rename_columns
        renamed = rename_columns(row, names)
        yield output_record(record.record_id, position, renamed, sequence, services,
                             schema_ref=schemas.project(record.schema_ref, names=tuple(renamed)))
    elif kind == "RandomSampleOp":
        from demiflow.operators.ordering import sample_fraction, sample_record
        fraction = sample_fraction(_cfg(spec, "fraction"))
        seed = _seed(spec, services)
        if sample_record(record.record_id, fraction, seed=seed, occurrence_id=_occurrence(spec)):
            yield record
    else:
        raise _err("INVALID_CONTRACT", "kind is not a unary kernel", kind=kind)


def _callback_table(records, services, *, zero_copy, schema=None):
    """Reassemble the original business batch from validated, consecutive IPC slices."""
    import pyarrow as pa
    from demiflow.execution.contracts.record_codec import _resident_budget
    from demiflow.execution.contracts.buffer_layout import BufferRowRef
    if all(type(record.inline) is BufferRowRef for record in records):
        return _native_callback_table(records, services, schema=schema)
    from demiflow.execution.storage.arrow_payload import batch_cache
    cache = batch_cache(services.store, services.bounds, assignment=getattr(services, 'assignment', None))
    limit = min(services.bounds.max_batch_bytes,
                _resident_budget(services.bounds, getattr(services, 'assignment', None)))
    pieces = []
    retained = 0
    # Count each backing buffer once per contiguous artifact run. An
    # interleaving is safe too: a replacement cache may allocate a new parent.
    previous = None
    for record in records:
        services.check_stop()
        if record.payload_ref != previous:
            if retained + 4 * record.payload_ref.size_bytes > limit:
                return None
            previous = record.payload_ref
            new_ref = True
        else:
            new_ref = False
        batch, index = cache.locate(record)
        if new_ref:
            retained += batch.get_total_buffer_size() + record.payload_ref.size_bytes
            if retained > limit:
                return None
        if pieces and not new_ref and pieces[-1][1] + pieces[-1][2] == index:
            pieces[-1][2] += 1
        else:
            pieces.append([batch, index, 1])
    table = pa.Table.from_batches([part.slice(start, count) for part, start, count in pieces])
    # Keep zero-copy slices when there is no room to consolidate. With room,
    # compact fragmented scans columnwise so the callback and writer receive
    # one native chunk per column instead of one artifact per input row.
    if not zero_copy and len(pieces) > 1 and 3 * retained + 256 * len(table.schema) <= limit:
        table = table.combine_chunks()
    return table


def _native_callback_table(records, services, *, schema):
    """Borrow consecutive Arrow scalars from one validated native owner."""
    import pyarrow as pa
    from demiflow.execution.contracts.buffer_layout import _value
    from demiflow.execution.contracts.record_codec import admit_workspace, retained_records_bytes
    first = records[0].inline
    fields = first.field_map if first.field_map is not None else tuple((key, key) for key in first)
    original = dict(first._fields())
    columns = []
    for name, source in fields:
        node = first.block.layout['values'][original[source]]
        if node['kind'] != 'arrow_element':
            return None
        columns.append((name, source, node['array_index'], node['row_index']))
    for offset, record in enumerate(records):
        services.check_stop()
        row = record.inline
        if (row.block is not first.block or row.field_map != first.field_map
                or row.row_index != first.row_index + offset):
            return None
        actual = dict(row._fields())
        for _, source, array_index, start in columns:
            node = row.block.layout['values'][actual[source]]
            if (node['kind'] != 'arrow_element' or node['array_index'] != array_index
                    or node['row_index'] != start + offset):
                return None
    if not columns:
        return None  # Arrow's empty table cannot represent this row membership.
    admit_workspace(1024 + 256 * len(columns), services.bounds,
        resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)),
        retained=retained_records_bytes(records, services.bounds))
    arrays = [_value(first.block, array_index).slice(start, len(records))
              for _, _, array_index, start in columns]
    return (pa.Table.from_arrays(arrays, schema=schema) if schema is not None else
            pa.Table.from_arrays(arrays, names=[name for name, *_ in columns]))


def _mapped_arrow_output(result, *, binding, schemas, services, budget, retained_bytes):
    """Consume callback outputs once and leave each original occurrence with its ACK owner."""
    import pyarrow as pa
    from collections.abc import Iterator
    from demiflow.execution.contracts.record_codec import _MAX_ROWS
    from demiflow.execution.contracts.record_codec import _resident_budget
    from demiflow.execution.storage.streams import store_mapped_arrow

    outputs = result if isinstance(result, Iterator) else (result,)
    ordinal = 0
    try:
        for output in outputs:
            if isinstance(output, (pa.RecordBatch, pa.Table)):
                parent_bytes = output.get_total_buffer_size()
                if retained_bytes + parent_bytes > _resident_budget(services.bounds, getattr(services, 'assignment', None)):
                    raise _err('BUDGET_EXCEEDED', 'Arrow callback input and retained result exceed the worker grant')
                # Each membership digest costs 67 bytes in the bounded IPC header.
                max_rows = min(_MAX_ROWS, max(1, (min(8192, services.bounds.max_control_bytes) - 256) // 80))
                table = pa.Table.from_batches([output]) if isinstance(output, pa.RecordBatch) else output
                batches = table.to_reader(max_chunksize=max_rows)
                try:
                    for chunk in batches:
                        _check_stop(services)
                        if not chunk.num_rows:
                            continue
                        schema_ref = schemas.put(chunk.schema)
                        members = [binding(ordinal + i) for i in range(chunk.num_rows)]
                        carried = store_mapped_arrow(chunk, members, schema_ref, store=services.store, bounds=services.bounds, assignment=getattr(services, "assignment", None),
                            retained_bytes=retained_bytes + parent_bytes)
                        if carried is None:
                            # Unsupported types retain their exact historical typed-row validation.
                            for i, (key, source) in enumerate(members):
                                row = chunk.slice(i, 1).to_pylist()[0]
                                record = _output_record(key, source.source_position, row, source.sequence,
                                                        services, schema_ref=schema_ref)
                                _check_stop(services)
                                budget.charge(record)
                                yield record
                        else:
                            for record in carried:
                                _check_stop(services)
                                budget.charge(record)
                                yield record
                        ordinal += chunk.num_rows
                finally:
                    batches.close()
            else:
                schema_ref = None
                def set_schema(value):
                    nonlocal schema_ref
                    schema_ref = schemas.put(value)
                for row in _batch_to_rows(output, 'pyarrow', on_schema=set_schema):
                    _check_stop(services)
                    key, source = binding(ordinal)
                    record = _output_record(key, source.source_position, row, source.sequence,
                                            services, schema_ref=schema_ref)
                    budget.charge(record)
                    yield record
                    ordinal += 1
    finally:
        close = getattr(outputs, 'close', None)
        if close is not None:
            close()


def _invoke_batch_value(instance, batch, records, spec, *, scope, observe=None):
    """Apply business-miss policy once at the original callback boundary."""
    try:
        return _observed_call(_invoke_scoped, instance, batch, records, spec, scope=scope, observe=observe)
    except Exception as exc:
        miss = _business_miss(exc, spec.configuration)
        if miss is None:
            raise
        return _MISSING


def invoke_batch(
    spec: KernelSpec,
    records: tuple[Record, ...],
    *,
    instance: CallableInstance | None,
    services: RuntimeServices,
    schemas=None,
    observe=None,
    ordinal=None,
    write_selection=None,
) -> Iterator[Record]:
    """K003: common map_batches formats, cardinality and zero-copy semantics."""
    _check_stop(services)
    if not records:
        return
    if spec.configuration.get('completion_barrier') == 'ordered_fixed_write':
        from demiflow.execution.outputs.write_operator import submit_write
        from demiflow.execution.outputs.write_projection import choose_record, output_reference, project_record
        replay = write_selection[0] if write_selection is not None else None
        if replay is not None:
            from demiflow.execution.outputs.write_selection_replay import restore_selection
            from demiflow.execution.outputs.write_operator import submit_replayed_selection
            choices = restore_selection(spec, records, replay, services=services, ordinal=ordinal,
                                        restore=write_selection[2])
            reply = submit_replayed_selection(spec, replay, services=services, ordinal=ordinal)
        else:
            choices = [choose_record(record, spec=spec, instance=instance, services=services) for record in records]
            selected = [index for index, choice in enumerate(choices) if choice] if instance is not None else None
            state = None
            if write_selection is not None:
                from demiflow.execution.outputs.write_selection_replay import save_selection_state
                state = save_selection_state(spec, records, services=services, ordinal=ordinal,
                                             snapshot=write_selection[1])
            reply = submit_write(spec, records, services=services, ordinal=ordinal,
                                 selected=selected, selection_state=state)
        reference = output_reference(reply, spec) if spec.configuration.get('output_ref') else None
        selected_ordinal = 0
        for record, choice in zip(records, choices):
            yield project_record(record, selected=choice, reference=reference, spec=spec, services=services,
                                 schemas=schemas, selected_ordinal=selected_ordinal if choice else None)
            selected_ordinal += bool(choice)
        return
    kind = spec.kind
    cfg = spec.configuration
    from demiflow.execution.kernels.materials import collect_material_dependencies
    inherited_materials = collect_material_dependencies(record.material_refs for record in records)
    input_bytes = sum(_input_row_bytes(record) for record in records)
    budget = _OutputBudget(spec, services)
    if schemas is None:
        from demiflow.execution.storage.record_schema import RecordSchemas
        schemas = RecordSchemas(services)
    schema = schemas.read(records[0].schema_ref) if records else None
    if any(record.schema_ref != records[0].schema_ref for record in records):
        raise _err('INVALID_CONTRACT', 'one business batch cannot mix declared schemas')
    output_ref = [None]
    expected = cfg.get("predict_output_schema")
    # Only the sealed common capability proves member correspondence; batch
    # size and an old parallel configuration field provide no such proof.
    cardinality = cfg['execution_contract']['output_cardinality']
    one_to_one = expected is not None and cardinality == 'one'
    preserves_members = one_to_one or kind in ("embedding", "EmbeddingMapOp")
    keyed = one_to_one
    occurrence = spec.configuration.get("occurrence_id")

    from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
    # Record identities are already retained by the original input. Admit the
    # new fixed-member tuple and conservative references before constructing it.
    scope_bytes = 256 + 160 * len(records) + metadata_bytes(inherited_materials)
    admit_workspace(scope_bytes, services.bounds,
                    resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)))
    call_scope = _invocation_scope(instance, records, spec, ordinal=ordinal, materials=inherited_materials)

    def binding(index):
        if preserves_members:
            if index >= len(records):
                raise _err('INVALID_CONTRACT', 'One-to-one batch emitted excess members')
            return records[index].record_id, records[index]
        return _hash_id([RECORD_DOMAIN, 'batch', call_scope.occurrence, index]), records[0]

    if (kind == 'MapBatchesOp' and cfg.get('batch_format') == 'pyarrow' and records
            and expected is None and not inherited_materials):
        from demiflow.execution.contracts.record_codec import is_arrow_record
        from demiflow.execution.contracts.buffer_layout import BufferRowRef
        if (all(is_arrow_record(record) for record in records)
                or all(type(record.inline) is BufferRowRef for record in records)):
            table = _callback_table(records, services, zero_copy=cfg.get('zero_copy_batch', False), schema=schema)
            if table is not None:
                result = _invoke_batch_value(instance, table, records, spec, scope=call_scope, observe=observe)
                if result is None or result is _MISSING:
                    return
                yield from _mapped_arrow_output(result, binding=binding, schemas=schemas,
                    services=services, budget=budget, retained_bytes=table.get_total_buffer_size() + scope_bytes)
                return
    retained = None
    if getattr(services, 'measured_workspace', False):
        rows, retained = [], scope_bytes
        for record in records:
            value, retained = _measured_input(record, services, retained)
            rows.append(value)
    else:
        rows = [_materialize_row(record, store=services.store, bounds=services.bounds, assignment=getattr(services, 'assignment', None)) for record in records]
    if expected is not None:
        from demiflow.data.training_schema import PREDICTION_ROW_ID
        from demiflow.operators.arrow_batches import (validate_prediction_input, correlate_prediction_input,
            prediction_output_schema, validate_prediction_row, validate_prediction_row_schema,
            validate_prediction_count)
        required = cfg['predict_input_schema']
        validate_prediction_input(rows, schema, required, keyed=keyed)
        if keyed:
            input_bytes += sum(len(record.record_id) + len(PREDICTION_ROW_ID) + 64 for record in records)
            if input_bytes > services.bounds.max_batch_bytes:
                raise _err('BUDGET_EXCEEDED', 'Prediction input identities exceed the batch budget')
            # Union can deliver the same source record through two branches.
            # Include its position in this call so both results have to echo
            # their own occurrence even when their source identities match.
            prediction_ids = tuple(_hash_id([call_scope.occurrence, rec.record_id, i])
                                   for i, rec in enumerate(records))
            rows, schema = correlate_prediction_input(rows, schema, prediction_ids)

    def output_schema(value):
        if expected is not None and value is not None:
            value = prediction_output_schema(value, expected, keyed=keyed)
        output_ref[0] = schemas.put(value)

    if kind == "MapBatchesOp":
        batch_format = cfg.get("batch_format", "default")
        zero_copy = bool(cfg.get("zero_copy_batch", False))
        batch, extra = _rows_to_batch(rows, batch_format, services.bounds, schema=schema)
        # Arrow/pandas cast keeps the source Python rows alive alongside the
        # converted buffers; admit both before invoking the callable (C06/V023).
        if input_bytes + extra > services.bounds.max_batch_bytes:
            raise _err(
                "BUDGET_EXCEEDED",
                "batch conversion coexistence exceeds max_batch_bytes",
                input_bytes=input_bytes,
                converted_bytes=extra,
            )
        result = _invoke_batch_value(instance, batch, records, spec, scope=call_scope, observe=observe)
        if result is _MISSING:
            return
        out_rows = iter(()) if result is None else _batch_to_rows(result, batch_format, on_schema=output_schema)
    elif kind in ("embedding", "EmbeddingMapOp"):
        if input_bytes > services.bounds.max_batch_bytes:
            raise _err("BUDGET_EXCEEDED", "batch exceeds max_batch_bytes", bytes=input_bytes)
        try:
            result = _observed_call(_invoke_scoped, instance, rows, records, spec, scope=call_scope, observe=observe)
        except Exception as exc:
            if _business_miss(exc, cfg) is None:
                raise
            return
        if result is None:
            return
        out_rows = _batch_to_rows(result, "rows")
    else:
        raise _err("INVALID_CONTRACT", "kind is not a batch kernel", kind=kind)

    count = 0
    try:
        for index, out_row in enumerate(out_rows):
            _check_stop(services)
            if one_to_one:
                validate_prediction_row(out_row, index, len(records),
                    identities=prediction_ids if keyed else None)
            count += 1
            record_id, source = binding(index)
            if expected is not None and output_ref[0] is None:
                validate_prediction_row_schema(out_row, expected)
            out = _output_record(record_id, source.source_position, out_row, source.sequence, services,
                                 schema_ref=output_ref[0], retained=retained, material_refs=inherited_materials)
            budget.charge(out)
            yield out
        if one_to_one:
            validate_prediction_count(count, len(records))
        elif preserves_members and count != len(records):
            raise _err("INVALID_CONTRACT", "One-to-one batch changed its original member count")
    finally:
        close = getattr(out_rows, 'close', None)
        if close is not None:
            close()


def restore_finish_cursor(spec: KernelSpec, *, services: RuntimeServices,
                          finite_input, cursor: dict, retain) -> None:
    """Validate the original write frontier without replaying its selector."""
    fields = {'port', 'emitted'}
    selected = bool(spec.configuration.get('write_selection'))
    if selected:
        fields.add('selection')
    if (spec.kind != 'WriteOp' or type(cursor) is not dict or set(cursor) != fields
            or finite_input is None or finite_input.eoi is not True or not callable(retain)):
        raise _err('INCOMPATIBLE_HISTORY', 'Invalid original write finish frontier')
    if not selected:
        return
    from contextlib import closing
    from demiflow.execution.outputs.write_projection import read_selection, selection_bits
    selection, original, bits = read_selection(cursor['selection'],
        store=services.store, bounds=services.bounds)
    if original != finite_input.whole_seal() or selection['rows'] != finite_input.count:
        raise _err('INCOMPATIBLE_HISTORY', 'Restored selection changed the original input')
    with closing(selection_bits(selection, store=services.store, bounds=services.bounds)) as choices:
        for _ in choices:
            _check_stop(services)
    for ref in (cursor['selection'], bits):
        retain(ref)


def finish_kernel(
    spec: KernelSpec, *, services: RuntimeServices, mode: str, ordinal: int,
    finite_input=None, instance=None, cursor=None, schemas=None, retain=None,
) -> Iterator[Record]:
    """Finish a registered write adapter after its owner's complete input EOI.

    The worker retains its cursor, input and material owners. This adapter
    borrows those original values and delegates publication to the write owner;
    only a successful publication can produce the original downstream rows.
    """
    _check_stop(services)
    if (spec.kind != 'WriteOp' or mode not in ('whole', 'fixed_batch')
            or type(ordinal) is not int or not 0 <= ordinal < 2**63):
        raise _err('INVALID_CONTRACT', 'Invalid registered finish mode or ordinal')
    fixed = spec.configuration.get('completion_barrier') == 'ordered_fixed_write'
    if mode == 'fixed_batch':
        if not fixed or any(value is not None for value in (finite_input, instance, cursor, schemas, retain)):
            raise _err('INVALID_CONTRACT', 'Fixed-batch finish accepts only its original ordinal')
        from demiflow.execution.outputs.write_operator import submit_write
        submit_write(spec, (), services=services, ordinal=ordinal, finish=True)
        return
    if (fixed or ordinal != 0 or finite_input is None or finite_input.eoi is not True
            or type(cursor) is not dict or not callable(retain)):
        raise _err('INVALID_CONTRACT', 'Whole finish requires complete original input, cursor and retention')
    from contextlib import closing
    from demiflow.execution.outputs.write_operator import submit_write
    from demiflow.execution.outputs.write_projection import (
        choose_record, output_reference, project_record, read_selection, seal_selection, selection_bits,
    )
    manifest = finite_input.whole_seal()
    selection = None
    if spec.configuration.get('write_selection'):
        manifest = cursor.get('selection')
        if manifest is None:
            manifest = seal_selection(finite_input, spec=spec, instance=instance, services=services)
            cursor['selection'] = manifest
        selection, original, bits = read_selection(manifest, store=services.store, bounds=services.bounds)
        if original != finite_input.whole_seal() or selection['rows'] != finite_input.count:
            raise _err('INCOMPATIBLE_HISTORY', 'Write selection changed its original finite input')
        for ref in (manifest, bits):
            retain(ref)
    elif spec.configuration.get('output_ref'):
        with closing(finite_input.records()) as records:
            for record in records:
                choose_record(record, spec=spec, instance=None, services=services)
    reply = submit_write(spec, manifest, services=services, ordinal=ordinal)
    reference = output_reference(reply, spec) if spec.configuration.get('output_ref') else None
    choices = selection_bits(selection, store=services.store, bounds=services.bounds) if selection else None
    selected_ordinal = 0
    try:
        with closing(finite_input.records()) as records:
            for record in records:
                _check_stop(services)
                choice = True if choices is None else next(choices, None)
                if choice is None:
                    raise _err('CORRUPT_ARTIFACT', 'Write selection does not cover original finite output')
                yield project_record(record, selected=choice, reference=reference,
                    spec=spec, services=services, schemas=schemas,
                    selected_ordinal=selected_ordinal if choice else None)
                selected_ordinal += bool(choice)
            if choices is not None and next(choices, None) is not None:
                raise _err('CORRUPT_ARTIFACT', 'Write selection exceeds original finite output')
    finally:
        if choices is not None:
            choices.close()


# Kinds assembled by the single factory. Relational kinds come from KeyedSource
# (join/reduce/groups/exclude_keys) and UnionSource. Each set is the kinds that
# carry the role of the same name in the kind table.
_UNARY_KINDS = kinds_with("unary")
_BATCH_KINDS = kinds_with("batch")
_MODEL_KINDS = kinds_with("model")
_RELATIONAL_KINDS = kinds_with("relational")
_ORDERING_KINDS = kinds_with("ordering")
_AGGREGATE_KINDS = kinds_with("aggregate")
_STREAM_GROUP_KINDS = kinds_with("stream_group")

KERNEL_KINDS = (
    _UNARY_KINDS | _BATCH_KINDS | _MODEL_KINDS | _RELATIONAL_KINDS
    | _ORDERING_KINDS | _AGGREGATE_KINDS | _STREAM_GROUP_KINDS | kinds_with("write")
)


def make_kernel(
    spec: KernelSpec, *, services: RuntimeServices, partition_id: str,
    finite_services: RuntimeServices | None = None,
    instance_pool: OperatorInstancePool | None = None,
) -> Kernel:
    """K001: the single registry-backed factory; unknown kinds fail before start."""
    kind = spec.kind
    if kind not in KERNEL_KINDS:
        raise _err("INVALID_CONTRACT", "unknown kernel kind", kind=kind)
    if 'cache' in spec.configuration or 'cache_namespace' in spec.configuration:
        raise _err('INVALID_CONTRACT', 'Retired cache kernel configuration; use the sealed map factory')
    from demiflow.execution.kernels.operator import OperatorKernel

    return OperatorKernel(spec, services=services, partition_id=partition_id,
                          finite_services=finite_services, instance_pool=instance_pool)
