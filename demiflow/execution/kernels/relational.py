"""Bounded relational kernels (lane K): join, reduce, union, groups.

K005 uses a bounded key/reference hash index over one journal-owned scratch
file. Business payloads are encoded once and hydrated only for matches; spilled
hash repartitioning relinks offsets and does not copy payloads. Duplicate-key
multiplicity and null-no-match semantics are preserved without global sorting.

K006/K008 group via the bounded external sort in ``ordering`` (contiguous groups
are required by reduce/group_batches, unlike ordinary join output order), fold a
user reducer in provenance order without assuming associativity, and keep large
groups on disk. K007 concatenates inputs in port order preserving multiplicity.
"""
from __future__ import annotations
from demiflow.execution.contracts.dataflow import stage_resident_bytes
from demiflow.execution.contracts.relational_region import (
    measured_reducer_shares, relational_floor_bytes, relational_full_bytes, reducer_resident_bytes)

from demiflow.operators.relational import merge_join_rows
import itertools
from collections.abc import Iterator, Mapping
from typing import Any

from demiflow.execution.contracts.dataflow import (
    KernelSpec,
    Record,
    RuntimeServices,
)

from demiflow.execution.kernels.dataflow import RECORD_DOMAIN, _check_stop, _cfg, _err, _occurrence, _output_record, _OutputBudget, logical_work_record_id
from demiflow.execution.contracts.record_codec import loads_row as _loads_row, dumps_row as _dumps_row
from demiflow.execution.storage.streams import materialize_row as _materialize_row
from demiflow.operators.relational import group_key as _group_key
from demiflow.execution.contracts.record_codec import record_identity as _hash_id
from demiflow.execution.kernels.ordering import build_sort_runs, merge_sort_runs
from demiflow.execution.kernels.materials import collect_material_dependencies


def _program(services: RuntimeServices, key: str, kind: str) -> Any:
    program = services.programs.get(key)
    if program is None:
        raise _err("INVALID_CONTRACT", "required program is not staged", program=key)
    if program.kind != kind:
        raise _err("INVALID_CONTRACT", "program kind mismatch", program=key, expected=kind)
    return program.value



def typed_join_pairs(left, right, *, spec, services, retained_key):
    """Compute with raw declared key columns; finite ports keep the fallback input."""
    from demiflow.execution.contracts.relational_region import TYPED_JOIN_SUFFIX, TYPED_JOIN_WINDOW
    from demiflow.execution.contracts.record_codec import ARROW_MEDIA_TYPES
    from demiflow.execution.storage.arrow_payload import batch_cache
    from demiflow.operators.typed_join import supports_typed_join_key, typed_join_positions
    if not any(s.stage_id.endswith(TYPED_JOIN_SUFFIX) for s in services.assignment.stages):
        return None
    import pyarrow as pa
    workspace = min(TYPED_JOIN_WINDOW, services.bounds.max_resident_bytes)
    window = workspace // 4
    columns = (tuple(spec.configuration['on']), tuple(spec.configuration.get('right_on') or spec.configuration['on']))
    key_inputs, inputs, types = [], [], None
    retained = 4096
    cache = batch_cache(services.store, services.bounds, assignment=getattr(services, 'assignment', None))
    from demiflow.execution.storage.record_schema import RecordSchemas
    schemas = RecordSchemas(services)
    for port, fields in zip((left, right), columns, strict=True):
        scan = port.within_offset_budget(window // 2048)
        if scan is None:
            return None
        records, chunks, seen = [], [[] for _ in fields], set()
        previous = None
        first = run = 0
        batch = None
        def flush():
            if batch is not None:
                for parts, field in zip(chunks, fields):
                    parts.append(batch.column(batch.schema.get_field_index(field)).slice(first, run))
        try:
            for record in scan:
                services.check_stop()
                if record.payload_ref is not None and record.payload_ref.media_type in ARROW_MEDIA_TYPES:
                    current, index = cache.locate(record)
                    schema = current.schema
                    if any(field not in schema.names for field in fields):
                        return None
                    declared = tuple(schema.field(field).type for field in fields)
                    retained += 2048
                    if record.payload_ref not in seen:
                        retained += current.get_total_buffer_size() + 1024 * len(fields)
                        seen.add(record.payload_ref)
                    if retained > window:
                        return None
                    if previous != record.payload_ref or index != first + run:
                        flush()
                        batch, first, run = current, index, 0
                        previous = record.payload_ref
                    run += 1
                else:
                    schema = schemas.read(record.schema_ref)
                    if schema is None or any(field not in schema.names for field in fields):
                        return None
                    declared = tuple(schema.field(field).type for field in fields)
                    retained += 2048 + 8 * record.encoded_bytes
                    if retained > window:
                        return None
                    flush()
                    previous, batch, run = None, None, 0
                    row = _materialize_row(record, store=services.store, bounds=services.bounds, assignment=getattr(services, 'assignment', None))
                    for parts, field, dtype in zip(chunks, fields, declared):
                        parts.append(pa.array([row[field]], type=dtype))
                    del row
                if types is None:
                    types = declared
                if declared != types or not all(supports_typed_join_key(t) for t in declared):
                    return None
                records.append(record)
            flush()
        finally:
            scan.close()
        inputs.append(records)
        if not records:
            # Keep empty-source error/typing behavior on the original path.
            return None
        key_inputs.append(tuple(pa.chunked_array(parts, type=dtype) for parts, dtype in zip(chunks, types, strict=True)))
    selection = typed_join_positions(*key_inputs, how=spec.configuration.get('how', 'inner'),
        max_resident_bytes=workspace, retained_bytes=retained, check_stop=services.check_stop)
    if selection is None:
        return None
    pairs, peak = selection
    services.check_stop()
    retained_key(peak)
    def output():
        try:
            for li, ri in pairs:
                yield inputs[0][li], inputs[1][ri] if ri is not None else None
        finally:
            pairs.close()
            retained_key(0)
    return output()


def _names_measured_grant(function):
    """A row/state that cannot fit a measured join or reducer grant names that grant and the remedies."""
    import functools

    @functools.wraps(function)
    def run(*args, spec, services, **kwargs):
        records = function(*args, spec=spec, services=services, **kwargs)
        if not getattr(services, 'measured_workspace', False):
            return records
        return _with_measured_grant(records, spec, services)
    return run


def _with_measured_grant(records, spec, services):
    from demiflow.execution.contracts.dataflow_errors import DataflowError, MAX_MESSAGE_CHARS
    try:
        yield from records
    except DataflowError as exc:
        if exc.code != 'BUDGET_EXCEEDED':
            raise
        granted, preferred = services.bounds.max_resident_bytes, relational_full_bytes(spec, services.bounds)
        hint = (f'; this {spec.kind} runs with measured memory ({granted} of its preferred {preferred} bytes) because '
                f'the plan did not fit with maximum-size rows: raise memory_bytes, or declare max_row_bytes '
                f'so the plan is checked before it starts')
        detail = str(exc).partition(': ')[2][:MAX_MESSAGE_CHARS - len(hint)]
        raise DataflowError('BUDGET_EXCEEDED', detail + hint, context=exc.context) from exc


@_names_measured_grant
def join_partitions(
    left: Iterator[Record],
    right: Iterator[Record],
    *,
    spec: KernelSpec,
    services: RuntimeServices,
    retain=None,
) -> Iterator[Record]:
    """K005: bounded key/reference hash join, no global business ordering."""
    if spec.kind == 'exclude_keys':
        from demiflow.execution.kernels.lance_keys import exclude_keys
        yield from exclude_keys(left, right, spec=spec, services=services)
        return
    from demiflow.execution.kernels.join_spool import join_pairs
    lk = tuple(_cfg(spec, "on"))
    rk = tuple(_cfg(spec, "right_on", list(lk)))
    how = "anti" if spec.kind == "exclude_keys" else _cfg(spec, "how", "inner")
    suffix = _cfg(spec, "suffix", "_right")
    if not lk or len(lk) != len(rk):
        raise _err("INVALID_CONTRACT", "join keys must have equal nonzero length")
    if how not in ("inner", "left", "semi", "anti"):
        raise _err("INVALID_CONTRACT", "unsupported join type", how=how)
    occurrence, budget = _occurrence(spec), _OutputBudget(spec, services, streaming=True)
    from demiflow.execution.contracts.dataflow import REF_CARRIER
    stored = spec.configuration.get('output_carrier') == REF_CARRIER
    from demiflow.execution.kernels.operator import _SpoolRecords
    key_bytes = [0]
    retain_key = lambda size: key_bytes.__setitem__(0, size)
    pairs = (typed_join_pairs(left, right, spec=spec, services=services, retained_key=retain_key)
             if type(left) is _SpoolRecords and type(right) is _SpoolRecords else None)
    if pairs is None:
        if type(left) is _SpoolRecords:
            left = left.for_join(lk)
        if type(right) is _SpoolRecords:
            right = right.for_join(rk)
        pairs = join_pairs(iter(left), iter(right), left_keys=lk, right_keys=rk,
                           how=how, services=services, bounded=stored,
                           try_small_right=spec.configuration.get('small_right_index') is True,
                           retained_key=retain_key)
    try:
        for sequence, (left_record, right_record) in enumerate(pairs):
            _check_stop(services)
            materials = collect_material_dependencies(
                record.material_refs for record in (left_record, right_record) if record is not None)
            left_row = _materialize_row(left_record, store=services.store, bounds=services.bounds, assignment=getattr(services, 'assignment', None))
            out_row = (left_row if right_record is None else merge_join_rows(left_row,
                _materialize_row(right_record, store=services.store, bounds=services.bounds, assignment=getattr(services, 'assignment', None)), lk, rk, suffix))
            record_id = logical_work_record_id(services, occurrence, "join", sequence)
            if stored:
                from demiflow.execution.contracts.record_codec import _typed_shape, admit_workspace, metadata_bytes
                from demiflow.execution.contracts.record_codec import _encode_payload
                # One actual left/right pair, bounded key index, and encoded
                # output coexist. No payload-sized transport batch is built.
                native = sum(_typed_shape(r.inline, services.bounds.max_row_bytes)[1]
                             for r in (left_record, right_record) if r is not None)
                size, row_native, tree = _typed_shape(out_row, services.bounds.max_row_bytes)
                from demiflow.execution.kernels.join_spool import _resident_limit
                held = native + row_native + key_bytes[0] + _resident_limit(services) // 16 + 16384
                if materials:
                    held += metadata_bytes(materials)
                admit_workspace(tree + 2 * size, services.bounds, resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)), retained=held)
                raw = _encode_payload(out_row, max_bytes=services.bounds.max_row_bytes)
                ref = services.store.put(iter((raw,)), max_bytes=services.bounds.max_row_bytes,
                                         media_type='application/octet-stream')
                out = Record(record_id, {'join_index':sequence}, ref, None, len(raw), sequence,
                    left_record.schema_ref if how in ('semi', 'anti') else None, material_refs=materials)
                del raw
                if retain is not None:
                    retain(held)
            else:
                out = _output_record(record_id, {"join_index": sequence}, out_row, sequence,
                    services, schema_ref=left_record.schema_ref if how in ('semi', 'anti') else None,
                    material_refs=materials)
            budget.charge(out)
            yield out
            del out, out_row, left_row, left_record, right_record
            if retain is not None:
                retain(0)
    finally:
        pairs.close()
        if retain is not None:
            retain(0)


def _ordered_group_rows(
    records: Iterator[Record], on: tuple[str, ...], spec: KernelSpec, services: RuntimeServices, *, memory=None
) -> Iterator[tuple[str, dict[str, Any], Record]]:
    from demiflow.operators.ordering import field_sort_key

    def group_sort_key(row):
        from demiflow.operators.relational import group_key_row
        row = group_key_row(row, on)
        _group_key(row, on)
        return field_sort_key(row, on, False)

    from demiflow.operators.ordering import reducer_sort_window as sort_window
    from demiflow.execution.contracts.relational_region import reducer_contract as contract
    window = sort_window(services.bounds,key_only=False) if memory is not None or contract(spec) is not None else None
    if window is not None and getattr(services, 'measured_workspace', False):
        from demiflow.operators.ordering import measured_reducer_sort_window
        order, _ = measured_reducer_shares(memory or contract(spec), services.bounds.max_resident_bytes)
        window = measured_reducer_sort_window(services.bounds, order)
    runs = build_sort_runs(records, spec=spec, services=services, window=window, key_for_row=group_sort_key)
    merged = merge_sort_runs(runs, spec=spec, services=services, window=window)
    try:
        for record in merged:
            row = _materialize_row(record, store=services.store, bounds=services.bounds, assignment=getattr(services, 'assignment', None))
            yield _group_key(row, on), row, record
            del row, record
    finally:
        try:
            merged.close()
        finally:
            from demiflow.execution.kernels.ordering import _release_runs
            _release_runs(runs, services)





@_names_measured_grant
def reduce_partition(
    records: Iterator[Record], *, spec: KernelSpec, services: RuntimeServices, retain=None
) -> Iterator[Record]:
    """K006: external grouping, provenance-order fold, no associativity assumed."""
    on = tuple(_cfg(spec, "on"))
    memory = admit_reducer(spec,services)
    yield from reduce_ordered_groups(_ordered_group_rows(records, on, spec, services,memory=memory),
                                     spec=spec, services=services, retain=retain)


def check_grant(value, bounds, assignment, *, join_depth=None, required=None):
    if required is None:
        required = reducer_resident_bytes(value,bounds,join_depth=join_depth)
    stages = getattr(assignment,'stages',())
    available = sum(min(stage.resident_bytes,stage.profile.requests['memory_bytes']) for stage in stages)
    if required > bounds.max_resident_bytes or stages and available < required:
        raise _err('RESOURCE_INFEASIBLE','Reducer known copies exceed the admitted resident grant')


def admit_reducer(spec, services, *, join_depth=None):
    from demiflow.operators.reducer_memory import declare, check_initial
    from demiflow.execution.contracts.relational_region import reducer_contract as contract
    from demiflow.data.plan import CallableSpec
    memory = contract(spec)
    if memory is not None or getattr(services.assignment,'stages',()):
        program = _program(services,_cfg(spec,'reducer_program'),'callable')
        if isinstance(program,CallableSpec):
            initial = program.call_args[0]
        else:
            ref=spec.configuration.get('initial_program')
            initial=_program(services,ref,'callable') if ref is not None else spec.configuration.get('initial')
        if memory is None:
            # Legacy sealed plans keep their original identity and grant. The
            # transient measurement can only prove that grant sufficient or
            # reject before input/copy/callback/pickle; it never edits the seal.
            memory=declare(initial,services.bounds)
        # A measured grant needs only its floor; its shares then count actual bytes.
        floor = (relational_floor_bytes(spec, services.bounds)
                 if getattr(services, 'measured_workspace', False) else None)
        check_grant(memory,services.bounds,services.assignment,join_depth=join_depth,required=floor)
        check_initial(initial,memory)
    return memory


def reduce_ordered_groups(ordered, *, spec: KernelSpec, services: RuntimeServices, memory_join_depth=None, retain=None):
    """One original sequential fold; caller proves complete ordered key groups."""
    memory = admit_reducer(spec,services,join_depth=memory_join_depth)
    pending_bytes = None
    if memory is not None and getattr(services, 'measured_workspace', False):
        # The state share of the measured grant replaces the full state window;
        # a finished group waits beside the merge readers of the ordering share.
        from demiflow.operators.ordering import measured_reducer_sort_window
        order, state = measured_reducer_shares(memory, services.bounds.max_resident_bytes)
        memory = {**memory, 'state_resident_bytes': max(1, min(memory['state_resident_bytes'], state))}
        pending_bytes = measured_reducer_sort_window(services.bounds, order).merge_resident_bytes
    on = tuple(_cfg(spec, "on"))
    if not on:
        raise _err("INVALID_CONTRACT", "empty group keys")
    program = _program(services, _cfg(spec, "reducer_program"), "callable")
    from demiflow.data.plan import CallableSpec
    from demiflow.data.runtime_contract import validator
    if isinstance(program, CallableSpec):
        if len(program.call_args) != 1:
            raise _err('INVALID_CONTRACT', 'Reducer program must bind one initial accumulator')
        reducer = program.target
        initial = program.call_args[0]
        fn_kwargs = dict(program.call_kwargs)
        validation = validator(reducer, program.runtime_contract) if program.runtime_contract is not None else None
    else:
        # Preserve the explicit low-level kernel fixture/legacy program form.
        initial_program = spec.configuration.get('initial_program')
        reducer = program
        initial = (_program(services,initial_program,'callable') if initial_program is not None
                   else spec.configuration.get('initial'))
        fn_kwargs = dict(spec.configuration.get("reducer_kwargs") or {})
        validation = None
    if not callable(reducer):
        raise _err("INVALID_CONTRACT", "reducer program must be callable")
    occurrence = _occurrence(spec)
    budget = _OutputBudget(spec, services, streaming=True)

    # The original fold reads one row of the next key before yielding the old
    # group. Retain only these two bounded dependency sets, never all groups.
    current_key, current_materials, previous_materials = None, (), ()

    def output(state,key,sequence):
        record_id = logical_work_record_id(services, occurrence, "reduce", key)
        materials = current_materials if key == current_key else previous_materials
        out = _output_record(record_id, {"group_key": key}, state, sequence, services,
                             material_refs=materials)
        budget.charge(out)
        return out

    iterator = iter(ordered)
    def rows():
        nonlocal current_key, current_materials, previous_materials
        for key,row,record in iterator:
            if key != current_key:
                previous_materials, current_materials = current_materials, ()
                current_key = key
            current_materials = collect_material_dependencies((current_materials, record.material_refs))
            yield key,row
            del row,record

    def output_roots(record):
        return record.inline,record.source_position,record.material_refs

    def retain_peers(size):
        if size:
            from demiflow.execution.contracts.record_codec import metadata_bytes
            size += sum(metadata_bytes(refs) for refs in (current_materials, previous_materials) if refs)
        retain(size)

    from demiflow.operators.relational import reduce_ordered_groups as fold
    try:
        yield from fold(rows(),reducer=reducer,initial=initial,fn_kwargs=fn_kwargs,pending_bytes=pending_bytes,
                        validation=validation,memory=memory,bounds=services.bounds,
                        output=output,output_roots=output_roots,
                        check_stop=services.check_stop,retain=None if retain is None else retain_peers)
    finally:
        close=getattr(iterator,'close',None)
        if close is not None:
            close()



def union_inputs(
    inputs: tuple[Iterator[Record], ...], *, spec: KernelSpec, services: RuntimeServices
) -> Iterator[Record]:
    """K007: port-order concatenation; shared reference is not business dedup."""
    budget = _OutputBudget(spec, services, streaming=True)
    for source in inputs:
        iterator = iter(source)
        try:
            for record in iterator:
                _check_stop(services)
                budget.charge(record)
                yield record
        finally:
            close = getattr(iterator, "close", None)
            if close is not None:
                close()


def emit_groups(
    records: Iterator[Record], *, spec: KernelSpec, services: RuntimeServices
) -> Iterator[Record]:
    """K008: finite complete groups, type-faithful keys, bounded batch output."""
    on = tuple(_cfg(spec, "on"))
    ordered = _ordered_group_rows(records, on, spec, services)
    try:
        yield from batch_ordered_groups(ordered, spec=spec, services=services)
    finally:
        ordered.close()


def batch_ordered_groups(ordered, *, spec, services, retained_limit=None):
    """One bounded Dataset group implementation for both ordered inputs."""
    from demiflow.execution.contracts.record_codec import (
        _typed_shape as typed_shape, admit_workspace, metadata_bytes,
        resident_limit, retained_record_bytes,
    )
    on = tuple(_cfg(spec, "on"))
    max_rows = _cfg(spec, "max_rows", 32)
    output = _cfg(spec, "output", "items")
    if not on or max_rows < 1 or output in on or output in ("group_index", "group_last"):
        raise _err("INVALID_CONTRACT", "invalid grouping fields or max_rows")
    occurrence = _occurrence(spec)
    budget = _OutputBudget(spec, services, streaming=True)
    sequence = 0
    limit = resident_limit(services.bounds, stage_resident_bytes(getattr(services, 'assignment', None)))
    if retained_limit is not None:
        if type(retained_limit) is not int or retained_limit <= 0:
            raise _err('INVALID_CONTRACT', 'Group resident subwindow must be a positive integer')
        limit = min(limit, retained_limit)

    for key, items in itertools.groupby(ordered, key=lambda item: item[0]):
        _check_stop(services)
        batch: list[dict[str, Any]] = []
        materials = ()
        base: dict[str, Any] | None = None
        index = 0
        retained = encoded = 0
        for _, row, _record in items:
            size, resident, _ = typed_shape(row, services.bounds.max_row_bytes)
            incoming = resident + retained_record_bytes(_record, services.bounds)
            admit_workspace(incoming + 512, services.bounds, resident_bytes=limit,
                            retained=retained + metadata_bytes(materials))
            if base is None:
                from demiflow.operators.relational import group_key_row
                base = group_key_row(row, on)
            base_bytes = typed_shape(base, services.bounds.max_row_bytes)[1]
            if len(batch) == max_rows:
                out = _emit_batch(base, output, batch, index, False, occurrence, sequence, services, budget,
                    material_refs=materials, retained=retained + incoming + base_bytes + metadata_bytes(materials),
                    resident_bytes=limit)
                sequence += 1
                yield out
                del out
                batch = []
                materials = ()
                index += 1
                retained = encoded = 0
            encoded += size
            retained += resident + 16  # one slot and its shallow mapping
            if encoded > services.bounds.max_row_bytes:
                raise _err('BUDGET_EXCEEDED', 'grouped rows exceed the output row ceiling')
            materials = collect_material_dependencies((materials, _record.material_refs))
            admit_workspace(incoming + base_bytes + metadata_bytes(materials), services.bounds,
                            resident_bytes=limit, retained=retained)
            batch.append(dict(row))
        if batch:
            out = _emit_batch(base, output, batch, index, True, occurrence, sequence, services, budget,
                material_refs=materials, retained=retained + incoming + base_bytes + metadata_bytes(materials),
                resident_bytes=limit)
            sequence += 1
            yield out
            del out


def _emit_batch(
    base: dict[str, Any],
    output: str,
    batch: list[dict[str, Any]],
    index: int,
    last: bool,
    occurrence: str,
    sequence: int,
    services: RuntimeServices,
    budget: _OutputBudget,
    *, material_refs=(), retained=0, resident_bytes=None,
) -> Record:
    row = {**base, output: batch, "group_index": index, "group_last": last}
    from demiflow.execution.contracts.record_codec import admit_row_copies
    admit_row_copies(row, services.bounds, resident_bytes=resident_bytes, retained=retained)
    record_id = logical_work_record_id(services, occurrence, "groups", sequence)
    out = _output_record(record_id, {"group_index": index}, row, sequence, services,
                         material_refs=material_refs, retained=retained)
    budget.charge(out)
    return out
