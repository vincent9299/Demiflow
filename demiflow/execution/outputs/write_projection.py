"""Original write selection and receipt projection; neither advances a frontier."""
from collections.abc import Mapping
from dataclasses import replace
import json

from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.contracts.record_selection import MEDIA, BITS_MEDIA, descriptor, selection_roots


def write_passthrough_schema(schema, field, reference_kind='lance'):
    """Preserve declared input structure and its optional confirmed reference."""
    if schema is None or field is None:
        return schema
    if field in schema.names:
        raise DataflowError('INVALID_CONTRACT', 'Write output_ref would overwrite an original input field')
    import pyarrow as pa
    if reference_kind == 'material':
        artifact = pa.struct([pa.field('digest', pa.string()), pa.field('size_bytes', pa.int64()),
            pa.field('store_id', pa.string()), pa.field('key', pa.string()), pa.field('media_type', pa.string())])
        shape = pa.struct([pa.field('schema', pa.string()), pa.field('material_ref', artifact),
            pa.field('rows', pa.int64()), pa.field('origin', pa.string()), pa.field('run_id', pa.string()),
            pa.field('action_id', pa.string()), pa.field('sink_id', pa.string()), pa.field('index', pa.int64())])
    elif reference_kind == 'lance':
        shape = pa.struct([pa.field('uri', pa.string()), pa.field('version', pa.int64())])
    else:
        raise DataflowError('INVALID_CONTRACT', 'Unknown approved write reference shape')
    return schema.append(pa.field(field, shape))


def choose_record(record, *, spec, instance, services):
    field = spec.configuration.get('output_ref')
    if instance is None and field is None:
        return True
    from demiflow.execution.storage.streams import materialize_row
    from demiflow.execution.kernels.dataflow import _invoke_scoped
    row = materialize_row(record, store=services.store, bounds=services.bounds,
                          assignment=services.assignment)
    if field is not None and (not isinstance(row, Mapping) or field in row):
        raise DataflowError('INVALID_CONTRACT', 'Write output_ref would overwrite an original input field')
    return True if instance is None else _invoke_scoped(instance, row, (record,), spec)


def output_reference(reply, spec):
    receipt = thaw_json(reply.value)['receipt']
    value = receipt['data']
    native = value.get('native', receipt)
    reference = value.get('reference')
    if spec.configuration.get('reference_kind') == 'material':
        from demiflow.execution.contracts.write_material import material_reference
        reference = native['data'] if native is not None else reference
        if reference is not None:
            material_reference(reference)
            if (reference['origin'] != native['commit_id'] or reference['sink_id'] != native['sink_id']
                    or reference['sink_id'] != spec.configuration['occurrence_id']
                    or value.get('no_effect') is None and reference['action_id'] != reply.operation_id):
                raise DataflowError('CORRUPT_ARTIFACT', 'Write material differs from its original confirmed scope')
        return reference
    if native is not None:
        actual = native['data']
        if 'committed_version' in actual:
            reference = dict(uri=actual['uri'], version=actual['committed_version'])
    if reference is None:
        return None
    from .lance_sink import spec_from_identity
    if (type(reference) is not dict or set(reference) != {'uri', 'version'}
            or reference['uri'] != spec_from_identity(thaw_json(spec.configuration['target'])).uri
            or type(reference['version']) is not int or reference['version'] < 1):
        raise DataflowError('CORRUPT_ARTIFACT', 'Write output reference differs from its confirmed target')
    return reference


def project_record(record, *, selected, reference, spec, services, schemas, selected_ordinal=None):
    field = spec.configuration.get('output_ref')
    if field is None:
        return record
    schema = write_passthrough_schema(schemas.read(record.schema_ref), field, spec.configuration.get('reference_kind', 'lance'))
    if schema is None and (not selected or reference is None):
        return record
    from demiflow.execution.storage.streams import materialize_row
    from demiflow.execution.kernels.dataflow import _output_record
    row = materialize_row(record, store=services.store, bounds=services.bounds,
                          assignment=services.assignment)
    if not isinstance(row, Mapping) or field in row:
        raise DataflowError('INVALID_CONTRACT', 'Write output_ref would overwrite an original input field')
    materials = record.material_refs
    if selected and reference is not None and spec.configuration.get('reference_kind') == 'material':
        from demiflow.execution.contracts.write_material import material_reference, selected_material_reference
        ref = material_reference(reference)
        if reference['run_id'] != services.assignment.run_id:
            raise DataflowError('FENCED', 'Write material belongs to a different original run')
        reference = selected_material_reference(reference, selected_ordinal)
        if ref not in materials:
            materials = (*materials, ref)
    value = {**row, field: reference} if selected and reference is not None else row
    result = _output_record(record.record_id, record.source_position,
        value, record.sequence, services, schema_ref=schemas.put(schema), material_refs=materials)
    return replace(result, block_partition=record.block_partition)


def read_selection(ref, *, store, bounds):
    if type(ref) is not ArtifactRef or ref.media_type != MEDIA or ref.size_bytes > bounds.max_control_bytes:
        raise DataflowError('CORRUPT_ARTIFACT', 'Invalid original write selection reference')
    value = json.loads(b''.join(store.read(ref, max_bytes=bounds.max_control_bytes)))
    source, bits = selection_roots(value, max_rows=bounds.max_output_rows)
    return value, source, bits


def selection_bits(value, *, store, bounds):
    _, ref = selection_roots(value, max_rows=bounds.max_output_rows)
    rows = selected = 0
    for chunk in store.read(ref, max_bytes=max(1, ref.size_bytes), chunk_bytes=4096):
        for byte in chunk:
            for bit in range(8):
                if rows == value['rows']:
                    if byte >> bit:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Selection padding is not canonical')
                    break
                choice = bool(byte & (1 << bit))
                selected += choice
                rows += 1
                yield choice
    if rows != value['rows'] or selected != value['selected']:
        raise DataflowError('CORRUPT_ARTIFACT', 'Original selection totals differ')


def seal_selection(port, *, spec, instance, services):
    from contextlib import closing
    rows = selected = 0
    def chunks():
        nonlocal rows, selected
        pending, byte, offset = bytearray(), 0, 0
        with closing(port.records()) as records:
            for record in records:
                services.check_stop()
                choose = choose_record(record, spec=spec, instance=instance, services=services)
                selected += choose
                rows += 1
                byte |= int(choose) << offset
                offset += 1
                if offset == 8:
                    pending.append(byte)
                    byte = offset = 0
                    if len(pending) == 4096:
                        yield bytes(pending)
                        pending.clear()
        if offset:
            pending.append(byte)
        if pending:
            yield bytes(pending)
        if rows != port.count:
            raise DataflowError('CORRUPT_ARTIFACT', 'Selection changed the original whole input range')
    bits = services.store.put(chunks(), max_bytes=max(1, (port.count + 7) // 8), media_type=BITS_MEDIA)
    value = descriptor(port.whole_seal(), bits, rows=rows, selected=selected,
                       max_rows=services.bounds.max_output_rows)
    raw = document(value, services.bounds.max_control_bytes)
    return services.store.put(iter((raw,)), max_bytes=len(raw), media_type=MEDIA)


class _SelectedWindow:
    """The original generator window as the target sees the selected blocks.

    Admission and holding are the original window's own; nothing is budgeted
    here. Only the known structure is shown the way a yielded block would be
    projected, so an input with no rows still declares the target's columns
    instead of every input column. The input itself is never narrowed.
    """
    __slots__ = ('_window', '_columns')

    def __init__(self, window, columns):
        self._window, self._columns = window, columns

    @property
    def bounds(self):
        return self._window.bounds

    @property
    def schema(self):
        import pyarrow as pa
        schema = self._window.schema
        if schema is None or self._columns is None:
            return schema
        # Same order and membership as block.select() below.
        return pa.schema([schema.field(name) for name in self._columns if name in schema.names],
                         metadata=schema.metadata)

    def held_bytes(self, block=None):
        return self._window.held_bytes(block)

    def admit(self, amount, *, block=None):
        self._window.admit(amount, block=block)


class _SelectedBlocks:
    """The selected view of the original blocks, with their own holding window."""
    __slots__ = ('publication_window', '_blocks')

    def __init__(self, source, blocks, columns):
        window = getattr(source, 'publication_window', None)
        self.publication_window = None if window is None else _SelectedWindow(window, columns)
        self._blocks = blocks

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._blocks)

    def close(self):
        self._blocks.close()


def selected_blocks(blocks, *, choices=None, columns=None, bounds):
    """Borrow original bounded Arrow blocks; project only the target's range."""
    return _SelectedBlocks(blocks, _selected_blocks(blocks, choices=choices, columns=columns, bounds=bounds),
                           columns)


def _selected_blocks(blocks, *, choices, columns, bounds):
    import pyarrow as pa
    from demiflow.execution.contracts.record_codec import admit_workspace
    try:
        for block in blocks:
            if columns is not None:
                block = block.select([name for name in columns if name in block.schema.names])
            if choices is not None:
                indices = []
                for index in range(block.num_rows):
                    try:
                        selected = next(choices)
                    except StopIteration as exc:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Selection ended before original input') from exc
                    if selected:
                        indices.append(index)
                if not indices:
                    continue
                if len(indices) != block.num_rows:
                    admit_workspace(2 * block.get_total_buffer_size() + 32 * block.num_rows,
                                    bounds, resident_bytes=bounds.max_resident_bytes)
                    block = block.take(pa.array(indices, type=pa.int64()))
            yield block
        if choices is not None and next(choices, None) is not None:
            raise DataflowError('CORRUPT_ARTIFACT', 'Selection exceeds original input')
    finally:
        close = getattr(blocks, 'close', None)
        if close is not None:
            close()
        close = getattr(choices, 'close', None)
        if close is not None:
            close()


class NoEffectSink:
    """Original empty selection proves no external invocation, not target creation."""
    def __init__(self, scope, sink_id):
        self.scope, self.sink_id = scope, sink_id

    def prepare(self, blocks, context):
        return dict(schema='demiflow.empty-write-selection.v1', declaration=self.scope.declaration,
                    commit_id=context.commit_id, sink_id=self.sink_id)

    def inspect(self, prepared, context):
        expected = dict(schema='demiflow.empty-write-selection.v1', declaration=self.scope.declaration,
                        commit_id=context.commit_id, sink_id=self.sink_id)
        if prepared != expected:
            raise DataflowError('CORRUPT_ARTIFACT', 'No-effect selection differs from the original scope')
        return dict(commit_id=context.commit_id, sink_id=self.sink_id, status='committed',
                    data=dict(no_effect={'reason': 'empty_selection'}, reference=None))

    def commit(self, prepared, context):
        return self.inspect(prepared, context)

    def abort(self, prepared, context):
        return None
