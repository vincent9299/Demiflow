"""Pure native output facts from the original fixed file snapshot and reader."""
from collections.abc import Mapping

from ..contracts.dataflow import Bounds, SourceSnapshot, SourceSplit, CONTROL_INT_MAX, thaw_json
from ..contracts.buffer_layout import FrozenRowLayoutBound, layout_bytes
from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import identity

_FIELDS = frozenset({'encoded_bytes', 'metadata_bytes', 'backing_bytes'})


def file_native_output_declaration(source, entries, *, bounds):
    """Seal a direct native output ceiling; inline empty binary rows exclude it."""
    return _file_output_layout_declaration(source, entries, bounds=bounds, allow_empty=False)


def file_checkpoint_output_declaration(source, entries, *, bounds):
    """Bound possible native parents without requiring every row to be native.

    Empty binary rows keep their original inline representation. This fact
    does not grant direct native output or change the existing reader.
    """
    return _file_output_layout_declaration(source, entries, bounds=bounds, allow_empty=True)


def _file_output_layout_declaration(source, entries, *, bounds, allow_empty):
    """Seal one output ceiling during the existing file snapshot pass.

    Only original binary/image reader grammars participate. Existing entries
    supply fixed sizes and display paths; this function opens no source, probes
    no sample and constructs no reader. An accepted empty binary file returns
    ordinary bytes, so a declaration containing one has no all-native proof.
    Image input decode/resize/conversion costs remain in the original source
    grant; this declaration bounds only its final output, never those peaks.
    """
    from demiflow.data.sources import FileSource
    from ..contracts.record_codec import metadata_structure_bound
    if type(source) is not FileSource or source.format not in {'binary_files', 'images'} or not entries:
        return None
    if source.format == 'binary_files' and any(type(item.get('size')) is not int
                                              or item['size'] < (0 if allow_empty else 1)
                                              or item['size'] > bounds.max_row_bytes for item in entries):
        return None
    include_paths = bool(source.options.get('include_paths', False))
    encoded = metadata = backing = 0
    for entry in entries:
        path = entry['path'] if include_paths else None
        if source.format == 'binary_files':
            from .binary_rows import _layout
            # A one-byte hypothetical parent conservatively covers an empty
            # row's lack of a native parent; scalar row storage is budgeted
            # separately by the original checkpoint row codec.
            size = max(1, entry['size'])
            layout = _layout(size, path)
        else:
            # Every accepted image_rows output has one <=max_row native owner,
            # <=3 dimensions and a Pillow primitive dtype (at most 3 chars).
            # This maximal metadata template need not be an allocatable array.
            size = bounds.max_row_bytes
            values = [dict(kind='ndarray', dtype='|c256', shape=[CONTROL_INT_MAX]*3,
                strides=[CONTROL_INT_MAX]*3, buffer_index=0, offset=0)]
            fields = [['image', 0]]
            if path is not None:
                values.append(dict(kind='scalar', value={'t': 'str', 'v': path}))
                fields.append(['path', 1])
            values.append(dict(kind='mapping', fields=fields))
            layout = dict(schema='demiflow.buffer_layout.v1', records=[{'value_index': len(values)-1}],
                          values=values, buffers=[dict(length=size, alignment=1)])
        layout['records'][0].update(record_id='f'*64,
            source_position=dict(file_index=CONTROL_INT_MAX, record_index=CONTROL_INT_MAX),
            sequence=CONTROL_INT_MAX, encoded_bytes=CONTROL_INT_MAX, schema_ref=None,
            block_partition=None, material_refs=[])
        encoded = max(encoded, len(layout_bytes(layout)))
        metadata = max(metadata, metadata_structure_bound(layout))
        backing = max(backing, size)
    if encoded > bounds.max_control_bytes:
        return None
    return dict(encoded_bytes=encoded, metadata_bytes=metadata, backing_bytes=backing)


def source_native_output_bound(snapshot, splits, *, bounds):
    """Return one-row direct native layout/backing ceilings, or no proof.

    A proof covers every selected split of the registered file reader. It
    assumes its original Worker output_buffer port; host shared-memory and
    actual pair authorization remain separate obligations. Exactly one final
    backing is emitted per row. No source, factory or arbitrary callable runs.
    Old snapshots, empty/plain sources and any binary empty-row fallback have
    no native guarantee. A malformed claimed proof fails closed.
    """
    if type(snapshot) is not SourceSnapshot or type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Native source bound requires original snapshot and bounds')
    fact = snapshot.immutable_identity.get('native_output_bound')
    return _source_output_layout_bound(snapshot, splits, fact, bounds=bounds)


def source_checkpoint_output_bound(snapshot, splits, *, bounds):
    """Read the fixed reader's layout bound, including inline-empty fallback."""
    if type(snapshot) is not SourceSnapshot or type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Source checkpoint bound requires original snapshot and bounds')
    facts = snapshot.immutable_identity
    fact = facts.get('native_output_bound', facts.get('checkpoint_output_bound'))
    return _source_output_layout_bound(snapshot, splits, fact, bounds=bounds)


def _source_output_layout_bound(snapshot, splits, fact, *, bounds):
    if fact is None:
        return None
    if (snapshot.kind != 'file' or snapshot.immutable_identity.get('format') not in {'binary_files', 'images'}
            or snapshot.replay != 'seek' or not snapshot.finite or snapshot.manifest_ref is None
            or snapshot.manifest_ref.digest != snapshot.immutable_identity.get('manifest_digest')
            or type(snapshot.immutable_identity.get('options_digest')) is not str
            or len(snapshot.immutable_identity['options_digest']) != 64):
        raise DataflowError('INVALID_CONTRACT', 'Native source proof differs from its fixed file owner')
    count = snapshot.immutable_identity.get('file_count')
    if type(count) is not int or not 0 < count <= CONTROL_INT_MAX:
        raise DataflowError('INVALID_CONTRACT', 'Native source proof requires a nonempty fixed file manifest')
    if not isinstance(splits, (tuple, list)) or not splits:
        return None
    seen = set()
    for split in splits:
        if (type(split) is not SourceSplit or split.source_id != snapshot.source_id
                or split.split_id != identity([snapshot.source_id, thaw_json(split.locator)])
                or set(split.locator) != {'file_index'}
                or type(split.locator['file_index']) is not int or not 0 <= split.locator['file_index'] < count
                or dict(split.start_cursor) != {'file_index': split.locator['file_index'], 'record_index': 0}
                or split.split_id in seen):
            raise DataflowError('INVALID_CONTRACT', 'Native output proof requires its original fixed file splits')
        seen.add(split.split_id)
    if (not isinstance(fact, Mapping) or set(fact) != _FIELDS
            or any(type(value) is not int or not 0 < value <= CONTROL_INT_MAX for value in fact.values())):
        raise DataflowError('INVALID_CONTRACT', 'Native source output bound is not a closed positive byte fact')
    if fact['encoded_bytes'] > bounds.max_control_bytes or fact['backing_bytes'] > bounds.max_row_bytes:
        return None
    return FrozenRowLayoutBound(**fact)
