"""Neutral bounded selection over an original ordered record input."""
from dataclasses import asdict
from .dataflow import ArtifactRef
from .dataflow_errors import DataflowError

SCHEMA = 'demiflow.record-selection.v1'
MEDIA = 'application/vnd.demiflow.record-selection.v1'
BITS_MEDIA = 'application/vnd.demiflow.record-selection-bits.v1'
FIELDS = frozenset({'schema', 'input_ref', 'bitmap_ref', 'rows', 'selected'})


def selection_roots(value, *, max_rows):
    if (type(value) is not dict or set(value) != FIELDS or value['schema'] != SCHEMA
            or type(value['rows']) is not int or not 0 <= value['rows'] <= max_rows
            or type(value['selected']) is not int or not 0 <= value['selected'] <= value['rows']):
        raise DataflowError('CORRUPT_ARTIFACT', 'Invalid original record selection descriptor')
    try:
        source, bits = ArtifactRef(**value['input_ref']), ArtifactRef(**value['bitmap_ref'])
    except (TypeError, ValueError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Invalid record selection references') from exc
    if bits.media_type != BITS_MEDIA or bits.size_bytes != (value['rows'] + 7) // 8:
        raise DataflowError('CORRUPT_ARTIFACT', 'Record selection bitmap differs from its original range')
    if source.store_id != bits.store_id:
        raise DataflowError('CORRUPT_ARTIFACT', 'Record selection escaped its original store')
    return source, bits


def descriptor(source, bits, *, rows, selected, max_rows):
    value = dict(schema=SCHEMA, input_ref=asdict(source), bitmap_ref=asdict(bits), rows=rows, selected=selected)
    selection_roots(value, max_rows=max_rows)
    return value
