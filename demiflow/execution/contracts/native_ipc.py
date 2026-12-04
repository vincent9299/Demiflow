"""Structural bound for Arrow 25 V5, uncompressed, full dictionaries, one batch.

Message.fbs DictionaryBatch wraps RecordBatch with int64 id and bool isDelta.
The extra table/vtable, union tag, offset and eight-byte padding require <256
bytes in this fixed format. RecordBatch size includes its message/body padding;
16 per message covers continuation/length/EOS alignment conservatively.
Unknown implementations/options cannot reuse this proof.
"""
import hashlib
from types import MappingProxyType
from .buffer_layout import native_buffer_holding_facts, _native_arrays, _native_schema_size_bound
from .dataflow_errors import DataflowError

SUPPORTED_ARROW_MAJOR=25


def native_ipc_write_options():
    """The exact writer options for which native_ipc_storage_bound is proven."""
    import pyarrow as pa
    if int(pa.__version__.split('.')[0])!=SUPPORTED_ARROW_MAJOR:
        raise DataflowError('INCOMPATIBLE_HISTORY','Native IPC writer version lacks its format proof')
    return pa.ipc.IpcWriteOptions(metadata_version=pa.ipc.MetadataVersion.V5,
        use_legacy_format=False,compression=None,use_threads=False,emit_dictionary_deltas=False)


def native_ipc_storage_bound(batch, *, bounds):
    """Pure complete stream bound, including every schema dictionary ID and pin."""
    import pyarrow as pa
    if type(batch) is not pa.RecordBatch:
        raise DataflowError('INVALID_CONTRACT','Native IPC requires one original RecordBatch')
    if int(pa.__version__.split('.')[0])!=SUPPORTED_ARROW_MAJOR:return None
    facts=native_buffer_holding_facts(batch,bounds=bounds)
    schema_ceiling=_native_schema_size_bound(batch.schema,bounds=bounds)
    # Offset/bitmap normalization can copy native parents during Arrow sizing.
    sizing=3*facts.backing_bytes+4*facts.layout_bytes+4*schema_ceiling
    if sizing>=2**63 or sizing>bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED','IPC sizing has no original workspace')
    dictionaries=[]
    for array in _native_arrays(batch,bounds=bounds):
        if isinstance(array.type,pa.BaseExtensionType):return None
        if pa.types.is_dictionary(array.type):dictionaries.append(array.dictionary)
    native_ipc_write_options()
    schema=batch.schema.serialize().to_pybytes()
    if len(schema)>schema_ceiling:
        raise DataflowError('BUDGET_EXCEEDED','Schema exceeded its proven metadata ceiling')
    total=len(schema)+pa.ipc.get_record_batch_size(batch)+16*(len(dictionaries)+2)
    for array in dictionaries:
        # One entry per schema dictionary path, even if two fields share buffers.
        total+=pa.ipc.get_record_batch_size(pa.record_batch([array],names=['dictionary']))+256
    # Original parent + sizing temporaries + output growth/copy + frozen metadata.
    save=sizing+4*total+facts.backing_bytes+facts.layout_bytes
    if max(total,sizing,save)>=2**63:
        raise DataflowError('BUDGET_EXCEEDED','IPC proof overflows original int63')
    return MappingProxyType(dict(storage_bytes=total,sizing_workspace_bytes=sizing,
        save_workspace_bytes=save,schema_digest=hashlib.sha256(schema).hexdigest()))
