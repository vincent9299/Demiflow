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


def _workspace_basis(facts):
    # Exactly one original parent/layout occurs in each complete peak. Every
    # normalization, output and schema copy remains in the incremental charge.
    amount = facts.backing_bytes + facts.layout_bytes
    return (() if not amount else
            (MappingProxyType(dict(facts=facts, included_bytes=amount)),))


def native_ipc_storage_bound(batch, *, bounds, resident_bytes=None, retained=0):
    """Prove one complete IPC stream inside the caller's original workspace.

    Before Arrow sizing allocates, admit its full peak through the existing
    codec scope with the original parent/layout basis. The returned storage,
    sizing and save bounds retain their complete, undiscounted meanings.
    """
    import pyarrow as pa
    if type(batch) is not pa.RecordBatch:
        raise DataflowError('INVALID_CONTRACT','Native IPC requires one original RecordBatch')
    if int(pa.__version__.split('.')[0])!=SUPPORTED_ARROW_MAJOR:return None
    facts=native_buffer_holding_facts(batch,bounds=bounds)
    schema_ceiling=_native_schema_size_bound(batch.schema,bounds=bounds)
    # Offset/bitmap normalization can copy native parents during Arrow sizing.
    sizing=3*facts.backing_bytes+4*facts.layout_bytes+4*schema_ceiling
    if sizing>=2**63:
        raise DataflowError('BUDGET_EXCEEDED','IPC sizing has no original workspace')
    from .record_codec import _admit, resident_limit
    _admit(sizing + retained, resident_limit(bounds, resident_bytes),
           retained=retained, native_basis=_workspace_basis(facts))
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


def admit_native_ipc_save(batch, proof, *, bounds, resident_bytes=None, retained=0):
    """Admit the proved complete save peak before schema or output allocation.

    ``proof`` is the unchanged result of native_ipc_storage_bound for this
    immutable batch. The original native basis is recomputed from that batch;
    callers cannot supply a discount or remove any newly allocated copy.
    The existing codec callback owns aggregate admission and lifetime.
    """
    from collections.abc import Mapping
    from .record_codec import _admit, resident_limit
    if (not isinstance(proof, Mapping) or set(proof) != {
            'storage_bytes', 'sizing_workspace_bytes', 'save_workspace_bytes', 'schema_digest'}
            or any(type(proof[k]) is not int or not 0 <= proof[k] < 2**63
                   for k in ('storage_bytes', 'sizing_workspace_bytes', 'save_workspace_bytes'))):
        raise DataflowError('INVALID_CONTRACT', 'Native save requires its original complete IPC proof')
    facts = native_buffer_holding_facts(batch, bounds=bounds)
    schema_ceiling = _native_schema_size_bound(batch.schema, bounds=bounds)
    sizing = 3 * facts.backing_bytes + 4 * facts.layout_bytes + 4 * schema_ceiling
    expected = sizing + 4 * proof['storage_bytes'] + facts.backing_bytes + facts.layout_bytes
    if (proof['sizing_workspace_bytes'] != sizing or proof['save_workspace_bytes'] != expected
            or type(proof['schema_digest']) is not str or len(proof['schema_digest']) != 64):
        raise DataflowError('INVALID_CONTRACT', 'Native save changed its original workspace proof')
    _admit(expected + retained, resident_limit(bounds, resident_bytes),
           retained=retained, native_basis=_workspace_basis(facts))
