"""Original Arrow stream schema dependencies, without decoding any business body."""
from demiflow.execution.contracts.dataflow_errors import DataflowError


def source_materials(chunks, *, bounds):
    """Verify the full original stream, retain only its bounded IPC schema header.

    The store iterator authenticates SHA/EOF before schema metadata is exposed.
    Only16's source identity decoder can introduce typed schema/material roots;
    arbitrary Arrow/business metadata is never searched for reference strings.
    """
    from demiflow.execution.contracts.record_codec import admit_workspace
    header = bytearray()
    wanted = 8
    length_known = False
    try:
        for chunk in chunks:
            if len(header) < wanted:
                take = min(wanted - len(header), len(chunk))
                header.extend(memoryview(chunk)[:take])
                if not length_known and len(header) == 8:
                    prefix = int.from_bytes(header[:4], 'little', signed=True)
                    size = int.from_bytes(header[4:8], 'little', signed=True) if prefix == -1 else prefix
                    if size <= 0 or size > bounds.max_control_bytes:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Native stream schema exceeds its original bound')
                    wanted = size + (8 if prefix == -1 else 4)
                    admit_workspace(64 * wanted + 2 * len(chunk) + 4096, bounds,
                                    resident_bytes=bounds.max_resident_bytes // 4)
                    length_known = True
                    header.extend(memoryview(chunk)[take:take + max(0, wanted - len(header))])
        if not length_known or len(header) != wanted:
            raise DataflowError('CORRUPT_ARTIFACT', 'Native stream schema is truncated')
        import pyarrow as pa
        schema = pa.ipc.read_schema(pa.BufferReader(header))
        from demiflow.execution.contracts.source_native import SOURCE_ROWS_KEY, RESULT_ROWS_KEY, decode_source_rows
        metadata = schema.metadata or {}
        if SOURCE_ROWS_KEY in metadata and RESULT_ROWS_KEY in metadata:
            raise DataflowError('CORRUPT_ARTIFACT', 'Native stream has two identity authorities')
        if SOURCE_ROWS_KEY in metadata:
            from dataclasses import replace
            window = bounds.max_resident_bytes // 4 - 2 * wanted - 65536
            if window <= 0:
                raise DataflowError('BUDGET_EXCEEDED', 'Source identity decode exhausted original trace workspace')
            for identity in decode_source_rows(metadata[SOURCE_ROWS_KEY],
                                               bounds=replace(bounds, max_resident_bytes=window)):
                if identity.schema_ref is not None:
                    yield identity.schema_ref
                yield from identity.material_refs
    finally:
        chunks.close()
