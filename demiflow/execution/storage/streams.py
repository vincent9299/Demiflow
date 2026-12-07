"""Streams implementation."""
from __future__ import annotations

from pathlib import Path

from demiflow.execution.contracts.dataflow import thaw_record_value, stage_resident_bytes
from demiflow.execution.contracts.record_codec import loads_row

from demiflow.execution.contracts.record_codec import row_upper, mapped_row_bytes, mapped_member, MAPPED_ARROW_MEDIA


import json
from demiflow.execution.contracts.state_codec import PACK_MEDIA, pack_limit

from demiflow.execution.contracts.record_codec import document_limit, line_limit, read_chunk_bytes, _frame_budget_error, admit_workspace, decode_frame

import sys
from demiflow.execution.contracts.dataflow_errors import DataflowError


class _ChunkStream:
    """File-like view over a bounded store chunk iterator for incremental unpickling.

    Only the bytes needed for the current row are retained; the whole block/result is
    never materialised before slicing.
    """

    def __init__(self, chunks) -> None:
        self._it = iter(chunks)
        self._buf = bytearray()
        self._eof = False

    def _pull(self) -> bool:
        if self._eof:
            return False
        try:
            chunk = next(self._it)
        except StopIteration:
            self._eof = True
            return False
        self._buf.extend(chunk)
        return True

    def read(self, n: int = -1) -> bytes:
        if n is None or n < 0:
            while self._pull():
                pass
            data = bytes(self._buf)
            self._buf.clear()
            return data
        while len(self._buf) < n and self._pull():
            pass
        data = bytes(self._buf[:n])
        del self._buf[:n]
        return data

    def readline(self, max_bytes: int) -> bytes:
        while True:
            index = self._buf.find(b"\n")
            if index >= 0:
                if index + 1 > max_bytes:
                    raise DataflowError("BUDGET_EXCEEDED", "stored record frame exceeds its bound")
                data = bytes(memoryview(self._buf)[: index + 1])
                del self._buf[: index + 1]
                return data
            if len(self._buf) > max_bytes:
                raise DataflowError("BUDGET_EXCEEDED", "stored record frame exceeds its bound")
            if not self._pull():
                data = bytes(self._buf)
                self._buf.clear()
                return data

    def close(self):
        self._eof = True
        self._buf.clear()
        close = getattr(self._it, 'close', None)
        if close is not None:
            close()


class _ReplayLines:
    """Physical small-chunk reads; every growth is admitted before allocation."""
    def __init__(self, chunks, *, chunk_bytes, check):
        self._chunks = iter(chunks)
        self._chunk_bytes, self._check = chunk_bytes, check
        self._buffer = bytearray()
        self._held_chunk = 0
        self._eof = False

    @property
    def buffered_bytes(self):
        return sys.getsizeof(self._buffer) + self._held_chunk

    def readline(self, maximum):
        while True:
            index = self._buffer.find(b'\n')
            size = index + 1 if index >= 0 else len(self._buffer) if self._eof else None
            if size is not None:
                if size > maximum:
                    raise DataflowError('BUDGET_EXCEEDED', 'stored record frame exceeds its bound')
                # Extracted bytes and bytearray's old/new storage during shrink.
                self._check(2 * sys.getsizeof(self._buffer) + self._held_chunk + size)
                line = bytes(memoryview(self._buffer)[:size])
                del self._buffer[:size]
                return line
            if len(self._buffer) > maximum:
                raise DataflowError('BUDGET_EXCEEDED', 'stored record frame exceeds its bound')
            # The underlying generator retains its last chunk while fetching
            # the next one; extend can briefly retain old and grown bytearrays.
            self._check(2 * sys.getsizeof(self._buffer) + self._held_chunk + 3 * self._chunk_bytes)
            try:
                chunk = next(self._chunks)
            except StopIteration:
                self._held_chunk = 0
                self._eof = True
                continue
            # Advancing chunks may retain new segment-index metadata. Its
            # physical chunk allocation has already been admitted by the
            # original reader; recheck the complete buffer growth with that
            # metadata now live, before bytearray.extend allocates its copy.
            # Keep the previous held chunk charged until this second check.
            self._check(2 * sys.getsizeof(self._buffer) + self._held_chunk + 3 * self._chunk_bytes)
            self._held_chunk = len(chunk)
            self._buffer.extend(chunk)
            del chunk

    def close(self):
        self._buffer.clear()
        self._held_chunk = 0
        self._eof = True
        self._chunks.close()


def read_document(ref, store, bounds, *, resident_bytes=None, retained=0, _maximum=None,
                  _workspace_bytes=None, _metadata_retained=0):
    """Bound existing artifact bytes before reading, including legacy stores."""
    if _workspace_bytes is not None:
        resident_bytes = min(bounds.max_resident_bytes if resident_bytes is None else resident_bytes,
                             _workspace_bytes)
    retained += _metadata_retained
    size = ref.size_bytes
    maximum = document_limit(bounds) if _maximum is None else min(_maximum, line_limit(bounds))
    if type(size) is not int or not 0 <= size <= maximum:
        _frame_budget_error('stored document exceeds frame byte bound')
    from demiflow.execution.storage.objects import RunArtifactStore
    chunk_size = min(size, read_chunk_bytes(bounds, resident_bytes)) if isinstance(store, RunArtifactStore) else size
    admit_workspace(2 * size + 2 * chunk_size + 512, bounds, resident_bytes=resident_bytes, retained=retained)
    options = {'chunk_bytes':max(1, chunk_size)} if isinstance(store, RunArtifactStore) else {}
    output = bytearray(size)
    destination = memoryview(output)
    offset = 0
    iterator = store.read(ref, max_bytes=maximum, **options)
    try:
        for chunk in iterator:
            if type(chunk) is not bytes or offset + len(chunk) > size:
                raise DataflowError('CORRUPT_ARTIFACT', 'stored document differs from its reference size')
            destination[offset:offset + len(chunk)] = chunk
            offset += len(chunk)
        chunk = None
        if offset != size:
            raise DataflowError('CORRUPT_ARTIFACT', 'stored document is truncated')
        return bytes(output)
    finally:
        close = getattr(iterator, 'close', None)
        if close is not None: close()

def frame_stream(chunks, bounds, *, resident_bytes=None, check_workspace=None):

    return _ReplayLines(chunks, chunk_bytes=read_chunk_bytes(bounds, resident_bytes),
        check=(check_workspace if check_workspace is not None
               else lambda size: admit_workspace(size, bounds, resident_bytes=resident_bytes)))

def read_pending_frame(ref, store, bounds, *, resident_bytes):
    raw = read_document(ref, store, bounds, resident_bytes=resident_bytes, _maximum=line_limit(bounds))
    return decode_frame(raw, bounds, resident_bytes=resident_bytes, newline=False)


def iter_kernel_images(store, ref, bounds, *, _read=None):
    """Yield verified member bytes, then authenticate the original outer object.

    A caller must exhaust this iterator before acting on any returned member.
    GC only mutates after its entire root trace; read_kernel_image retains just
    the requested member and exhausts all other members before returning.
    """

    limit = pack_limit(bounds)
    if ref.media_type != PACK_MEDIA or ref.size_bytes > limit:
        raise DataflowError('BUDGET_EXCEEDED', 'kernel pack exceeds original recovery workspace')
    read = store.read if _read is None else _read
    from demiflow.execution.contracts.state_codec import iter_kernel_pack_members
    chunks = read(ref, max_bytes=max(1, limit))
    # Reserve an original body-sized window for the caller's selected member
    # while later members are parsed. No member may escape as a verified pack
    # until both parser and original outer store iterator have reached EOF.
    members = iter_kernel_pack_members(chunks, bounds=bounds, max_bytes=ref.size_bytes,
                                       retained=ref.size_bytes)
    try:
        yield from members
    finally:
        members.close()



def put_arrow_batch(batch, raw_header, estimate, media_type, store):
    """Stream one pre-admitted uncompressed IPC batch to the original artifact store."""
    from demiflow.execution.contracts.record_codec import arrow_payload_chunks
    chunks = arrow_payload_chunks(batch, raw_header, estimate=estimate, media_type=media_type)
    failure = None
    try:
        return store.put(chunks, max_bytes=estimate, media_type=media_type)
    except BaseException as exc:
        failure = exc
        raise
    finally:
        try:
            chunks.close()
        except BaseException as cleanup:
            if failure is None:
                raise
            failure.add_note('Arrow encoder cleanup also failed: ' + str(cleanup))


def store_mapped_arrow(batch, bindings, schema_ref, *, store, bounds, assignment=None, retained_bytes):
    """Authenticate output occurrences sharing an IPC artifact; None selects typed rows."""
    import json
    import pyarrow as pa
    from demiflow.execution.contracts.dataflow import ArtifactRef, Record
    from demiflow.execution.contracts.dataflow import thaw_json as thaw_control_json
    from demiflow.execution.contracts.record_codec import encode_document
    from demiflow.execution.contracts.record_codec import metadata_bytes, json_encoding_shape, arrow_payload_budget
    window, resident_budget = arrow_payload_budget(bounds, assignment)
    header_limit = min(8192, bounds.max_control_bytes)
    if len(bindings) != batch.num_rows:
        raise DataflowError('INVALID_CONTRACT', 'Mapped Arrow bindings differ from batch rows')
    # A member is a 64-character digest even before JSON punctuation. Admit
    # bounded metadata and original positions before constructing their copies.
    metadata = 512 + batch.num_rows * 1024
    if batch.num_rows * 68 + 128 > header_limit:
        return None
    metadata += 3 * metadata_bytes(tuple((source.source_position, source.material_refs) for _, source in bindings))
    if retained_bytes + metadata + 4 * header_limit > resident_budget:
        return None
    sizes = []
    for index in range(batch.num_rows):
        size = row_upper(batch, index)
        if size is None:
            return None
        exact = mapped_row_bytes(batch, index, bounds.max_row_bytes)
        if exact > bounds.max_row_bytes:
            return None
        sizes.append(exact)
    members = [mapped_member(key, source.source_position) for key, source in bindings]
    value = dict(v=1, members=members, sizes=sizes, schema=schema_ref.digest, count=batch.num_rows)
    try:
        header_resident, header_size, _ = json_encoding_shape(value, max_bytes=header_limit)
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            return None
        raise
    if retained_bytes + metadata + header_resident + 2 * header_size > resident_budget:
        return None
    header = json.dumps(value, sort_keys=True, separators=(',', ':')).encode()
    estimate = pa.ipc.get_record_batch_size(batch) + schema_ref.size_bytes + len(header) + 256
    if estimate > window or retained_bytes + 8 * estimate + window > resident_budget:
        return None
    probe = ArtifactRef('0' * 64, estimate, schema_ref.store_id, '0' * 64, MAPPED_ARROW_MEDIA)
    def records(ref):
        for (key, source), size in zip(bindings, sizes):
            yield Record(key, thaw_control_json(source.source_position), ref, None, size,
                         source.sequence, schema_ref, material_refs=source.material_refs)
    try:
        for record in records(probe):
            raw = encode_document(record, bounds, resident_bytes=resident_budget,
                                  payload_limit=bounds.max_row_bytes, retained=retained_bytes + metadata)
            if len(raw) > bounds.max_row_bytes:
                return None  # Preserve the original reference-document fallback.
            del raw
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            return None
        raise
    ref = put_arrow_batch(batch, header, estimate, MAPPED_ARROW_MEDIA, store)
    return list(records(ref))


def read_kernel_image(store, ref, bounds, *, occurrence, partition, admit=None):
    """Single bounded compatibility reader shared by runtime and observations."""
    from ..contracts.operator_checkpoint import KERNEL_MANIFEST_MEDIA, decode_operator_manifest, operator_manifest_media
    if ref.media_type == KERNEL_MANIFEST_MEDIA:
        from ..contracts.recovery_contract import MAX_DOCUMENT_BYTES
        raw = read_document(ref, store, bounds,
            _maximum=min(bounds.max_state_bytes, bounds.max_control_bytes, MAX_DOCUMENT_BYTES))
        from ..contracts.record_codec import raw_workspace, admit_workspace
        peak = 6 * raw_workspace(raw, typed=False)
        admit_workspace(peak, bounds)
        if admit is not None:
            admit(peak)
        manifest = decode_operator_manifest(raw, bounds=bounds)
        if operator_manifest_media(manifest) != ref.media_type:
            raise DataflowError('CORRUPT_ARTIFACT', 'Inline kernel storage type differs from its manifest')
        image = manifest['kernel']
        if image['occurrence_id'] != occurrence or image['partition_id'] != partition:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Inline kernel has another original occurrence or partition')
        from ..contracts.state_codec import dumps
        from ..contracts.dataflow import thaw_json
        from ..contracts.operator_kernel_image import PURE_BYTES
        from ..contracts.record_codec import metadata_bytes
        retained = len(raw) + metadata_bytes(manifest) + 2 * metadata_bytes(image)
        def admit_image(size):
            admit_workspace(retained + size, bounds)
            if admit is not None:
                admit(retained + size)
        admit_image(0)
        return dumps(thaw_json(image), max_bytes=min(PURE_BYTES, bounds.max_state_bytes), admit=admit_image)
    if ref.media_type != PACK_MEDIA:
        if ref.size_bytes > bounds.max_state_bytes:
            from demiflow.execution.contracts.state_codec import size_error
            raise size_error('kernel image exceeds state byte budget', bounds.max_state_bytes,
                             actual=ref.size_bytes, occurrence=occurrence)
        if admit is not None:
            admit(ref.size_bytes)
            raw = bytearray(ref.size_bytes)
            store.read_into(ref, raw)
            return raw
        return b''.join(store.read(ref, max_bytes=bounds.max_state_bytes))
    if admit is not None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'stateful task needs its individual kernel image')
    selected = None
    for key, raw in iter_kernel_images(store, ref, bounds):
        if key == (occurrence, partition):
            selected = raw
        del raw
    if selected is None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'kernel pack has no matching occurrence/partition')
    from demiflow.execution.contracts import state_codec
    image = state_codec.loads(selected, max_bytes=bounds.max_state_bytes, occurrence=occurrence)
    if (type(image) is not dict or image.get('schema_version') not in (
            'demiflow-kernel-image-v3', 'demiflow-kernel-image-pure-drained-v1')
            or image.get('occurrence_id') != occurrence or image.get('partition_id') != partition):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'kernel pack header differs from original image identity')
    return selected


def materialize_row(record, *, store, bounds, assignment=None, measured=False, retained=0) -> object:
    if (record.inline is None) == (record.payload_ref is None):
        raise DataflowError("INVALID_CONTRACT", "record must carry exactly one of inline/payload_ref")
    if record.inline is not None:
        from demiflow.execution.contracts.buffer_layout import BufferRowRef
        if type(record.inline) is BufferRowRef:
            from demiflow.execution.contracts.record_codec import _typed_shape, admit_workspace
            _, backing, copy_peak = _typed_shape(record.inline, bounds.max_row_bytes)
            admit_workspace(backing + copy_peak, bounds,
                            resident_bytes=stage_resident_bytes(assignment), retained=retained)
        return thaw_record_value(record.inline)
    from demiflow.execution.contracts.record_codec import is_arrow_record
    from demiflow.execution.storage.arrow_payload import materialize_arrow_row
    if is_arrow_record(record):
        return materialize_arrow_row(record, store=store, bounds=bounds, assignment=assignment)
    ref = record.payload_ref
    limit = bounds.max_row_bytes
    if ref.size_bytes > limit:
        raise DataflowError("BUDGET_EXCEEDED", "single row exceeds max_row_bytes", context={"size": ref.size_bytes})
    if measured:
        from demiflow.execution.contracts.record_codec import admit_receive
        from demiflow.execution.contracts.record_codec import admit_workspace, raw_workspace
        admit_receive(ref.size_bytes, bounds, resident_bytes=stage_resident_bytes(assignment), retained=retained)
    data = b"".join(store.read(ref, max_bytes=limit))
    if measured:
        admit_workspace(raw_workspace(data), bounds, resident_bytes=stage_resident_bytes(assignment), retained=retained)
    if len(data) > limit:
        raise DataflowError("BUDGET_EXCEEDED", "single row exceeds max_row_bytes", context={"size": len(data)})
    return loads_row(data)


def read_published_blocks(blocks, *, spilled_type, encoded_type):
    import pickle
    for block in blocks:
        if isinstance(block, spilled_type):
            with open(block.path, 'rb') as stream:
                while True:
                    try:
                        row = pickle.load(stream)
                    except EOFError:
                        break
                    yield row
        elif isinstance(block, encoded_type):
            for raw in block.rows:
                yield pickle.loads(raw)
        else:
            yield from block


def release_published_blocks(blocks, *, spilled_type):
    for block in blocks:
        if isinstance(block, spilled_type) and not block.durable:
            Path(block.path).unlink(missing_ok=True)
