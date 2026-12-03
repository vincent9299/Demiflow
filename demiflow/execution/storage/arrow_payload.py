"""Arrow payload implementation."""
from __future__ import annotations

import threading
import json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import ARROW_MEDIA_TYPES, MAPPED_ARROW_MEDIA, row_upper, mapped_row_bytes, mapped_member
from demiflow.execution.storage.streams import put_arrow_batch


def _corrupt_arrow(message):
    raise DataflowError('CORRUPT_ARTIFACT', message)


class ArrowBatchCache:
    """One authenticated batch per consumer, charged within its original grant."""
    def __init__(self, store, bounds, *, assignment=None):
        self.store, self.bounds, self.assignment = store, bounds, assignment
        self.ref = self.batch = self.header = None
        self._projection = None
        self._lock = threading.RLock()

    def close(self):
        with self._lock:
            self.ref = self.batch = self.header = None
            self._projection = None

    def load(self, ref):
        from demiflow.execution.contracts.record_codec import arrow_payload_budget, decode_arrow_payload
        with self._lock:
            window, _ = arrow_payload_budget(self.bounds, self.assignment)
            if ref == self.ref:
                if ref.size_bytes > window:
                    raise DataflowError('BUDGET_EXCEEDED', 'Arrow cached batch exceeds the current grant')
                return self.batch, self.header
            self.close()
            if ref.media_type not in ARROW_MEDIA_TYPES or ref.size_bytes > window:
                raise DataflowError('BUDGET_EXCEEDED', 'Arrow batch ref exceeds the original retained-buffer window')
            chunks = self.store.read(ref, max_bytes=window)
            failure = None
            try:
                raw = b''.join(chunks)
            except BaseException as exc:
                failure = exc
                raise
            finally:
                try:
                    close = getattr(chunks, 'close', None)
                    if close is not None:
                        close()
                except BaseException as cleanup:
                    if failure is None:
                        raise
                    failure.add_note('Arrow payload cleanup also failed: ' + str(cleanup))
            # The complete original outer read authenticates SHA/EOF first;
            # only 16 interprets framing, IPC restrictions and member bindings.
            batch, header = decode_arrow_payload(raw, media_type=ref.media_type,
                bounds=self.bounds, assignment=self.assignment)
            self.ref, self.batch, self.header = ref, batch, header
            return batch, header

    def locate(self, record):
        batch, header = self.load(record.payload_ref)
        pos = record.source_position
        if record.payload_ref.media_type == MAPPED_ARROW_MEDIA:
            token = mapped_member(record.record_id, pos)
            try:
                index = header['members'].index(token)
            except ValueError:
                _corrupt_arrow('Arrow result differs from its authenticated output occurrence')
        else:
            if (pos.get('version') != header['version'] or pos.get('fragment_id') != header['fragment_id']
                    or type(pos.get('row_offset')) is not int):
                _corrupt_arrow('Arrow record source position differs from batch binding')
            index = pos['row_offset'] - header['start']
            from demiflow.execution.contracts.recovery_contract import identity
            from demiflow.execution.contracts.dataflow import thaw_json as thaw_control_json
            if identity([header['source_id'], header['split_id'], thaw_control_json(pos)]) != record.record_id:
                _corrupt_arrow('Arrow record identity differs from its original source occurrence')
        if not 0 <= index < header['count'] or record.encoded_bytes != header['sizes'][index]:
            _corrupt_arrow('Arrow record offset/bytes differ from batch binding')
        if record.schema_ref is None or record.schema_ref.digest != header['schema']:
            _corrupt_arrow('Arrow record schema differs from batch binding')
        return batch, index

    def project(self, record, indices, names, schemas):
        """Persist a column projection, retaining the original authenticated members."""
        from dataclasses import replace
        with self._lock:
            batch, index = self.locate(record)
            key = (record.payload_ref, tuple(indices), tuple(names))
            if self._projection is not None and self._projection[0] == key:
                _, ref, sizes, schema_ref = self._projection
            else:
                import pyarrow as pa
                schema = pa.schema([batch.schema.field(i).with_name(name) for i, name in zip(indices, names)],
                                   metadata=batch.schema.metadata)
                projected = pa.RecordBatch.from_arrays([batch.column(i) for i in indices], schema=schema)
                if not len(projected.schema):
                    return None  # Zero-column IPC cannot preserve a nonzero row count.
                schema_ref = schemas.put(projected.schema)
                mapped = record.payload_ref.media_type == MAPPED_ARROW_MEDIA
                sizes = [mapped_row_bytes(projected, i, self.bounds.max_row_bytes) if mapped else row_upper(projected, i)
                         for i in range(projected.num_rows)]
                if any(size is None or size > self.bounds.max_row_bytes for size in sizes):
                    return None
                from demiflow.execution.contracts.dataflow import thaw_json
                header = json.dumps({**thaw_json(self.header), 'schema': schema_ref.digest, 'sizes': sizes},
                                    sort_keys=True, separators=(',', ':')).encode()
                estimate = pa.ipc.get_record_batch_size(projected) + schema_ref.size_bytes + len(header) + 256
                from demiflow.execution.contracts.record_codec import arrow_payload_budget
                window, resident_budget = arrow_payload_budget(self.bounds, self.assignment)
                if (estimate > window or batch.get_total_buffer_size() + 8 * estimate + window >
                        resident_budget):
                    return None
                ref = put_arrow_batch(projected, header, estimate, record.payload_ref.media_type, self.store)
                self._projection = (key, ref, sizes, schema_ref)
            return replace(record, payload_ref=ref, schema_ref=schema_ref, encoded_bytes=sizes[index])

    def row(self, record):
        with self._lock:
            batch, index = self.locate(record)
            return batch.slice(index, 1).to_pylist()[0]

_UNBOUND_ASSIGNMENT = object()

def batch_cache(store, bounds, *, assignment=_UNBOUND_ASSIGNMENT):
    cache = getattr(store, '_arrow_payload_cache', None)
    if cache is None or cache.bounds != bounds:
        if cache is not None:
            cache.close()
        cache = ArrowBatchCache(store, bounds, assignment=None if assignment is _UNBOUND_ASSIGNMENT else assignment)
        store._arrow_payload_cache = cache
    if assignment is not _UNBOUND_ASSIGNMENT:
        cache.assignment = assignment
    return cache

def materialize_arrow_row(record, *, store, bounds, assignment=None):
    return batch_cache(store, bounds, assignment=assignment).row(record)
