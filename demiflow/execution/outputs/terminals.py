"""Terminal adapters over one already-open execution (lane T, C11).

Every terminal (take/iter/count/write/inspect) consults the same execution entry
point opened by ``open_terminal``; none starts a second action or re-runs a
source/model. Bounded collection and batching admit against the driver budgets
and fail (never truncate) when a budget is exceeded.

Cross-lane runtime edges (frozen vocabulary, producer implemented by the owning lane):

* T->G ``demiflow.planning.dataflow_registry.terminal_registry()`` (G009) maps each
  registered terminal kind to its ``TerminalDefinition``. ``open_terminal`` rejects
  an unregistered kind with INVALID_CONTRACT; there is no fallback for unknown kinds.
* T->E the handle binds a ``DataflowExecution`` (E001) and reads its terminal output
  subscription; ``materialized_handle`` pins through ``execution.services.store``.
* T->D materialized results reuse the sealed manifest handled by
  ``StoredMaterializedHandle``; write results reuse the existing ``WriteResult``.
"""
from __future__ import annotations

from demiflow.execution.storage.record_schema import RecordSchemas

import pickle
import uuid
from typing import TYPE_CHECKING, Iterator

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.dataflow_handles import RuntimeActionHandle, StoredMaterializedHandle, _error, _PULL_CREDIT_RECORDS

if TYPE_CHECKING:  # runtime-type imports stay deferred (C04); no import cycle
    from demiflow.execution.contracts.dataflow import (
        ActionHandle,
        ActionRequest,
        Bounds,
        MaterializedHandle,
        Record,
        Row,
        TerminalResult,
        WriteResult,
    )
    from demiflow.execution.action_driver.dataflow import DataflowExecution

_BATCH_FORMATS = ("default", "numpy", "pandas", "pyarrow", "list")
_INSPECT_KINDS = ("schema", "columns", "size_bytes", "stats")
_DEFAULT_BATCH_SIZE = 256


def open_terminal(request: "ActionRequest", *, execution: "DataflowExecution") -> "ActionHandle":
    """Bind one execution's terminal output; the registry gates the kind (no fallback)."""
    from demiflow.planning.dataflow_registry import terminal_registry

    registry = terminal_registry()
    if request.kind not in registry:
        raise _error("INVALID_CONTRACT", "unknown terminal kind", context={"kind": request.kind})
    return RuntimeActionHandle(execution, bounds=execution.services.bounds)


def _record_row(record: "Record", handle: "ActionHandle", *, admit=None) -> "Row":
    from demiflow.execution.contracts.record_codec import admit_workspace, raw_workspace, metadata_bytes
    if admit is None:
        reserve = getattr(handle, 'conversion_reserve', lambda: 0)()
        admit = lambda amount: admit_workspace(amount, handle.bounds, retained=reserve)
    if record.inline is not None:
        from demiflow.execution.contracts.dataflow import thaw_record_value
        from .row_memory import thaw_bound
        admit(thaw_bound(record.inline, handle.bounds))
        return thaw_record_value(record.inline)
    if record.payload_ref is not None:
        from demiflow.execution.contracts.record_codec import is_arrow_record
        from demiflow.execution.storage.arrow_payload import batch_cache
        if is_arrow_record(record):
            from .row_memory import arrow_row_bound
            cache = batch_cache(handle.services.store, handle.bounds)
            if cache.ref != record.payload_ref:
                # Same original ArrowBatchCache window: authentication and
                # native decode together consume at most its 32x read reserve.
                admit(32 * record.payload_ref.size_bytes)
            batch, index = cache.locate(record)
            retained = cache.ref.size_bytes + batch.get_total_buffer_size() + metadata_bytes(cache.header)
            admit(retained + arrow_row_bound(batch, index))
            return batch.slice(index, 1).to_pylist()[0]
        ref = record.payload_ref
        admit(2 * ref.size_bytes)
        chunks = handle.services.store.read(ref, max_bytes=ref.size_bytes)
        try:
            raw = b"".join(chunks)
        finally:
            chunks.close()
        admit(raw_workspace(raw))
        from demiflow.execution.contracts.record_codec import _decode_payload
        return _decode_payload(raw, max_bytes=handle.bounds.max_row_bytes)
    raise _error("INVALID_CONTRACT", "record has neither inline nor payload_ref")


def _failed_cleanup(handle, records, original):
    """The first failure stays authoritative while every owned exit is tried."""
    for close in (handle._cleanup, None if records is None else records.close):
        if close is not None:
            try:
                close()
            except BaseException as error:
                original.add_note('Terminal cleanup also failed: ' + type(error).__name__)


def collect_rows(handle: "ActionHandle", *, limit: "int | None", bounds: "Bounds",
                 schema_receiver=None, verify_complete: bool = False,
                 max_bytes: "int | None" = None) -> "list[Row]":
    """Collect into the original driver window, probing for EOI on complete results."""
    from sys import getsizeof
    from demiflow.execution.contracts.record_codec import _typed_shape

    if limit is not None and (type(limit) is not int or limit < 0):
        raise _error("INVALID_CONTRACT", "limit must be a non-negative integer or None")
    if max_bytes is not None and (type(max_bytes) is not int or max_bytes <= 0):
        raise _error("INVALID_CONTRACT", "max_bytes must be a positive integer or None")
    maximum_rows = min(limit, bounds.max_output_rows) if limit is not None else bounds.max_output_rows
    maximum_bytes = min(max_bytes, bounds.max_resident_bytes) if max_bytes is not None else bounds.max_resident_bytes
    rows: list = []
    retained_bytes = 0
    set_admission = getattr(handle, 'set_read_admission', None)
    read_buffer = getattr(handle, 'read_buffer_reserve', lambda: 0)
    conversion_reserve = getattr(handle, 'conversion_reserve', lambda: 0)

    def admit_bytes(workspace):
        required = getsizeof(rows) + retained_bytes + workspace
        if required > maximum_bytes:
            raise _error("BUDGET_EXCEEDED",
                f"collected bytes exceed the bounded terminal window: observed requirement "
                f"is at least {required} bytes (retained rows and read/conversion workspace), "
                f"effective max_bytes={maximum_bytes}. Increase max_bytes within the run's "
                "memory budget, project fewer columns, or aggregate before collecting.")

    def admit_read(size, pending_rows, pending_bytes):
        admit_bytes(size + pending_bytes + read_buffer())

    records = None
    try:
        admit_bytes(0)
        if maximum_rows == 0 and not verify_complete:
            handle.result()
        else:
            if set_admission is not None:
                set_admission(admit_read, read_count=lambda: maximum_rows - len(rows) + verify_complete)
            records = handle.rows()
            for record in records:
                if len(rows) == maximum_rows:
                    if verify_complete and limit == maximum_rows:
                        raise ValueError(f"Dataset contains more than the take_all limit of {limit} rows")
                    raise _error("BUDGET_EXCEEDED", "collected rows exceed the output row budget")
                reserve = conversion_reserve()
                if schema_receiver is not None:
                    schema_receiver(record.schema_ref)
                row = _record_row(record, handle, admit=lambda amount: admit_bytes(reserve + amount
                    + max(0, 64 + 16*(len(rows)+1) - getsizeof(rows))))
                _, native, _ = _typed_shape(row, bounds.max_row_bytes, need='native')
                rows.append(row)
                retained_bytes += native
                admit_bytes(reserve)
                if isinstance(handle, RuntimeActionHandle):
                    handle.mark_consumed(1)
                del record, row
                if not verify_complete and len(rows) == maximum_rows:
                    if hasattr(handle._execution, "satisfy_terminal"):
                        if isinstance(handle, RuntimeActionHandle):
                            # End the original reader first: its suspended yield
                            # and partial block still own native input views.
                            # Closing it confirms the bounded prefix through the
                            # handle's existing early-consumer lifecycle.
                            records.close()
                            records = None
                        else:
                            handle._execution.satisfy_terminal()
                            handle.result()
                    break
            if verify_complete:
                handle.result()
        if not rows and schema_receiver is not None:
            ref = result_schema_ref(handle.result(), services=handle.services)
            if ref is not None:
                schema_receiver(ref)
    except BaseException as original:
        _failed_cleanup(handle, records, original)
        records = None
        raise
    finally:
        if set_admission is not None:
            set_admission(None)
    if records is not None:
        records.close()
    handle.close()
    return rows


def iterate_rows(handle: "ActionHandle") -> "Iterator[Row]":
    """Hold the action context until iteration completes or closes; read DataRefs on
    demand. An explicit close cancels the necessary producers without waiting for GC."""
    def gen():
        if isinstance(handle, RuntimeActionHandle):
            records = handle.values()
        else:
            records = handle.rows()
        try:
            if isinstance(handle, RuntimeActionHandle):
                yield from records
            else:
                confirm = getattr(handle, 'mark_consumed', None)
                for record in records:
                    row = _record_row(record, handle)
                    # Only a successfully converted row is this end's delivery.
                    if confirm is not None:
                        confirm(1)
                    del record
                    yield row
                    del row
        except GeneratorExit:
            # records.close() commits the bounded delivered prefix. Do not
            # cancel the execution before that native drain can run.
            records.close()
            raise
        except BaseException as original:
            # Every owned exit is still tried; a cleanup error is a note on
            # the failure that caused it, never its replacement.
            _failed_cleanup(handle, records, original)
            raise
        else:
            try:
                records.close()
            except BaseException as original:
                # The inner reader's failed exit must not strand the handle.
                _failed_cleanup(handle, None, original)
                raise
            handle.close()

    return gen()


def _convert_batch(rows: "list[Row]", batch_format: str, handle: "ActionHandle", *, schema=None):
    from demiflow.execution.contracts.record_codec import admit_batch_conversion
    reserve = getattr(handle, 'conversion_reserve', lambda: 0)()
    total, maximum = admit_batch_conversion(rows, batch_format, schema=schema, bounds=handle.bounds,
                                           reserved_bytes=reserve)
    if batch_format == "pyarrow":
        import pyarrow as pa

        result = pa.Table.from_pylist(rows, schema=schema)
        if total + result.get_total_buffer_size() > maximum:
            raise _error('BUDGET_EXCEEDED', 'Arrow batch conversion coexistence exceeds byte budget')
        return result
    if batch_format == "pandas":
        import pandas as pd

        if schema is None:
            result = pd.DataFrame(rows)
        else:
            import pyarrow as pa
            result = pa.Table.from_pylist(rows, schema=schema).to_pandas()
        if total + int(result.memory_usage(deep=True).sum()) > maximum:
            raise _error('BUDGET_EXCEEDED', 'Pandas batch conversion coexistence exceeds byte budget')
        return result
    if batch_format in ("default", "numpy"):
        import numpy as np

        columns = list(rows[0].keys()) if rows else []
        result = {name: np.asarray([row[name] for row in rows]) for name in columns}
        if total + sum(value.nbytes for value in result.values()) > maximum:
            raise _error('BUDGET_EXCEEDED', 'NumPy batch conversion coexistence exceeds byte budget')
        return result
    if batch_format == "list":
        return rows
    raise _error("INVALID_CONTRACT", "unsupported batch format", context={"batch_format": batch_format})


def iterate_batches(
    handle: "ActionHandle", *, batch_size: "int | None", batch_format: str, drop_last: bool
) -> "Iterator[object]":
    """Preserve the original batch size and tail convention. Admit the accumulation
    window before decoding each record; conversion retains its existing size and
    coexistence checks (these are not a pre-allocation RSS guarantee). An unmet
    byte budget fails instead of silently shrinking the requested batch size."""
    if batch_format not in _BATCH_FORMATS:
        raise _error("INVALID_CONTRACT", "unsupported batch format", context={"batch_format": batch_format})
    if batch_size is not None and (type(batch_size) is not int or batch_size <= 0):
        raise _error("INVALID_CONTRACT", "batch_size must be a positive integer or None")
    if type(drop_last) is not bool:
        raise _error("INVALID_CONTRACT", "drop_last must be a boolean")
    size = batch_size if batch_size is not None else _DEFAULT_BATCH_SIZE

    def gen():
        from demiflow.execution.storage.record_schema import RecordSchemas
        schemas = RecordSchemas(handle.services)
        rows_iter = handle.rows()
        batch: list = []
        batch_bytes = 0
        batch_resident = 0
        window_bytes = min(handle.bounds.max_batch_bytes, handle.bounds.max_resident_bytes)
        schema_ref = None
        def deliver_batch():
            dropped = drop_last and len(batch) < size
            result = None if dropped else _convert_batch(batch, batch_format, handle, schema=schemas.read(schema_ref))
            if isinstance(handle, RuntimeActionHandle):
                handle.mark_consumed(len(batch))
            return dropped, result
        if hasattr(handle, 'set_read_admission'):
            def admit_read(record_bytes, pending_rows, pending_bytes):
                # Current business batch and the next decoded read window must
                # coexist. The per-batch byte check below keeps its schema/tail
                # semantics; this credit only bounds their simultaneous input.
                from sys import getsizeof
                # The real subscription's transient workspace already owns
                # some/all of the next row. Keep logical batch bytes in the
                # separate next_bytes check; charge physical coexistence once.
                covered = min(record_bytes, getattr(handle, 'read_workspace_reserve', lambda: 0)())
                if (getsizeof(batch) + batch_resident + pending_bytes + record_bytes - covered + handle.read_buffer_reserve()
                        > handle.bounds.max_resident_bytes):
                    raise _error('BUDGET_EXCEEDED', 'batch and prefetched input exceed driver resident budget')
            handle.set_read_admission(admit_read, read_count=lambda: size - len(batch))
        try:
            for record in rows_iter:
                current_ref = getattr(record, 'schema_ref', None)
                if batch and current_ref != schema_ref:
                    dropped, result = deliver_batch()
                    if not dropped:
                        yield result
                    del result
                    batch = []
                    batch_bytes = batch_resident = 0
                schema_ref = current_ref
                next_bytes = batch_bytes + record.encoded_bytes
                if next_bytes > window_bytes:
                    raise _error("BUDGET_EXCEEDED", "batch accumulation exceeds the batch byte budget")
                from sys import getsizeof
                from demiflow.execution.contracts.record_codec import _typed_shape
                reserve = getattr(handle, 'conversion_reserve', lambda: 0)()
                def admit_row(amount):
                    # List growth, owned public rows, original read window and
                    # the new row copy coexist. Logical bytes remain separate.
                    if (64 + 16*(len(batch)+1) + batch_resident + reserve + amount
                            > handle.bounds.max_resident_bytes):
                        raise _error('BUDGET_EXCEEDED', 'batch accumulation exceeds the resident byte budget')
                row = _record_row(record, handle, admit=admit_row)
                native = _typed_shape(row, handle.bounds.max_row_bytes, need='native')[1]
                admit_row(native)
                batch.append(row)
                del row
                batch_resident += native
                batch_bytes = next_bytes
                del record
                if len(batch) >= size:
                    _, result = deliver_batch()
                    yield result
                    del result
                    batch = []
                    batch_bytes = batch_resident = 0
            if batch:
                dropped, result = deliver_batch()
                if not dropped:
                    yield result
        except GeneratorExit:
            raise
        except BaseException as original:
            _failed_cleanup(handle, rows_iter, original)
            rows_iter = None
            raise
        else:
            handle.close()
        finally:
            batch = None
            if hasattr(handle, 'set_read_admission'):
                handle.set_read_admission(None)
            if rows_iter is not None:
                rows_iter.close()

    return gen()


def materialized_handle(result: "TerminalResult", *, execution: "DataflowExecution") -> "MaterializedHandle":
    """Wrap a sealed result as a re-readable handle; each handle owns an independent
    pin so release never drops another owner's reference, and reads never re-run the
    source/model."""
    owner = execution.services.action.action_id + "-" + uuid.uuid4().hex
    return StoredMaterializedHandle(result, store=execution.services.store, owner=owner,
                                    bounds=execution.services.bounds)




def _columns_from_schema(schema):
    if isinstance(schema, dict):
        if "names" in schema:
            return list(schema["names"])
        if "columns" in schema:
            return _columns_from_schema(schema["columns"])
        raise _error("INVALID_CONTRACT", "schema has no column names")
    if isinstance(schema, list):
        return [item["name"] if isinstance(item, dict) else item for item in schema]
    raise _error("INVALID_CONTRACT", "unsupported schema representation")


def inspect_result(handle: "ActionHandle", *, kind: str) -> object:
    """Consume only the real metadata or bounded execution result for the requested
    kind. Unknown schema follows fetch_if_missing (applied by the compiler) and is
    never guessed as an empty table; unexecuted stats are explicit, not silent."""
    if kind not in _INSPECT_KINDS:
        raise _error("INVALID_CONTRACT", "unsupported inspect kind", context={"kind": kind})
    result = handle.result()
    from demiflow.execution.contracts.dataflow import thaw_json
    scalar = thaw_json(result.scalar)
    if kind in ("schema", "columns"):
        if scalar is None:
            # Unknown schema: fetch_if_missing was applied when the action compiled.
            # Do not probe here or guess an empty schema/table as success.
            return None
        if kind == "columns":
            return _columns_from_schema(scalar)
        if isinstance(scalar, dict) and 'arrow_schema' in scalar:
            import base64
            import pyarrow as pa
            return pa.ipc.read_schema(pa.BufferReader(base64.b64decode(scalar['arrow_schema'])))
        return scalar
    if kind == "size_bytes":
        return scalar
    if kind == "stats":
        if scalar is None:
            raise _error("INVALID_CONTRACT", "stats were not executed for this action")
        return scalar
    return scalar


class TerminalSubscription:
    """One action's ordered result window and replay cursor, sharing transport credit."""

    def __init__(self, bounds, exchange, *, batch_commands, store=None):
        from collections import deque
        self._bounds = bounds
        self._exchange = exchange
        self._batch_commands = batch_commands
        self._store = store
        self._live_arrow = None
        self._live_block = None
        self._transport = self._receiver = None
        self._transport_closed = False
        self._queue = deque()
        self._replay = None
        self._replay_work = []
        self._read_rows = self._consumed_rows = 0
        self._publication = None
        self._drained_work = None
        self._accepted_outputs = []
        self._prepared_outputs = {}
        self._working_bytes = 0
        self.closed = False

    def bind_transport(self, endpoint, *, bounds, shared_min_bytes, deadline_ms,
                       producer=None, shared_allowed=False):
        from demiflow.execution.contracts.transport import TransportEndpoint
        from demiflow.execution.exchange.dataflow_transport import PeerBuffers
        if (type(endpoint) is not TransportEndpoint or endpoint.controller_id is None
                or endpoint.allocation_id is not None or bounds != self._bounds
                or type(deadline_ms) is not int or deadline_ms <= 0
                or type(shared_allowed) is not bool or producer is None and shared_allowed):
            raise DataflowError('FENCED', 'Terminal reader requires its original controller and bounds')
        if self.closed:
            raise DataflowError('FENCED', 'Closed terminal cannot install a transport')
        if self._transport is None:
            if producer is not None:
                raise DataflowError('FENCED', 'Install the original controller before its producers')
            transport = PeerBuffers(bounds=bounds, store=self._store, endpoint=endpoint,
                                    shared_min_bytes=shared_min_bytes, serve=False)
            self._receiver, self._transport = endpoint, transport
            self._shared_min_bytes = shared_min_bytes
        elif self._receiver != endpoint or self._shared_min_bytes != shared_min_bytes:
            raise DataflowError('FENCED', 'Terminal transport cannot change its original reader or threshold')
        if producer is not None:
            if type(producer) is not TransportEndpoint or producer.allocation_id is None:
                raise DataflowError('FENCED', 'Terminal producer must be an authenticated worker')
            self._transport.bind_peer(producer, shared_allowed=shared_allowed)

    @property
    def transport(self):
        """Borrow the original controller transport without transferring ownership."""
        return self._transport

    def drain_releases(self):
        with self._batch_commands():
            if self._transport is not None:
                return self._transport.drain_releases(limit=self._bounds.max_pending_events)
            return 0

    def restore(self, publication, *, store, work_outputs=()):
        from demiflow.execution.outputs.replay import PublishedRecordReader
        self._require_empty_reader()
        from .confirmed_replay import prepare
        work_ranges = prepare(self, publication, work_outputs, store=store)
        self._replay = PublishedRecordReader(publication, store=store, bounds=self._bounds)
        self._replay_work = work_ranges

    def restore_confirmed_work_prefix(self, reference, *, work, action_id, sink_id):
        """Read 13's independent terminal prefix without publishing a target.

        Only a whole-work material prefix is supported here. Its independent
        head already owns the original bytes; this reader neither invents a
        target ACK nor advances any operator or input-consumption checkpoint.
        """
        from .manifests import MANIFEST_MEDIA, validate_work_manifest
        from .replay import PublishedRecordReader
        from ..storage.reading import read_sink_json
        if work.chunk is not None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Independent chunk prefix needs its consumption adapter')
        self._require_empty_reader()
        manifest = read_sink_json(self._store, reference,
            max_bytes=self._bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
        validate_work_manifest(manifest, action_id=action_id, sink_id=sink_id,
                               expected_work=work, bounds=self._bounds)
        self._replay = PublishedRecordReader({'manifest': manifest}, store=self._store, bounds=self._bounds)
        return manifest['rows']

    @property
    def replay_pending(self):
        """Existing result reader must finish before new publication attaches."""
        return self._replay is not None or bool(self._replay_work)

    def continuation_pending(self):
        current = self._publication
        return (current is not None and current.get('complete') is False and current['eof']
                and current['read'] == current['consumed'] == current['total'] and not self.replay_pending)

    def _require_empty_reader(self):
        if self.closed:
            raise DataflowError('CANCELLED', 'Terminal subscription is closed')
        if (self._replay is not None or self._queue or self._live_arrow is not None
                or self._live_block is not None or self._publication is not None
                or self._drained_work is not None or self._read_rows != self._consumed_rows):
            raise DataflowError('CAPACITY_PENDING', 'Terminal still owns its previous read or consumption window')

    def append_publication(self, publication, *, work, action_id, sink_id, start_row=0):
        """Install one authenticated consecutive work; prefetch is not consumption."""
        from .replay import PublishedRecordReader, work_publication
        publication, total = work_publication(publication, work=work, action_id=action_id,
                                              sink_id=sink_id, bounds=self._bounds)
        if self.continuation_pending():
            prior = self._publication
            if prior['work_id'] != work.work_id or start_row != prior['total']:
                raise DataflowError('FENCED', 'Terminal continuation changed its original active work prefix')
            from .ranges import verify_prefix
            before, after = prior['manifest']['partitions'], publication['manifest']['partitions']
            if len(before) != 1 or len(after) != 1 or before[0]['partition_id'] != after[0]['partition_id']:
                raise DataflowError('FENCED', 'Terminal continuation changed its original output partition')
            verify_prefix(before[0], after[0], store=self._store, bounds=self._bounds,
                          schema_ref=publication['manifest']['schema_ref'])
            self._publication = None
        self._require_empty_reader()
        work_id = work.work_id
        if type(start_row) is not int or not 0 <= start_row <= total:
            raise DataflowError('INVALID_CONTRACT', 'Terminal start row exceeds its original work output')
        reader = PublishedRecordReader(publication, store=self._store, bounds=self._bounds)
        def workspace(size):
            if size > self._bounds.max_resident_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Terminal confirmed prefix exceeds its read workspace')
        try:
            for _ in range(start_row):
                reader.peek(check_workspace=workspace)
                reader.pop()
        except StopIteration as error:
            reader.close()
            raise DataflowError('CORRUPT_ARTIFACT', 'Terminal prefix exceeds its actual output') from error
        except BaseException:
            reader.close()
            raise
        current = dict(work_id=work_id, total=total, read=start_row, consumed=start_row, eof=False)
        from .manifests import WORK_SCHEMA
        if publication['manifest'].get('schema') == WORK_SCHEMA:
            from .drained import admit
            # The authenticated original chunk (its domain position and
            # continuous source range) stays with the output it produced.
            current.update(manifest=publication['manifest'], range_start=start_row,
                           chunk=publication['chunk'])
            try:
                admit(self, current)
            except BaseException:
                reader.close()
                raise
        self._replay = reader
        self._publication = current

    def _record_read(self, count):
        current = self._publication
        if current is not None:
            if current['read'] + count > current['total']:
                raise DataflowError('CORRUPT_ARTIFACT', 'Terminal reader exceeded its manifest rows')
            current['read'] += count
        self._read_rows += count
        self._mark_drained()

    def _record_eof(self, pending):
        current = self._publication
        if current is not None:
            if current['read'] + pending != current['total']:
                raise DataflowError('CORRUPT_ARTIFACT', 'Terminal reader ended before its manifest rows')
            current['eof'] = True

    def _mark_drained(self):
        current = self._publication
        if (current is not None and current['eof'] and current['consumed'] == current['total']
                and current.get('complete', True)):
            self._drained_work = current['work_id']

    def mark_consumed(self, count):
        """Confirm only the contiguous prefix actually accepted by this adapter."""
        if self.closed:
            raise DataflowError('CANCELLED', 'Closed terminal cannot confirm consumption')
        if type(count) is not int or not 0 <= count <= self._read_rows - self._consumed_rows:
            raise DataflowError('INVALID_CONTRACT', 'Terminal consumption exceeds its actual read prefix')
        self._consumed_rows += count
        if self._publication is not None:
            self._publication['consumed'] += count
        self._mark_drained()

    def consumed_rows(self):
        """Actual adapter consumption, excluding prefetched or discarded rows."""
        return self._consumed_rows

    def publication_progress(self):
        """Return the actual consumed position; no prefetch or release is implied."""
        current = self._publication
        return (current['work_id'], current['consumed']) if current is not None else None

    def poll_drained_work(self):
        """Take one fully consumed work marker; leave physical release to its owner."""
        if self.closed or self._drained_work is None:
            return None
        work = self._drained_work
        if 'manifest' in self._publication:
            # This is still part of the original unconfirmed W window. Only
            # 03's handoff after the original ACK can forget its range.
            from .drained import admit
            admit(self, (self._publication,))
            self._accepted_outputs.append(self._publication)
        self._drained_work = None
        self._publication = None
        return work

    def output_custody(self, work_id):
        """Read-only fact of what this terminal holds for one original work's output.

        Returns None when nothing unconfirmed of that work is held here: it was
        never accepted, or its whole range was retired by a real ACK. Otherwise
        the frozen result names the original work and its domain position, the
        original chunk with its continuous source range, the range actually
        consumed and not yet acknowledged, the original output manifest and who
        holds it now: ``reader`` while this terminal still reads it,
        ``accepted`` once the fully consumed work was taken over here, and the
        prepared cut ranges that already fixed part of it. This proves only this
        terminal's custody. It releases nothing, acknowledges nothing and is
        not a confirmation.
        """
        from copy import deepcopy
        from types import MappingProxyType
        if type(work_id) is not str or not work_id:
            raise DataflowError('INVALID_CONTRACT', 'Output custody requires an original work id')
        current = self._publication
        entries = [*self._accepted_outputs]
        if current is not None:
            entries.append(current)
        entry = next((item for item in entries if item['work_id'] == work_id and 'manifest' in item), None)
        if entry is None:
            return None
        prepared = tuple(sorted((key[0], start, end) for key, pending in self._prepared_outputs.items()
                                for work, start, end in pending['coverage'] if work == work_id))
        manifest = entry['manifest']
        return MappingProxyType(dict(
            work_id=work_id, domain_id=manifest['chunk']['domain_id'],
            chunk=MappingProxyType(deepcopy(dict(manifest['chunk']))),
            source=deepcopy(entry['chunk']),
            sink_id=manifest['sink_id'], total_rows=entry['total'],
            consumed_range=(entry['range_start'], entry['consumed']),
            read_rows=entry['read'], end_of_output=entry['eof'],
            complete=entry['eof'] and entry['consumed'] == entry['total'],
            manifest=deepcopy(manifest),
            held='reader' if entry is current else 'accepted',
            prepared=prepared))

    def prepare_drained_output(self, *, domain_id, sink_id, start_cursors, end_cursors, completion, cut_id,
                               confirmed_work=None, terminal_prefix=None):
        from .drained import prepare
        return prepare(self, domain_id=domain_id, sink_id=sink_id, start_cursors=start_cursors,
                       end_cursors=end_cursors, completion=completion, cut_id=cut_id, confirmed_work=confirmed_work,
                       terminal_prefix=terminal_prefix)

    def acknowledge_drained_output(self, output):
        from .drained import acknowledge
        acknowledge(self, output)

    def acknowledge_publication_range(self, work_id, *, end_row):
        """Drop local metadata after 03 authenticates an ordinary cut's ACK.

        Normal captured contributions need the same bounded local retirement
        as the optional drained optimization. Neither path releases bodies/W.
        """
        entries = [*self._accepted_outputs]
        if self._publication is not None:
            entries.append(self._publication)
        entry = next((item for item in entries if item['work_id'] == work_id and 'manifest' in item), None)
        if (entry is None or type(end_row) is not int
                or not entry['range_start'] <= end_row <= entry['consumed']):
            raise DataflowError('FENCED', 'Output ACK exceeds its original locally consumed range')
        entry['range_start'] = end_row
        self._accepted_outputs[:] = [item for item in self._accepted_outputs
                                     if item['range_start'] < item['total']]

    def receive(self, payload, producer, *, work_id, assignment_epoch):
        if not self.closed and len(self._queue) >= self._bounds.max_pending_events:
            raise DataflowError("CAPACITY_PENDING", "Terminal reader still owns its delivery window", retryable=True)
        from demiflow.execution.contracts.record_codec import metadata_bytes
        incoming = metadata_bytes(payload) + 512
        if incoming > self._bounds.max_resident_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Terminal envelope exceeds its original resident window')
        if incoming + self.buffered_bytes > self._bounds.max_resident_bytes:
            raise DataflowError('CAPACITY_PENDING', 'Terminal still retains its admitted envelopes', retryable=True)
        key = payload['delivery_id']
        if self._receiver is None:
            raise DataflowError('FENCED', 'Terminal delivery precedes its controller transport binding')
        self._exchange.terminal(key, producer, payload=payload, work_id=work_id,
            assignment_epoch=assignment_epoch, receiver=self._receiver.identity)
        if self.closed:
            self._acknowledge_discard(payload)
        else:
            self._queue.append(payload)

    def _acknowledge_discard(self, payload):
        self._exchange.acknowledge(payload['delivery_id'], self._receiver.identity,
            work_id=None, assignment_epoch=None, consumed_rows=0, admitted=True, released=True,
            producer_partition=payload['producer_partition'])

    def _acknowledge_arrow(self, payload):
        self._exchange.acknowledge(payload['delivery_id'], self._receiver.identity,
            work_id=None, assignment_epoch=None, consumed_rows=payload['rows'], admitted=True, released=True,
            producer_partition=payload['producer_partition'])

    def read(self, *, max_records, deadline_ms):
        return self.read_admitted(max_records=max_records, deadline_ms=deadline_ms)

    def _reader_bytes(self):
        """Backing this reader actually keeps alive, each owner counted once.

        The transport charges a borrowed block until its last view exits, so
        the open live block's own figure is the same memory, not an addition.
        """
        replay = self._replay
        retained = replay.buffered_bytes if replay is not None else 0
        if self._live_arrow is not None:
            retained += self._live_arrow.bytes
        block = self._live_block.buffered_bytes if self._live_block is not None else 0
        transport = self._transport.retained_bytes if self._transport is not None else 0
        from .drained import metadata
        from demiflow.execution.contracts.record_codec import metadata_bytes
        queued = self._queue.__sizeof__() + sum(metadata_bytes(item) for item in self._queue)
        return retained + max(block, transport) + metadata(self) + queued

    @property
    def buffered_bytes(self):
        # Retained reader backing and the transient decode/convert workspace
        # coexist; report their sum, not the larger of two partial windows.
        return self._reader_bytes() + self._working_bytes

    def read_admitted(self, *, max_records, deadline_ms, admit=None, admit_workspace=None, batch_values=False):
        # Admission and physical release are phases of the same deliveries.
        # Keep both in the original endpoint batch, including exceptional exits.
        with self._batch_commands():
            return self._read_admitted(max_records=max_records, deadline_ms=deadline_ms,
                admit=admit, admit_workspace=admit_workspace, batch_values=batch_values)

    def _read_admitted(self, *, max_records, deadline_ms, admit=None, admit_workspace=None, batch_values=False):
        import time
        if (type(max_records) is not int or not 1 <= max_records <= _PULL_CREDIT_RECORDS
                or type(deadline_ms) is not int or deadline_ms < 0):
            raise DataflowError('INVALID_CONTRACT', 'Terminal read exceeds its original pull credit or has an invalid deadline')
        from .confirmed_replay import before_read, after_read
        max_records = before_read(self, max_records)
        if not max_records:
            after_read(self)
            return ()
        deadline = time.monotonic() + (deadline_ms or self._bounds.timeout_ms) / 1000
        self.drain_releases()
        from demiflow.execution.contracts.record_codec import decode_document, metadata_bytes, retained_record_bytes
        from demiflow.execution.contracts.buffer_layout import BufferRowRef
        records = []
        peer_group = None
        byte_window = min(self._bounds.max_batch_bytes, self._bounds.max_resident_bytes)
        # Two different facts. ``admitted`` is the logical encoded window that
        # bounds how much one read may take over. ``held_bytes`` is what the
        # returned Records really keep alive here: their shells and values,
        # with one native backing per original block and none for a backing
        # the controller transport still charges as the same live borrow.
        admitted = held_bytes = 0
        shared = set()

        def hold(record, block=None):
            amount = retained_record_bytes(record, self._bounds)
            value, key = record.inline, None
            if type(value) is BufferRowRef:
                native = value.block
                # The contracts module's read-only holding projection: backing,
                # layout shell and a stable identity for counting a block once.
                from demiflow.execution.contracts.buffer_layout import buffer_block_holding_facts
                facts = buffer_block_holding_facts(native)
                key = (facts.identity, id(native.owner))
                if key in shared:
                    amount -= facts.backing_bytes + facts.layout_bytes
                else:
                    borrowed = getattr(block, '_borrowed', None)
                    if (borrowed is not None and self._transport is not None
                            and getattr(borrowed.body, 'owner', None) is native.owner):
                        # These rows are views of that borrow. It stays in
                        # transport.retained_bytes until its last view exits.
                        amount -= min(facts.backing_bytes, borrowed.held_bytes)
                if value.field_map is not None:
                    amount += metadata_bytes(value.field_map)
            return amount, key

        def workspace(size, base=0):
            # ``size`` may include ``base``, a backing _reader_bytes already
            # reports; only the remainder is transient decode/convert space.
            transient = max(0, size - base)
            self._working_bytes = transient
            if held_bytes + self._reader_bytes() + transient > self._bounds.max_resident_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'terminal read workspace exceeds resident budget')
            if admit_workspace is not None:
                admit_workspace(len(records), held_bytes)

        def replay_workspace(size):
            workspace(size, self._replay.buffered_bytes)

        def decode_admission(required, *, record_bytes):
            workspace(required)
            if admit is not None:
                # The consumer still receives the next logical row size and
                # row slot. Its actual codec workspace is visible separately
                # for consumers that compose a physical batch window.
                admit(record_bytes, len(records), held_bytes)

        try:
            while not self.closed and self._replay is not None and len(records) < max_records:
                if records and self._replay.remaining_rows == 0:
                    # EOF probing still authenticates the reader, but only
                    # after this actual completed window is handed off. It
                    # must not reserve a speculative next chunk beside every
                    # already decoded row at the declared end of publication.
                    break
                try:
                    unit = self._replay.peek_unit(check_workspace=replay_workspace)
                    # Frame parsing has returned. Its pending unit is now in
                    # _reader_bytes; only the actual retained owner survives.
                    workspace(0)
                    from .arrow_rows import PublishedArrowRows
                    if (batch_values and not records and isinstance(unit, PublishedArrowRows)
                            and unit.batch.num_rows - unit.index <= max_records
                            and (arrow := self._replay.pop_batch()) is not None):
                        self._record_read(arrow.batch.num_rows - arrow.index)
                        after_read(self)
                        return (arrow,)
                    if admit is not None:
                        # A real pending unit proves there is a next row. For
                        # an Arrow unit this is before any scalar conversion.
                        admit(0, len(records), held_bytes)
                    del unit
                    raw, record_id, sequence, size = self._replay.peek(check_workspace=replay_workspace)
                    workspace(0)
                except StopIteration:
                    self._record_eof(len(records))
                    self._replay.close()
                    self._replay = None
                    break
                required = max(len(raw), size)
                if records and admitted + required > byte_window:
                    break
                if required > byte_window:
                    raise DataflowError('BUDGET_EXCEEDED', 'terminal replay row exceeds admitted read window')
                # Existing raw frame, the typed decode/canonical re-encode
                # workspace and the original leased chunk remain simultaneous.
                record = decode_document(raw, record_id=record_id,
                    sequence=sequence, bounds=self._bounds, retained=held_bytes + self._replay.buffered_bytes,
                    check_workspace=lambda required: decode_admission(required, record_bytes=size))
                amount, key = hold(record)
                # The decoded Record now coexists with its still pending frame.
                workspace(amount)
                records.append(record)
                admitted += required
                held_bytes += amount
                if key is not None:
                    shared.add(key)
                self._replay.pop()
                # The next schema already belongs to another public batch.
                # Keep its first real Record as bounded lookahead, then let
                # the caller convert the previous batch before prefetching
                # the rest of this new schema into the same read window.
                schema_boundary = len(records) > 1 and record.schema_ref != records[0].schema_ref
                del raw, record
                workspace(0)
                if schema_boundary:
                    break
            # A historical prefix stays before all newly produced records.
            while not self.closed and self._replay is None and self._queue and len(records) < max_records:
                if 'result_batch' in self._queue[0]:
                    if records:
                        break
                    from demiflow.execution.outputs.arrow_rows import PublishedArrowRows
                    from demiflow.execution.storage.record_schema import RecordSchemas
                    from demiflow.execution.contracts.dataflow import ArtifactRef
                    header = self._queue[0]
                    if header['rows'] and admit is not None:
                        admit(0, len(records), held_bytes)
                    if self._live_arrow is None:
                        workspace(6 * header['result_batch']['size_bytes'] + 65536)
                        self._live_arrow = PublishedArrowRows(ArtifactRef(**header['result_batch']),
                            rows=header['rows'], first=header['sequence'], schema_ref=ArtifactRef(**header['schema_ref']),
                            schemas=RecordSchemas(store=self._store, bounds=self._bounds))
                        workspace(0)
                    arrow = self._live_arrow
                    as_batch = batch_values and arrow.batch.num_rows - arrow.index <= max_records
                    if as_batch:
                        records.append(arrow)
                    else:
                        while arrow.index < arrow.batch.num_rows and len(records) < max_records:
                            if admit is not None:
                                admit(0, len(records), held_bytes)
                            # The row bound is admitted with the retained
                            # parent and earlier rows before to_pylist runs.
                            record = arrow.record(admit=workspace)
                            if records and admitted + record.encoded_bytes > byte_window:
                                break
                            amount, _ = hold(record)
                            admitted += record.encoded_bytes
                            held_bytes += amount
                            records.append(record)
                            del record
                            workspace(0)
                            arrow.index += 1
                    if as_batch or arrow.index == arrow.batch.num_rows:
                        self._live_arrow = None
                        self._queue.popleft()
                        self._acknowledge_arrow(header)
                    break
                if 'block' in self._queue[0]:
                    from .terminal_transport import TerminalLiveBlock, PeerReadGroup
                    if self._live_block is None:
                        head = self._queue[0]
                        member = peer_group.member(head) if peer_group is not None else None
                        if member is None and PeerReadGroup.key(head) is not None:
                            from demiflow.execution.exchange.dataflow_transport import MAX_PEER_BATCH
                            if peer_group is not None:
                                peer_group.close()
                            # Consecutive head blocks of the same original
                            # producer form one grouped peer read.
                            group_key, members = PeerReadGroup.key(head), []
                            for queued in self._queue:
                                if len(members) >= MAX_PEER_BATCH or PeerReadGroup.key(queued) != group_key:
                                    break
                                members.append(queued)
                            peer_group = PeerReadGroup(members, bounds=self._bounds, exchange=self._exchange,
                                receiver=self._receiver, transport=self._transport, store=self._store,
                                deadline=deadline)
                            member = peer_group.member(head)
                        self._live_block = member if member is not None else TerminalLiveBlock(
                            head, bounds=self._bounds, exchange=self._exchange, receiver=self._receiver,
                            transport=self._transport, store=self._store)
                    block = self._live_block
                    # Frame decode inside peek is admitted on top of the rows
                    # already taken and everything this reader still holds.
                    record = block.peek(deadline=deadline,
                                        workspace=lambda size: workspace(size, block.buffered_bytes),
                                        retained=lambda: held_bytes + self._reader_bytes())
                    if record is None:
                        self._live_block = None
                        self._queue.popleft()
                        continue
                    size = record.encoded_bytes
                    if records and admitted + size > byte_window:
                        break
                    if size > byte_window:
                        raise DataflowError('BUDGET_EXCEEDED', 'Terminal row exceeds its admitted window')
                    amount, key = hold(record, block)
                    try:
                        workspace(amount)
                        if admit is not None:
                            admit(amount, len(records), held_bytes)
                    except DataflowError as error:
                        if error.code != 'BUDGET_EXCEEDED' or not records:
                            raise
                        # peek has authenticated this row but has not consumed
                        # it. Hand off the admitted prefix before trying this
                        # same pending row again; its real reader holding must
                        # still fit, and a first-row refusal remains an error.
                        workspace(0)
                        del record
                        break
                    records.append(record)
                    held_bytes += amount
                    admitted += size
                    if key is not None:
                        shared.add(key)
                    block.pop()
                    del record
                    if block.admitted:
                        self._queue.popleft()
                        self._live_block = None
                        # A fully taken block whose views are gone is no
                        # longer held: settle it now, not after later blocks.
                        self.drain_releases()
                        # Native rows can pin a whole batch behind a tiny
                        # encoded slice. Yield this prefix before opening
                        # another borrow beside the retained native views.
                        if shared and admit_workspace is not None and held_bytes >= byte_window:
                            break
                    continue
                raise DataflowError('INVALID_CONTRACT', 'Live terminal input requires its declared block format')
            from .arrow_rows import PublishedArrowRows
            self._record_read(sum(record.batch.num_rows - record.index
                if isinstance(record, PublishedArrowRows) else 1 for record in records))
            after_read(self)
            return tuple(records)
        except BaseException:
            # The failure traceback can outlive action cleanup. These rows
            # were never returned to the consumer; retaining their native
            # views here would make transport close wait on our own frame.
            records.clear()
            record = unit = arrow = raw = None
            raise
        finally:
            if peer_group is not None:
                # The group ends with this read; members it never opened keep
                # their queue position and are read by a later call.
                peer_group.close()
            if self._live_block is not None:
                self._live_block.report()
            self.drain_releases()
            self._working_bytes = 0

    def close(self):
        """Stop reading, then finish every owned exit; unfinished ones stay owed.

        Each stage drops its duty only after its own exit really succeeded, so
        a repeated call (the handle's cleanup, 03's close and its deferred
        cleanup all call this same method) retries exactly what is still
        owed. Nothing here marks rows consumed or releases a recovery pin.
        """
        self.closed = True
        self._live_arrow = None
        errors = []
        block = self._live_block
        if block is not None:
            # Legal cancellation discards the unread suffix of the open block.
            # Its own close continues from whichever step failed before and
            # re-sends only a receipt that never went out.
            try:
                block.close()
            except Exception as error:
                errors.append(error)
            else:
                self._live_block = None
                self._queue.popleft()
        replay = self._replay
        if replay is not None:
            try:
                replay.close()
            except Exception as error:
                errors.append(error)
            else:
                self._replay = None
        # The head envelope still belongs to an unfinished live block; its
        # successors keep their credit until that receipt is settled in order.
        while self._live_block is None and self._queue:
            try:
                self._acknowledge_discard(self._queue[0])
            except Exception as error:
                errors.append(error)
                break
            self._queue.popleft()
        if self._transport is not None and not self._transport_closed:
            try:
                self.drain_releases()
                self._transport.close()
            except Exception as error:
                # A still live view keeps the borrow and this close duty.
                errors.append(error)
            else:
                self._transport_closed = True
        if errors:
            for error in errors[1:]:
                errors[0].add_note('Terminal close also failed: ' + type(error).__name__ + ': ' + str(error))
            raise errors[0]

    @property
    def close_pending(self):
        """True while a stopped reader still owes one of its physical exits."""
        return self.closed and (self._live_block is not None or self._replay is not None
            or bool(self._queue) or (self._transport is not None and not self._transport_closed))


def deliver_action_result(request, handle, *, bounds):
    """Return the requested public value from its one already-open action."""
    arguments = request.arguments
    # Streaming adapters retain the action handle until exhaustion or close.
    from demiflow.execution.contracts.dataflow import DELIVERY_LIMIT
    native_delivery = request.kind == "take" and DELIVERY_LIMIT in arguments
    if request.kind == "iter_rows" or (native_delivery and arguments.get('batch_format') != 'pyarrow'):
        return iterate_rows(handle)
    if request.kind == "iter_batches" or native_delivery:
        batch_size = arguments.get('batch_size')
        if arguments.get('native_execution_limits', {}).get('inflight_rows'):
            ceiling = (handle._execution._native_limits or {}).get('batch_rows', batch_size)
            batch_size = min(batch_size, ceiling)
        return iterate_batches(handle, batch_size=batch_size,
                               batch_format=arguments.get("batch_format", "default"),
                               drop_last=arguments.get("drop_last", False))
    if request.kind == "take":
        format = arguments.get("format", "rows")
        if format == "rows":
            return collect_rows(handle, limit=arguments.get("limit", 20), bounds=bounds)
        schemas = RecordSchemas(handle.services)
        seen = []

        def receive_schema(ref):
            schema = schemas.read(ref)
            if not seen:
                seen.append(schema)
            elif schema != seen[0]:
                raise DataflowError('INVALID_CONTRACT', 'formatted take cannot mix declared schemas')

        rows = collect_rows(handle, limit=arguments.get("limit", 20), bounds=bounds,
                            schema_receiver=receive_schema)
        return _convert_batch(rows, format, handle, schema=seen[0] if seen else None)
    if request.kind == "take_all":
        return collect_rows(handle, limit=arguments["max_rows"], max_bytes=arguments["max_bytes"],
                            bounds=bounds, verify_complete=True)
    if request.kind == "materialize":
        return materialized_handle(handle.result(), execution=handle._execution)
    # run is projected by run_result from the driver's one stream action; no
    # second projection or start branch exists here.
    raise _error("INVALID_CONTRACT", "action kind has no result delivery",
                 context={"kind": request.kind})


def graph_result(graph, physical, committed, observations, facts, result_ref, *, workers):
    """Project native counters, first EOI observations and original commit facts."""
    configuration = next(node.kernel.configuration['graph_result'] for node in graph.nodes
                         if 'graph_result' in node.kernel.configuration)
    partitions = {occurrence: stage.partitions for stage in physical.stages for occurrence in stage.occurrences}

    def members(occurrence, partition):
        assigned = partitions.get(occurrence)
        if assigned is None or (partition is not None and partition not in assigned):
            raise DataflowError('CORRUPT_ARTIFACT', 'Graph metric refers to an unassigned partition')
        return (partition,) if partition is not None else assigned

    def rows(occurrence, partition=None):
        values = [committed.get((occurrence, member)) for member in members(occurrence, partition)]
        return sum(value['rows_output'] for value in values) if values and all(value is not None for value in values) else None

    def finished(occurrence, partition=None):
        values = [observations.get((occurrence, member)) for member in members(occurrence, partition)]
        return max(values) if values and all(value is not None for value in values) else None
    targets = configuration['targets']
    return {'workers': workers,
            'egress_rows': rows(configuration['ancestor']),
            'target_rows': {reader: rows(binding['occurrence_id'], binding['partition_id']) for reader, binding in targets.items()},
            'final_arrival': {'ancestor': finished(configuration['ancestor']),
                **{reader: finished(binding['occurrence_id'], binding['partition_id']) for reader, binding in targets.items()}},
            'checkpoints': {fact['commit_id']: {'commit': fact} for fact in facts if fact['status'] == 'acked'},
            'result_ref': result_ref,
            'target_bindings': {reader: dict(binding) for reader, binding in targets.items()},
            'dag_id': graph.dag_id, 'plan_id': physical.plan_id}


def result_schema_ref(result, *, services):
    """Read type metadata from the original committed result publication."""
    from demiflow.execution.storage.reading import read_sink_json as _read_json
    from demiflow.execution.contracts.dataflow_codec import PUBLICATION_MEDIA, decode_sink_reference as _artifact_from_json
    from .manifests import PUBLICATION_MEDIA as V4_MEDIA, output_material
    if result.result_ref is None:
        return None
    media = result.result_ref.media_type
    if media not in (PUBLICATION_MEDIA, V4_MEDIA):
        raise DataflowError('CORRUPT_ARTIFACT', 'Invalid result publication media')
    publication = _read_json(services.store, result.result_ref,
        max_bytes=services.bounds.max_control_bytes, media_type=media)
    if media == V4_MEDIA:
        output_material(publication, media_type=media, bounds=services.bounds)
    elif publication.get('schema') != 'demiflow.dataflow_sink_publication.v3':
        raise DataflowError('CORRUPT_ARTIFACT', 'Invalid result publication for schema')
    value = publication['manifest'].get('schema_ref')
    ref = _artifact_from_json(value) if value is not None else None
    if ref is not None:
        RecordSchemas(services).read(ref)
    return ref


def published_result(kind, publication, *, result_ref, completion, write_receipts):
    """Project the confirmed publication and the driver's explicit completion."""
    from demiflow.execution.contracts.dataflow import TerminalResult
    if completion not in {'cancelled', 'source_exhausted', 'terminal_satisfied'}:
        raise _error('INVALID_CONTRACT', 'published result requires an explicit driver completion')
    return TerminalResult(kind=kind, rows=publication['manifest']['total_rows'], scalar=None,
        result_ref=result_ref, write_result=None,
        complete=completion in {'source_exhausted', 'terminal_satisfied'},
        completion=completion, write_receipts=write_receipts)


def run_result(result, *, run_ref, action_id):
    """Project original terminal facts into the public run value without I/O."""
    from demiflow.execution.contracts.dataflow import RunResult, TerminalResult, thaw_json

    if type(result) is not TerminalResult or result.kind != 'run':
        raise _error('INVALID_CONTRACT', 'RunResult requires the original run terminal result')
    return RunResult(schema='demiflow.run_result.v1', run_ref=run_ref, action_id=action_id,
        completion=result.completion, committed_output_rows=result.rows,
        write_receipts=thaw_json(result.write_receipts))
