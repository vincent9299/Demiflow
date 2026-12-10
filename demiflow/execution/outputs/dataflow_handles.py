"""Terminal action and materialized-result handles (lane T, C11).

RuntimeActionHandle adapts one already-open DataflowExecution into the streaming
``ActionHandle`` surface; StoredMaterializedHandle re-reads a sealed result manifest.
Neither starts a second action, re-runs a source/model, or owns a second ledger.

Cross-lane runtime edges (frozen vocabulary, producer implemented by the owning lane):

* T->E ``DataflowExecution`` exposes, besides the frozen ``pump/finish/cancel/close``,
  ``subscribe_terminal() -> TerminalSubscription`` (a credit-limited terminal output
  reader), and the read-only ``request`` / ``services`` it was constructed with.
  ``TerminalSubscription.read`` returns the records currently available (never more
  than ``max_records``); ``close`` writes the unsubscribe fact. ``finish`` raises the
  original business failure when the action failed.
* T->D the materialized manifest referenced by ``TerminalResult.result_ref`` is a
  bounded JSON document ``demiflow.materialized_manifest.v3`` listing block
  ``ArtifactRef``s, the total ``rows`` and optional ``columns``. Each block artifact is
  a pickle(protocol 4) stream of business rows, so tuple/bytes/None/IEEE floats survive
  a round trip unchanged. Pins go through the original RunJournal via the store's
  ``retain``/``release`` (owner scoped); no new ledger is created here.
"""
from __future__ import annotations
from demiflow.execution.storage.streams import _ChunkStream

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.operator_bindings.failures import restore_operator_failure

from dataclasses import dataclass

import json
import pickle
import threading
import time
from typing import TYPE_CHECKING, Iterator, Protocol

if TYPE_CHECKING:  # runtime-type imports stay deferred (C04); no import cycle
    from demiflow.execution.contracts.dataflow import (
        ActionHandle,
        ActionRequest,
        ArtifactRef,
        ArtifactStore,
        Bounds,
        DriverServices,
        MaterializedHandle,
        Record,
        Row,
        TerminalResult,
    )
    from demiflow.execution.action_driver.dataflow import DataflowExecution

# Bounded prefetch / control polling. These cap this handle's own read-ahead and
# each control poll; the subscription's exchange credit bounds total in-flight data.
_PULL_CREDIT_RECORDS = 64
_CONTROL_POLL_MS = 100

MANIFEST_SCHEMA = "demiflow.materialized_manifest.v3"
_RELEASED_MESSAGE = "Materialized Dataset was released"


def _error(code: str, message: str, *, retryable: bool = False, context=None):
    from demiflow.execution.contracts.dataflow_errors import DataflowError

    return DataflowError(code, message, retryable=retryable, context=context or {})


def _artifact_ref(payload) -> "ArtifactRef":
    from demiflow.execution.contracts.dataflow import ArtifactRef

    if not isinstance(payload, dict):
        raise _error("CORRUPT_ARTIFACT", "manifest block reference is not an object")
    return ArtifactRef(**payload)


class TerminalSubscription(Protocol):
    """Credit-limited terminal output reader provided by DataflowExecution (T->E)."""

    def read(self, *, max_records: int, deadline_ms: int) -> tuple["Record", ...]: ...

    def close(self) -> None: ...


class RuntimeActionHandle:
    """Bind one execution's terminal output; the iterator owns it for its whole life.

    Constructing the handle does not mean the action succeeded. Early close cancels
    the producers that are still needed; a finished action only releases its
    subscription. Already-committed effects are never rolled back by close.
    """

    def __init__(self, execution: "DataflowExecution", *, bounds: "Bounds") -> None:
        self._execution = execution
        self._bounds = bounds
        self._subscription = execution.subscribe_terminal()
        self._lock = threading.Lock()
        self._closed = False
        self._close_called = False
        self._cleanup_complete = False
        self._cleanup_running = False
        self._cancel_sent = False
        self._finished = False
        self._subscription_released = False
        self._subscription_releasing = False
        self._subscription_error: BaseException | None = None
        self._rows_started = False
        self._result: "TerminalResult | None" = None
        self._failure: BaseException | None = None
        self._cleanup_errors: list[BaseException] = []
        self._yielded_rows = 0
        self._read_rows = self._handed_rows = self._consumed_rows = 0
        self._yielded_bytes = 0
        self._read_admission = None
        self._read_count = None

    @property
    def request(self) -> "ActionRequest":
        return self._execution.request

    @property
    def services(self) -> "DriverServices":
        return self._execution.services

    @property
    def bounds(self) -> "Bounds":
        return self._bounds

    # -- internal lifecycle -------------------------------------------------
    def _release_subscription(self) -> None:
        """Close the reader; it counts as released only once that really succeeded.

        A failed close leaves the duty with the subscription's own staged
        close. This handle's later cleanup and the execution's close (03 calls
        the same ``TerminalSubscription.close`` again, including from its
        deferred live-thread cleanup) retry what is still owed. No credit,
        recovery pin or release position is touched here.
        """
        with self._lock:
            if self._subscription_released or self._subscription_releasing:
                return
            self._subscription_releasing = True
        try:
            self._subscription.close()
        except Exception as exc:  # cleanup must not hide the business outcome
            self._subscription_error = exc
        else:
            self._subscription_error = None
            with self._lock:
                self._subscription_released = True
        finally:
            with self._lock:
                self._subscription_releasing = False

    def _cleanup(self) -> None:
        with self._lock:
            if self._cleanup_complete or self._cleanup_running:
                return
            self._closed = True
            self._cleanup_running = True
            self._cleanup_errors.clear()
            finished = self._finished or self._cancel_sent
        try:
            if not finished:
                try:
                    reason = 'terminal handle closed before completion'
                    # Only the original run owner can establish cooperative user
                    # cancellation. Early handle close/failure/deadline alone cannot.
                    action = getattr(self._execution.request, 'action', None)
                    context = getattr(action, 'context', None)
                    journal = getattr(context, 'journal', None)
                    if journal is not None and journal.execution_status()['status'] in {'stopping', 'cancelled'}:
                        from demiflow.execution.contracts.control_errors import COOPERATIVE_RUN_STOP_REASON
                        reason = COOPERATIVE_RUN_STOP_REASON
                    self._execution.cancel(reason)
                    self._cancel_sent = True
                except Exception as exc:
                    self._cleanup_errors.append(exc)
            self._release_subscription()
            try:
                self._execution.close()
            except Exception as exc:
                self._cleanup_errors.append(exc)
            else:
                # The execution's own close retried the same subscription close.
                # Only its actual state decides whether the earlier error stands.
                if (self._subscription_error is not None
                        and getattr(self._subscription, 'close_pending', True) is False):
                    self._subscription_error = None
                    with self._lock:
                        self._subscription_released = True
            if self._subscription_error is not None:
                if not any(error is self._subscription_error for error in self._cleanup_errors):
                    self._cleanup_errors.append(self._subscription_error)
            with self._lock:
                self._cleanup_complete = not self._cleanup_errors and self._subscription_released
        finally:
            with self._lock:
                self._cleanup_running = False

    def _check_open(self) -> None:
        if self._closed:
            raise _error("CANCELLED", "action handle is closed")

    def _deadline(self) -> float:
        return time.monotonic() + max(0, self._bounds.timeout_ms) / 1000.0

    def _raise_deadline(self) -> None:
        try:
            self._execution.cancel("terminal deadline exceeded")
        except Exception as exc:
            self._cleanup_errors.append(exc)
        raise _error("DEADLINE_EXCEEDED", "terminal action exceeded its time budget")

    def _pump(self, deadline_ms):
        try:
            return self._execution.pump(deadline_ms=deadline_ms)
        except BaseException as exc:
            # pump can surface a worker failure before it returns a status.
            # Preserve that cause when close subsequently reports cleanup errors.
            self._failure = restore_operator_failure(exc)
            if self._failure is exc:
                raise
            raise self._failure from None

    def advance(self, deadline_ms):
        """Advance the associated execution once through this handle.

        The driver's own stream loop uses this instead of the execution's
        pump: a failure surfaced while pumping is recorded here first, so a
        later cleanup error cannot replace it. A closed handle starts no new
        work.
        """
        self._check_open()
        if type(deadline_ms) is not int or deadline_ms < 0:
            raise _error('INVALID_CONTRACT', 'handle advance requires a non-negative millisecond deadline')
        return self._pump(deadline_ms)

    @property
    def execution(self):
        """The driver execution this handle was opened on; read-only.

        It is the same object for the handle's whole life, also after close so
        the original cleanup can be retried. The handle's own state is not
        exposed and the association cannot be replaced.
        """
        return self._execution

    def _terminal_failure(self) -> BaseException:
        # finish() surfaces the original business failure for a failed action.
        try:
            self._execution.finish()
        except Exception as exc:
            return restore_operator_failure(exc)
        return _error("INTERNAL_PROTOCOL", "execution failed without a business error")

    def set_read_admission(self, admit, *, read_count=None):
        """Internal consumer credit; no persistent reservation or charge."""
        self._read_admission, self._read_count = admit, read_count

    def read_buffer_reserve(self):
        return getattr(self._subscription, 'buffered_bytes', 0)

    def read_workspace_reserve(self):
        """Current transient part already included in read_buffer_reserve."""
        return getattr(self._subscription, '_working_bytes', 0)

    def conversion_reserve(self):
        """Live read buffers plus the bounded read window not yet consumed.

        Include the current yield conservatively: a schema boundary converts
        the prior batch while its first following Record is still in the caller.
        A completed collector has already closed this subscription.
        """
        if self._closed:
            return 0
        sizes = getattr(self, '_conversion_read_sizes', ())
        consumed = max(0, self._handed_rows - getattr(self, '_conversion_read_start', self._handed_rows))
        retained = sum(sizes[max(0, min(len(sizes), consumed) - 1):])
        return self.read_buffer_reserve() + retained

    def _admit_collection(self, size, pending_rows, pending_bytes):
        kind = getattr(self.request, 'kind', None)
        if kind not in {'take', 'take_all'}:
            return
        count = self._read_rows + pending_rows
        if size is not None:
            if kind == 'take_all':
                maximum = self.request.arguments['max_rows']
                if maximum <= self._bounds.max_output_rows and count >= maximum:
                    raise ValueError(f'Dataset contains more than the take_all limit of {maximum} rows')
            if count >= self._bounds.max_output_rows:
                raise _error('BUDGET_EXCEEDED', 'collected rows exceed the output row budget')
        if (self._read_admission is None
                and self._yielded_bytes + pending_bytes + (size or 0) + self.read_buffer_reserve()
                > self._bounds.max_resident_bytes):
            raise _error('BUDGET_EXCEEDED', 'collected bytes exceed the driver resident budget')

    def _read_records(self, *, values=False):
        maximum = _PULL_CREDIT_RECORDS
        kind = getattr(self.request, 'kind', None)
        if kind == 'take':
            limit = self.request.arguments.get('limit', 20)
            if limit is not None:
                maximum = min(maximum, max(1, limit - self._read_rows))
        if self._read_count is not None:
            maximum = min(maximum, max(1, self._read_count()))
        def admit(size, pending_rows, pending_bytes):
            self._admit_collection(size, pending_rows, pending_bytes)
            if self._read_admission is not None:
                self._read_admission(size, pending_rows, pending_bytes)
        def workspace(pending_rows, pending_bytes):
            # No next business row is claimed: EOF/frame assembly must not
            # consume a row slot or turn an exact take_all limit into overflow.
            self._admit_collection(None, pending_rows, pending_bytes)
            if self._read_admission is not None:
                self._read_admission(0, pending_rows, pending_bytes)
        read = getattr(self._subscription, 'read_admitted', None)
        try:
            if read is not None:
                bounded = kind in {'take', 'take_all'} or self._read_admission is not None
                options = {'batch_values': True} if values and self.request.kind == 'iter_rows' else {}
                records = read(max_records=maximum, deadline_ms=0, admit=admit if bounded else None,
                               admit_workspace=workspace if bounded else None, **options)
            else:
                records = self._subscription.read(max_records=maximum, deadline_ms=0)
            from .arrow_rows import PublishedArrowRows
            self._read_rows += sum(record.batch.num_rows - record.index
                if isinstance(record, PublishedArrowRows) else 1 for record in records)
            self._conversion_read_start = self._handed_rows
            from demiflow.execution.contracts.record_codec import retained_record_suffix_sizes
            self._conversion_read_sizes = () if values else retained_record_suffix_sizes(records, self._bounds)
            return records
        except BaseException as exc:
            # An admission/decode error is as authoritative as a worker failure;
            # a cancelled peer's late ACK/close error must not replace it.
            self._failure = exc
            raise

    # -- ActionHandle surface ----------------------------------------------
    def rows(self) -> Iterator["Record"]:
        return self._start_rows(values=False)

    def values(self):
        """Incremental public row values; keep the same ACK, result and early-close lifecycle."""
        return self._start_rows(values=True)

    def mark_consumed(self, count):
        """Confirm the original adapter's accepted prefix, never unread prefetch."""
        self._check_open()
        if type(count) is not int or not 0 <= count <= self._handed_rows - self._consumed_rows:
            raise _error('INVALID_CONTRACT', 'Consumption exceeds records handed to the result adapter')
        self._subscription.mark_consumed(count)
        self._consumed_rows += count

    def _start_rows(self, *, values):
        self._check_open()
        with self._lock:
            if self._rows_started:
                raise _error("INVALID_CONTRACT", "terminal output is already being consumed")
            self._rows_started = True
        return self._iter_records(values=values)

    def _deliver(self, records, values):
        from demiflow.execution.outputs.arrow_rows import PublishedArrowRows
        from demiflow.execution.outputs.terminals import _record_row
        while records:
            record = records.popleft()
            try:
                if isinstance(record, PublishedArrowRows):
                    for row in record.values(retained=self.read_buffer_reserve):
                        self._handed_rows += 1
                        self.mark_consumed(1)
                        self._yielded_rows += 1
                        yield row
                    self._yielded_bytes += record.batch.nbytes
                else:
                    self._handed_rows += 1
                    self._yielded_bytes += record.encoded_bytes
                    if values:
                        row = _record_row(record, self)
                        self.mark_consumed(1)
                        self._yielded_rows += 1
                        yield row
                    else:
                        yield record
            finally:
                # GeneratorExit can retain its traceback through the outer
                # result drain. Release this frame's own borrow first; a user
                # still holding the delivered Record/view keeps its own root.
                record = None

    def _iter_records(self, *, values=False):
        deadline = self._deadline()
        completed = False
        records = tail = None
        try:
            while True:
                self._check_open()
                remaining_ms = int((deadline - time.monotonic()) * 1000)
                if remaining_ms <= 0:
                    self._raise_deadline()
                status = self._pump(min(_CONTROL_POLL_MS, remaining_ms))
                from collections import deque
                records = deque(self._read_records(values=values))
                yield from self._deliver(records, values)
                records = None
                if status.state == "failed":
                    failure = self._terminal_failure()
                    self._failure = failure
                    raise failure
                if status.state in ("succeeded", "cancelled"):
                    while True:
                        tail = deque(self._read_records(values=values))
                        if not tail:
                            tail = None
                            break
                        yield from self._deliver(tail, values)
                        tail = None
                    if status.state == "cancelled":
                        failure = _error("CANCELLED", "action cancelled while reading output")
                        self._failure = failure
                        raise failure
                    completed = True
                    break
        finally:
            # Unread rows already pulled from the subscription belong to this
            # iterator. Keeping them while waiting for terminal completion
            # would wait on our own live physical borrows indefinitely.
            if records is not None:
                records.clear()
            if tail is not None:
                tail.clear()
            if completed:
                with self._lock:
                    self._finished = True
                # The outer adapter may still need to convert its final
                # business batch after this Record iterator reports EOF.
                if self._handed_rows == self._consumed_rows:
                    self._release_subscription()
            elif not self._finished:
                # A consumer's normal early close is a bounded terminal demand,
                # not a failed run. Seal the delivered prefix and all already
                # confirmed native effects before releasing worker ownership.
                import sys
                try:
                    if (isinstance(sys.exc_info()[1], GeneratorExit)
                            and self._failure is None and not self._closed):
                        self._execution.satisfy_terminal(consumed_rows=self._consumed_rows)
                        # A cut cannot complete while unread terminal envelopes
                        # retain producer credit. Close also retires later real
                        # envelopes through the execution's original ACK path.
                        self._release_subscription()
                        self.result()
                finally:
                    self._cleanup()

    def result(self) -> "TerminalResult":
        self._check_open()
        if self._result is not None:
            return self._result
        deadline = self._deadline()
        while True:
            remaining_ms = int((deadline - time.monotonic()) * 1000)
            if remaining_ms <= 0:
                self._raise_deadline()
            status = self._pump(min(_CONTROL_POLL_MS, remaining_ms))
            if status.state in ("succeeded", "failed", "cancelled"):
                break
        if status.state == "failed":
            failure = self._terminal_failure()
            self._failure = failure
            raise failure
        if status.state == "cancelled":
            with self._lock:
                self._finished = True
            failure = _error("CANCELLED", "action cancelled before a final receipt")
            self._failure = failure
            raise failure
        try:
            result = self._execution.finish()
        except BaseException as exc:
            self._failure = restore_operator_failure(exc)
            if self._failure is exc:
                raise
            raise self._failure from None
        if not result.complete and self._execution.request.kind != 'run':
            with self._lock:
                self._finished = True
            if result.completion == "cancelled":
                failure = _error("CANCELLED", "action cancelled before a final receipt")
            else:
                failure = _error(
                    "UNKNOWN_EFFECT", "terminal result is not confirmed complete"
                )
            self._failure = failure
            raise failure
        with self._lock:
            self._finished = True
            self._result = result
        return result

    def close(self) -> None:
        with self._lock:
            if self._close_called:
                return
        self._cleanup()
        with self._lock:
            self._close_called = self._cleanup_complete
        if self._failure is not None:
            for error in self._cleanup_errors:
                if error is not self._failure:
                    self._failure.add_note('Action cleanup also failed: ' + str(error))
            raise restore_operator_failure(self._failure)
        if self._cleanup_errors:
            raise restore_operator_failure(self._cleanup_errors[0])

    def __del__(self) -> None:
        try:
            self._cleanup()
        except Exception:
            pass





@dataclass(frozen=True)
class MaterializedSourceReference:
    """Passive location of an already sealed output; no journal, pins or locks.

    Program reconstruction copies only these bounded declaration fields.
    Opening and authenticating the original result happens when its source
    reader actually requests rows, through the existing read-only store.
    """
    root: str
    store_id: str
    manifest: object
    row_count: int
    bounds: object

    @property
    def recovery_reference(self):
        from dataclasses import asdict
        return {"schema": "demiflow.materialized-source.v3", "manifest": asdict(self.manifest)}

    def _reader(self):
        from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds
        from demiflow.execution.storage.objects import RunArtifactStore
        if (type(self.root) is not str or type(self.store_id) is not str
                or type(self.manifest) is not ArtifactRef or type(self.bounds) is not Bounds
                or self.manifest.store_id != self.store_id
                or type(self.row_count) is not int or not 0 <= self.row_count < 2**63):
            raise _error('INVALID_CONTRACT', 'Materialized source has invalid passive location facts')
        reader = object.__new__(StoredMaterializedHandle)
        reader._store = RunArtifactStore(root=self.root, store_id=self.store_id,
            journal=None, bounds=self.bounds, readonly=True)
        reader._bounds, reader._manifest_ref = self.bounds, self.manifest
        reader._owner, reader._released, reader._lock = None, False, threading.Lock()
        reader._closure_owned, reader._count_proof = False, None
        manifest = reader._read_manifest()
        if manifest['rows'] != self.row_count:
            raise _error('CORRUPT_ARTIFACT', 'Materialized source count differs from its sealed result')
        reader._blocks = tuple(_artifact_ref(entry) for entry in manifest['blocks'])
        reader._rows, reader._schema = self.row_count, manifest.get('columns')
        reader._declared_schema_ref = (_artifact_ref(manifest['schema_ref'])
                                      if manifest.get('schema_ref') is not None else None)
        from demiflow.execution.storage.record_schema import RecordSchemas
        reader._declared_schema = RecordSchemas(store=reader._store,
            bounds=reader._bounds).read(reader._declared_schema_ref)
        return reader

    def material_rows(self):
        return self._reader().material_rows()

    def typed_rows(self):
        return self._reader().typed_rows()

    def rows(self):
        return self._reader().rows()


class StoredMaterializedHandle:
    """Re-read a sealed result manifest; never re-runs the source or model.

    Holds the manifest pin, schema and row count (not a full payload cache). release
    drops only this handle's owner pins; other owners and historical references keep
    their data, while derived views of this handle become invalid.
    """

    def __init__(
        self, result: "TerminalResult", *, store: "ArtifactStore", owner: str, bounds: "Bounds"
    ) -> None:
        if result.result_ref is None:
            raise _error("INVALID_CONTRACT", "materialized result has no stored manifest")
        if not result.complete:
            raise _error("INVALID_CONTRACT", "cannot materialize an incomplete result")
        self._store = store
        self._bounds = bounds
        self._owner = owner
        self._manifest_ref = result.result_ref
        self._lock = threading.Lock()
        self._released = False
        self._closure_owned = False
        self._blocks: tuple["ArtifactRef", ...] = ()
        self._rows = 0
        self._schema = None
        self._declared_schema_ref = None
        self._declared_schema = None
        from demiflow.execution.storage.objects import RunArtifactStore
        self._count_proof = {} if type(store) is RunArtifactStore else None
        self._verified_frame_rows = 0
        pinned: list["ArtifactRef"] = []
        blocks, pinned_tree_count = (), 0
        try:
            from .manifests import PUBLICATION_MEDIA
            if self._manifest_ref.media_type == PUBLICATION_MEDIA:
                # The current typed root owns all material dependencies. Do not
                # turn the old direct leaf pins into a parallel authority.
                self._closure_owned = True
                store.retain_closure(self._manifest_ref, owner=owner)
                self._count_proof = None
            else:
                store.retain(self._manifest_ref, owner=owner)
                pinned.append(self._manifest_ref)
            manifest = self._read_manifest()
            witness = store.object_signature(self._manifest_ref) if self._count_proof is not None else None
            blocks = tuple(_artifact_ref(entry) for entry in manifest["blocks"])
            rows = manifest["rows"]
            if result.rows is not None and result.rows != rows:
                raise _error("CORRUPT_ARTIFACT", "manifest row count differs from result")
            from demiflow.execution.storage.segments import tree_refs
            if not self._closure_owned:
                for block in blocks:
                    for ref in tree_refs(store, block, self._bounds):
                        self._retain_block(ref, witness)
                        pinned_tree_count += 1
            if self._verified_frame_rows != rows:
                self._count_proof = None
            self._blocks = blocks
            self._rows = rows
            self._schema = manifest.get("columns")
            if manifest.get('schema_ref') is not None:
                from demiflow.execution.storage.record_schema import RecordSchemas
                self._declared_schema_ref = _artifact_ref(manifest['schema_ref'])
                self._declared_schema = RecordSchemas(store=store, bounds=self._bounds).read(self._declared_schema_ref)
                if not self._closure_owned:
                    store.retain(self._declared_schema_ref, owner=owner)
                    pinned.append(self._declared_schema_ref)
        except Exception as original:
            # Withdraw only what this construction added. A withdrawal that does
            # not confirm stays visible on the failure: the random owner still
            # holds those references and is not reported as cleaned.
            def owed(error):
                original.add_note('Materialized owner %s is still held after a failed withdrawal: %s'
                                  % (owner, type(error).__name__))
            if self._closure_owned:
                try:
                    store.release_materialized_closure(self._manifest_ref, owner=owner)
                except Exception as error:
                    owed(error)
                else:
                    self._closure_owned = False
            from itertools import islice
            from demiflow.execution.storage.segments import tree_refs
            try:
                for ref in islice((ref for block in blocks for ref in tree_refs(store, block, self._bounds)), pinned_tree_count):
                    store.release(ref, owner=owner)
            except Exception as error:
                owed(error)
            for ref in pinned:
                try:
                    store.release(ref, owner=owner)
                except Exception as error:
                    owed(error)
            raise

    def _retain_block(self, ref, witness):
        from demiflow.execution.storage.segments import RECORDS_MEDIA, SEGMENTS_MEDIA
        from demiflow.execution.contracts.record_codec import decode_document, decode_frame, line_limit, read_chunk_bytes
        from demiflow.execution.storage.streams import frame_stream
        proof = self._count_proof
        budget = min(self._bounds.max_state_bytes, self._bounds.max_resident_bytes // 8)
        if (proof is None or len(proof) >= budget // 1024
                or ref.media_type not in (RECORDS_MEDIA, SEGMENTS_MEDIA)):
            self._count_proof = None
            self._store.retain(ref, owner=self._owner)
            return
        before = self._store.reusable_signature(ref, witness=witness)
        if before is None:
            self._count_proof = None
            self._store.retain(ref, owner=self._owner)
            return
        if ref.media_type == SEGMENTS_MEDIA:
            self._store.retain(ref, owner=self._owner)
        else:
            def observe(chunks):
                stream = frame_stream(chunks, self._bounds)
                try:
                    while line := stream.readline(line_limit(self._bounds)):
                        raw, item = decode_frame(line, self._bounds, retained=stream.buffered_bytes)
                        record = decode_document(raw, record_id=item['record_id'],
                            sequence=item['sequence'], bounds=self._bounds, retained=stream.buffered_bytes)
                        self._verified_frame_rows += 1
                        for dependency in (record.payload_ref, record.schema_ref):
                            if dependency is None or dependency in proof:
                                continue
                            if len(proof) >= budget // 1024:
                                self._count_proof = None
                                return
                            stamp = self._store.reusable_signature(dependency, witness=witness)
                            if (stamp is None or not self._store.inspect(dependency)
                                    or stamp != self._store.object_signature(dependency)):
                                self._count_proof = None
                                return
                            proof[dependency] = stamp
                except (ValueError, DataflowError):
                    # A historical frame without a reusable proof keeps its original read path.
                    self._count_proof = None
                finally:
                    stream.close()
            self._store.retain_observed(ref, owner=self._owner, observe=observe,
                                        chunk_bytes=read_chunk_bytes(self._bounds))
        if before != self._store.object_signature(ref):
            self._count_proof = None
        elif self._count_proof is not None:
            proof[ref] = before

    def verified_row_count(self, *, recheck=None):
        """Only the live pin owner can reuse a checksum established at publication."""
        with self._lock:
            self._check_open()
            if self._count_proof is None and recheck is None:
                return None
            manifest = self._read_manifest()
            if manifest['rows'] != self._rows:
                raise _error("CORRUPT_ARTIFACT", "materialized row count differs from manifest")
            if self._declared_schema_ref is not None and not self._store.inspect(self._declared_schema_ref):
                raise _error("CORRUPT_ARTIFACT", "materialized schema is absent")
            if self._count_proof is None:
                if tuple(map(_artifact_ref, manifest['blocks'])) != self._blocks:
                    raise _error("CORRUPT_ARTIFACT", "materialized blocks differ from the sealed manifest")
                # Reopening an already completed direct count cannot launch a new
                # scan action. Its existing reader authenticates frames and payloads.
                rows = self._iter_rows(with_schema=True)
                try:
                    for _ in rows:
                        recheck()
                finally:
                    rows.close()
                return self._rows
            for ref, stamp in self._count_proof.items():
                if self._store.object_signature(ref) != stamp:
                    # A metadata change invalidates reuse of the previous checksum.
                    # Authenticate the changed reference before accepting the old result.
                    if not self._store.inspect(ref):
                        raise _error("UNKNOWN_EFFECT", "materialized block is absent")
                    if recheck is None:
                        return None
                    recheck()
            return self._rows

    def _read_manifest(self) -> dict:
        if self._manifest_ref.size_bytes > self._bounds.max_control_bytes:
            raise _error("BUDGET_EXCEEDED", "materialized manifest exceeds its original control budget")
        chunks = self._store.read(
            self._manifest_ref, max_bytes=self._manifest_ref.size_bytes
        )
        raw = b"".join(chunks)
        if len(raw) > self._manifest_ref.size_bytes:
            raise _error("CORRUPT_ARTIFACT", "manifest exceeds its declared size")
        try:
            manifest = json.loads(raw)
        except (ValueError, UnicodeDecodeError) as exc:
            raise _error("CORRUPT_ARTIFACT", "manifest is not valid JSON") from exc
        from .manifests import PUBLICATION_SCHEMA, PUBLICATION_MEDIA, output_material
        if isinstance(manifest, dict) and manifest.get('schema') == PUBLICATION_SCHEMA:
            output_material(manifest, media_type=self._manifest_ref.media_type, bounds=self._bounds)
            if self._manifest_ref.media_type != PUBLICATION_MEDIA:
                raise _error('CORRUPT_ARTIFACT', 'Materialized v4 output has a different media type')
        if isinstance(manifest, dict) and manifest.get("schema") in ("demiflow.dataflow_sink_publication.v3", PUBLICATION_SCHEMA):
            current = manifest['manifest']
            manifest = {"schema": MANIFEST_SCHEMA,
                        "blocks": [p["data_ref"] for p in manifest["manifest"]["partitions"]],
                        "rows": manifest["manifest"]["total_rows"],
                        "columns": manifest["manifest"]["columns"],
                        **({'schema_ref': manifest['manifest']['schema_ref']}
                           if 'schema_ref' in manifest['manifest'] else {})}
            if current is not None:
                manifest['output_manifest'] = current
        if not isinstance(manifest, dict) or manifest.get("schema") != MANIFEST_SCHEMA:
            raise _error("CORRUPT_ARTIFACT", "unknown materialized manifest schema")
        if not isinstance(manifest.get("blocks"), list):
            raise _error("CORRUPT_ARTIFACT", "manifest blocks must be a list")
        rows = manifest.get("rows")
        if not isinstance(rows, int) or isinstance(rows, bool) or rows < 0:
            raise _error("CORRUPT_ARTIFACT", "manifest row count is invalid")
        return manifest

    def _check_open(self) -> None:
        if self._released:
            raise RuntimeError(_RELEASED_MESSAGE)

    def source_reference(self):
        """Export immutable source data without invoking serialization hooks."""
        self._check_open()
        return MaterializedSourceReference(str(self._store.root), self._store.store_id,
            self._manifest_ref, self._rows, self._bounds)

    def __getstate__(self):
        # Sealed source programs contain immutable location facts, never the
        # driver's live journal, pin authority or locks.
        self._check_open()
        state = {"root": self._store.root, "store_id": self._store.store_id,
                "bounds": self._bounds, "manifest": self._manifest_ref,
                "blocks": self._blocks, "rows": self._rows, "schema": self._schema}
        if self._declared_schema_ref is not None:
            state['schema_ref'] = self._declared_schema_ref
        return state

    def __setstate__(self, state):
        from demiflow.execution.storage.objects import RunArtifactStore
        self._store = RunArtifactStore(root=state["root"], store_id=state["store_id"],
            journal=None, bounds=state["bounds"], readonly=True)
        self._count_proof = None
        self._bounds = state["bounds"]
        self._manifest_ref, self._blocks = state["manifest"], state["blocks"]
        self._rows, self._schema = state["rows"], state["schema"]
        from demiflow.execution.storage.record_schema import RecordSchemas
        self._declared_schema_ref = state.get('schema_ref')
        self._declared_schema = RecordSchemas(store=self._store,
            bounds=self._bounds).read(self._declared_schema_ref)
        self._owner, self._released, self._lock = None, False, threading.Lock()
        self._closure_owned = False

    @property
    def declared_schema(self):
        self._check_open()
        return self._declared_schema

    @property
    def row_count(self):
        self._check_open()
        return self._rows

    @property
    def recovery_reference(self):
        self._check_open()
        from dataclasses import asdict
        return {"schema": "demiflow.materialized-source.v3", "manifest": asdict(self._manifest_ref)}

    def num_blocks(self) -> int:
        self._check_open()
        return len(self._blocks)

    def rows(self) -> Iterator[object]:
        self._check_open()
        return self._iter_rows()

    def typed_rows(self):
        self._check_open()
        return self._iter_rows(with_schema=True)

    def material_rows(self):
        """Internal source handoff of authenticated record dependencies."""
        self._check_open()
        return self._iter_rows(with_schema=True, with_materials=True)

    def _iter_current_rows(self, manifest, *, with_schema, with_materials):
        from .replay import PublishedRecordReader
        from .arrow_rows import PublishedArrowRows
        from .output_schema import project_row
        from demiflow.execution.storage.record_schema import RecordSchemas
        from demiflow.execution.storage.arrow_payload import ArrowBatchCache
        from demiflow.execution.contracts.record_codec import (decode_document, is_arrow_record, _decode_payload,
            admit_workspace, raw_workspace, metadata_bytes)
        from demiflow.execution.contracts.dataflow import thaw_record_value
        from .row_memory import thaw_bound, arrow_row_bound
        schemas = RecordSchemas(store=self._store, bounds=self._bounds)
        reader = PublishedRecordReader(dict(manifest=manifest), store=self._store, bounds=self._bounds)
        arrow = ArrowBatchCache(self._store, self._bounds)
        count = 0

        def cached():
            if arrow.ref is None:
                return 0
            return arrow.ref.size_bytes + arrow.batch.get_total_buffer_size() + metadata_bytes(arrow.header)

        def admit(amount):
            # The frame reader's window, the authenticated Arrow batch and this
            # row's conversion coexist; they are admitted together, before it.
            admit_workspace(amount, self._bounds, retained=reader.buffered_bytes + cached())

        def present(row, schema, materials):
            if self._declared_schema is not None:
                row = project_row(row, schema, self._declared_schema, self._bounds)
                schema = self._declared_schema
            if with_materials:
                for ref in materials:
                    if not self._store.inspect(ref):
                        raise _error('CORRUPT_ARTIFACT', 'materialized dependency is absent')
                return row, schema, materials
            return (row, schema) if with_schema else row

        try:
            while True:
                try:
                    unit = reader.peek_unit()
                except StopIteration:
                    break
                if isinstance(unit, PublishedArrowRows):
                    reader.pop_batch()
                    for row in unit.values(retained=lambda: reader.buffered_bytes):
                        count += 1
                        if count > self._rows:
                            raise _error('CORRUPT_ARTIFACT', 'materialized row count differs')
                        yield present(row, unit.batch.schema, ())
                    del unit
                    continue
                raw, rid, seq, _ = reader.pop()
                record = decode_document(raw, record_id=rid, sequence=seq, bounds=self._bounds,
                                         retained=reader.buffered_bytes)
                del raw, unit
                if is_arrow_record(record):
                    if arrow.ref != record.payload_ref:
                        # Authentication and native decode of the next batch use
                        # the cache's original 32x read reserve beside the old one.
                        admit(32 * record.payload_ref.size_bytes)
                    batch, index = arrow.locate(record)
                    admit(arrow_row_bound(batch, index))
                    row = batch.slice(index, 1).to_pylist()[0]
                    del batch
                elif record.inline is not None:
                    admit(thaw_bound(record.inline, self._bounds))
                    row = thaw_record_value(record.inline)
                elif record.payload_ref is not None:
                    ref = record.payload_ref
                    if ref.size_bytes > self._bounds.max_row_bytes:
                        raise _error('BUDGET_EXCEEDED', 'materialized payload exceeds the row byte budget')
                    admit(2 * ref.size_bytes)
                    chunks = self._store.read(ref, max_bytes=max(1, ref.size_bytes))
                    try:
                        payload = b''.join(chunks)
                    finally:
                        chunks.close()
                    admit(raw_workspace(payload))
                    row = _decode_payload(payload, max_bytes=self._bounds.max_row_bytes)
                    del payload
                else:
                    raise _error('CORRUPT_ARTIFACT', 'materialized record has no payload')
                count += 1
                if count > self._rows:
                    raise _error('CORRUPT_ARTIFACT', 'materialized row count differs')
                yield present(row, schemas.read(record.schema_ref), record.material_refs)
                del row, record
            if count != self._rows:
                raise _error('CORRUPT_ARTIFACT', 'materialized row count differs')
        finally:
            # Both exits are owed; the reader's failed close cannot skip the cache.
            try:
                reader.close()
            finally:
                arrow.close()

    def _iter_rows(self, *, with_schema=False, with_materials=False) -> Iterator[object]:
        current = self._read_manifest().get('output_manifest')
        if current is not None:
            yield from self._iter_current_rows(current, with_schema=with_schema, with_materials=with_materials)
            return
        from demiflow.execution.storage.record_schema import RecordSchemas
        schemas = RecordSchemas(store=self._store, bounds=self._bounds) if with_schema else None
        count = 0
        from demiflow.execution.storage.arrow_payload import ArrowBatchCache
        from demiflow.execution.contracts.record_codec import is_arrow_record
        arrow = ArrowBatchCache(self._store, self._bounds)
        from demiflow.execution.storage.segments import (segment_refs, RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA,
            ARROW_STREAM_MEDIA, SEGMENTS_MEDIA, FINITE_RECORDS_MEDIA)
        _CURRENT_ONLY_MEDIA = (ARROW_STREAM_MEDIA, SEGMENTS_MEDIA, FINITE_RECORDS_MEDIA)
        from demiflow.execution.contracts.record_codec import decode_frame, decode_document, line_limit, read_chunk_bytes
        from demiflow.execution.storage.streams import frame_stream
        try:
            for ref in (leaf for block in self._blocks
                        for leaf in segment_refs(self._store, block, self._bounds)):
                # The original materialized.v3 writer used this exact pickle
                # row-stream media. Unknown material is never guessed to be
                # executable pickle; typed publication generations use their
                # own PublishedRecordReader above, including native Arrow.
                if ref.media_type not in (RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA,
                                          'application/x-pickle-row-stream'):
                    raise _error('CORRUPT_ARTIFACT', 'Unknown historical materialized row format')
                if ref.media_type in _CURRENT_ONLY_MEDIA:
                    # The historical row stream is pickle. A current Arrow or
                    # index leaf is never decoded through it.
                    raise _error('CORRUPT_ARTIFACT', 'Historical materialized result holds a current-format leaf')
                stream = (frame_stream(self._store.read(ref, max_bytes=max(1, ref.size_bytes),
                    chunk_bytes=read_chunk_bytes(self._bounds)), self._bounds)
                    if ref.media_type in (RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA) else
                    _ChunkStream(self._store.read(ref, max_bytes=max(1, ref.size_bytes))))
                try:
                    while True:
                        try:
                            if ref.media_type in (RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA):
                                line = stream.readline(line_limit(self._bounds))
                                if not line:
                                    break
                                raw, item = decode_frame(line, self._bounds, retained=stream.buffered_bytes)
                                del line
                                from demiflow.execution.contracts.dataflow import thaw_record_value
                                record = decode_document(raw, record_id=item["record_id"],
                                    sequence=item["sequence"], bounds=self._bounds, retained=stream.buffered_bytes)
                                del raw
                                if is_arrow_record(record):
                                    row = arrow.row(record)
                                elif record.inline is None:
                                    from demiflow.execution.contracts.record_codec import _decode_payload
                                    ceiling = self._bounds.max_row_bytes
                                    row = _decode_payload(b"".join(self._store.read(record.payload_ref,
                                        max_bytes=ceiling)), max_bytes=ceiling)
                                else:
                                    row = thaw_record_value(record.inline)
                            else:
                                row = pickle.load(stream)
                        except EOFError:
                            break
                        count += 1
                        if count > self._rows:
                            raise _error("CORRUPT_ARTIFACT", "materialized row count differs")
                        if with_schema:
                            schema = (schemas.read(record.schema_ref)
                                      if ref.media_type in (RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA) else None)
                            if with_materials:
                                materials = (record.material_refs
                                    if ref.media_type in (RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA) else ())
                                for dependency in materials:
                                    if not self._store.inspect(dependency):
                                        raise _error("CORRUPT_ARTIFACT", "materialized dependency is absent")
                                yield row, schema, materials
                            else:
                                yield row, schema
                        else:
                            yield row
                finally:
                    stream.close()
            if count != self._rows:
                raise _error("CORRUPT_ARTIFACT", "materialized row count differs")
        finally:
            arrow.close()

    def release(self) -> None:
        with self._lock:
            if self._released:
                return
            if self._owner is not None and self._closure_owned:
                self._store.release_materialized_closure(self._manifest_ref, owner=self._owner)
                self._closure_owned = False
            elif self._owner is not None:
                release = getattr(self._store, 'release_materialized', self._store.release)
                from demiflow.execution.storage.segments import tree_refs
                for block in self._blocks:
                    for ref in tree_refs(self._store, block, self._bounds):
                        release(ref, owner=self._owner)
                release(self._manifest_ref, owner=self._owner)
                if self._declared_schema_ref is not None:
                    release(self._declared_schema_ref, owner=self._owner)
            # An unknown/failed unpin remains retryable. Immutable data and
            # committed owners remain intact throughout a partial release.
            self._released = True
            self._count_proof = None


def checkpoint_block_paths(run, action_id, sequence, *, reader, has_objects, sink, coordinator):
    for fact in run.journal.iter_execution_commits(action_id, through_sequence=sequence):
        # Historical rows also own object publications. Verify the complete
        # native receipt lazily before exposing this generation's blocks.
        receipt = sink.inspect(fact['prepared']['sinks']['output'],
                                    coordinator._context(fact['commit_id']))
        if receipt != fact['receipts']['output']:
            from demiflow.execution.contracts.recovery_contract import RecoveryContractError
            raise RecoveryContractError('Completed receipt differs from artifact evidence')
        value = receipt['data']
        if has_objects:
            value = value['rows']
        for block in reader.block_entries(value):
            yield str(run.directory / block['path'])
