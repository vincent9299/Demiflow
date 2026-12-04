"""One bounded terminal block and its original controller delivery receipts."""
import time

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.transport import validate_transfer_payload


class TerminalLiveBlock:
    def __init__(self, payload, *, bounds, exchange, receiver, transport, store):
        self.payload = payload
        self.block = validate_transfer_payload(payload, terminal=True)
        self.bounds, self.exchange = bounds, exchange
        self.receiver, self.transport, self.store = receiver, transport, store
        self.consumed = 0
        self.admitted = self.released = False
        self._borrowed = self._iterator = self._pending = None
        self._last_receipt = None
        # The reader's other live holdings while a frame is being decoded.
        self._outside = None
        # Only a borrow actually taken is released by its transport callback.
        self._borrow_taken = False

    def _frame_call(self, function, *args, retained=0, **kwargs):
        # Each frame allocation is admitted on top of what the subscription
        # already holds, not against a full grant of its own.
        outside = self._outside() if self._outside is not None else 0
        return function(*args, retained=retained + outside, **kwargs)

    @property
    def buffered_bytes(self):
        return self._borrowed.held_bytes if self._borrowed is not None else 0

    def _release(self):
        self.released = True
        if self.admitted:
            self.report()

    def report(self):
        # The original exchange returns a whole-block credit at admission.
        # Keep a partial read prefix local until the block has been admitted
        # or its unread suffix was actually discarded by close. A partial
        # decode must never masquerade as admission of the whole body.
        if not self.admitted:
            return
        receipt = (self.consumed, self.admitted, self.released)
        if receipt != self._last_receipt:
            self.exchange.acknowledge(self.payload['delivery_id'], self.receiver.identity,
                work_id=None, assignment_epoch=None, consumed_rows=self.consumed,
                admitted=self.admitted, released=self.released,
                producer_partition=self.payload['producer_partition'])
            self._last_receipt = receipt

    def _open(self, *, deadline, workspace):
        if self._iterator is not None:
            return
        from demiflow.execution.contracts.record_codec import iter_record_frames
        from demiflow.execution.contracts.dataflow import restore_buffer_block
        block = self.block
        if block.peer is not None:
            from demiflow.execution.exchange.dataflow_transport import read_peer_many
            remaining = int((deadline - time.monotonic()) * 1000)
            if remaining <= 0:
                raise DataflowError('DEADLINE_EXCEEDED', 'Terminal block read deadline expired')
            # Terminal publication has no sealed restricted ExchangeSpec.
            # Its original any-carrier grant therefore remains conservative;
            # a locator advertising shm is not permission to subtract a body.
            def admit_read(function, size, bounds, **kwargs):
                workspace(size + 1024)
                return function(size, bounds, **kwargs)
            window = read_peer_many((block.peer,), bounds=self.bounds, receiver=self.receiver,
                transport=self.transport, deadline_ms=remaining, release_callbacks=(self._release,),
                frame_call=admit_read)
            try:
                self._borrowed = next(window)
            finally:
                window.close()
            self._borrow_taken = True
            body = self._borrowed.body
            if self._borrowed.format == 'records':
                self._iterator = iter(body)
            elif self._borrowed.format == 'buffer_views':
                self._iterator = iter(restore_buffer_block(body.layout, body.buffers,
                    owner=body.owner, bounds=self.bounds))
            else:
                def chunks():
                    for start in range(0, len(body), 65536):
                        workspace(self.buffered_bytes + min(65536, len(body) - start))
                        yield bytes(body[start:start + 65536])
                self._iterator = iter_record_frames(chunks(), self.bounds,
                    max_bytes=block.peer['body_bytes'], max_rows=block.row_count,
                    frame_call=self._frame_call)
        else:
            from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
            if block.artifact.media_type != RECORD_FRAMES_MEDIA_TYPE:
                raise DataflowError('INVALID_CONTRACT', 'Terminal durable block has an unknown Record format')
            self._iterator = iter_record_frames(self.store.read(block.artifact,
                max_bytes=max(1, block.artifact.size_bytes)), self.bounds,
                max_bytes=block.artifact.size_bytes, max_rows=block.row_count,
                frame_call=self._frame_call)

    def peek(self, *, deadline, workspace, retained=None):
        """Decode at most the next row; ``retained`` reports the caller's
        current holding so that decode shares its one resident window."""
        if self.admitted:
            return None
        self._outside = retained
        try:
            self._open(deadline=deadline, workspace=workspace)
            if self._pending is None:
                try:
                    self._pending = next(self._iterator)
                except StopIteration:
                    if self.consumed != self.block.row_count:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Terminal block ended before its declared rows')
                    self._finish()
                    return None
                if self.consumed >= self.block.row_count:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Terminal block exceeds its declared rows')
            return self._pending
        finally:
            # A suspended block must not keep the caller's read window alive.
            self._outside = None

    def pop(self):
        if self._pending is None:
            raise DataflowError('INVALID_CONTRACT', 'Terminal row has not been read')
        self._pending = None
        self.consumed += 1
        if self.consumed == self.block.row_count:
            # Exhaust the original reader, including its artifact digest check,
            # before reporting full block admission.
            try:
                extra = next(self._iterator)
            except StopIteration:
                self._finish()
            else:
                del extra
                raise DataflowError('CORRUPT_ARTIFACT', 'Terminal block exceeds its declared rows')

    def _finish(self):
        """Finish this block; every step that already happened is not redone.

        A repeated call after a failure continues from the step that failed:
        the reader is closed once, the borrow root is dropped once, and the
        receipt is sent again only if it never went out. A borrow that was
        taken is released by its own transport callback, never by this retry.
        """
        if not self.admitted:
            # The reader reference is dropped only after its close returned;
            # a failed close is retried on the same reader.
            close = getattr(self._iterator, 'close', None)
            if close is not None:
                close()
            self._iterator = None
            self.admitted = True
        borrowed = self._borrowed
        if borrowed is not None:
            borrowed.close()
            self._borrowed = None
        elif not self._borrow_taken:
            # Nothing was ever borrowed (durable artifact, or a peer block
            # discarded unread): there is no later view exit to wait for.
            self.released = True
        self.report()

    def close(self):
        # Legal cancellation accepts responsibility for discarding the unread
        # suffix, without claiming it was consumed or publicly delivered.
        self._pending = None
        self._finish()
