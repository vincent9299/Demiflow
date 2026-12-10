"""A chunk cursor owned by the existing FiniteInputDrain, never an executor."""
from dataclasses import asdict
import time

from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork, TransferBlock
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import (
    admit_workspace, decode_document, decode_frame, line_limit, metadata_bytes, read_chunk_bytes,
)
from demiflow.execution.contracts.transport import endpoint_from_document, transfer_document
from demiflow.execution.storage.segments import block_chunks, block_totals
from demiflow.execution.storage.streams import frame_stream


class ChunkInput:
    """Read only one authenticated work's current roots and real member cursor.

    Source lineage identifies the original source range. It never substitutes
    for the current upstream output count, and it does not authorize a peer.
    The existing transport owns admission and actual derived-view release.
    """
    def __init__(self, drain, work, *, restored_member=0, restored_position=0):
        runner, services = drain.runner, drain._services
        if (type(work) is not PartitionWork or work.chunk is None or work != services.work
                or runner._work_binding != (work, services.assignment_epoch)):
            raise DataflowError('FENCED', 'Chunk input differs from the original assigned work')
        physical = runner.e._physical
        policy = physical.chunk_policies.get(work.chunk.domain_id)
        stage = next((item for item in physical.stages if item.stage_id == work.stage_id), None)
        nodes = runner.e._node_specs
        edges = tuple(edge for edge in runner.e._graph.edges
                      if edge.consumer in nodes and edge.producer not in nodes)
        if (policy is None or stage is None or work.partition_id not in stage.partitions
                or tuple(stage.occurrences) != tuple(occ for occ in policy.occurrences if occ in stage.occurrences)
                or not set(stage.occurrences) <= set(policy.occurrences)
                or any(nodes[occ].kind == 'source' for occ in stage.occurrences) or len(edges) != 1):
            raise DataflowError('FENCED', 'Chunk input requires its independent sealed compute stage')
        edge, = edges
        spec = runner._exchange.get(edge.edge_id)
        if (spec is None or spec not in runner.e._input_specs or spec.chunk_domain_id != policy.domain_id
                or spec.mode != policy.handoff_mode or work.partition_id not in spec.consumer_partitions):
            raise DataflowError('FENCED', 'Chunk input differs from the original sealed boundary')
        if (type(restored_member) is not int or not 0 <= restored_member <= len(work.input_refs)
                or type(restored_position) is not int or not 0 <= restored_position < 2**63
                or restored_member == len(work.input_refs) and restored_position != 0
                or not work.input_refs or len(work.input_refs) > runner.bounds.max_pending_events):
            raise DataflowError('FENCED', 'Chunk member cursor exceeds its original input set')
        self.drain, self.work, self.policy, self.edge, self.spec = drain, work, policy, edge, spec
        self.origin = (restored_member, restored_position)
        self.member, self.position, self.eof = restored_member, restored_position, False
        self._stream = self._records = self._borrowed = self._release = None
        self._scanned = self._logical = self._encoded = 0
        self._index_bytes = 0
        self._verified = False
        members, total = [], 0
        from demiflow.execution.contracts.dataflow_codec import RECORDS_MEDIA
        from demiflow.execution.storage.segments import SEGMENTS_MEDIA
        for ref in work.input_refs:
            if type(ref) is TransferBlock:
                if ref.peer is None or policy.handoff_mode != 'memory_incremental':
                    raise DataflowError('FENCED', 'Chunk peer differs from its sealed handoff mode')
                rows, size = ref.row_count, ref.encoded_bytes
                body = max(size, ref.peer['bytes'], ref.peer['body_bytes'])
                member = dict(rows=rows, bytes=size, body_bytes=body, ref=transfer_document(ref, bounds=services.bounds))
            else:
                if type(ref) is not ArtifactRef or ref.media_type not in (RECORDS_MEDIA, SEGMENTS_MEDIA):
                    raise DataflowError('FENCED', 'Chunk input requires an original record forest')
                rows, size = block_totals(services.store, ref, runner.bounds, frame_call=drain._frame_call)
                if rows is None:
                    if size:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Nonempty chunk input lacks original indexed rows')
                    rows = 0
                body = size
                member = dict(rows=rows, bytes=size, body_bytes=body, ref=asdict(ref))
            total += body
            # max_output_rows bounds one invocation, not this complete root's
            # upstream expansion. C1 propagates full chunk rows within the
            # original pending bound before selecting this physical policy.
            if rows > runner.bounds.max_pending_events or total > policy.max_chunk_resident_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Chunk input exceeds its sealed complete-work bound')
            members.append(member)
        if restored_member < len(members) and restored_position > members[restored_member]['rows']:
            raise DataflowError('FENCED', 'Chunk row cursor exceeds actual upstream output')
        self.members = tuple(members)
        self._metadata_bytes = metadata_bytes(self.members) + 256
        if self._metadata_bytes > policy.max_chunk_metadata_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Chunk input metadata exceeds its original policy')
        drain._frame_call(admit_workspace, self._metadata_bytes, runner.bounds)

    @property
    def retained_bytes(self):
        """Actual reader/index/control holdings within the original workspace."""
        # PeerBuffers already owns the exact body charge, including all views.
        return self._metadata_bytes + self._index_bytes + self.buffered_bytes

    @property
    def buffered_bytes(self):
        return self._stream.buffered_bytes if self._stream is not None else 0

    def snapshot(self):
        """Return actual member/row progress; reliable roots are projected by 13."""
        return dict(member=self.member, position=self.position)

    def _retain_index(self, size):
        self._index_bytes = size

    def _open(self):
        drain, runner = self.drain, self.drain.runner
        ref, entry = self.work.input_refs[self.member], self.members[self.member]
        if type(ref) is ArtifactRef:
            size = read_chunk_bytes(runner.bounds)
            self._stream = frame_stream(block_chunks(drain._services.store, ref, runner.bounds,
                chunk_bytes=size, frame_call=drain._frame_call, on_retained=self._retain_index),
                runner.bounds, check_workspace=lambda growth: drain._frame_call(
                    admit_workspace, growth, runner.bounds, _frame_reader_growth=True))
            return True
        peer = endpoint_from_document(ref.peer['producer'])
        key = (self.work.work_id, drain._services.assignment_epoch, self.edge.edge_id, peer.identity)
        route = runner.e._transport_inputs.get(key)
        if route is None:
            return False  # Actual binding may follow work startup; never infer it.
        fields, endpoint, _ = route
        if (endpoint != peer or fields['producer_partition'] not in self.spec.producer_partitions
                or fields['receiver_work_id'] != self.work.work_id
                or fields['receiver_assignment_epoch'] != drain._services.assignment_epoch):
            raise DataflowError('FENCED', 'Chunk read lacks its actual original input route')
        from demiflow.execution.exchange.dataflow_transport import read_peer
        release = runner.e._transport.consumer(dict(delivery_id=ref.block_id,
            producer_partition=fields['producer_partition']),
            owner=(self.work.work_id, drain._services.assignment_epoch), rows=ref.row_count)
        borrowed = read_peer(ref.peer, bounds=runner.bounds, receiver=runner._peer.endpoint,
            transport=runner._peer, deadline_ms=runner.bounds.timeout_ms, on_released=release.release,
            requirement=self.spec.transport_requirement, frame_call=drain._frame_call)
        # Retain the original borrow before constructing its iterator. The
        # step loop verifies every decoded member under its own quantum;
        # opening a peer must not hide an unbounded validation pass.
        self._borrowed, self._release = borrowed, release
        self._records = runner._transfer_records(borrowed.body, borrowed.format)
        return True

    def _next(self):
        runner, entry = self.drain.runner, self.members[self.member]
        if self._records is not None:
            record = next(self._records, None)
            if record is not None:
                self._logical += record.encoded_bytes
        else:
            line = self._stream.readline(line_limit(runner.bounds))
            if not line:
                record = None
            else:
                self._encoded += len(line)
                raw, item = self.drain._frame_call(decode_frame, line, runner.bounds)
                del line
                record = self.drain._frame_call(decode_document, raw, record_id=item['record_id'],
                    sequence=item['sequence'], bounds=runner.bounds)
        if record is None:
            size = self._logical if self._records is not None else self._encoded
            if (self._scanned, size) != (entry['rows'], entry['bytes']):
                raise DataflowError('CORRUPT_ARTIFACT', 'Chunk input ended outside its actual output range')
            return None
        self._scanned += 1
        size = self._logical if self._records is not None else self._encoded
        if size > entry['bytes']:
            raise DataflowError('CORRUPT_ARTIFACT', 'Chunk input exceeds its actual declared output bytes')
        if self._scanned > entry['rows']:
            raise DataflowError('CORRUPT_ARTIFACT', 'Chunk input exceeds its actual declared output rows')
        return record

    def step(self, *, max_records, deadline_ms, _deadline=None):
        runner, services = self.drain.runner, self.drain._services
        deadline = time.monotonic() + deadline_ms / 1000 if _deadline is None else _deadline
        active = getattr(runner, '_active_input_handoff', None)
        if active is not None:
            if active.reader is not self:
                raise DataflowError('CAPACITY_PENDING', 'Another original input still owns its handoff')
            return runner._advance_input_handoff(max_records=max_records, deadline=deadline)
        processed = 0
        while not self.eof and processed < max_records and time.monotonic() < deadline:
            services.check_stop()
            if runner._cut is not None or runner._paused or not runner.input_ready(self.edge.consumer, self.edge.input_port):
                break
            if self.member == len(self.members):
                self.eof = True
                break
            if self._stream is None and self._records is None and not self._open():
                break
            runner._start_input_handoff(self, self.edge.consumer, self._step_row)
            count = runner._advance_input_handoff(max_records=max_records-processed, deadline=deadline)
            processed += count
            if runner._active_input_handoff is not None or not count:
                break
        return processed

    def _step_row(self, owner):
        runner = self.drain.runner
        window = runner._checkpoint_window
        # Validating the immutable root, skipping an already consumed prefix
        # and checking its actual EOF invoke no business callback. They must
        # remain possible when the last real row filled this work's window.
        # _next still verifies actual rows/bytes and rejects excess material.
        needs_admission = (self._verified and self._scanned >= self.position
                           and self._scanned < self.members[self.member]['rows'])
        reservation = owner.reservation = (runner._reserve_checkpoint_entry(
            (self.edge.consumer, self.edge.input_port)) if window is not None and needs_admission else None)
        if window is not None and needs_admission and reservation is None:
            return 0
        record = self._next()
        if not self._verified:
            # Verify the complete original peer count/bytes or store
            # digest before invoking business. Physical validation and
            # restored-prefix skips consume the same finite quantum.
            if record is None:
                if self._borrowed is None:
                    self.close()
                else:
                    self._records.close()
                    self._records = None
                    self._scanned = self._logical = self._encoded = 0
                    self._records = runner._transfer_records(self._borrowed.body, self._borrowed.format)
                    # The complete original body is now verified and
                    # retained by this reader. Admission is distinct
                    # from its later business consumption and from
                    # physical release of every derived native view.
                    self._release.admit(0)
                self._verified = True
            else:
                del record
            return 1
        if record is None:
            if self._release is not None:
                self._release.admit(self.position)
            self.close()
            self.member += 1
            self.position = 0
            self._verified = False
            return 1
        if self._scanned <= self.position:
            del record  # Real restored prefix, never re-run its callback.
            return 1
        from .checkpoint_window import growth_scope
        owner.retain(record)
        owner.empty = False
        with growth_scope(reservation):
            yield from runner._push_steps(self.edge.consumer, self.edge.input_port, record)
        del record
        self.position = self._scanned
        if self._release is not None:
            self._release.progress(self.position, admitted=True)
        return 1

    def close(self):
        """Drop only this reader's roots; derived users still own physical exit."""
        if self._records is not None:
            self._records.close()
        self._records = None
        if self._stream is not None:
            self._stream.close()
        self._stream = None
        if self._borrowed is not None:
            self._borrowed.close()
        self._borrowed = self._release = None
        self._scanned = self._logical = self._encoded = self._index_bytes = 0
