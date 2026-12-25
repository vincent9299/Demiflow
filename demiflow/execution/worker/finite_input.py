from demiflow.execution.exchange.dataflow_channels import finite_scope_members
"""Cooperative readers of original, authenticated finite input artifacts.

The handoff ACK means adoption of immutable references, not consumption. Legacy
cuts retain frame cursors with actor state; independent heads already retain the
exact represented input prefix, including pending calls in that actor's image.
Their reader reconstructs its position from those facts without another cursor.
"""
from demiflow.execution.contracts.dataflow import stage_resident_bytes

import json
from demiflow.execution.contracts.dataflow import ArtifactRef, Record, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.streams import _ChunkStream
from demiflow.execution.storage.segments import block_chunks, block_totals
from demiflow.execution.contracts.record_codec import _validate_record, _decode_record_document
from demiflow.execution.contracts.record_codec import decode_frame, decode_document, admit_document, document_limit, line_limit, read_chunk_bytes, decode_metadata, admit_workspace, metadata_bytes
from demiflow.execution.storage.streams import frame_stream, read_document
import sys
import time






from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields as _artifact_json
from demiflow.execution.contracts.recovery_contract import document


def _metadata_ceiling(states, entries):
    # Cursor integers can grow or stop aliasing the initial zero / total_rows.
    # Charge one independent maximum-sized integer per producer, even when
    # identity-based measurement currently counts a shared integer only once.
    integers = sum(sys.getsizeof(entry['total_rows'])
                   for members in entries.values() for entry in members)
    return metadata_bytes((states, entries)) + integers + sys.getsizeof((None, None)) + 2 * sys.getsizeof(2**63-1)


class FiniteInputDrain:
    def __init__(self, runner, *, services=None):
        self.runner = runner
        self._services = runner.services if services is None else services
        self._states = {}
        self._entries = {}
        self._active = None
        self._active_entry = None
        self._stream = None
        self._scanned = 0
        self._selected = 0
        self._index_bytes = 0
        self._metadata_bytes = 0
        self._chunk = None

    @property
    def buffered_bytes(self):
        if self._chunk is not None:
            return self._chunk.buffered_bytes
        return self._stream.buffered_bytes if self._stream is not None else 0

    @property
    def retained_bytes(self):
        if self._chunk is not None:
            return self._chunk.retained_bytes
        return self.buffered_bytes + self._index_bytes + self._metadata_bytes

    def adopt_chunk(self, work, *, restored_member=0, restored_position=0):
        """Register this work's actual roots without a whole finite seal/EOI.

        Adoption is an intent. Original transport admission and physical
        release occur only when the existing step reader acquires the body.
        """
        if self._states:
            raise DataflowError('FENCED', 'Chunk input cannot replace an original whole finite reader')
        if self._chunk is not None:
            if (self._chunk.work != work
                    or self._chunk.origin != (restored_member, restored_position)):
                raise DataflowError('FENCED', 'Chunk input changed after original adoption')
            return
        from .chunk_input import ChunkInput
        self._chunk = ChunkInput(self, work, restored_member=restored_member,
                                 restored_position=restored_position)

    @property
    def chunk_eof(self):
        """Only this actual work input ended, never its logical partition."""
        return self._chunk is not None and self._chunk.eof

    def chunk_snapshot(self):
        """Expose the original member/row cursor for the same chunk cut."""
        return None if self._chunk is None else self._chunk.snapshot()

    def _retain_index(self, size):
        self._index_bytes = size

    def _frame_call(self, function, *args, retained=0, **kwargs):
        # A restore candidate is not installed in runner._finite_input yet.
        # Its validated descriptions coexist with the original live owner.
        if getattr(self, '_restore_candidate', False):
            retained += self.retained_bytes
        return self.runner._frame_call(function, *args,
                                       _frame_retained=retained + kwargs.pop('_frame_retained', 0),
                                       _frame_check_stop=self._services.check_stop, **kwargs)

    def _edge(self, edge_id):
        runner = self.runner
        spec = runner._exchange.get(edge_id)
        edge = next((e for e in runner.e._graph.edges if e.edge_id == edge_id), None)
        if (spec is None or spec.mode != 'finite_sealed' or edge is None
                or edge.consumer not in runner.e._node_specs
                or runner.partition not in spec.consumer_partitions):
            raise DataflowError('FENCED', 'finite read frontier differs from assigned input')
        return edge, spec

    def adopt(self, edge_id, seal_ref, *, restored=None):
        if self._chunk is not None:
            raise DataflowError('FENCED', 'Whole finite input cannot replace an original chunk reader')
        runner = self.runner
        _, spec = self._edge(edge_id)
        from .whole_inputs import require_finite_input
        require_finite_input(self._services, spec, seal_ref)
        old = self._states.get(edge_id)
        if old is not None:
            if old['seal_ref'] != _artifact_json(seal_ref):
                raise DataflowError('FENCED', 'finite read input changed after adoption')
            return
        # Authenticate every producer, route and record before ACK or invoking
        # business code. Reuse the existing bounded finite-reference validator.
        entries = validate_finite_members(self._services, seal_ref, spec, target=runner.partition,
                                         frame_call=self._frame_call)
        self._services.check_stop()
        # Old frontiers have no partial read cursor: the old atomic consumer
        # either finished the entire producer or committed no consumption.
        positions = {entry['producer']: (entry['total_rows']
            if (edge_id, entry['producer']) in runner._finished_inputs else 0) for entry in entries}
        if restored is not None:
            if (type(restored) is not dict or set(restored) != set(positions)
                    or any(type(restored[e['producer']]) is not int
                           or not 0 <= restored[e['producer']] <= e['total_rows'] for e in entries)):
                raise DataflowError('FENCED', 'finite read cursor exceeds its original sealed input')
            positions = dict(restored)
            for entry in entries:
                if ((edge_id, entry['producer']) in runner._finished_inputs
                        and edge_id not in runner._closed_inputs
                        and positions[entry['producer']] != entry['total_rows']):
                    raise DataflowError('FENCED', 'completed finite input has an unfinished cursor')
        state = {'seal_ref': _artifact_json(seal_ref), 'positions': positions}
        states = {**self._states, edge_id: state}
        members = {**self._entries, edge_id: entries}
        ceiling = _metadata_ceiling(states, members)
        from demiflow.execution.contracts.record_codec import _json_shape
        size, workspace = _json_shape(states, runner.bounds.max_state_bytes)
        # The original grant must also hold the new conservative ceiling.
        # Both old map containers survive until replacement; their children
        # alias the candidate and are already included in its measured tree.
        growth = max(0, ceiling - self._metadata_bytes)
        growth += sys.getsizeof(self._states) + sys.getsizeof(self._entries)
        self._frame_call(admit_workspace,
            max(workspace + 2 * size + metadata_bytes(entries), growth), runner.bounds)
        document(states, runner.bounds.max_state_bytes)
        self._states, self._entries, self._metadata_bytes = states, members, ceiling

    def restore(self, value):
        if (self._chunk is not None or self._states or self._entries or self._stream is not None
                or self._active is not None or self._active_entry is not None):
            raise DataflowError('FENCED', 'Finite restore cannot replace a live input owner')
        from demiflow.execution.contracts.chunk_boundary import INPUT_SCHEMA
        if type(value) is dict and 'schema' in value:
            from demiflow.execution.contracts.dataflow import PartitionWork
            work = getattr(self._services, 'work', None)
            if (value.get('schema') != INPUT_SCHEMA or set(value) != {
                    'schema', 'work_id', 'input_refs', 'member_index', 'frame_position'}):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown original chunk input cursor')
            if (type(work) is not PartitionWork or work.chunk is None
                    or value['work_id'] != work.work_id
                    or any(type(ref) is not ArtifactRef for ref in work.input_refs)
                    or type(value['input_refs']) is not list
                    or len(value['input_refs']) != len(work.input_refs)):
                raise DataflowError('FENCED', 'Chunk restore differs from its reliable current-work roots')
            try:
                refs = tuple(ArtifactRef(**ref) for ref in value['input_refs'])
            except (TypeError, ValueError) as error:
                raise DataflowError('FENCED', 'Chunk cursor has an invalid reliable input reference') from error
            if refs != work.input_refs:
                raise DataflowError('FENCED', 'Chunk restore differs from its reliable current-work roots')
            if any(type(value[name]) is not int or not 0 <= value[name] < 2**63
                   for name in ('member_index', 'frame_position')):
                raise DataflowError('CORRUPT_ARTIFACT', 'Chunk cursor is not a nonnegative int63')
            document(value, self.runner.bounds.max_state_bytes)
            self.adopt_chunk(work, restored_member=value['member_index'],
                             restored_position=value['frame_position'])
            return
        if type(value) is not dict or len(value) > self.runner.bounds.max_edges:
            raise DataflowError('FENCED', 'invalid finite read frontier')
        candidate = FiniteInputDrain(self.runner, services=self._services)
        candidate._restore_candidate = True
        for edge_id, state in value.items():
            if (type(edge_id) is not str or type(state) is not dict
                    or set(state) != {'seal_ref', 'positions'}):
                raise DataflowError('FENCED', 'invalid finite read frontier entry')
            try:
                ref = ArtifactRef(**state['seal_ref'])
            except (TypeError, ValueError) as exc:
                raise DataflowError('FENCED', 'invalid finite read seal reference') from exc
            candidate.adopt(edge_id, ref, restored=state['positions'])
        self._states, self._entries, self._metadata_bytes = (candidate._states,
            candidate._entries, candidate._metadata_bytes)

    def snapshot(self):
        if self._chunk is not None:
            from demiflow.execution.contracts.chunk_boundary import INPUT_SCHEMA
            from demiflow.execution.contracts.dataflow import TransferBlock
            from demiflow.execution.contracts.transport import transfer_document
            chunk = self._chunk
            value = dict(schema=INPUT_SCHEMA, work_id=chunk.work.work_id,
                input_refs=[transfer_document(ref, bounds=self.runner.bounds)
                    if type(ref) is TransferBlock else _artifact_json(ref) for ref in chunk.work.input_refs],
                member_index=chunk.member, frame_position=chunk.position)
            if any(type(value[name]) is not int or not 0 <= value[name] < 2**63
                   for name in ('member_index', 'frame_position')):
                raise DataflowError('CORRUPT_ARTIFACT', 'Chunk cursor is not a nonnegative int63')
            # Live peers here are only immutable descriptions. The existing
            # SnapshotHandle retains actual bodies and its saver substitutes
            # reliable roots; restore never adopts a historical peer handle.
            document(value, self.runner.bounds.max_state_bytes)
            return value
        return {edge: {'seal_ref': dict(state['seal_ref']), 'positions': dict(state['positions'])}
                for edge, state in self._states.items()}

    def _borrowed_checkpoint_entries(self, spec, *, active_frontier=False):
        """Authenticate the original kernel-owned finite input and its progress.

        A reference handoff ends the transport input but does not process its
        rows. A replayable partial finish keeps the complete original manifest
        as a gap with zero consumed rows. Only actual semantic completion can
        advance that input boundary; neither case constructs another reader.
        A finish that satisfied demand ended is over as well: the kernel has
        absorbed its inputs and will never read them again.
        """
        runner = self.runner
        edge, actual = self._edge(spec.edge_id)
        kernel = runner.e._kernels.get((edge.consumer, runner.partition))
        if actual != spec or kernel is None or not kernel.accepts_finite_reference(edge.input_port):
            raise DataflowError('CAPACITY_PENDING', 'Borrowed finite input awaits its original business finish')
        port = kernel._ports[edge.input_port]
        cursor = kernel._finish_cursor
        # Satisfied demand can end the consumer in the middle of its replayable finish: every output is closed
        # and nothing more will be emitted. The kernel absorbed each of its inputs whole and will never read
        # them again, so they are complete although the cursor of the abandoned finish remains.
        stopped = (edge.consumer in runner._finished and cursor is not None
            and cursor.get('port') in kernel._ports and type(cursor.get('emitted')) is int
            and all(item.eoi for item in kernel._ports.values())
            and kernel.finish_replayable and kernel.checkpoint_ready
            and bool(runner._outgoing.get(edge.consumer))
            and all(item.edge_id in runner._closed_outputs for item in runner._outgoing[edge.consumer]))
        if edge.edge_id in runner._closed_inputs and not stopped:
            raise DataflowError('CAPACITY_PENDING', 'Borrowed finite input awaits its original business finish')
        complete = edge.consumer in runner._finished and (edge.edge_id in runner._finished_ports or stopped)
        if active_frontier and edge.consumer not in runner._finished:
            # A stop report can arrive before finish, on a sibling port's
            # cursor or just after it drains. The borrowed manifest stays at
            # frame zero until completion. The operator's absorbed rows and
            # output cursor remain untouched.
            if any((spec.edge_id, p) not in runner._finished_inputs for p in spec.producer_partitions):
                raise DataflowError('FENCED', 'Borrowed finite frontier lacks an original producer EOI')
            if not kernel.finish_replayable or not kernel.checkpoint_ready:
                raise DataflowError('CAPACITY_PENDING', 'Borrowed finite frontier needs a replayable owner')
            if cursor is not None and (cursor.get('port') not in kernel._ports
                    or type(cursor.get('emitted')) is not int or cursor['emitted'] < 0
                    or not all(item.eoi for item in kernel._ports.values())):
                raise DataflowError('FENCED', 'Borrowed finite frontier changed its finish cursor')
        else:
            partial = (edge.consumer not in runner._finished and edge.edge_id not in runner._finished_ports
                and cursor is not None and cursor.get('port') == edge.input_port
                and type(cursor.get('emitted')) is int and cursor['emitted'] > 0
                and kernel.finish_replayable and kernel.checkpoint_ready)
            if not complete and not partial:
                raise DataflowError('CAPACITY_PENDING', 'Borrowed finite input awaits its original business finish')
            if not port.eoi or complete and cursor is not None and not stopped:
                raise DataflowError('CAPACITY_PENDING', 'Borrowed finite input still has an original live owner')
        seal = runner.e._channels.seal_ref(spec.channel_id)
        if seal is None:
            raise DataflowError('CAPACITY_PENDING', 'Borrowed finite input lacks its original adopted seal')
        entries = validate_finite_members(self._services, seal, spec, target=runner.partition,
                                         frame_call=self._frame_call)
        held = tuple(item['input'] for item in port._borrowed if item['input']['edge_id'] == spec.edge_id)
        by_producer = {entry['producer']: entry for entry in entries}
        if (len(held) != len(entries) or len({entry['producer'] for entry in held}) != len(held)
                or any(by_producer.get(entry['producer']) != entry for entry in held)):
            raise DataflowError('FENCED', 'Finished finite boundary differs from the original borrowed port')
        return entries, complete

    def checkpoint_positions(self, spec):
        """One original reader/finished borrower projection for all boundaries."""
        from ..exchange.streams import exchange_stream_targets
        state = self._states.get(spec.edge_id)
        if state is not None:
            positions = state['positions']
        else:
            entries, complete = self._borrowed_checkpoint_entries(spec)
            positions = {entry['producer']: entry['total_rows'] if complete else 0 for entry in entries}
        return {producer: position for producer, position in positions.items()
                if self.runner.partition in exchange_stream_targets(spec, producer)}

    def checkpoint_inputs(self, *, active_frontier=False):
        """Read only this drain's adopted manifests and actual consumed cursors."""
        from demiflow.execution.exchange.finite_boundary import project_finite_input_boundary
        values = []
        # Ordinary drains retain consumed cursors. Reference-borrowing kernels
        # retain the same authenticated seal in their own spool; they never
        # install or advance a second drain merely to construct a snapshot.
        states = [(edge_id, entries, self._states[edge_id]['positions'])
                  for edge_id, entries in self._entries.items()]
        if self._chunk is None:
            for spec in self.runner.e._input_specs:
                if spec.mode == 'finite_sealed' and spec.edge_id not in self._states:
                    entries, complete = self._borrowed_checkpoint_entries(spec, active_frontier=active_frontier)
                    states.append((spec.edge_id, entries,
                                   {entry['producer']: entry['total_rows'] if complete else 0 for entry in entries}))
        from ..exchange.streams import exchange_stream_targets
        for edge_id, entries, positions in states:
            edge, spec = self._edge(edge_id)
            for entry in entries:
                # The seal authenticates every producer. Forward peers with
                # no route to this work are not consumed input streams.
                if self.runner.partition not in exchange_stream_targets(spec, entry['producer']):
                    continue
                stream, coverage, gap = project_finite_input_boundary(spec=spec,
                    producer_partition=entry['producer'], target_partition=self.runner.partition,
                    manifest_ref=entry['manifest_ref'], total_frames=entry['total_rows'],
                    position=positions[entry['producer']], bounds=self.runner.bounds)
                values.append((dict(occurrence_id=edge.consumer, input_port=edge.input_port),
                               stream, coverage, gap))
        return tuple(values)

    def validate_checkpoint_boundary(self, boundary):
        """Bind the confirmed finite proof to the restored original reader.

        Finite recovery uses this cursor/reader, never the incremental replay
        executor. Reject mismatching saved ranges before any business input.
        """
        expected = {document(stream): (port, coverage, gap)
                    for port, stream, coverage, gap in self.checkpoint_inputs()}
        inputs = {document(thaw_json(item['stream'])): item for item in boundary['inputs']
                  if item['coverage']['kind'] == 'finite'}
        gaps = {document(thaw_json(item['stream'])): item for item in boundary['gaps']
                if item['coverage']['kind'] == 'finite'}
        if (set(inputs) != set(expected)
                or any(item['coverage']['kind'] == 'finite' for item in boundary['pending_inputs'])):
            raise DataflowError('FENCED', 'Finite checkpoint differs from its original reader membership')
        wanted_gaps = set()
        for key, (port, coverage, gap) in expected.items():
            if inputs[key]['port'] != port or thaw_json(inputs[key]['coverage']) != coverage:
                raise DataflowError('FENCED', 'Finite checkpoint differs from its actual processed cursor')
            if gap is not None:
                wanted_gaps.add(key)
                value = gaps.get(key)
                if (value is None or thaw_json(value['coverage']) != gap['coverage']
                        or thaw_json(value['recovery']) != gap['recovery']):
                    raise DataflowError('FENCED', 'Finite checkpoint lost its original unread material')
        if set(gaps) != wanted_gaps:
            raise DataflowError('FENCED', 'Finite checkpoint has foreign or duplicate unread material')

    def _next_member(self):
        if self._active_entry is not None:
            edge_id, entry = self._active_entry
            edge, _ = self._edge(edge_id)
            if ((edge_id, entry['producer']) not in self.runner._finished_inputs
                    and self.runner.input_ready(edge.consumer, edge.input_port)):
                return self._active_entry
        for edge_id, entries in self._entries.items():
            edge, _ = self._edge(edge_id)
            if not self.runner.input_ready(edge.consumer, edge.input_port):
                continue
            for entry in entries:
                if (edge_id, entry['producer']) not in self.runner._finished_inputs:
                    return edge_id, entry
        return None

    def drain_closed(self, *, max_records, deadline):
        """Release adopted stopped inputs without reading or advancing cursors.

        A business pause does not retain an already authorized unused tail.
        The original handoff must exit first; its suspended frame still owns
        the reader. Only transport drain is reported, never processed EOF.
        """
        runner = self.runner
        if self._chunk is not None or getattr(runner, '_active_input_handoff', None) is not None:
            return 0
        processed = 0
        for edge_id, entries in self._entries.items():
            if edge_id not in runner._closed_inputs:
                continue
            for entry in entries:
                if processed >= max_records or time.monotonic() >= deadline:
                    return processed
                key = edge_id, entry['producer']
                if key in runner._finished_inputs or key in runner._drained_inputs:
                    continue
                if self._active is not None and self._active[0] == edge_id:
                    self.close()
                runner._input_drained(*key)
                processed += 1
        return processed

    def step(self, *, max_records, deadline_ms, _deadline=None):
        if (type(max_records) is not int or not 0 < max_records < 2**63
                or type(deadline_ms) is not int or not 0 < deadline_ms < 2**63):
            raise DataflowError('INVALID_CONTRACT', 'Finite input step requires positive bounded records and deadline')
        deadline = time.monotonic() + deadline_ms / 1000 if _deadline is None else _deadline
        runner = self.runner
        active = getattr(runner, '_active_input_handoff', None)
        if active is not None:
            if active.reader is not self and active.reader is not self._chunk:
                raise DataflowError('CAPACITY_PENDING', 'Another original input still owns its handoff')
            return runner._advance_input_handoff(max_records=max_records, deadline=deadline)
        if self._chunk is not None:
            return self._chunk.step(max_records=max_records, deadline_ms=deadline_ms, _deadline=deadline)
        processed = 0
        while processed < max_records and time.monotonic() < deadline:
            if runner._cut is not None or runner._paused and not runner._park_requested:
                break
            self._services.check_stop()
            current = self._next_member()
            if current is None:
                break
            edge_id, entry = current
            edge, _ = self._edge(edge_id)
            unit = (getattr(runner, '_operator_units', None) or {}).get(edge.consumer)
            if unit is not None and unit.kernel is not None and not unit.kernel.checkpoint_ready:
                # An ordinary callback cannot snapshot its running invocation.
                # Let the original kernel poll retire it before opening another
                # input continuation; otherwise that continuation hides poll
                # and repeatedly consumes output-only segment capacity.
                break
            key = (edge_id, entry['producer'])
            position = self._states[edge_id]['positions']
            if edge.consumer in runner._finished or edge_id in runner._closed_inputs:
                self.close()
                # Input satisfaction retires the unread tail; it does not
                # turn that tail into a processed finite frame prefix.
                runner._edge_eoi(*key)
                processed += 1
                continue
            if runner._park_mode and not runner._park_can_output(edge.consumer):
                runner._paused = True
                break
            if self._active != key:
                self.close()
                self._active = key
                self._active_entry = current
                self._stream = frame_stream(block_chunks(runner.services.store,
                    entry['manifest_ref'], runner.bounds,
                    chunk_bytes=read_chunk_bytes(runner.bounds, stage_resident_bytes(getattr(runner.services, 'assignment', None))),
                    frame_call=self._frame_call, on_retained=self._retain_index),
                    runner.bounds, resident_bytes=stage_resident_bytes(getattr(runner.services, 'assignment', None)),
                    check_workspace=lambda size: self._frame_call(admit_workspace, size,
                        runner.bounds, _frame_reader_growth=True))
            runner._start_input_handoff(self, edge.consumer,
                lambda owner: self._step_frame(owner, edge, entry, position))
            count = runner._advance_input_handoff(max_records=max_records-processed, deadline=deadline)
            processed += count
            if runner._active_input_handoff is not None or not count:
                break
            if runner._park_requested:
                pending = self._next_member()
                if pending is not None:
                    following, _ = self._edge(pending[0])
                    runner._park_finish_pending = runner._park_can_output(following.consumer)
        return processed

    def _step_frame(self, owner, edge, entry, position):
        runner = self.runner
        window = getattr(runner, '_checkpoint_window', None)
        reservation = owner.reservation = (runner._reserve_checkpoint_entry((edge.consumer, edge.input_port))
                       if window is not None else None)
        if window is not None and reservation is None:
            return 0
        # Reserve before reading/decoding the next possible business row.
        # Foreign frames and a restored prefix consume no business unit.
        line = self._stream.readline(line_limit(runner.bounds))
        if not line:
            if self._scanned != entry['total_rows']:
                raise DataflowError('CORRUPT_ARTIFACT', 'finite producer row count differs from seal')
            self.close()
            runner._edge_eoi(edge.edge_id, entry['producer'])
            return 1
        raw, item = self._frame_call(decode_frame, line, runner.bounds, finite=True)
        del line
        self._scanned += 1
        if self._scanned > entry['total_rows']:
            raise DataflowError('CORRUPT_ARTIFACT', 'finite producer exceeds sealed row count')
        advancing = self._scanned > position[entry['producer']]
        input_position = None
        represented = False
        if item['target'] == runner.partition:
            ordinal = self._selected
            self._selected += 1
            unit = (getattr(runner, '_operator_units', None) or {}).get(edge.consumer)
            if unit is not None:
                from ..contracts.operator_routes import input_stream
                stream = input_stream(runner.e._physical, edge, runner._exchange[edge.edge_id],
                    run_id=runner.e.assignment.run_id, action_id=runner.e.assignment.action_id,
                    partition=runner.partition, producer_partition=entry['producer'], bounds=runner.bounds)
                with unit.slot.lock:
                    through = unit.inputs.represented_prefix(stream, edge.input_port)
                if ordinal > through:
                    raise DataflowError('FENCED', 'Finite input skipped an unrepresented original row')
                represented = ordinal < through
                input_position = stream, ordinal
        record = None
        if advancing and item['target'] == runner.partition and not represented:
            record = self._frame_call(decode_document, raw,
                record_id=item['record_id'], sequence=item['sequence'], bounds=runner.bounds)
        del raw, item
        if record is not None:
            from demiflow.execution.worker.checkpoint_window import growth_scope
            self._services.check_stop()
            owner.retain(record)
            owner.empty = False
            with growth_scope(reservation):
                yield from runner._push_steps(edge.consumer, edge.input_port, record,
                    **({} if input_position is None else {'input_position': input_position}))
            del record
        if advancing:
            position[entry['producer']] = self._scanned
        if self._scanned == entry['total_rows']:
            if self._stream.readline(line_limit(runner.bounds)):
                raise DataflowError('CORRUPT_ARTIFACT', 'finite producer exceeds sealed row count')
            self.close()
            runner._edge_eoi(edge.edge_id, entry['producer'])
        return 1

    def close(self):
        if self._chunk is not None:
            self._chunk.close()
        if self._stream is not None:
            self._stream.close()
        self._stream = self._active = None
        self._active_entry = None
        self._scanned = 0
        self._selected = 0
        self._index_bytes = 0


_FIELDS = {'schema', 'seal_ref', 'manifest_ref', 'edge_id', 'producer', 'target',
           'rows', 'bytes', 'total_rows', 'total_bytes'}
_SCHEMA = 'demiflow.borrowed-finite-input.v1'
_FIELD_ORDER = tuple(sorted(_FIELDS))


class _ValidatedFiniteEntry(dict):
    """Process-local evidence of a complete original finite member scan.

    The serialized mapping is unchanged. The capability is deliberately lost
    by snapshot/restore, and is bound to this store, assignment, bounds and the
    complete immutable entry (whose digest binds every schema/payload frame).
    """
    __slots__ = ('_proof',)

    def __init__(self, entry, services, spec):
        super().__init__(entry)
        # Bound to the sealed decoding bounds: a measured kernel view of the same
        # assignment narrows only its resident grant, not what the scan proved.
        self._proof = (services.store, services.assignment, _sealed_bounds(services), spec,
                       getattr(getattr(services, 'work', None), 'work_id', None),
                       getattr(services, 'assignment_epoch', None),
                       tuple(entry[key] for key in _FIELD_ORDER))

    def permits(self, services, entry, spec):
        store, assignment, bounds, original_spec, work_id, epoch, original_entry = self._proof
        return (set(self) == _FIELDS and services.store is store
                and services.assignment is assignment and _sealed_bounds(services) == bounds
                and getattr(getattr(services, 'work', None), 'work_id', None) == work_id
                and getattr(services, 'assignment_epoch', None) == epoch
                and spec == original_spec and tuple(self[key] for key in _FIELD_ORDER) == original_entry
                and tuple(entry[key] for key in _FIELD_ORDER) == original_entry)


def _sealed_bounds(services):
    return getattr(services, 'sealed_bounds', services.bounds)


def _validated_entry(services, entry, proof=None):
    spec = validate_borrowed_entry(services, entry)
    proof = entry if proof is None else proof
    if type(proof) is not _ValidatedFiniteEntry or not proof.permits(services, entry, spec):
        raise DataflowError('FENCED', 'finite projection lacks this attempt full-scan proof')
    return spec


def _fail(message):
    raise DataflowError('CORRUPT_ARTIFACT', message)


def _records(services, ref, spec, *, target, producer_partition, total_rows, total_bytes, project=None, frame_call=None):
    """Yield selected rows only; still validate every producer frame and route."""
    if any(type(value) is not int or not 0 <= value < 2**63 for value in (total_rows, total_bytes)):
        _fail('finite producer counts exceed their bounded integer contract')
    declared, size = block_totals(services.store, ref, services.bounds, frame_call=frame_call)
    if size > spec.storage_bytes or size > services.bounds.max_spill_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'finite input exceeds original storage bound')
    if size != total_bytes or declared is not None and declared != total_rows:
        _fail('finite producer index counts differ from seal')
    index_bytes = [0]
    broadcast = None
    stream = None
    def call(function, *args, _frame_retained=0, **kwargs):
        held = len(broadcast[2]) if broadcast is not None else 0
        retained = _frame_retained + index_bytes[0] + held
        if frame_call is not None:
            return frame_call(function, *args, _frame_retained=retained, **kwargs)
        return function(*args, resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)), retained=retained, **kwargs)
    def index_call(function, *args, _frame_retained=0, **kwargs):
        return call(function, *args, _frame_retained=(
            _frame_retained + (stream.buffered_bytes if stream is not None else 0)), **kwargs)
    stream = frame_stream(block_chunks(services.store, ref, services.bounds,
        chunk_bytes=read_chunk_bytes(services.bounds, stage_resident_bytes(getattr(services, 'assignment', None))),
        frame_call=index_call if frame_call is not None else None,
        on_retained=(lambda size: index_bytes.__setitem__(0, size)) if frame_call is not None else None),
        services.bounds, resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)),
        check_workspace=(lambda size: call(admit_workspace, size, services.bounds))
                        if frame_call is not None else None)
    consumers = spec.consumer_partitions
    count = byte_count = 0
    try:
        while True:
            services.check_stop()
            line = stream.readline(line_limit(services.bounds))
            if not line:
                break
            if count == 2**63 - 1 or len(line) > 2**63 - 1 - byte_count:
                _fail('finite producer row or byte counter exceeds its bounded range')
            byte_count += len(line)
            if spec.routing == 'broadcast' and count % len(consumers) == 0:
                broadcast = None
            retained = stream.buffered_bytes
            raw, item = call(decode_frame, line, services.bounds, finite=True, _frame_retained=retained)
            del line
            if type(item['target']) is not str or item['target'] not in consumers:
                _fail('finite record frame or target differs from channel')
            call(admit_document, raw, services.bounds, _frame_retained=retained)
            if project is None:
                record = _decode_record_document(raw, record_id=item['record_id'], sequence=item['sequence'],
                    max_bytes=document_limit(services.bounds), payload_max_bytes=services.bounds.max_row_bytes,
                    metadata_max_bytes=services.bounds.max_control_bytes)
            else:
                record = project(raw, record_id=item['record_id'], sequence=item['sequence'],
                    max_bytes=document_limit(services.bounds), payload_max_bytes=services.bounds.max_row_bytes)
            if isinstance(record, Record):
                _validate_record(record)
            if record.encoded_bytes > services.bounds.max_row_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'finite payload exceeds max_row_bytes')
            if record.payload_ref is not None:
                # Authenticate an existing external row too, without retaining
                # another payload copy or taking over its original ownership.
                chunk_bytes = read_chunk_bytes(services.bounds, stage_resident_bytes(getattr(services, 'assignment', None)))
                # Authenticate external bytes in small pieces; grant their
                # read buffers before advancing the original store iterator.
                from demiflow.execution.contracts.record_codec import raw_workspace
                if frame_call is not None:
                    call(admit_workspace, raw_workspace(raw) + 2 * chunk_bytes,
                         services.bounds, _frame_retained=retained)
                options = {'chunk_bytes': chunk_bytes} if frame_call is not None else {}
                for _ in services.store.read(record.payload_ref, max_bytes=services.bounds.max_row_bytes,
                                              **options):
                    services.check_stop()
            # Validate every mode through the original routing owner. The
            # broadcast stream stores one frame per target for each input.
            from demiflow.execution.exchange.dataflow_channels import _route_targets
            routes = _route_targets(record, spec=spec,
                ordinal=count // len(consumers) if spec.routing == 'broadcast' else count,
                window=spec.storage_bytes, producer_partition=producer_partition)
            if spec.routing == 'broadcast':
                index = count % len(consumers)
                current = (item['record_id'], item['sequence'], raw)
                if index == 0:
                    broadcast = current
                elif current != broadcast:
                    _fail('finite broadcast does not contain identical records for each reader')
                if len(routes) != len(consumers):
                    _fail('finite broadcast differs from its original readers')
                expected = routes[index]
            else:
                if len(routes) != 1:
                    _fail('finite route has multiple unexpected readers')
                expected = routes[0]
            if item['target'] != expected:
                _fail('finite record target does not match original routing')
            count += 1
            if count > total_rows or byte_count > total_bytes:
                _fail('finite producer exceeds sealed row or byte counts')
            # Routing has consumed this frame. A suspended downstream join
            # need not retain its wide encoded copy as well as the Record.
            # Broadcast's independent comparison tuple keeps its own raw ref.
            del raw
            if item['target'] == target:
                yield record
            del record, item
        if (count != total_rows or byte_count != total_bytes
                or spec.routing == 'broadcast' and count % len(consumers)):
            _fail('finite producer row/byte count differs from seal')
    finally:
        stream.close()


def validate_finite_members(services, seal_ref, spec, *, target, frame_call=None):
    """Return bounded descriptors after every declared member was fully read."""
    entries = []
    members = finite_scope_members(seal_ref, spec, target=target, store=services.store,
                                   bounds=services.bounds, frame_call=frame_call)
    held_metadata = metadata_bytes((members, entries)) if frame_call is not None else 0
    def call(function, *args, _frame_retained=0, **kwargs):
        return frame_call(function, *args, _frame_retained=(
            _frame_retained + held_metadata), **kwargs)
    scoped_call = call if frame_call is not None else None
    if len(members) > services.bounds.max_partitions:
        raise DataflowError('BUDGET_EXCEEDED', 'finite producer membership exceeds max_partitions')
    for member in members:
        if type(member['last_sequence']) is not int or not -1 <= member['last_sequence'] < 2**63 - 1:
            _fail('finite producer frontier exceeds its bounded range')
        ref = ArtifactRef(**member['manifest_ref'])
        total_rows = member['last_sequence'] + 1
        _, total_bytes = block_totals(services.store, ref, services.bounds, frame_call=scoped_call)
        rows = size = 0
        for record in _records(services, ref, spec, target=target, producer_partition=member['partition_id'],
                               total_rows=total_rows, total_bytes=total_bytes, frame_call=scoped_call):
            if rows == 2**63 - 1 or record.encoded_bytes > 2**63 - 1 - size:
                _fail('finite input totals exceed their bounded range')
            rows += 1
            size += record.encoded_bytes
            del record  # Do not retain the previous decoded row into next().
        entry = {'schema':_SCHEMA, 'seal_ref':seal_ref, 'manifest_ref':ref,
            'edge_id':spec.edge_id,'producer':member['partition_id'],'target':target,
            'rows':rows,'bytes':size,'total_rows':total_rows,'total_bytes':total_bytes}
        entries.append(entry)
        if frame_call is not None:
            held_metadata = metadata_bytes((members, entries))
    # The original kernel image budget also bounds the proposed metadata.
    from demiflow.execution.contracts import state_codec
    if scoped_call is not None:
        # This closed metadata tree adds list/dict/value tags, one pair list
        # per field, and JSON text+bytes. Six times retained metadata plus 4KiB
        # per entry bounds those wrappers before state_codec creates them.
        scoped_call(admit_workspace, 6 * metadata_bytes(entries) + 4096 * len(entries), services.bounds)
    raw = state_codec.dumps(entries, max_bytes=services.bounds.max_state_bytes)
    # Proof/binding metadata is resident too. If it cannot coexist inside the
    # original state window, retain the original fully decoded Record path.
    if 3 * len(raw) <= services.bounds.max_state_bytes:
        return tuple(_ValidatedFiniteEntry(entry, services, spec) for entry in entries)
    return tuple(entries)


def validate_borrowed_entry(services, entry):
    if (type(entry) not in (dict, _ValidatedFiniteEntry) or set(entry) != _FIELDS or entry['schema'] != _SCHEMA
            or not isinstance(entry['seal_ref'], ArtifactRef)
            or not isinstance(entry['manifest_ref'], ArtifactRef)
            or any(type(entry[k]) is not str for k in ('edge_id','producer','target'))
            or any(type(entry[k]) is not int or not 0 <= entry[k] < 2**63
                   for k in ('rows','bytes','total_rows','total_bytes'))
            or entry['rows'] > entry['total_rows']):
        _fail('invalid borrowed finite input descriptor')
    spec = next((x for x in services.assignment.inputs if x.edge_id == entry['edge_id']), None)
    work = getattr(services, 'work', None)
    if (spec is None or spec.mode != 'finite_sealed'
            or entry['producer'] not in spec.producer_partitions
            or work is None or entry['target'] != work.partition_id
            or entry['target'] not in spec.consumer_partitions):
        raise DataflowError('FENCED', 'borrowed finite input differs from assignment')
    from .whole_inputs import require_finite_input
    require_finite_input(services, spec, entry['seal_ref'])
    if entry['total_bytes'] > min(spec.storage_bytes, services.bounds.max_spill_bytes):
        _fail('borrowed finite byte counts exceed original input bound')
    return spec


def borrowed_records(services, entry, *, frame_call=None):
    yield from _borrowed_records(services, entry, frame_call=frame_call)


def borrowed_join_records(services, entry, proof, *, fields, row_window):
    """Project keys from original bytes after this attempt fully checked scope.

    All original digests, routes and row/byte totals are rechecked on this read.
    A join drains both streams before producing any output; a damaged late
    member can therefore never publish a partially authenticated result.
    """
    spec = _validated_entry(services, entry, proof)
    if len(set(fields)) != len(fields):
        yield from _borrowed_records(services, entry)
        return
    from demiflow.execution.kernels.join_spool import project_join_document
    selected = tuple(dict.fromkeys((*fields, *spec.keys)))
    def project(raw, **kwargs):
        return project_join_document(raw, fields=selected, row_window=row_window, **kwargs)
    yield from _borrowed_records(services, entry, project=project)


def _borrowed_records(services, entry, *, project=None, frame_call=None):
    spec = validate_borrowed_entry(services, entry)
    held = metadata_bytes(entry) if frame_call is not None else 0
    def call(function, *args, _frame_retained=0, **kwargs):
        return frame_call(function, *args, _frame_retained=held + _frame_retained, **kwargs)
    scoped_call = call if frame_call is not None else None
    members = finite_scope_members(entry['seal_ref'], spec, target=entry['target'],
                                   store=services.store, bounds=services.bounds, frame_call=scoped_call)
    if frame_call is not None:
        held = metadata_bytes((entry, members))
    member = next(m for m in members if m['partition_id'] == entry['producer'])
    if (ArtifactRef(**member['manifest_ref']) != entry['manifest_ref']
            or member['last_sequence'] + 1 != entry['total_rows']):
        _fail('borrowed input no longer matches its original producer seal')
    count = size = 0
    for record in _records(services, entry['manifest_ref'], spec, target=entry['target'], producer_partition=entry['producer'],
                           total_rows=entry['total_rows'], total_bytes=entry['total_bytes'],
                           project=project, frame_call=scoped_call):
        count += 1
        size += record.encoded_bytes
        yield record
    if (count, size) != (entry['rows'], entry['bytes']):
        _fail('borrowed selected rows differ from validated input')
