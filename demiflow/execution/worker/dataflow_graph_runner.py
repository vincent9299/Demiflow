"""Business-thread execution of the assigned portion of a sealed graph.

Both hosts use this runner. Only edges in the physical plan may cross workers;
internal edges run once and preserve their declared input ports. The driver sees
bounded byte locators and progress/cut metadata, never calls an operator.
"""
from __future__ import annotations
from demiflow.execution.contracts.dataflow import stage_resident_bytes

import json
import tempfile
import threading
from contextvars import copy_context
import time
from collections import deque
from collections.abc import Mapping
from itertools import islice
from dataclasses import asdict

from demiflow.execution.contracts.dataflow import ArtifactRef, TransferBlock, WorkerStep
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_execution import business_wait_mode
from demiflow.execution.contracts.record_codec import _encode_record_document, _decode_record_document
from demiflow.execution.exchange.dataflow_channels import reserve_credit, _route_record_document
from demiflow.execution.exchange.dataflow_transport import read_peer, read_peer_many, MAX_PEER_BATCH, peer_batch_limit
from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields as _artifact_json, sink_non_mapping_values as _manifest_non_mapping_values, RECORDS_MEDIA, MANIFEST_MEDIA
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.contracts.record_codec import encode_document, decode_document, document_limit, frame_parts, decode_frame, line_limit, read_chunk_bytes
from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
from demiflow.execution.contracts.transport import TERMINAL_ROUTE_EPOCH
from demiflow.execution.storage.streams import frame_stream, read_document


def _capture_sink_manifests(frozen_outputs, *, services, final, retained_metadata, save_owner,
                            terminal_base=None):
    """Persist one fixed output prefix through the original admitted owner.

    The owner supplies accounting and cleanup only; all output identity, roots,
    format and prepared references come from the immutable input.
    """
    from .snapshot import FrozenTerminalOutputs
    from .chunk_snapshot import save_owners
    from demiflow.execution.storage.block_capture import restore_record_blocks
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.outputs.manifests import (
        build_work_manifest, validate_work_manifest, chunk_coordinates, MANIFEST_MEDIA, WORK_SCHEMA)
    from demiflow.execution.contracts.record_codec import admit_workspace, decode_metadata, json_copy_workspace, metadata_bytes
    if type(frozen_outputs) is not FrozenTerminalOutputs or type(final) is not bool:
        raise DataflowError('INVALID_CONTRACT', 'Sink saving requires its fixed original output capture')
    frozen, assignment, bounds = frozen_outputs, services.assignment, services.bounds
    if (frozen.action_id, frozen.plan_id, frozen.plan_revision) != (
            assignment.action_id, assignment.plan_id, assignment.plan_revision):
        raise DataflowError('FENCED', 'Frozen output differs from its original sealed plan')
    if frozen.work != services.work:
        raise DataflowError('FENCED', 'Frozen output changed its original service work')
    if frozen.terminal_spec is None:
        if frozen.prepared_sinks:
            raise DataflowError('FENCED', 'Prepared output has no original terminal')
        return {}
    spec, capture = frozen.terminal_spec, frozen.blocks
    sink = spec.configuration.get('sink_id', spec.kind)
    if set(frozen.prepared_sinks) - {sink}:
        raise DataflowError('FENCED', 'Prepared output changed its original terminal membership')
    frame_call = save_owner.frame_call
    frame_call(admit_workspace, 2 * frozen.retained_bytes, bounds)
    with save_owners(save_owner) as owner:
        # Even prepared material is authenticated against this exact frozen
        # work and prefix; a receipt/ref alone cannot stand in for its state.
        ref = frozen.prepared_sinks.get(sink)
        prepared_manifest, prepared_bytes = None, 0
        if ref is not None:
            raw = frame_call(read_document, ref, services.store, bounds, _maximum=bounds.max_control_bytes)
            manifest = frame_call(decode_metadata, raw, bounds)
            del raw
            frame_call(admit_workspace, 2 * json_copy_workspace(manifest), bounds)
            validate_work_manifest(manifest, action_id=frozen.action_id, sink_id=sink,
                                   expected_work=frozen.work, bounds=bounds)
            prepared_manifest, prepared_bytes = manifest, metadata_bytes(manifest)
        # Completion/channel metadata is retained by the saver, outside the
        # terminal forest's own subwindow. Charge it to that same physical
        # frame alongside each call, without assigning it a second forest fee.
        borrowed_metadata = metadata_bytes(retained_metadata)
        manifest_holds = []
        def captured_call(function, *args, retained=0, _frame_retained=0, **kwargs):
            return frame_call(function, *args, retained=retained + prepared_bytes + borrowed_metadata + metadata_bytes(manifest_holds),
                              _frame_retained=_frame_retained, **kwargs)
        from contextlib import contextmanager
        @contextmanager
        def hold_manifest(value):
            captured_call(admit_workspace, metadata_bytes(value), bounds)
            manifest_holds.append(value)
            try:
                yield
            finally:
                manifest_holds.pop()
        blocks = owner.own(2, restore_record_blocks(capture, services=services,
                              frame_call=captured_call, blocks_type=TerminalBlocks))
        if terminal_base is not None and not frozen.prepared_sinks and terminal_base.matches(capture):
            # The prior confirmed head retains this exact material until this
            # candidate is adopted. The Saver never consults the live runner.
            from ..storage.block_capture import restore_saved_tail
            try:
                raw = captured_call(read_document, terminal_base.reference, services.store, bounds,
                                    _maximum=bounds.max_control_bytes)
                base_manifest = captured_call(decode_metadata, raw, bounds)
                del raw
                with hold_manifest(base_manifest):
                    captured_call(admit_workspace, 2 * json_copy_workspace(base_manifest), bounds)
                    validate_work_manifest(base_manifest, action_id=frozen.action_id, sink_id=sink,
                                           expected_work=frozen.work, bounds=bounds)
                    if (base_manifest['rows'], base_manifest['bytes']) != (terminal_base.rows, terminal_base.size):
                        raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed terminal base changed its original extent')
                    restore_saved_tail(blocks, capture, base_manifest,
                        prefix_rows=terminal_base.tail_rows, prefix_bytes=terminal_base.tail_bytes)
                del base_manifest
            except DataflowError as error:
                if error.code != 'BUDGET_EXCEEDED':
                    raise
                # No new material has been written. Keep the sealed plan's
                # original full-prefix path when incremental metadata cannot
                # fit. Close the real borrowed roots before replacing them.
                raw = base_manifest = None
                from .snapshot import _clear_error_stacks
                _clear_error_stacks(error)
                owner.close_one(2)
                blocks = owner.own(2, restore_record_blocks(capture, services=services,
                                      frame_call=captured_call, blocks_type=TerminalBlocks))
        partitions = blocks.manifest_partitions()
        with hold_manifest(partitions):
            captured_call(admit_workspace, 2048 + (0 if capture.columns is None else 64 + 16 * len(capture.columns)), bounds)
            columns = None if capture.columns is None else list(capture.columns)
            with hold_manifest(columns):
                # The closed v4 builder validates and encodes the whole
                # metadata document. Measure its passive projection first;
                # copied partition dictionaries and absent block tags are
                # part of that same temporary peak, not another grant.
                projection = dict(schema=WORK_SCHEMA, action_id=frozen.action_id, sink_id=sink,
                    work_id=frozen.work.work_id, stage_id=frozen.work.stage_id,
                    partition_id=frozen.work.partition_id, chunk=chunk_coordinates(frozen.work.chunk),
                    rows=blocks.rows, bytes=blocks.bytes, columns=columns,
                    schema_ref=None if frozen.schema_ref is None else _artifact_json(frozen.schema_ref),
                    non_mapping_values=frozen.non_mapping_values, partitions=partitions)
                with hold_manifest(projection):
                    captured_call(admit_workspace, json_copy_workspace(projection) + 256 * len(partitions), bounds)
                    manifest = build_work_manifest(action_id=frozen.action_id, sink_id=sink, work=frozen.work,
                        partitions=partitions, columns=columns, schema_ref=frozen.schema_ref,
                        non_mapping_values=frozen.non_mapping_values, bounds=bounds)
                del projection
            # A frozen native body carries its complete IPC upper bound.
            # Saving that same body records the actual encoded byte extent;
            # padding in the bound is not part of the stored output. Every
            # row and every already encoded leaf remains exact.
            if ((manifest['rows'], manifest['bytes']) != (blocks.rows, blocks.bytes)
                    or blocks.rows != capture.rows
                    or (blocks.bytes > capture.size if capture.native else blocks.bytes != capture.size)):
                raise DataflowError('CORRUPT_ARTIFACT', 'Captured terminal totals differ from original leaves')
            captured_call(admit_workspace, metadata_bytes(manifest), bounds)
        del partitions
        with hold_manifest(manifest):
            if prepared_manifest is not None:
                if prepared_manifest != manifest:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Prepared output differs from its frozen roots or prefix')
                return {sink: ref}
            size, chunks = blocks.manifest_chunks(manifest)
            owner.own(0, chunks)
            return {sink: services.store.put(chunks, max_bytes=size, media_type=MANIFEST_MEDIA)}


from .suspended_records import SuspendedRecords, SuspendedNative


class _DeliveryContinuation(SuspendedRecords):
    """The original input iterator and its real roots across bounded steps."""
    def __init__(self, runner, command, *, prefetched=None, reservations=None):
        self._init_record_roots(runner)
        self.runner, self.command = runner, command
        self.binding = runner._work_binding
        self.reservations = reservations
        self.context = copy_context()
        self.records = self.borrowed = self.raw = self.record = None
        self.after_close = None
        self.decoder_bytes = 0
        self.done = self.closed = False
        self.iterator = runner._receive_delivery_owned(command, prefetched=prefetched,
            reservations=reservations, owner=self)

    @property
    def retained_bytes(self):
        return (0 if self.closed else 4096 + self.decoder_bytes + self.held_record_bytes
                + (0 if self.raw is None else len(self.raw)))

    def close_roots(self):
        failures = []
        for name in ('records', 'borrowed'):
            root = getattr(self, name)
            if root is not None:
                try:
                    root.close()
                except BaseException as error:
                    failures.append(error)
                else:
                    setattr(self, name, None)
        if self.records is None:
            self.raw = self.record = None
            self.decoder_bytes = 0
        if len(failures) == 1:
            raise failures[0]
        if failures:
            raise BaseExceptionGroup('Original delivery roots have not all closed', failures)
        if self.after_close is not None:
            self.after_close()
            self.after_close = None

    def close(self):
        if self.closed:
            return
        primary = None
        try:
            self.context.run(self.iterator.close)
        except BaseException as error:
            primary = error
        try:
            self.close_roots()
        except BaseException as cleanup:
            if primary is None:
                primary = cleanup
            else:
                primary.add_note(f'Original delivery cleanup remains pending: {cleanup!r}')
        if primary is not None:
            raise primary
        if getattr(self.runner, '_active_graph', None) is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original graph still owns this delivery reservation')
        if self.reservations is not None:
            for value in self.reservations:
                value.release()
        self.reservations = self.iterator = self.context = self.runner = self.command = None
        self.closed = True


class _GraphFrame(SuspendedRecords):
    """The original synchronous call's input and result roots until exit."""
    def __init__(self, runner, occurrence, record, kernel=None):
        self._init_record_roots(runner)
        self.occurrence, self.record, self.kernel = occurrence, record, kernel
        self.inputs = None if kernel is None else kernel._batch
        self.raw = self.results = self.output = None
        self.finish_requested = self.inputs_requested = False

    def close(self):
        failures = []
        for name in ('results', 'raw'):
            value = getattr(self, name)
            if value is not None:
                try:
                    close = getattr(value, 'close', None)
                    if close is not None:
                        close()
                except BaseException as error:
                    failures.append(error)
                else:
                    setattr(self, name, None)
        if len(failures) == 1:
            raise failures[0]
        if failures:
            raise BaseExceptionGroup('Original graph frame still owns results', failures)
        self.record = self.output = self.inputs = self.kernel = None


class _GraphContinuation(SuspendedRecords):
    """A suspended original DAG call stack, with no additional input queue."""
    def __init__(self, runner, record):
        self._init_record_roots(runner)
        self.runner, self.context = runner, copy_context()
        self.record = record
        self.frames = []
        self.iterator = None
        self.closed = False

    def retain(self, occurrence, record, kernel=None):
        from demiflow.execution.contracts.record_codec import admit_workspace
        self.runner._frame_call(admit_workspace, 4096, self.runner.bounds)
        frame = _GraphFrame(self.runner, occurrence, record, kernel)
        self.frames.append(frame)
        return frame

    def retained_bytes(self, codec_args=()):
        if self.closed:
            return 0
        # Each original frame retains native parents until its real iterator
        # exits. Parent/layout aliases are unified by the physical index.
        return (4096 * (1 + len(self.frames)) + self.held_record_bytes
                + sum(frame.held_record_bytes for frame in self.frames))

    def close(self):
        if self.closed:
            return
        failures = []
        if self.iterator is not None:
            try:
                self.context.run(self.iterator.close)
            except BaseException as error:
                failures.append(error)
            else:
                self.iterator = None
        # A generator's failed finally may unwind its Python frame. Keep the
        # actual result objects in this same call stack until close succeeds.
        for frame in tuple(reversed(self.frames)):
            try:
                self.context.run(frame.close)
            except BaseException as error:
                failures.append(error)
            else:
                self.frames.remove(frame)
        if len(failures) == 1:
            raise failures[0]
        if failures:
            raise BaseExceptionGroup('Original graph call stack has not exited', failures)
        self.context = self.runner = self.record = None
        self.closed = True


class _OperatorGraphContinuation(_GraphContinuation):
    """Advance original kernel iterators with bounded local edge handoffs.

    A producer reaches its own next safe point before a queued slow consumer
    starts. Expansion backpressures through the same bounded graph; no extra
    business thread, kernel instance or serialized Record is introduced.
    """
    def __init__(self, runner, record, *, rows_per_edge):
        from demiflow.execution.contracts.record_codec import admit_workspace
        edge_count = sum(edge.consumer in runner.e._node_specs
                         for edges in runner._outgoing.values() for edge in edges)
        if (type(rows_per_edge) is not int or rows_per_edge < 1
                or edge_count * rows_per_edge > runner.bounds.max_pending_events):
            raise DataflowError('BUDGET_EXCEEDED', 'Fused handoff exceeds its original finite slots')
        self._handoff_bytes = 512 * (1 + len(runner._outgoing) + edge_count)
        runner._frame_call(admit_workspace, 4096 + self._handoff_bytes, runner.bounds)
        super().__init__(runner, record)
        from demiflow.execution.exchange.operator_handoff import LocalOperatorHandoff
        self.edges = {occ: tuple(edge.edge_id for edge in edges if edge.consumer in runner.e._node_specs)
                      for occ, edges in runner._outgoing.items()}
        self.handoff = LocalOperatorHandoff(tuple(edge for edges in self.edges.values() for edge in edges),
                                            bounds=runner.bounds, rows_per_edge=rows_per_edge)
        self.tasks, self.executing, self.deferred_eoi = [], set(), []

    def enqueue(self, edge, record, *, input_position=None):
        from demiflow.execution.contracts.record_codec import admit_workspace
        self.runner._frame_call(admit_workspace, 4096 + 512, self.runner.bounds)
        frame = self.retain(edge.consumer, record, self.runner.e._kernels.get((edge.consumer, self.runner.partition)))
        try:
            self.handoff.offer(edge.edge_id, frame)
        except BaseException:
            frame.close()
            self.frames.remove(frame)
            raise
        iterator = self.runner._push_node_steps(edge.consumer, edge.input_port, record, self, frame=frame,
                                                input_position=input_position)
        self.tasks.append([edge.consumer, iterator, edge.edge_id, frame, False])

    def begin(self, initial, occurrence):
        """Own the initial iterator before any of its business code can run."""
        task = [occurrence, initial, None, None, True]
        self.tasks.insert(0, task)
        self.executing.add(occurrence)
        return self.steps()

    def steps(self):
        """Give each original iterator bounded turns without recursive pushes."""
        while self.tasks:
            selected = next((item for item in self.tasks
                if item[4] or item[0] not in self.executing), None)
            if selected is None:
                raise DataflowError('CAPACITY_PENDING', 'Local graph has no admitted downstream handoff', retryable=True)
            if not selected[4]:
                if selected[2] is not None:
                    self.handoff.claim(selected[2], selected[3])
                selected[4] = True
                self.executing.add(selected[0])
            try:
                count = next(selected[1])
            except StopIteration:
                self.tasks.remove(selected)
                self.executing.remove(selected[0])
            else:
                if not count:
                    # A local save/permit wait must not keep winning the
                    # same first slot. Its queued consumer may be the work
                    # needed to make that boundary ready. Keep FIFO within
                    # each occurrence through `executing`, and give another
                    # already admitted iterator its original bounded turn.
                    self.tasks.remove(selected)
                    self._queue_pending_polls()
                    self.tasks.append(selected)
                yield count

    def _queue_pending_polls(self):
        # A suspended consumer can wait for a producer's local checkpoint.
        # That producer may already have a row/END in its original call queue,
        # but the outer work poll cannot run until this graph returns. Give
        # idle original kernels a turn in this same bounded graph. These are
        # already admitted calls; no new inputs, queues or messages are added.
        units = getattr(self.runner, '_operator_units', {})
        owned = {task[0] for task in self.tasks} | self.executing
        for occurrence, unit in units.items():
            kernel = unit.kernel
            if (occurrence in owned or kernel is None or not kernel.pending_calls
                    or unit.active is not None or not unit.inputs.safe
                    or occurrence in self.runner._finished
                    or occurrence in getattr(self.runner, '_stopping_nodes', ())):
                continue
            from demiflow.execution.contracts.record_codec import admit_workspace
            self.runner._frame_call(admit_workspace, 512, self.runner.bounds)
            self.tasks.append([occurrence, self._poll_pending(occurrence, kernel, unit), None, None, False])

    def _poll_pending(self, occurrence, kernel, unit):
        if (occurrence in self.runner._finished
                or occurrence in getattr(self.runner, '_stopping_nodes', ())):
            return  # A stop may arrive after this ordinary poll was queued.
        frame = self.retain(occurrence, None, kernel)
        try:
            yield from self.runner._drain_operator_calls(occurrence, kernel, unit, self, frame)
        finally:
            frame.close()
            self.frames.remove(frame)

    def retained_bytes(self, codec_args=()):
        if self.closed:
            return 0
        return (super().retained_bytes(codec_args) + self._handoff_bytes + 512 * len(self.tasks)
                + 128 * len(self.deferred_eoi))

    def close(self):
        if self.closed:
            return
        failures = []
        for task in tuple(reversed(self.tasks)):
            try:
                self.context.run(task[1].close)
            except BaseException as error:
                failures.append(error)
            else:
                self.tasks.remove(task)
        try:
            self.handoff.close(lambda frame: self.context.run(frame.close))
        except BaseException as error:
            failures.append(error)
        if failures:
            if len(failures) == 1:
                raise failures[0]
            raise BaseExceptionGroup('Original local graph iterators remain owned', failures)
        super().close()
        self.executing.clear()


class _KernelContinuation(SuspendedRecords):
    """One original poll/finish iterator, context and reservation until exit."""
    def __init__(self, runner, occurrence, kernel, *, port=None, edge_id=None, allow_batch=True, reservation=None):
        self._init_record_roots(runner)
        self.runner, self.occurrence, self.kernel = runner, occurrence, kernel
        self.binding, self.context = runner._work_binding, copy_context()
        self.port, self.allow_batch, self.reservation = port, allow_batch, reservation
        self.edge_id = edge_id
        self.ordinal = kernel._batch_ordinal
        self.results = self.record = None
        self.results_context = self.context
        # This is the original list, not a copy or a replacement input queue.
        # A synchronous batch invocation removes it from kernel._batch while
        # its suspended invocation still owns those same Records.
        self.inputs = kernel._batch
        self.done = self.closed = False
        self.finish_requested = self.inputs_requested = False
        self.iterator = self._iterate()
        self.operator_unit = (getattr(runner, '_operator_units', None) or {}).get(occurrence)
        self.operator_complete = False
        if self.operator_unit is not None:
            with self.operator_unit.slot.lock:
                self.operator_unit.begin_activity(self)

    @property
    def retained_bytes(self):
        if self.closed:
            return 0
        return 4096 + self.held_record_bytes

    def _iterate(self):
        from .checkpoint_window import growth_scope
        with growth_scope(self.reservation):
            if self.operator_unit is None:
                yield from self._iterate_results()
            else:
                # Poll/finish has the same independent boundary as push. Its
                # original iterator must close before queued consumers wait
                # for this producer's checkpoint, not after they all finish.
                yield from self.runner._graph_steps(None, self._iterate_results, occurrence=self.occurrence)

    def _iterate_results(self, owner=None):
        self.results_context = self.context if owner is None else owner.context
        self.results = (self.kernel.poll(allow_batch=self.allow_batch) if self.port is None
            else self.runner._business_results(self.occurrence, self.kernel,
                self.kernel.finish(self.port, wait_for_calls=False)))
        try:
            while True:
                if self.operator_unit is None:
                    try:
                        record = next(self.results)
                    except StopIteration:
                        break
                else:
                    ended = False
                    with self.operator_unit.slot.lock:
                        before = self.kernel.checkpoint_poll_progress if self.port is None else None
                        changed = (None if self.port is not None else
                            lambda: self.kernel.checkpoint_poll_progress != before)
                        with self.operator_unit.slot.mutation(changed=changed):
                            try:
                                record = next(self.results)
                            except StopIteration:
                                ended = True
                    if ended:
                        break
                self.record = record
                if owner is None:
                    yield from self.runner._output_steps(self.occurrence, record)
                else:
                    yield from self.runner._route_output_steps(self.occurrence, record, owner)
                yield 1
                self.record = None
                if self.finish_requested or self.inputs_requested:
                    break
        except BaseException as primary:
            try:
                self.results.close()
            except BaseException as cleanup:
                primary.add_note(f'Original kernel result cleanup remains pending: {cleanup!r}')
            else:
                self.results = None
            raise
        else:
            self.results.close()
            self.results = None
        if owner is not None:
            self._finish_operator_activity(completed=True)

    def _finish_operator_activity(self, *, completed):
        if self.operator_unit is None or self.operator_complete:
            return
        slot = self.operator_unit.slot
        with slot.lock:
            if completed and self.edge_id is not None:
                # This port's actual finish and its runtime marker are one
                # local boundary even while queued outputs are still draining.
                self.runner._finished_ports.add(self.edge_id)
            self.operator_unit.finish_activity(self, completed=completed)
            self.operator_complete = True
        if completed and not slot.failed and slot.dirty and slot._wake is not None:
            slot._wake()

    def close(self):
        if self.closed:
            return
        failures = []
        for name in ('iterator', 'results'):
            root = getattr(self, name)
            if root is not None:
                try:
                    close = getattr(root, 'close', None)
                    if close is not None:
                        (self.results_context if name == 'results' else self.context).run(close)
                except BaseException as error:
                    failures.append(error)
                else:
                    setattr(self, name, None)
        if len(failures) == 1:
            raise failures[0]
        if failures:
            raise BaseExceptionGroup('Original kernel iteration has not closed', failures)
        if getattr(self.runner, '_active_graph', None) is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original graph still owns this kernel reservation')
        if self.reservation is not None:
            if self.port is None and self.kernel._batch_ordinal == self.ordinal:
                self.runner._checkpoint_window.undo_empty(self.reservation)
            else:
                self.reservation.release()
        if self.operator_unit is not None:
            # Iterator exhaustion is the semantic safe point. Its final
            # next() still held activity, so that earlier mutation could not
            # wake a state capture. Publish this transition through the same
            # local mutation owner after the original iterator really closes.
            self._finish_operator_activity(completed=self.done)
            self.operator_unit = None
        self.reservation = self.context = self.results_context = self.runner = self.kernel = self.inputs = self.record = None
        self.closed = True


class _SourceContinuation(SuspendedRecords):
    """One original source poll and its output handoff until actual exit."""
    def __init__(self, runner, source, split_id, reader, reservation):
        self._init_record_roots(runner)
        self.runner, self.source, self.split_id, self.reader = runner, source, split_id, reader
        self.binding, self.context = runner._work_binding, copy_context()
        self.reservation = reservation
        self.poll = self.record = None
        self.done = self.closed = False
        self.iterator = self._iterate()
        self.operator_unit = (getattr(runner, '_operator_units', None) or {}).get(source)
        self.operator_complete = False
        if self.operator_unit is not None:
            unit = self.operator_unit
            if (unit.slot.unit['scope_kind'] != 'source' or unit.slot.unit['scope_id'] != split_id
                    or unit.kernel is not None):
                raise DataflowError('FENCED', 'Source continuation changed its original split checkpoint unit')
            with unit.slot.mutation():
                unit.begin_activity(self)

    @property
    def retained_bytes(self):
        if self.closed:
            return 0
        return 4096 + self.held_record_bytes

    def _iterate(self):
        from demiflow.execution.pipeline.run_context import source_run_scope
        from .checkpoint_window import growth_scope
        runner = self.runner
        if self.operator_unit is None:
            with source_run_scope(runner.e._source_run):
                self.poll = self.reader.next_record()
        else:
            with self.operator_unit.slot.mutation(), source_run_scope(runner.e._source_run):
                self.poll = self.reader.next_record()
        if self.poll.status == 'record':
            self.record = self.poll.record
            runner._after_source_accept(self.record, source=self.source)
            with growth_scope(self.reservation):
                yield from runner._output_steps(self.source, self.record,
                    after_route=self._operator_routed if self.operator_unit is not None else None)
            runner._source_rows_since_cut += 1
            if self.reader.input_exhausted:
                runner._finish_source_split(self.split_id, self.source)
            if (self.operator_unit is None and not runner._source_overlap
                    and runner._source_rows_since_cut >= runner._source_quantum):
                runner._source_checkpoint_paused = runner._paused = True
                runner._flush_metrics()
            return 1
        if self.poll.status == 'eoi':
            if self.operator_unit is not None:
                self._operator_routed()
            runner._finish_source_split(self.split_id, self.source)
            return 1
        return 0

    def _operator_routed(self):
        # The same original cursor and output buffer now describe this row.
        # Release only this source's activity before a queued slow consumer
        # starts; downstream absorption is deliberately a separate fact.
        with self.operator_unit.slot.mutation():
            self.reader.acknowledge_output()
            self.operator_unit.finish_activity(self, completed=True)
            self.operator_complete = True

    def close(self):
        if self.closed:
            return
        if self.iterator is not None:
            self.context.run(self.iterator.close)
            self.iterator = None
        if getattr(self.runner, '_active_graph', None) is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original graph still owns this source reservation')
        if self.reservation is not None:
            if self.poll is not None and self.poll.status != 'record':
                self.runner._checkpoint_window.undo_empty(self.reservation)
            else:
                self.reservation.release()
        if self.operator_unit is not None:
            if not self.operator_complete:
                slot = self.operator_unit.slot
                with slot.lock:
                    self.operator_unit.finish_activity(self, completed=self.done)
                if self.done and not slot.failed and slot.dirty and slot._wake is not None:
                    slot._wake()
            self.operator_unit = None
        self.reservation = self.context = self.runner = self.reader = self.poll = self.record = None
        self.closed = True


class _InputHandoff(SuspendedRecords):
    """One original finite/replay reader transaction, without a new queue."""
    def __init__(self, runner, reader, occurrence, factory):
        self._init_record_roots(runner)
        self.runner, self.reader, self.occurrence = runner, reader, occurrence
        self.binding, self.context = runner._work_binding, copy_context()
        self.reservation = self.record = None
        self.empty = True
        self.native_records = ()
        self._native_values = SuspendedNative(runner)
        self.done = self.closed = False
        self.iterator = factory(self)

    @property
    def native_bytes(self):
        return self._native_values.retained_bytes

    def retain(self, record):
        self.record = record

    @property
    def extra_record_bytes(self):
        return (0 if self.record is getattr(self.reader, '_yielded_record', None)
                else self.record_bytes)

    @property
    def retained_bytes(self):
        # A batch owns all of its row descriptors already. A hydrated probe
        # record is a separate root alongside the key batch and match indices.
        return 0 if self.closed else 4096 + self.native_bytes + self.held_record_bytes

    def close(self):
        if self.closed:
            return
        if self.iterator is not None:
            self.context.run(self.iterator.close)
            self.iterator = None
        if getattr(self.runner, '_active_graph', None) is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original graph still owns this input reservation')
        if self.reservation is not None:
            if self.empty:
                self.runner._checkpoint_window.undo_empty(self.reservation)
            else:
                self.reservation.release()
        self.reservation = self.context = self.runner = self.reader = self.record = None
        self.native_records = ()
        self._native_values.close()
        self.closed = True


class WorkerGraphRunner:
    _fixed_key_exclusion = None
    _join_probe = None
    _busy_owner = None
    _busy_groups = {}  # Read-only default; __init__ binds the instance mapping.
    _work_binding = None
    _checkpoint_window = None

    def __init__(self, executor):
        self.e = executor
        self._business_owner = getattr(executor, '_business_owner', None)
        self._source_readers = dict(executor._readers)
        for split_id, opening in getattr(executor, '_source_openings', {}).items():
            if opening.chunk_reader is not None:
                self._source_readers[split_id] = opening.chunk_reader
        self.services = executor._services
        self.bounds = self.services.bounds
        self._work_binding = executor._work_binding
        work = self.services.work
        if work is None or self._work_binding != (work, self.services.assignment_epoch):
            raise DataflowError('FENCED', 'A runner needs its original scoped work')
        self.partition = work.partition_id
        self._source_splits = executor.source_splits
        self._restore_contribution = executor._restore_contribution
        self._queue = deque()
        self._queue_metadata_bytes = 0
        self._frame_metadata_bytes = None
        from .receiver_admission import ReceiverAdmission
        self._receiver_admission = ReceiverAdmission(self)
        self._frame_input_hold_bytes = 0
        # At most the sole driver's receipt and sealed-frontier recut can be pending.
        # Keep these bounded control messages reachable even when the next
        # generation fills the business queue behind a sealed frontier.
        self._cut_controls = deque()
        self._sealed_cut = None
        self._condition = threading.Condition()
        self._step_lock = threading.Lock()
        self._business_failed = False
        self._storage_pause_id = None
        self._storage_pause_ready = False
        self._storage_pause_candidate = False
        self._storage_run_exited = False
        self._wake_generation = 0
        self._activity_generation = 0
        self._thread = None
        self._active_finishes = {}
        self._finite = {}
        # This is cleanup ownership only. The executor must not expose a
        # partly constructed runner to business/control dispatch. Its existing
        # operation lock makes physical close wait for construction to exit.
        with executor._control_lock:
            if getattr(executor, '_assembling_runner', None) is not None:
                raise DataflowError('FENCED', 'Original runner construction still owns resources')
            executor._assembling_runner = self
        self._direct_context = None
        self._direct = None
        # First dispatch can carry upstream seals without any local progress.
        # Only a restored finite cursor needs to wait for resume or stop here.
        restore = getattr(executor, '_operator_restore', None)
        self._paused = bool(self._source_splits) or (
            restore is not None and bool(restore['heads'])
            and any(spec.mode == 'finite_sealed' for spec in executor._input_specs))
        from .source_chunks import SourceWindowUse
        self._source_window = SourceWindowUse(bounds=self.bounds, admit=self._admit_source_window)
        self._cut_credit = {}
        self._publication_overlap = False
        self._async_capture = False
        self._source_checkpoint_paused = False
        self._park_requested = False
        self._park_finish_pending = False
        self._idle_sent = False
        self._done_sent = False
        self._finished = set()
        self._active_outputs = {}
        self._stopping_nodes = set()
        self._track_input_progress = getattr(executor.assignment, 'track_input_progress', False)
        self._metrics = {occ: ({'rows_input': 0, 'rows_output': 0} if self._track_input_progress else {'rows_output': 0})
                         for occ in executor._node_specs}
        self._dirty_metrics = set()
        self._metrics_at = time.monotonic()
        self._observation_rows = 0
        self._source_rows_since_cut = 0
        self._finished_splits = set()
        self._finished_inputs = set()
        self._finished_ports = set()
        self._checkpoint_finishes = set()
        self._checkpoint_wait_requested = False
        self._checkpoint_wait_signature = None
        self._checkpoint_wait_sequence = 0
        self._park_wait_authorized = False
        self._checkpoint_business_calls = set()
        self._closed_inputs = set()
        self._closed_outputs = set()
        self._drained_inputs = set()
        self._reported_output_stops = set()
        self._inputs_sealed = False
        self._finite_delivery_acks = set()
        self._emitted_eoi = set()
        self._credits = {}
        self._credit_payloads = {}
        self._settled_delivery_acks = {}
        self._parked_custody = {}
        self._consumed_deliveries = {}
        self._drained_reason = None
        self._completion_owner = None
        self._pending_completion_ref = None
        self._completion_capture = None
        self._terminal_capture = None
        self._capture_cleanup_roots = []
        self._memory_frontiers = {}
        self._transport_tails = {}
        self._checkpoint_input_blocks = {}
        self._checkpoint_output_blocks = {}
        self._checkpoint_prefix = {'inputs': [], 'outputs': [], 'output_positions': []}
        self._checkpoint_metadata_bytes = 0
        self._checkpoint_replay = None
        boundary = getattr(executor, '_restored_boundary', None)
        # Every new whole work retains its actual natural boundary, including
        # plans without optional live capture. Only an original local boundary
        # can restore exact history; a legacy contribution cannot invent it.
        from demiflow.execution.worker.checkpoint_budget import checkpoint_capture_cohort
        cohort = checkpoint_capture_cohort(executor._graph, executor._physical,
            getattr(executor.assignment, 'capture_cohort', ()))
        self._checkpoint_exact = boundary is not None or self._restore_contribution is None
        chunk_boundary = boundary if boundary is not None and boundary['schema'] == 'demiflow.local_boundary.v3' else None
        self._restored_finite_boundary = boundary if chunk_boundary is None else None
        if boundary is not None and chunk_boundary is None:
            from demiflow.execution.exchange.boundary_prefix import next_boundary_prefix
            for item in boundary['inputs']:
                if item['coverage']['kind'] == 'edge':
                    key = item['stream']['edge_id'], item['stream']['producer_partition']
                    self._checkpoint_input_blocks[key] = {block['delivery_id']: block
                                                          for block in item['coverage']['blocks']}
            for output in boundary['outputs']:
                for item in output['blocks']:
                    self._checkpoint_output_blocks.setdefault(item['stream']['edge_id'], {})[
                        item['block']['delivery_id']] = item
            self.install_checkpoint_prefix(next_boundary_prefix(boundary, bounds=self.bounds))
            from demiflow.execution.worker.checkpoint_replay import CheckpointInputReplay
            self._checkpoint_replay = CheckpointInputReplay(boundary, specs=executor._input_specs,
                graph=executor._graph, partition=self.partition, bounds=self.bounds)
            executor._restored_boundary = None
        self._terminal_delivery_sequence = 0
        physical = executor._physical
        self._checkpoint_window = None
        self._checkpoint_ingress = {}
        from demiflow.execution.worker.checkpoint_budget import checkpoint_work_windows
        from demiflow.execution.worker.checkpoint_window import CheckpointWindow
        # The finite unconfirmed metadata window underlies both ordinary
        # checkpoints and optional P reservation. P only reserves disk space;
        # omitting it must not disable the window used by completion proofs.
        windows = None if physical.operator_checkpoint is not None else checkpoint_work_windows(executor._graph, physical.stages,
            exchanges=physical.exchanges, splits=physical.splits, sources=physical.sources,
            policy=physical.policy, bounds=physical.bounds, chunk_policies=physical.chunk_policies)
        self._natural_frontier_limit = None
        if (physical.operator_checkpoint is None and windows is None
                and any(node.kernel.kind in ('LimitOp', 'take') for node in executor._graph.nodes)):
            from .completion_budget import natural_frontier_block_limit
            if boundary is not None:
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Restored frontier requires its original capture proof')
            self._natural_frontier_limit = natural_frontier_block_limit(physical.stages, bounds=physical.bounds)
        from .delivery_blocks import DeliveryBlocks
        self._delivery_blocks = DeliveryBlocks(self, {
            occurrence: windows[stage.stage_id].admission_units
            for stage in physical.stages if windows is not None and stage.stage_id in windows
            for occurrence in stage.occurrences})
        if windows is not None and work.stage_id in windows and work.partition_id in cohort:
            self._checkpoint_window = CheckpointWindow(windows[work.stage_id], wake=self.wake,
                restore_cut_id=self._restore_contribution.cut_id if boundary is not None and chunk_boundary is None else None,
                max_row_bytes=self.bounds.max_row_bytes)
        from demiflow.planning.dataflow_place import batch_carrier
        carrier = batch_carrier(executor._graph, physical)
        for reader in self._source_readers.values():
            from demiflow.execution.sources.source_readers import SourceChunkReader
            if type(reader) is SourceChunkReader:
                reader.bind_frame_call(self._frame_call)
            else:
                reader.batch_carrier = carrier
                reader.bind_frame_call(self._frame_call)
        # Global resident-group selection belongs to 03/07. This work's
        # narrowed codec grant cannot prove that other stages are absent.
        # The original authenticated park_policy installs a real whole-phase
        # handoff before resume; chunk work keeps its own finite-input bounds.
        self._park_mode = False
        # Pause before reading a record that cannot be retained while the next
        # resident group is absent. Expansion inside one invocation is separately
        # rejected if it cannot fit the actual channel credit window.
        self._credit_limit = min(self.bounds.max_pending_events, 64)
        from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
        self._credit_limit = min(self._credit_limit,
            sealed_execution_ceilings(executor._graph).get('inflight_rows', self._credit_limit))
        self._terminals = {}
        self._cut = None
        self._outgoing = {}
        self._incoming = {}
        self._exchange = {x.edge_id: x for x in executor._physical.exchanges}
        for edge in executor._graph.edges:
            spec = self._exchange[edge.edge_id]
            if (edge.producer not in executor._node_specs or self.partition in spec.producer_partitions):
                self._outgoing.setdefault(edge.producer, []).append(edge)
            if (edge.consumer not in executor._node_specs or self.partition in spec.consumer_partitions):
                self._incoming.setdefault(edge.consumer, []).append(edge)
        from demiflow.execution.worker.finite_input import FiniteInputDrain
        self._finite_input = FiniteInputDrain(self, services=executor._finite_services)
        self._relational_regions = getattr(executor, '_relational_regions', {})
        self._region_members = {occ for region in self._relational_regions.values()
                                for occ in region.plan.occurrences}
        for region in self._relational_regions.values():
            region.on_complete_member = self._region_member_completed
            region.on_input_member = self._region_member_inputs
        self._busy_owner = None  # Routing/error context only; no diagnostic clock.
        # Every source row can occupy several delivery slots at once. Each
        # channel fitting its own window does not prove the aggregate fits the
        # same worker's bounded outstanding-delivery table. Stop between source
        # records, before consuming a new source position or routing sequence.
        width = self._source_delivery_width()
        aggregate_window = max(1, self._credit_limit // width)
        windows = self._source_durable_windows()
        self._source_quantum = (min([physical.policy.checkpoint_rows, aggregate_window, *windows])
                                if windows else physical.policy.checkpoint_rows)
        self._source_park_quantum = self._source_quantum
        self._source_live_quantum = (min(physical.policy.checkpoint_rows, aggregate_window)
                                    if windows else physical.policy.checkpoint_rows)
        self._peer = executor._peer
        self._read_batch = None
        self._active_delivery = None
        self._active_kernel = None
        self._active_graph = None
        self._active_source = None
        self._active_input_handoff = None
        self._frame_metadata_bytes = None
        self._terminal_rows = 0
        self._terminal_bytes = 0
        self._terminal_columns = None
        self._terminal_schema_ref = None
        self._terminal_non_mapping_values = False
        self._restored_terminal = False
        self._terminal_spec = next((n.kernel for n in executor._node_specs.values()
                                    if n.kind == 'terminal'), None)
        from demiflow.execution.outputs.terminal_blocks import TerminalBlocks, declared_blocks
        occurrence = next((occ for occ, node in executor._node_specs.items() if node.kind == 'terminal'), None)
        declaration = declared_blocks(executor._graph, occurrence, self.bounds) if occurrence else None
        scalar = self._terminal_spec is not None and self._terminal_spec.kind in (
            'count', 'schema', 'columns', 'size_bytes', 'aggregate')
        # Durable chunk retirement requires every original staging owner to
        # settle before its producer can leave the shared chunk scope. Keep
        # settlement on the real scratch close, which still waits for captured
        # prefixes/readers; a later work-released reconciliation is too late.
        reconcile_terminal = (work.chunk is not None and
            physical.chunk_policies[work.chunk.domain_id].handoff_mode == 'durable_incremental')
        self._terminal_blocks = TerminalBlocks(self.services, self.partition,
            declaration=declaration, partitioned=not scalar,
            budget=self._terminal_spec.configuration.get('terminal_memory') if self._terminal_spec else None,
            frame_call=self._frame_call, coalesce_allowed=lambda: not self._finite,
            reconcile_tail=reconcile_terminal)
        # Construction had no installed owner. From this point the original
        # frame aggregate charges this same object's full retained metadata.
        self._terminal_blocks.bind_frame_accounting(self._frame_call, metadata_accounted=True)
        from functools import partial
        self._terminal_blocks.bind_native_accounting(
            partial(executor._frame_workspace.account_native, bounds=self.bounds), bounds=self.bounds)
        from demiflow.execution.worker.key_exclusion import FixedKeyExclusion
        self._fixed_key_exclusion = FixedKeyExclusion.open(self)
        from demiflow.execution.contracts.relational_region import JOIN_PROBE_SUFFIX, fixed_join_inputs
        if any(stage.stage_id.endswith(JOIN_PROBE_SUFFIX) for stage in executor.assignment.stages):
            shape = fixed_join_inputs(executor._graph)
            if shape is None:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'join probe differs from its sealed graph')
            left, right, join = shape
            splits = {split.source_id: split.split_id for split in self._source_splits}
            if {left, right} != set(splits):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'join probe differs from its original source splits')
            field, = executor._node_specs[join].kernel.configuration['on']
            scan = self._source_readers[splits[left]].pinned_keys(field, positions=True)
            if scan is not None and scan.probe_payload_is_bounded():
                right_edge, = [e.edge_id for e in self._incoming[join] if e.input_port == 'right']
                self._join_probe = (splits[left], right_edge, join, scan)
                self._join_probe_values = None
            elif scan is not None:
                scan.close()
        args = self._terminal_spec.configuration.get('arguments', {}) if self._terminal_spec else {}
        self._limit = args.get('limit') if self._terminal_spec and self._terminal_spec.kind == 'take' else None
        # A direct collection has no filtering/expansion or other consumer.
        # Its source can prove overflow before filling the asynchronous channel
        # with more input. Keep the driver's global check for multiple splits;
        # never apply an output limit to inputs of a transforming graph.
        self._direct_collection = None
        graph = executor._graph
        if len(graph.nodes) == 2 and len(graph.edges) == 1:
            source = next((node for node in graph.nodes if node.kind == 'source'), None)
            terminal = next((node for node in graph.nodes if node.kind == 'terminal'), None)
            if (source is not None and terminal is not None
                    and graph.edges[0].producer == source.occurrence_id
                    and graph.edges[0].consumer == terminal.occurrence_id
                    and terminal.kernel.kind == 'take_all'):
                maximum = terminal.kernel.configuration['arguments']['max_rows']
                if maximum is not None:
                    self._direct_collection = (source.occurrence_id, maximum)
        self._chunk_output = None
        self._chunk_closed_ports = set()
        if work.chunk is not None:
            cursor = None if chunk_boundary is None else chunk_boundary['chunk_state']['input_cursor']
            # Kernel state owns any admitted pending members; read position
            # must not be reset to processed position and invoke them twice.
            if cursor is None:
                self._finite_input.adopt_chunk(work)
            else:
                self._finite_input.restore(cursor)
            if executor._output_specs:
                from .chunk_output import ChunkOutput
                self._chunk_output = ChunkOutput(self)
                self._chunk_output.bind_frame_accounting()
                if chunk_boundary is not None:
                    self._chunk_output.restore(chunk_boundary['chunk_state']['output'])
        if chunk_boundary is not None:
            executor._restored_boundary = None

    def _restore_terminal(self):
        contribution = self._restore_contribution
        operator = getattr(self.e, '_operator_checkpoint_work', None)
        if self._terminal_spec is not None and operator is not None and operator.restore is not None:
            occurrence = next(occ for occ, node in self.e._node_specs.items() if node.kind == 'terminal')
            head = operator.restore['heads'].get(occurrence)
            if head is not None:
                sink_id = self._terminal_spec.configuration.get('sink_id', self._terminal_spec.kind)
                self._restore_terminal_reference(ArtifactRef(**head['state_refs']['terminal']),
                    work=self._work_binding[0], sink_id=sink_id)
            return
        if self._terminal_spec is None or contribution is None:
            return
        from demiflow.execution.contracts.dataflow import CutContribution, PartitionWork
        from demiflow.execution.contracts.chunk_checkpoint import participant
        from demiflow.execution.outputs.manifests import MANIFEST_MEDIA, validate_work_manifest
        work = getattr(self.services, 'work', None)
        epoch = getattr(self.services, 'assignment_epoch', None)
        if (type(work) is not PartitionWork or type(contribution) is not CutContribution
                or type(epoch) is not int or not 0 < epoch < 2**63
                or self._work_binding != (work, epoch)
                or self.e._work_binding != self._work_binding
                or self.e._restore_contribution is not contribution
                or type(self.e._work_restore_ref) is not ArtifactRef
                or self.partition != work.partition_id
                or contribution.work_id != work.work_id
                or contribution.participant_id != participant(work)
                or contribution.chunk != work.chunk
                or contribution.completion_ref is not None):
            raise DataflowError('INCOMPATIBLE_HISTORY',
                                'Terminal ref lacks its current authenticated work contribution')
        from demiflow.execution.contracts.dataflow_codec import decode_sink_reference as _artifact_from_json
        sink_id = self._terminal_spec.configuration.get('sink_id', self._terminal_spec.kind)
        ref = contribution.sinks.get(sink_id)
        if ref is None:
            return
        self._restore_terminal_reference(ref, work=work, sink_id=sink_id)

    def _restore_terminal_reference(self, ref, *, work, sink_id):
        from demiflow.execution.outputs.manifests import MANIFEST_MEDIA, validate_work_manifest
        from demiflow.execution.contracts.dataflow_codec import decode_sink_reference as _artifact_from_json
        if type(ref) is not ArtifactRef or ref.media_type != MANIFEST_MEDIA:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Terminal restore needs its original work manifest')
        blocks = self._terminal_blocks
        if blocks._workspace_limit is not None:
            from demiflow.execution.contracts.record_codec import decode_metadata
            raw = self._frame_call(read_document, ref, self.services.store, self.bounds,
                                   _maximum=self.bounds.max_control_bytes)
            manifest = self._frame_call(decode_metadata, raw, self.bounds)
            del raw
        else:
            manifest = json.loads(b"".join(self.services.store.read(ref, max_bytes=self.bounds.max_control_bytes)))
        with blocks.hold_metadata(manifest):
            from demiflow.execution.contracts.record_codec import admit_workspace, json_copy_workspace
            # 12's closed validator also encodes its bounded document. Admit
            # that temporary alongside the retained decoded manifest before
            # validating or adopting any data root.
            self._frame_call(admit_workspace, json_copy_workspace(manifest), self.bounds)
            try:
                validate_work_manifest(manifest, action_id=self.services.assignment.action_id,
                    sink_id=sink_id, expected_work=work, bounds=self.bounds)
            except DataflowError as exc:
                if exc.code not in ('FENCED', 'INVALID_CONTRACT'):
                    raise
                raise DataflowError('INCOMPATIBLE_HISTORY' if exc.code == 'FENCED' else 'CORRUPT_ARTIFACT',
                                    'Terminal manifest differs from its original work or closed format') from exc
            non_mapping_values = _manifest_non_mapping_values(manifest)
            from demiflow.execution.storage.record_schema import RecordSchemas
            schema_ref = (_artifact_from_json(manifest['schema_ref'])
                          if manifest['schema_ref'] is not None else None)
            RecordSchemas(self.services).read(schema_ref)
            blocks.restore(manifest)
            blocks.retain_columns(manifest['columns'])
            self._terminal_rows, self._terminal_bytes = manifest["rows"], manifest["bytes"]
            # A parked/recovered logical work resumes the original continuous
            # output range. Assignment epochs do not restart its row ordinal.
            self._terminal_delivery_sequence = self._terminal_rows
            self._terminal_columns = blocks.columns
            self._terminal_non_mapping_values = non_mapping_values
            self._terminal_schema_ref = schema_ref
        self._restored_terminal = True

    def _set_terminal_columns(self, values, *, row=None, sort=False, schema=False):
        blocks = self._terminal_blocks
        if blocks._workspace_limit is not None:
            from demiflow.execution.contracts.record_codec import _typed_shape
            # The first row still owns the aliased key strings. The new list
            # and sorting scratch must fit before allocating columns.
            resident = _typed_shape(row, self.bounds.max_row_bytes)[1] if row is not None else 0
            if schema:
                import sys
                # Field names are inspected one at a time before Arrow creates
                # its full names list; the list and optional sorted copy coexist.
                resident += sum(sys.getsizeof(field.name) for field in values)
            blocks._check_workspace(resident + 64 + 16 * len(values))
        if schema:
            values = values.names
        columns = sorted(values) if sort else list(values)
        blocks.retain_columns(columns)
        # The storage owner may freeze this sequence. Retain that exact
        # accounted value rather than a second uncharged mutable container.
        self._terminal_columns = blocks.columns

    def _source_durable_windows(self):
        """Bound source admission by reachable original durable grants.

        A source's immediate memory peer may share its resident group while
        that peer's downstream durable consumer is parked. Traverse the sealed
        DAG (once per node/edge), including those downstream boundaries, rather
        than assuming a released memory credit replenished durable capacity.
        This tightens the source admission quantum, not checkpoint policy.
        """
        pending = [occurrence for occurrence, node in self.e._node_specs.items()
                   if node.kind == 'source']
        visited, windows = set(), []
        while pending:
            occurrence = pending.pop()
            if occurrence in visited:
                continue
            visited.add(occurrence)
            for edge in self._outgoing.get(occurrence, ()):
                spec = self._exchange[edge.edge_id]
                if spec.mode == 'durable_incremental':
                    windows.append(min(spec.credit_rows,
                        max(1, spec.credit_bytes // self.bounds.max_row_bytes)))
                pending.append(edge.consumer)
        return windows

    def _source_delivery_width(self):
        """Static delivery multiplicity for one source record, without UDFs.

        Sum paths through co-resident incremental nodes (including a fork and
        subsequent union), not all output specs of unrelated source owners.
        A broadcast reserves one slot per actual reader; finite spools reserve
        storage and no live delivery slots. Dynamic UDF expansion is still
        checked by the original per-invocation publication gate.
        """
        owners = self.e._node_specs
        memo = {}
        sources = {split.source_id for split in self._source_splits}
        for source in sources:
            pending = [(source, False)]
            while pending:
                occurrence, expanded = pending.pop()
                if occurrence in memo:
                    continue
                edges = self._outgoing.get(occurrence, ())
                children = []
                external = int(owners[occurrence].kind == 'terminal')
                for edge in edges:
                    if edge.consumer in owners:
                        ports = owners[edge.consumer].kernel.inputs
                        if any(p.name == edge.input_port and p.requirement == 'finite_complete' for p in ports):
                            continue
                        children.append(edge.consumer)
                    else:
                        spec = self._exchange[edge.edge_id]
                        if spec.mode != 'finite_sealed':
                            external += (len(spec.consumer_partitions) if spec.routing == 'broadcast' else 1)
                if not expanded:
                    pending.append((occurrence, True))
                    pending.extend((child, False) for child in children if child not in memo)
                    continue
                memo[occurrence] = min(self._credit_limit + 1,
                    external + sum(memo[child] for child in children))
        # Different source splits are polled one record at a time against the
        # same source-row counter, so the largest per-record width is enough.
        return max([1, *(memo[source] for source in sources)])

    def _park_can_output(self, occurrence):
        """Check one bounded output against the original live credit tables.

        This is only a stop-before-next-step check, never a reservation. Actual
        publication still reserves atomically. Unknown UDF expansion retains
        the original per-invocation rejection; it is not assigned a made-up
        multiplier. Traversal sums every static fork path and broadcast reader.
        """
        with self._condition:
            if not self._credits:
                # Even a window smaller than max_row_bytes can admit its first
                # actual small row. Original reserve is the final authority.
                return True
            edges, terminals = {}, 0
            pending = [occurrence]
            owners = self.e._node_specs
            while pending:
                current = pending.pop()
                if owners[current].kind == 'terminal':
                    terminals += 1
                for edge in self._outgoing.get(current, ()):
                    if edge.edge_id in self._closed_outputs:
                        continue
                    if edge.consumer in owners:
                        ports = owners[edge.consumer].kernel.inputs
                        if not any(p.name == edge.input_port and p.requirement == 'finite_complete' for p in ports):
                            pending.append(edge.consumer)
                    else:
                        spec = self._exchange[edge.edge_id]
                        if spec.mode != 'finite_sealed':
                            edges[edge.edge_id] = edges.get(edge.edge_id, 0) + 1
                # Do not traverse exponentially many fork paths once even the
                # minimum remaining static output cannot fit the fixed table.
                if len(pending) + terminals + sum(edges.values()) > self._credit_limit:
                    return False
            slots, descriptions = terminals, []
            for edge_id, count in edges.items():
                spec = self._exchange[edge_id]
                recipients = len(spec.consumer_partitions) if spec.routing == 'broadcast' else 1
                slots += count * recipients
                readers = (spec.consumer_partitions if spec.routing == 'broadcast' else
                           (max(spec.consumer_partitions, key=len),))
                for reader in readers:
                    descriptions.extend((spec.channel_id, reader, 1, self.bounds.max_row_bytes)
                                        for _ in range(count))
                # Hash/target/rebalance may choose any declared reader; require
                # enough room in every possible destination before advancing.
                if spec.mode != 'memory_incremental':
                    for reader in spec.consumer_partitions:
                        credit = self.e._channels.reader_credit(spec.channel_id, reader)
                        if credit['rows_left'] < count or credit['bytes_left'] < count * self.bounds.max_row_bytes:
                            return False
            if len(self._credits) + slots > self._credit_limit:
                return False
            return self.e._channels.can_reserve_descriptions(descriptions)

    def start(self, *, inline=False):
        if self._thread is not None:
            return
        frontier = self._read_restore_frontier()
        self._restore_terminal()
        operator = getattr(self.e, '_operator_checkpoint_work', None)
        if operator is not None:
            from .operator_restore import restore_runtime
            restore_runtime(operator, self)
        if self._terminal_spec is not None and not self._restored_terminal:
            from demiflow.execution.compiler_support.dataflow_schema import terminal_schema
            from demiflow.execution.storage.record_schema import RecordSchemas
            occurrence = next(occ for occ, node in self.e._node_specs.items() if node.kind == 'terminal')
            schema = terminal_schema(self.e._graph, self.e._physical,
                terminal=occurrence, bounds=self.bounds)
            if schema is not None:
                self._terminal_schema_ref = RecordSchemas(self.services).put(schema)
                self._set_terminal_columns(schema, sort=True, schema=True)
        from demiflow.execution.contracts.recovery_contract import identity
        if self._restore_contribution is not None:
            frontier_schema = frontier.get('schema')
            if frontier_schema not in ('demiflow.worker-frontier.v3', 'demiflow.worker-frontier.v5', 'demiflow.worker-frontier.v6', 'demiflow.worker-frontier.v7'):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'unknown worker completion frontier')
            if (frontier_schema in ('demiflow.worker-frontier.v5', 'demiflow.worker-frontier.v6', 'demiflow.worker-frontier.v7')) != ('transport_tails' in frontier):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Transport frontier differs from its explicit version')
            if self._source_splits:
                from demiflow.execution.contracts.worker_frontier import worker_frontier_source_window_usage
                # The original recovery owner authenticated this saved cut.
                # Historical stopped use is evidence for that old binding;
                # it is never fresh permission in this assignment epoch.
                worker_frontier_source_window_usage(frontier, bounds=self.bounds)
            if bool(frontier.get('fixed_key_batches')) != (self._fixed_key_exclusion is not None):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'fixed key input strategy differs from the saved cut')
            self._finished = set(frontier['nodes'])
            self._finished_splits = set(frontier['splits'])
            self._finished_inputs = {tuple(x) for x in frontier['inputs']}
            # Older workers synchronously applied port EOI before a cut could
            # be observed. New workers retain deferred completion separately
            # so a resumed native final batch is never invoked a second time.
            ready_ports = {edge.edge_id for edge in self.e._graph.edges
                if edge.consumer in self.e._node_specs and all(
                    (edge.edge_id, p) in self._finished_inputs for p in
                    (self._exchange[edge.edge_id].producer_partitions
                     if edge.edge_id in self._exchange else (self.partition,)))}
            completed_ports = frontier.get('finished_ports', sorted(ready_ports))
            if (type(completed_ports) is not list or any(type(x) is not str for x in completed_ports)
                    or len(completed_ports) != len(set(completed_ports))
                    or not set(completed_ports) <= ready_ports):
                raise DataflowError('FENCED', 'recovery completion contains an unclosed input port')
            self._finished_ports = set(completed_ports)
            self._closed_inputs = set(frontier.get('closed_inputs', ()))
            self._finite_input.restore(frontier.get('finite_reads', {}))
            if self._restored_finite_boundary is not None:
                self._finite_input.validate_checkpoint_boundary(self._restored_finite_boundary)
                self._restored_finite_boundary = None
            self._closed_outputs = set(frontier.get('closed_outputs', ()))
            self._stopping_nodes = {occ for occ, edges in self._outgoing.items()
                if edges and occ not in self._finished and occ in self.e._node_specs
                and all(edge.edge_id in self._closed_outputs for edge in edges)}
            for (occurrence, _), kernel in self.e._kernels.items():
                cursor = kernel._finish_cursor
                if cursor is None:
                    continue
                # Consumer satisfaction may close a finite iterator before its
                # suffix is emitted. The original closed-output frontier is the
                # proof to discard that suffix, including after a partial cut.
                pruned = (occurrence in self._finished and self._outgoing.get(occurrence)
                          and all(edge.edge_id in self._closed_outputs
                                  for edge in self._outgoing[occurrence]))
                if not pruned and (occurrence in self._finished or any(
                        edge.edge_id in self._finished_ports for edge in self._incoming.get(occurrence, ())
                        if edge.input_port == cursor['port'])):
                    raise DataflowError('FENCED', 'active finite output frontier was already completed')
            self._emitted_eoi = set(frontier.get('emitted_eoi', ()))
            metrics = frontier.get('metrics', {})
            if metrics:
                if set(metrics) != set(self._metrics):
                    raise DataflowError('FENCED', 'restored metric ownership differs')
                # Input progress belongs to this attempt; only output identity resumes.
                self._metrics = {occ: (dict(rows_input=0, rows_output=value['rows_output'])
                                      if self._track_input_progress else dict(rows_output=value['rows_output']))
                                 for occ, value in metrics.items()}
            with self.e._control_lock:
                self.e._event_sequence = max(self.e._event_sequence, frontier.get('event_sequence', 0))
            self._consumed_deliveries = self._restore_consumed_deliveries(frontier.get('consumed_deliveries', {}))
            memory = frontier.get('memory_frontiers', {})
            if type(memory) is not dict:
                raise DataflowError('FENCED', 'invalid memory input frontier')
            for edge_id, values in memory.items():
                spec = self._exchange.get(edge_id)
                if (spec is None or spec.mode != 'memory_incremental'
                        or self.partition not in spec.consumer_partitions or type(values) is not dict
                        or not set(values) <= set(spec.producer_partitions)
                        or any(type(seq) is not int or seq < 0 for seq in values.values())):
                    raise DataflowError('FENCED', 'memory input frontier differs from assigned channel')
                self._memory_frontiers[edge_id] = dict(values)
            tails = frontier.get('transport_tails', {})
            if type(tails) is not dict:
                raise DataflowError('FENCED', 'Invalid transport output frontier')
            for edge_id, values in tails.items():
                spec = self._exchange.get(edge_id)
                if (spec is None or spec.mode == 'finite_sealed'
                        or self.partition not in spec.producer_partitions or type(values) is not dict
                        or not set(values) <= set(spec.consumer_partitions)
                        or any(type(seq) is not int or seq < 0 for seq in values.values())):
                    raise DataflowError('FENCED', 'Transport output frontier differs from assigned channel')
                self._transport_tails.update(((edge_id, target), seq) for target, seq in values.items())
            projected = getattr(self.e, '_restored_checkpoint_deliveries', frozenset())
            self._credit_payloads = {key: value for key, value in frontier.get('durable_deliveries', {}).items()
                                     if key not in projected}
            leases = {lease.operation_id: lease for lease in self.e._channels.outstanding_leases()}
            if not set(self._credit_payloads) <= set(leases):
                raise DataflowError('CORRUPT_ARTIFACT', 'parked producer delivery lacks original credit')
            self._credits = {key: (leases[key], None) for key in self._credit_payloads}
            if self._credits:
                self._paused = True  # Wait for original committed consumption ACKs.
            valid_inputs = {(edge.edge_id, p) for edge in self.e._graph.edges
                            if edge.consumer in self.e._node_specs for p in
                            (self._exchange[edge.edge_id].producer_partitions
                             if edge.edge_id in self._exchange else (self.partition,))}
            if (not self._finished <= set(self.e._node_specs)
                    or not self._finished_splits <= set(self._source_readers)
                    or not self._finished_inputs <= valid_inputs
                    or not self._closed_inputs <= {edge for edge, _ in valid_inputs}
                    or not self._closed_outputs <= {edge.edge_id for edge in self.e._graph.edges
                                                    if edge.producer in self.e._node_specs}):
                raise DataflowError('FENCED', 'recovery frontier contains unassigned work')
            for spec in self.e._input_specs:
                if self.partition not in spec.consumer_partitions:
                    continue
                for producer in spec.producer_partitions:
                    if (spec.edge_id, producer) in self._finished_inputs:
                        self.e._channels.mark_eoi(spec.channel_id, producer)
                if spec.edge_id in frontier.get('finite_reads', {}):
                    seal = frontier['finite_reads'][spec.edge_id]['seal_ref']
                    self.e._channels.set_seal(spec.channel_id, ArtifactRef(**seal))
        for spec in self.e._output_specs:
            ref = self.e._restored_states.get(identity(['finite-spool', spec.channel_id]))
            if ref is not None:
                from ..exchange.finite_boundary import decode_finite_spool, FINITE_SPOOL_DOCUMENT_BYTES
                from ..contracts.record_codec import decode_metadata
                raw = self._frame_call(read_document, ref, self.services.store, self.bounds,
                    _maximum=min(self.bounds.max_control_bytes, FINITE_SPOOL_DOCUMENT_BYTES))
                decoder = decode_finite_spool if self.e._physical.operator_checkpoint is not None else decode_metadata
                value = self._frame_call(decoder, raw, bounds=self.bounds)
                del raw
                data = ArtifactRef(**value['ref'])
                from demiflow.execution.storage.segments import block_totals
                rows, size = block_totals(self.services.store, data, self.bounds)
                if (rows is not None and rows != value['count']) or size > spec.storage_bytes:
                    raise DataflowError('CORRUPT_ARTIFACT', 'finite spool restore counts differ')
                if value.get('bytes', size) != size:
                    raise DataflowError('CORRUPT_ARTIFACT', 'finite spool restore size differs')
                self._finite_buffer(spec).restore({'data_ref': value['ref'],
                    'rows': value['count'], 'bytes': size})
        from .whole_inputs import install_whole_inputs
        install_whole_inputs(self)
        if frontier is not None:
            from .terminal_stop import permit_logical_close
            for occurrence in self._finished:
                node = self.e._node_specs[occurrence]
                if (node.kernel.kind == 'LimitOp'
                        and self._metrics[occurrence]['rows_output'] == node.kernel.configuration['limit']):
                    # Saved progress survives, but the previous process's
                    # stop authority cannot bind this new assignment. Report
                    # the restored exact boundary to 03 before completion;
                    # a finished kernel will not request this again itself.
                    permit_logical_close(self, occurrence)
        for edge_id in self._closed_inputs:
            edge = next(e for e in self.e._graph.edges if e.edge_id == edge_id)
            self._send('eoi', {'scope': 'input_satisfied', 'edge_id': edge_id,
                               'consumer_partition': self.partition})
        context = copy_context()
        self._direct_context = context.copy()
        if inline:
            if self._business_owner is None or threading.current_thread() is not self._business_owner.thread:
                raise DataflowError('FENCED', 'Runner must use its original business thread')
            self._thread = threading.current_thread()
            self._run()
            return
        self._thread = threading.Thread(target=context.run, args=(self._run,), name='dataflow-business', daemon=True)
        try:
            self._thread.start()
        except BaseException:
            if self._thread.ident is None:
                self._thread = None
                self._direct_context = None
            raise
        from demiflow.resources.capacity import track_owned_thread
        track_owned_thread(self._thread)

    def _read_restore_frontier(self):
        """Validate original control counters before any restored owner changes."""
        if self._restore_contribution is None:
            return None
        from demiflow.execution.contracts.recovery_contract import identity
        ref = self.e._restored_states.get(identity(['worker-frontier', self.partition]))
        if ref is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'partial recovery lacks worker completion frontier')
        from .snapshot import read_worker_frontier
        value = read_worker_frontier(ref, services=self.services, frame_call=self._frame_call)
        if type(value) is not dict or value.get('schema') not in (
                'demiflow.worker-frontier.v3', 'demiflow.worker-frontier.v5',
                'demiflow.worker-frontier.v6', 'demiflow.worker-frontier.v7'):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'unknown worker completion frontier')
        if value['schema'] != 'demiflow.worker-frontier.v3':
            from demiflow.execution.contracts.worker_frontier import worker_frontier_roots
            worker_frontier_roots(value, bounds=self.bounds)
        # v3 has no current closed-codec adapter. Its accepted historical
        # counters still need the same strict scalar checks before adoption.
        def counter(entry):
            if type(entry) is not int or not 0 <= entry < 2**63:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'restored control counter is not a nonnegative int63')
        counter(value.get('event_sequence', 0))
        metrics = value.get('metrics', {})
        if type(metrics) is not dict or (metrics and set(metrics) != set(self._metrics)):
            raise DataflowError('FENCED', 'restored metric ownership differs')
        for row in metrics.values():
            if type(row) is not dict or 'rows_output' not in row or set(row) - {'rows_input', 'rows_output'}:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'invalid restored control metrics')
            for entry in row.values():
                counter(entry)
        for name in ('memory_frontiers', 'transport_tails'):
            mapping = value.get(name, {})
            if type(mapping) is not dict or any(type(row) is not dict for row in mapping.values()):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'invalid restored transport counters')
            for row in mapping.values():
                for entry in row.values():
                    counter(entry)
        self._restore_consumed_deliveries(value.get('consumed_deliveries', {}))
        return value

    def wake(self):
        with self._condition:
            self._wake_generation += 1
            self._condition.notify_all()

    def _send(self, kind, payload=None, ref=None):
        if kind == 'ack' and getattr(self, '_direct', None) and self._direct.reply(payload):
            return
        self.e._mailbox.send(self.e._event(kind, payload=payload, payload_ref=ref,
                                          work_binding=self._work_binding or (None, None)))

    def _peer_admitted(self, delivery):
        """Release this work's credit while the physical body can remain live."""
        with self._condition:
            self._credits.pop(delivery, None)
            self._credit_payloads.pop(delivery, None)
            self._settled_delivery_acks[delivery] = ('input_admitted',)
            if len(self._settled_delivery_acks) > self.bounds.max_pending_events:
                del self._settled_delivery_acks[next(iter(self._settled_delivery_acks))]
            self._wake_generation += 1
            self._condition.notify_all()

    def input_ready(self, occurrence, port):
        """Read the original kernel's port admission without consuming a row."""
        if occurrence in self._finished:
            return True  # Retire already published inputs after actual satisfaction.
        kernel = self.e._kernels.get((occurrence, self.partition))
        return kernel is None or kernel.input_ready(port)

    def _input_command_ready(self, command):
        if command['kind'] not in {'data', 'edge_eoi', 'input_drained'}:
            return True
        edge = next(edge for edge in self.e._graph.edges if edge.edge_id == command['edge_id'])
        replay = getattr(self, '_checkpoint_replay', None)
        if replay is not None and replay.blocks_stream(edge.edge_id, command['producer_partition']):
            return False
        if command['kind'] == 'input_drained':
            # Receipt can follow authenticated stop permission before the
            # business owner reaches its ordered close boundary.
            return edge.edge_id in self._closed_inputs
        return command['kind'] != 'data' or self.input_ready(edge.consumer, edge.input_port)

    def _queued_command_bytes(self, command):
        from .receiver_admission import is_reserved
        if is_reserved(command):
            return command.queue_bytes
        if command['kind'] == 'cut':
            # CutRequest is the same already decoded immutable DTO. Queueing
            # borrows it by reference; copy-admission expansion is not retained RAM.
            from demiflow.execution.contracts.control_memory import owned_control_memory
            return owned_control_memory(command, maximum=self.bounds.max_resident_bytes,
                                        unique=True, retained_only=True)
        from demiflow.execution.contracts.record_codec import metadata_bytes
        return metadata_bytes(command)

    def _remove_queued(self, command):
        # All four enqueue/dequeue sites hold the original condition lock.
        # Commands are closed platform metadata and remain unchanged until
        # dispatch. Charge them once per ownership transition, rather than
        # traversing every queued descriptor for each codec operation.
        charged = self._queued_command_bytes(command)
        self._queue.remove(command)
        self._queue_metadata_bytes -= charged
        self._frame_metadata_bytes = None
        from .receiver_admission import is_reserved
        if is_reserved(command):
            self.e._frame_workspace.release_queue(command.queue_bytes, to_business=True)
            command.queue_bytes = 0

    def _next_input_command(self):
        # Preserve FIFO within every original stream. An unrelated future
        # union port cannot hide the current port or its actual EOI.
        blocked = set()
        for command in self._queue:
            stream = (command.get('edge_id'), command.get('producer_partition'))
            if stream in blocked:
                continue
            if self._input_command_ready(command):
                return command
            blocked.add(stream)
        return None

    def try_receive_direct(self, payload, block):
        # The same lock excludes the original business step. Only the producer
        # business thread may call this registered entry, never an IO callback.
        edge = next(edge for edge in self.e._graph.edges if edge.edge_id == payload['edge_id'])
        if not self.input_ready(edge.consumer, edge.input_port):
            return False
        if self._checkpoint_window is not None:
            # The existing local channel keeps an unadmitted input in the
            # original receiver queue until its whole output reservation fits.
            return False
        with self._condition:
            work, epoch = self._work_binding
            if (getattr(self, '_closed_locally', False) or getattr(self, '_business_failed', False)
                    or self.e._work_binding != self._work_binding or self._paused or self._storage_pause_id is not None
                    or self._sealed_cut is not None or self._inputs_sealed or self._cut_controls
                    or self.e._cancel_event.is_set() or self._queue or self._replaying_checkpoint
                    or getattr(self, '_active_graph', None) is not None
                    or getattr(self, '_active_input_handoff', None) is not None
                    or getattr(self, '_active_source', None) is not None
                    or getattr(self, '_active_delivery', None) is not None
                    or getattr(self, '_active_kernel', None) is not None
                    or self._direct_context is None
                    or (payload.get('work_id'), payload.get('assignment_epoch')) != (work.work_id, epoch)
                    or not self._step_lock.acquire(blocking=False)):
                return False
        try:
            # The input window may have changed after the optimistic check
            # above. Recheck while owning the same lock as the business step,
            # before accepting any body or changing activity bookkeeping.
            if not self.input_ready(edge.consumer, edge.input_port):
                return False
            self._idle_sent = False
            # Copy the receiver's original context, including resource and
            # paid-call views. Inheriting the producer context would charge
            # and bind this callback to the wrong physical/work owner.
            with self.e._frame_workspace.business_scope():
                context = self._direct_context.copy()
                context.run(self._start_delivery, payload, prefetched=block)
                context.run(self._advance_delivery, max_records=1,
                            deadline=time.monotonic() + 0.05)
                owner = self._active_delivery
                if owner is not None and owner.borrowed is None:
                    # The quantum expired before the original iterator began.
                    # No release callback or admission was installed; return
                    # this same offer to 11's existing queue fallback.
                    owner.close()
                    self._active_delivery = None
                    self._active_input_values = ()
                    self._frame_metadata_bytes = None
                    return False
                from demiflow.execution.contracts.record_codec import admit_workspace
                self._frame_call(admit_workspace, 0, self.bounds)
            return True
        except BaseException as error:
            if not isinstance(error, DataflowError) or error.code != 'CAPACITY_PENDING':
                self._business_failed = True
            raise
        finally:
            self._step_lock.release()
            self.wake()

    def _restore_consumed_deliveries(self, value):
        if type(value) is list:
            if value:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Saved consumption lacks its original channels')
            return {}
        channels = {spec.channel_id for spec in self.e._input_specs
                    if spec.mode == 'durable_incremental' and self.partition in spec.consumer_partitions}
        if (type(value) is not dict or len(value) > self.bounds.max_pending_events
                or any(type(key) is not str or len(key) != 64 or any(c not in '0123456789abcdef' for c in key)
                       or type(ch) is not str or ch not in channels for key, ch in value.items())):
            raise DataflowError('FENCED', 'Saved consumption differs from the original input channels')
        return value

    def _checkpoint_wait_notification(self):
        # Called under the same lock as pause/activity admission. This is live
        # control evidence only: no state, cursor or recovery promise is made.
        if not getattr(self, '_checkpoint_wait_requested', False):
            return None
        occurrence = min(getattr(self, '_checkpoint_finishes', ()), default=None)
        if occurrence is None and getattr(self, '_park_wait_authorized', False):
            # Retirement must wait for real admitted calls even when their
            # pending input is snapshot-safe. Unstarted restore inputs provide
            # no physical business-time evidence.
            live = set(getattr(self, '_checkpoint_business_calls', ()))
            live.update(key[0] for key, kernel in self.e._kernels.items()
                if key[1] == self.partition and kernel.business_call_activity
                and business_wait_mode(kernel._spec) == 'work_retirement')
            occurrence = min(live, default=None)
        signature = (getattr(self, '_activity_generation', 0), occurrence)
        previous = getattr(self, '_checkpoint_wait_signature', None)
        if signature == previous or occurrence is None and (previous is None or previous[1] is None):
            return None
        self._checkpoint_wait_signature = signature
        self._checkpoint_wait_sequence += 1
        if self._checkpoint_wait_sequence >= 2**63:
            raise DataflowError('BUDGET_EXCEEDED', 'finite checkpoint wait sequence exhausted')
        return {'activity_generation': signature[0], 'sequence': self._checkpoint_wait_sequence,
                'partition_id': self.partition, 'occurrence_id': occurrence}

    def _business_results(self, occurrence, kernel, results, *, finite_finish=False):
        """Observe actual next() calls under the original sealed wait capability.

        Yielded output/ACK backpressure never owns business time. Concurrent
        invocations separately retain their real physical-call evidence.
        """
        mode = 'finite_finish' if finite_finish else 'work_retirement'
        if (business_wait_mode(kernel._spec) != mode
                or not finite_finish and kernel.business_call_activity is not None):
            yield from results
            return
        active = self._checkpoint_finishes if finite_finish else self._checkpoint_business_calls
        iterator = iter(results)
        primary = None
        try:
            while True:
                with self._condition:
                    active.add(occurrence)
                    notice = self._checkpoint_wait_notification()
                failure = None
                try:
                    if notice is not None:
                        self._send('checkpoint_wait', notice)
                    result = next(iterator)
                except StopIteration:
                    return
                except BaseException as exc:
                    failure = exc
                    raise
                finally:
                    with self._condition:
                        active.discard(occurrence)
                        notice = self._checkpoint_wait_notification()
                    if notice is not None:
                        try:
                            self._send('checkpoint_wait', notice)
                        except BaseException as exc:
                            if failure is None:
                                raise
                            failure.add_note('Business wait cleanup failed: ' + str(exc))
                yield result
        except BaseException as exc:
            primary = exc
            raise
        finally:
            close = getattr(iterator, 'close', None)
            if close is not None:
                try:
                    close()
                except BaseException as exc:
                    if primary is None or isinstance(primary, GeneratorExit):
                        raise
                    primary.add_note('Business iterator close also failed: ' + str(exc))

    def _finite_finish_iterator(self, occurrence, kernel, port):
        iterator = iter(kernel.finish(port, wait_for_calls=False))
        if (business_wait_mode(kernel._spec) != 'finite_finish' or kernel.finish_replayable
                or not kernel._spec.inputs
                or any(p.requirement != 'finite_complete' for p in kernel._spec.inputs)):
            return iterator
        # The caller has observed the original finite input EOIs. Only actual
        # fold execution excludes time, never the consumer of a yielded result.
        return self._business_results(occurrence, kernel, iterator, finite_finish=True)

    def _acknowledge_delivery(self, command):
        delivery = command['delivery_id']
        phase = command.get('phase')
        entry = self._credits.get(delivery)
        if entry is None:
            if phase in self._settled_delivery_acks.get(delivery, ()):
                return
            raise DataflowError('INVALID_CONTRACT', 'ack does not name an outstanding delivery')
        lease, key = entry
        if key is not None:
            raise DataflowError('INVALID_CONTRACT', 'Peer acknowledgements require the physical delivery owner')
        if phase is not None:
            raise DataflowError('INVALID_CONTRACT', 'unknown delivery acknowledgement phase')
        if lease is not None:
            self.e._channels.release(lease)
        self._credits.pop(delivery)
        self._credit_payloads.pop(delivery, None)
        self._settled_delivery_acks[delivery] = (phase,)
        if len(self._settled_delivery_acks) > self.bounds.max_pending_events:
            del self._settled_delivery_acks[next(iter(self._settled_delivery_acks))]

    def _release_parked_custody(self, command):
        if (set(command) != {'kind', 'work_id', 'assignment_epoch', 'delivery_id', 'ref', 'cut_id', 'commit_id'}
                or any(type(command[key]) is not str or len(command[key]) != 64
                       or any(ch not in '0123456789abcdef' for ch in command[key])
                       for key in ('work_id', 'delivery_id', 'cut_id', 'commit_id'))
                or type(command['assignment_epoch']) is not int or type(command['ref']) is not dict):
            raise DataflowError('INVALID_CONTRACT', 'Invalid committed durable custody command')
        work, epoch = self._work_binding or (None, None)
        if (work is None or (work.work_id, epoch) != (command['work_id'], command['assignment_epoch'])
                or self._pending_completion_ref is None):
            raise DataflowError('FENCED', 'Committed custody belongs to another original producer')
        delivery = command['delivery_id']
        previous = self._parked_custody.get(delivery)
        if previous is not None:
            if previous != command:
                raise DataflowError('FENCED', 'Durable custody replay changes the original committed transfer')
            return
        payload = self._credit_payloads.get(delivery)
        lease, peer = self._credits.get(delivery, (None, None))
        spec = self._exchange.get(payload['edge_id']) if payload is not None else None
        if (payload is None or payload['block']['artifact'] != command['ref'] or lease is None or peer is not None
                or spec is None or spec.mode != 'durable_incremental'):
            raise DataflowError('FENCED', 'Committed custody does not match the original durable credit')
        self.e._channels.release(lease)
        del self._credits[delivery]
        del self._credit_payloads[delivery]
        self._parked_custody[delivery] = command

    def _validate_edge_control(self, command):
        """Check original control membership before queue/activity mutation."""
        kind = command['kind']
        if kind not in ('close_output', 'edge_eoi', 'input_drained', 'finite_input'):
            return
        edge_id = command.get('edge_id')
        edge = next((edge for edge in self.e._graph.edges if edge.edge_id == edge_id), None)
        if type(edge_id) is not str or edge is None:
            raise DataflowError('FENCED', 'Edge control has no original sealed edge')
        if kind == 'close_output':
            if edge.producer not in self.e._node_specs:
                raise DataflowError('FENCED', 'Output control is outside this original work')
            return
        spec = self._exchange.get(edge_id)
        if (spec is None or spec not in self.e._input_specs
                or edge.consumer not in self.e._node_specs or self.partition not in spec.consumer_partitions):
            raise DataflowError('FENCED', 'Input control is outside this original work')
        if kind == 'finite_input':
            if spec.mode != 'finite_sealed' or self._work_binding[0].chunk is not None:
                raise DataflowError('INVALID_CONTRACT', 'Finite input control requires its whole sealed input')
            from demiflow.execution.contracts.recovery_contract import identity
            try:
                ref = ArtifactRef(**command.get('seal_ref', {}))
            except (TypeError, ValueError) as error:
                raise DataflowError('INVALID_CONTRACT', 'Finite input control requires its original seal') from error
            from .whole_inputs import require_finite_input
            require_finite_input(self.services, spec, ref)
            if command.get('delivery_id') != identity([ref.digest, self.partition, 'scope-delivery']):
                raise DataflowError('FENCED', 'Finite delivery changed its original seal identity')
        elif (type(command.get('producer_partition')) is not str
                or command['producer_partition'] not in spec.producer_partitions):
            raise DataflowError('FENCED', 'Input control names an undeclared original producer')
        elif kind == 'input_drained' and edge_id not in self._closed_inputs:
            from .terminal_stop import authorized_ports
            if (edge.consumer, edge.input_port) not in authorized_ports(self):
                raise DataflowError('FENCED', 'Input drain precedes the original input stop')

    def _release_operator_custody(self, command):
        from ..contracts.operator_park import validate_operator_custody_command
        validate_operator_custody_command(command)
        delivery = command['delivery_id']
        previous = self._parked_custody.get(delivery)
        if previous is not None:
            if previous != command:
                raise DataflowError('FENCED', 'Independent custody retry changed its original command')
            self.e._transport.handoff_delivery(command)
            return
        operator = getattr(self.e, '_operator_checkpoint_work', None)
        payload = self._credit_payloads.get(delivery)
        lease, peer = self._credits.get(delivery, (None, None))
        if operator is None or payload is None or lease is None or peer is not None:
            raise DataflowError('FENCED', 'Independent custody lacks its original durable credit')
        operator.authorize_delivery_custody(command, payload)
        self.e._transport.handoff_delivery(command)
        del self._credits[delivery]
        del self._credit_payloads[delivery]
        self._parked_custody[delivery] = command

    def receive(self, command):
        from collections.abc import Mapping
        if not isinstance(command, Mapping) or type(command.get('kind')) is not str:
            raise DataflowError('INVALID_CONTRACT', 'Business command needs its original kind')
        kind = command['kind']
        if kind == 'request_work_frontier':
            from .work_frontier import receive_work_frontier
            return receive_work_frontier(self, command)
        if kind == 'terminal_satisfied':
            from .terminal_stop import receive_terminal_stop
            return receive_terminal_stop(self, command)
        if kind == 'cut':
            raise DataflowError('FENCED', 'A new boundary requires its original registered checkpoint_capture')
        if kind not in {'data', 'deliver_local', 'finite_input', 'edge_eoi', 'input_drained',
                        'close_output', 'satisfy', 'ack', 'parked_delivery_custody', 'operator_delivery_custody', 'park_policy',
                        'pause', 'park', 'resume', 'receipt', 'source_chunk_accepted', 'source_chunk_consumed'}:
            raise DataflowError('INVALID_CONTRACT', 'Unknown original business command')
        work, epoch = self._work_binding or (None, None)
        fields = (('producer_work_id', 'producer_assignment_epoch') if kind == 'deliver_local'
                  else ('work_id', 'assignment_epoch'))
        if (work is None or type(command.get(fields[1])) is not int
                or (command.get(fields[0]), command.get(fields[1])) != (work.work_id, epoch)):
            raise DataflowError('FENCED', 'Business command differs from this runner original work')
        # The inbound carrier keeps its envelope. This queue owns a shallow
        # command and can retire consumed locator fields without changing the
        # producer's block or the caller's command.
        if kind == 'data':
            return self._receive_queued_input(command)
        with self._condition:
            self._validate_edge_control(command)
            if (getattr(self, '_inputs_sealed', False)
                    and kind in ('data', 'finite_input', 'edge_eoi', 'input_drained')):
                if kind == 'finite_input' and self._already_adopted_finite(command):
                    # A restored adoption already accounted for the body. This
                    # live receiver still owes its first ACK on a new delivery.
                    self._ack_finite_delivery(command['delivery_id'])
                    return
                if kind in ('edge_eoi', 'input_drained'):
                    member = (command.get('edge_id'), command.get('producer_partition'))
                    known = self._finished_inputs if kind == 'edge_eoi' else self._drained_inputs
                    spec = self._exchange.get(member[0])
                    if (kind == 'edge_eoi' and spec is not None and spec.routing == 'forward'
                            and member[1] not in self._input_producers(member[0])
                            and command.get('target_partition') == self.partition
                            and command.get('route_epoch') == spec.route_epoch
                            and 'last_route_sequence' in command and command['last_route_sequence'] is None):
                        # Older senders also report empty tails to unreachable
                        # forward members. They grant no input/progress and
                        # cannot reopen this work after its real upstream ended.
                        return
                    if all(type(value) is str for value in member) and member in known:
                        if (spec is not None and spec in self.e._input_specs
                                and self.partition in spec.consumer_partitions and member[1] in spec.producer_partitions):
                            return  # The original input tail carried by recovery is already installed.
                raise DataflowError('FENCED', 'Delivery arrived after the authenticated input drain')
            generation = command.get('activity_generation')
            if 'activity_generation' in command:
                if (type(generation) is not int or not 0 < generation < 2**63
                        or generation <= getattr(self, '_activity_generation', 0)):
                    raise DataflowError('FENCED', 'worker activity generation is stale or invalid')
            if getattr(self, '_inputs_sealed', False) and kind == 'close_output':
                edge_id = command['edge_id']
                if edge_id in self._closed_outputs | self._emitted_eoi | self._reported_output_stops:
                    return  # The prior ordered tail already closed this exact output.
                edge = next((edge for edge in self.e._graph.edges if edge.edge_id == edge_id), None)
                if (edge is not None and {edge.producer, edge.consumer} <= self._finished
                        and {edge.producer, edge.consumer} <= self.e._node_specs.keys()
                        and (edge_id, self.partition) in self._finished_inputs):
                    return  # A fused internal edge's real EOI already ended both nodes.
                raise DataflowError('FENCED', 'Output close arrived after the authenticated work boundary')
            if kind == 'satisfy':
                terminals = {occ for occ, node in self.e._node_specs.items() if node.kind == 'terminal'}
                if not terminals or (getattr(self, '_inputs_sealed', False) and terminals <= self._finished):
                    # The last terminal delivery can reach the driver after
                    # this work has sealed its real completion and exited.
                    # Its broadcast also reaches workers without a terminal;
                    # neither case creates a new business obligation.
                    return
            if kind == 'ack':
                self._acknowledge_delivery(command)
            elif kind == 'parked_delivery_custody':
                self._release_parked_custody(command)
            elif kind == 'operator_delivery_custody':
                self._release_operator_custody(command)
            elif kind == 'park_policy':
                operator = getattr(self.e, '_operator_checkpoint_work', None)
                if operator is not None:
                    operator.check_idle_capacity()
                retained = command.get('retain_consumed', ())
                if (type(retained) not in (list, tuple)
                        or len(retained) > self.bounds.max_pending_events
                        or any(type(key) is not str or len(key) != 64
                               or any(ch not in '0123456789abcdef' for ch in key) for key in retained)):
                    raise DataflowError('INVALID_CONTRACT', 'Park policy requires bounded original delivery identities')
                consumed = {key: self._consumed_deliveries[key] for key in retained
                            if key in self._consumed_deliveries}
                self._park_wait_authorized = True
                self._park_mode = True
                self._source_quantum = self._source_park_quantum
                self._consumed_deliveries = consumed
                self._idle_sent = False
            elif kind in ('pause', 'park'):
                self._source_checkpoint_paused = False
                self._park_requested = kind == 'park'
                self._paused = True
                self._checkpoint_wait_requested = True
                self._idle_sent = False
            elif kind in ('resume', 'receipt'):
                if len(self._cut_controls) >= 2:
                    raise DataflowError('BUDGET_EXCEEDED', 'worker cut control queue exceeds its bound')
                # Resume is a business safe-point command. It must not mutate
                # source permission while an original callback/capture runs,
                # or overtake a previously received cut receipt.
                # Registered capture has its own original physical slot;
                # these commands neither allocate a capture nor run storage.
                self._cut_controls.append(command)
                self._frame_metadata_bytes = None
                self._idle_sent = False
            else:
                if len(self._queue) >= self.bounds.max_pending_events:
                    raise DataflowError('BUDGET_EXCEEDED', 'worker input queue exceeds credit')
                queued_bytes = self._queued_command_bytes(command)
                if kind in ('close_output', 'satisfy'):
                    self._queue.appendleft(command)
                else:
                    self._queue.append(command)
                self._queue_metadata_bytes = getattr(self, '_queue_metadata_bytes', 0) + queued_bytes
                self._frame_metadata_bytes = None
                self._idle_sent = False
            if generation is not None:
                self._activity_generation = generation
            self._wake_generation += 1
            self._condition.notify_all()
            notice = self._checkpoint_wait_notification()
        # A blocked business fold cannot stop its control thread acknowledging
        # pause. Conversely, mailbox backpressure must not hold this lock.
        if notice is not None:
            self._send('checkpoint_wait', notice)

    def _admit_source_window(self, size):
        from demiflow.execution.contracts.record_codec import admit_workspace
        self._frame_call(admit_workspace, size, self.bounds)
        self._frame_metadata_bytes = None

    def _source_output_ready(self, source):
        # Do not pin a source cursor in publish while its single receiver
        # needs the preceding source checkpoint to return credit. This hint
        # never chooses a route or reserves space. On an empty channel let
        # the first real row determine whether it fits, as in parked work.
        if not self._credits and not self._delivery_blocks:
            return True
        from ..exchange.streams import exchange_stream_targets
        for edge in self._outgoing.get(source, ()):
            if edge.consumer in self.e._node_specs or edge.edge_id in self._closed_outputs:
                continue
            spec = self._exchange[edge.edge_id]
            if spec.mode != 'memory_incremental':
                continue
            readers = exchange_stream_targets(spec, self.partition)
            if len(readers) != 1:
                continue
            if len(self._credits) >= self._credit_limit or not self.e._transport.has_capacity:
                return False
            target, = readers
            credit = self.e._channels.live_credit(spec.channel_id, target)
            if credit is not None:
                rows, size = self._delivery_blocks.pending_usage(edge.edge_id, target, spec.route_epoch)
                if credit[0] <= rows or credit[1] - size < self.bounds.max_row_bytes:
                    return False
        return True

    def _before_source_read(self, *, source=None):
        unit = (getattr(self, '_operator_units', None) or {}).get(source)
        if unit is not None:
            if unit.source_window is None:
                raise DataflowError('FENCED', 'Source unit lacks its original window owner')
            with unit.slot.lock:
                ready = unit.ready_for_input() and unit.source_window.can_read()
            if not ready and self._park_mode:
                # A bounded phase has exhausted its current local window.
                # Saving remains asynchronous; quiet_heads waits for the actual
                # confirmation before the original driver may retire this work.
                self._paused = True
            # A parked plan can still have live memory streams before a
            # finite writer. Keep the cursor at a save boundary while their
            # reader waits for this source's preceding confirmed output.
            return ready and self._source_output_ready(source)
        if self._source_window.can_read():
            return True
        self._paused = True
        self._flush_metrics()
        return False

    def _after_source_accept(self, record, *, source=None):
        unit = (getattr(self, '_operator_units', None) or {}).get(source)
        if unit is None:
            self._source_window.accept(record)
        else:
            with unit.slot.lock:
                unit.source_window.accept(record)
        self._frame_metadata_bytes = None

    def _resume_business(self, command):
        """Apply original resume facts under the same lock as a business step."""
        with self._condition:
            quantum = self._source_quantum
            if 'durable_peers_live' in command:
                live = command['durable_peers_live']
                if type(live) is not bool or live and self._park_mode:
                    raise DataflowError('INVALID_CONTRACT', 'invalid durable peer residency')
                # The sole driver sends this only after activating every
                # stage in the one admitted cohort. Live peers replenish
                # the original channel/aggregate credits through real ACKs;
                # no worst-case parked byte window needs a forced cut.
                # Original credit checks and unconfirmed source bounds are
                # unchanged. Absent/parked peers keep the conservative cap.
                quantum = (self._source_live_quantum
                    if live else self._source_park_quantum)
            observation_rows = command.get('observation_rows', 0)
            if type(observation_rows) is not int or not 0 <= observation_rows < 2**63:
                raise DataflowError('INVALID_CONTRACT', 'invalid progress observation interval')
            publishing = command.get('publishing', False)
            if type(publishing) is not bool:
                raise DataflowError('INVALID_CONTRACT', 'invalid publication overlap flag')
            from demiflow.execution.contracts.execution_shares import decode_source_window_grant
            payload = command.get('source_credit')
            independent = getattr(self, '_operator_units', None) is not None
            parked_after_send = (independent and self._park_requested
                and command.get('activity_generation', 0) < self._activity_generation)
            grant = None if payload is None or independent else decode_source_window_grant(payload, bounds=self.bounds)
            if grant is not None and not self._source_splits:
                raise DataflowError('FENCED', 'A source-free work cannot receive a source grant')
            candidate = self._source_window._prepare_install(grant)
            # The output window validates its complete candidate before its
            # own mutation. No source permission or runner state changes until
            # every resume field, original grant and output projection passed.
            self._restore_output_holds(command)
            if independent:
                from .source_chunks import install_operator_source_credits
                install_operator_source_credits(self, payload)
            else:
                self._source_window._install_prepared(candidate)
            self._source_checkpoint_paused = False
            self._source_quantum = quantum
            self._observation_rows = observation_rows
            self._publication_overlap = publishing
            self._park_requested = parked_after_send
            self._source_rows_since_cut = 0
            # Resume can carry only a new source grant, or follow a capture
            # while business has already advanced. Only its original ACK
            # prefix may retire individual consumed-delivery descriptors.
            self._paused = parked_after_send
            self._checkpoint_wait_requested = parked_after_send
            self._checkpoint_wait_signature = None
            self._idle_sent = False
            self._cut = None
            self._frame_metadata_bytes = None
            self._sealed_cut = None

    def _receive_queued_input(self, command):
        from .receiver_admission import QueuedInput
        command = QueuedInput(command)
        with self._condition:
            if self._inputs_sealed:
                raise DataflowError('FENCED', 'Delivery arrived after the authenticated input drain')
            generation = command.get('activity_generation')
            if 'activity_generation' in command:
                if (type(generation) is not int or not 0 < generation < 2**63
                        or generation <= self._activity_generation):
                    raise DataflowError('FENCED', 'worker activity generation is stale or invalid')
            receipt, _ = self._receiver_admission.offer(command)
            # A valid capacity deferral is activity. A malformed/rebound
            # offer must leave the original generation and notification intact.
            if generation is not None:
                self._activity_generation = generation
            self._wake_generation += 1
            self._condition.notify_all()
        self._send('ack', receipt)
        return receipt

    def _run(self):
        try:
            import os
            identity = {'worker_process_id': os.getpid(), 'runner_thread_id': threading.get_native_id()}
            self.e._publish_work_started(self.e._event('work_started', payload=identity,
                                                        work_binding=self._work_binding))
            while not self.e._cancel_event.is_set() and not self._business_failed:
                with self._condition:
                    # Recovery may already own replayable output. A missing
                    # route is not permission to start sending via the Driver.
                    if self.e._waiting_routes is not None:
                        self._condition.wait(.05)
                        continue
                    generation = self._wake_generation
                processed = self._step_ready()
                reason = self._drained_reason if self._storage_pause_id is None else None
                if reason is not None:
                    operator_work = getattr(self.e, '_operator_checkpoint_work', None)
                    if operator_work is not None and not operator_work.finalized():
                        # Business is naturally drained. Keep its original
                        # control pump and single Saver alive until the last
                        # independent local receipts arrive. No new round or
                        # all-unit snapshot is requested here.
                        with self._condition:
                            if not self.e._cancel_event.is_set():
                                self._condition.wait(.01)
                        continue
                    try:
                        completion = self.capture_work_completion(reason=reason)
                    except DataflowError as exc:
                        if (exc.code == 'CAPACITY_PENDING' and exc.retryable
                                and exc.context.get('transport_publication_pending')):
                            # The original peer has installed no output yet.
                            # A previous native view is physically closing on
                            # its service thread. Keep the same finished work
                            # and let control/cancellation progress before retry.
                            with self._condition:
                                if not self.e._cancel_event.is_set():
                                    self._condition.wait(.005)
                            continue
                        with self._condition:
                            # A command may arrive between step and capture.
                            # Process it in the old order unless this was an
                            # actually missing proof at the final frontier.
                            if self._storage_pause_id is not None and exc.code == 'CAPACITY_PENDING':
                                self._drained_reason = None
                                continue
                            if exc.code != 'CAPACITY_PENDING' or self._whole_drained():
                                raise
                            self._drained_reason = None
                        continue
                    if not self.e._cancel_event.is_set():
                        self.e._mark_work_finished(self._work_binding)
                        from demiflow.execution.contracts.dataflow import WorkCompletion
                        if type(completion) is WorkCompletion:
                            from demiflow.execution.contracts.dataflow_codec import encode_wire
                            from demiflow.execution.contracts.record_codec import admit_workspace, decode_metadata
                            from demiflow.execution.contracts.control_memory import owned_control_memory
                            held = owned_control_memory(completion, maximum=self.bounds.max_resident_bytes,
                                                        unique=True, retained_only=True)
                            self._frame_call(admit_workspace, 4 * held, self.bounds)
                            raw = encode_wire(completion, type_name='WorkCompletion', bounds=self.bounds)
                            payload = self._frame_call(decode_metadata, raw, self.bounds, _frame_retained=held)
                            self._send('work_finished', {'completion_wire': payload})
                        else:
                            self._send('work_finished', ref=completion)
                        self.e._publish_checkpoint_work_completion(self._work_binding, completion)
                    return
                if not processed:
                    with self._condition:
                        # A command/credit/native completion can notify after
                        # step saw no work but before this wait acquires the
                        # lock. Remember that wake instead of sleeping over it.
                        if (generation == self._wake_generation
                                and not self.e._cancel_event.is_set()):
                            self._condition.wait(None if self._storage_pause_ready else
                                                 self._delivery_blocks.wait_timeout(.005))
        except BaseException as exc:
            try:
                if not self.e._cancel_event.is_set():
                    from demiflow.execution.contracts.dataflow_failures import failure_payload
                    self._send('failure', failure_payload(exc, builtin_base=True))
            finally:
                # The data-only failure already owns the public diagnostic.
                # Dead traceback frames must not keep borrowed input alive
                # through exception/Future cycles after the callback exited.
                # clear_frames leaves still-executing child frames untouched.
                import traceback
                traceback.clear_frames(exc.__traceback__)
        finally:
            self._storage_run_exited = True
            self.e._wake_storage()

    def request_storage_pause(self, pause_id):
        with self._condition:
            if self._storage_pause_id not in (None, pause_id):
                raise DataflowError('FENCED', 'Runner storage pause changed its original identity')
            self._storage_pause_id = pause_id
            self._storage_pause_ready = False
            self._storage_pause_candidate = False
        self.wake()

    def resume_storage(self, pause_id):
        with self._condition:
            if self._storage_pause_id != pause_id:
                raise DataflowError('FENCED', 'Runner storage resume differs from its original pause')
            self._storage_pause_id = None
            self._storage_pause_ready = False
            self._storage_pause_candidate = False
        self.wake()

    def _suspend_storage_readers(self):
        for reader in self._source_readers.values():
            suspend = getattr(reader, 'suspend_storage', None)
            if suspend is not None:
                suspend()
        self._finite_input.close()  # Original positions/immutable members survive.
        if self._checkpoint_replay is not None:
            self._checkpoint_replay.suspend_storage()

    def prepare_storage_pause(self):
        if self._business_owner is not None and threading.current_thread() is not self._business_owner.thread:
            if not self._business_owner.done.is_set():
                # The live loop publishes readiness after suspending its
                # readers and leaving its frame scope, then awaits resume.
                return self._storage_pause_ready
            # Exited business still uses its original cleanup slot. Consume
            # that result even when its callback has already set readiness.
            done, result = self._business_owner.poll(('source-suspend', self._storage_pause_id),
                                                    self._prepare_storage_pause_owned)
            return done and result
        return self._prepare_storage_pause_owned()

    def _prepare_storage_pause_owned(self):
        if self._storage_pause_ready:
            return True
        # The natural business loop may already have returned. The service
        # can close its known suspended readers only after actual call exit,
        # under the same step exclusion, without restarting any business.
        if not self._storage_run_exited or not self._step_lock.acquire(blocking=False):
            return False
        try:
            if (self._active_finishes or getattr(self, '_delivery_blocks', None)
                    or getattr(self, '_active_graph', None) is not None
                    or getattr(self, '_active_input_handoff', None) is not None
                    or getattr(self, '_active_source', None) is not None
                    or getattr(self, '_active_delivery', None) is not None
                    or getattr(self, '_active_kernel', None) is not None
                    or any(kernel.physical_calls_pending for kernel in self.e._kernels.values())):
                return False
            self._suspend_storage_readers()
            self._storage_pause_ready = self._storage_pause_id is not None
            return self._storage_pause_ready
        finally:
            self._step_lock.release()

    def _drain_storage_pause(self, *, max_records, deadline_ms, _deadline=None):
        deadline = time.monotonic() + deadline_ms / 1000 if _deadline is None else _deadline
        if self._storage_pause_ready:
            return WorkerStep(processed=0, blocked=True, end_of_input=False, events=())
        processed = 0
        if ((self._sealed_cut is not None or self._paused and self._idle_sent)
                and (self._active_finishes or any(kernel.physical_calls_pending for kernel in self.e._kernels.values()))):
            # A storage request does not reopen a previously sealed business
            # frontier. Its driver can cancel this pause and resume the same
            # physical lease if that frontier cannot yet drain.
            return WorkerStep(processed=0, blocked=True, end_of_input=False, events=())
        for (occurrence, _), kernel in self.e._kernels.items():
            if occurrence in self._finished or occurrence in getattr(self, '_stopping_nodes', ()):
                continue
            if processed >= max_records or time.monotonic() >= deadline:
                break
            ready = getattr(kernel, 'poll_ready', None)
            if ready is not None and not ready(allow_batch=False):
                continue
            if not self._start_kernel(occurrence, kernel, allow_batch=False):
                continue
            processed += self._advance_kernel(max_records=max_records-processed, deadline=deadline)
            if self._active_kernel is not None:
                return WorkerStep(processed, not bool(processed), False, ())
        # Existing finite folds may own a read stream across yields. Continue
        # only these admitted iterators; do not start another fold/input read.
        if self._active_finishes and processed < max_records and time.monotonic() < deadline:
            processed += self._advance_input_completions(max_records=max_records-processed,
                deadline_ms=deadline_ms, drain_only=True, _deadline=deadline)
        self._flush_delivery_blocks(reason='pause')
        if (not self._active_finishes and self._read_batch is None
                and getattr(self, '_active_graph', None) is None
                and getattr(self, '_active_input_handoff', None) is None
                and getattr(self, '_active_source', None) is None
                and getattr(self, '_active_delivery', None) is None
                and getattr(self, '_active_kernel', None) is None
                and not any(kernel.physical_calls_pending for kernel in self.e._kernels.values())):
            self._suspend_storage_readers()
            self._storage_pause_candidate = True
        return WorkerStep(processed=processed, blocked=not bool(processed), end_of_input=False, events=())

    def _peer_read_workspace(self, locator, spec):
        """Pure grouping quote; actual reads revalidate and admit via 11."""
        requirement = spec.transport_requirement if spec is not None else 'any'
        from demiflow.execution.exchange.dataflow_transport import peer_read_resident_bytes
        return peer_read_resident_bytes(locator, receiver=self._peer.endpoint,
            transport=self._peer, requirement=requirement)

    def _ready_peer_commands(self):
        """Metadata-only selection; never dequeue or read future payloads."""
        from demiflow.execution.contracts.transport import validate_peer_locator
        from demiflow.execution.exchange.dataflow_transport import select_transport
        result, owner, size, physical, rows, limit = [], None, 0, 0, 0, MAX_PEER_BATCH
        if self._checkpoint_window is not None:
            return result
        work, epoch = self._work_binding
        available = self.e._frame_workspace.query()
        with self._condition:
            if self._storage_pause_id is not None or self._sealed_cut is not None or self._cut_controls or self._replaying_checkpoint:
                return result
            for command in islice(self._queue, MAX_PEER_BATCH):
                peer = command.get('block', {}).get('peer')
                if command.get('kind') != 'data' or not isinstance(peer, Mapping):
                    break
                limit = min(limit, peer_batch_limit(peer))
                if len(result) >= limit:
                    break
                spec = self._exchange.get(command.get('edge_id'))
                if spec is None or spec.mode != 'memory_incremental':
                    break
                if (command.get('work_id'), command.get('assignment_epoch')) != (work.work_id, epoch):
                    break
                producer = validate_peer_locator(peer)
                binding = self.e._transport_inputs.get((work.work_id, epoch, spec.edge_id, producer.identity))
                if binding is None or binding[1] != producer:
                    break
                carrier = select_transport(mode=spec.mode, producer=producer, consumer=self._peer.endpoint,
                    format=peer['format'], size_bytes=peer['bytes'], offers=peer['offers'],
                    direct_ready=False, independent_progress=True, shared_allowed=binding[2],
                    shared_budget_fits=True, tcp_budget_fits=spec.transport_requirement == 'any',
                    shm_min_bytes=self.e.assignment.exchange_shared_min_bytes,
                    requirement=spec.transport_requirement)
                if carrier == 'pending':
                    break
                current = (command.get('edge_id'), command.get('producer_partition'),
                    command.get('route_epoch'), work.work_id, epoch, producer.identity, carrier,
                    peer.get('tcp'), peer.get('local'))
                count = peer.get('bytes')
                block_rows = command['block'].get('row_count')
                if (type(count) is not int or count < 0 or count > self.bounds.max_batch_bytes
                        or type(block_rows) is not int or block_rows < 0):
                    break
                cost = self._peer_read_workspace(peer, spec)
                if ((owner is not None and current != owner)
                        or len(result) >= self.bounds.max_pending_events
                        or rows + block_rows > spec.credit_rows
                        or size + count > min(spec.credit_bytes, self.bounds.max_batch_bytes)
                        or physical + cost > min(available, self.bounds.max_resident_bytes)):
                    break
                owner = current
                result.append(command)
                size += count
                physical += cost
                rows += block_rows
        return result

    def _step_ready(self):
        if (getattr(self, '_active_delivery', None) is not None
                or getattr(self, '_active_kernel', None) is not None
                or getattr(self, '_active_input_handoff', None) is not None
                or getattr(self, '_active_source', None) is not None):
            return self.step(max_records=1, deadline_ms=50).processed
        commands = self._ready_peer_commands()
        if len(commands) < 2:
            return self.step(max_records=1, deadline_ms=50).processed
        work, epoch = self._work_binding
        releases = tuple(self.e._transport.consumer(command, owner=(work.work_id, epoch),
                        rows=command['block']['row_count']) for command in commands)
        frames = read_peer_many(tuple(command['block']['peer'] for command in commands),
            bounds=self.bounds, receiver=self._peer.endpoint, transport=self._peer,
            deadline_ms=self.bounds.timeout_ms, release_callbacks=tuple(state.release for state in releases),
            requirement=self._exchange[commands[0]['edge_id']].transport_requirement, frame_call=self._frame_call)
        self._read_batch = [commands, frames, 0, releases]
        self._frame_metadata_bytes = None
        processed, deadline = 0, time.monotonic() + .05
        try:
            for command in commands:
                if self.e._cancel_event.is_set() or time.monotonic() >= deadline:
                    break
                with self._condition:
                    if not self._queue or self._queue[0] is not command:
                        break  # A priority close/satisfy command must run first.
                before = self._read_batch[2]
                remaining_ms = int((deadline - time.monotonic()) * 1000)
                if remaining_ms <= 0:
                    break
                processed += self.step(max_records=1, deadline_ms=remaining_ms).processed
                if (getattr(self, '_active_delivery', None) is not None
                        or getattr(self, '_active_kernel', None) is not None
                        or getattr(self, '_active_input_handoff', None) is not None
                        or getattr(self, '_active_source', None) is not None):
                    break
                if self._read_batch is None or self._read_batch[2] == before:
                    break  # Control arrived between the head check and dequeue.
        finally:
            self._read_batch = None
            self._frame_metadata_bytes = None
            frames.close()
        return processed

    def _advance_join_probe(self, source, split_id, *, max_records, deadline):
        """Resume the original probe one actually transferred row at a time."""
        _, _, join, scan = self._join_probe
        if self._join_probe_values is None:
            kernel = self.e._kernels[(join, self.partition)]
            self._join_probe_values = kernel.fixed_probe_values(scan.dtype)
            if self._join_probe_values is None:
                scan.close()
                self._join_probe = None
                return None
        available_rows, available_bytes = self._source_window.available()
        rows = min(max_records, available_rows, self._source_quantum if self._source_overlap else
                   self._source_quantum - self._source_rows_since_cut)
        window = self._checkpoint_window
        if window is not None:
            rows = min(rows, window.spec.admission_units)
        if rows <= 0 or available_bytes <= 0 or time.monotonic() >= deadline:
            return 0
        reservations = self._reserve_checkpoint_entry((source, None), rows=rows)
        if window is not None and reservations is None:
            return 0
        try:
            self._start_input_handoff(self._source_readers[split_id], source,
                lambda owner: self._probe_steps(owner, source, split_id, join, scan, rows, reservations))
        except BaseException:
            for reservation in reversed(reservations or ()):
                window.undo_empty(reservation)
            raise
        return self._advance_input_handoff(max_records=max_records, deadline=deadline)

    def _probe_steps(self, owner, source, split_id, join, scan, maximum, reservations):
        remaining = list(reservations or ())
        try:
            yield from self._probe_rows(owner, source, split_id, join, scan, maximum, remaining)
        finally:
            for reservation in reversed(remaining):
                self._checkpoint_window.undo_empty(reservation)

    def _probe_rows(self, owner, source, split_id, join, scan, maximum, remaining):
        from demiflow.operators.relational import matching_indices
        from demiflow.execution.pipeline.run_context import source_run_scope
        from demiflow.execution.contracts.record_codec import admit_workspace
        rows = self._source_quantum if self._source_overlap else self._source_quantum-self._source_rows_since_cut
        available_rows, available_bytes = self._source_window.available()
        rows = min(rows, available_rows, maximum)
        if rows <= 0 or available_bytes <= 0:
            return 0
        with source_run_scope(self.e._source_run):
            step = scan.next_probe(rows, min(self.bounds.max_batch_bytes, available_bytes))
        if step is None:
            self._finish_source_split(split_id, source)
            return 1
        item, count, charged = step
        if not count:
            return 1  # A bounded original replay advance, without a new row.
        fragment, offset, batch = item
        matched = matching_indices(batch.column(0), self._join_probe_values)
        owner._native_values.replace((batch, matched))
        self._frame_call(admit_workspace, 0, self.bounds)
        self._source_window.accept_slice(count, charged)
        self._frame_metadata_bytes = None
        self._next_metric(source, 'rows_output', count)
        if self._track_input_progress:
            self._next_metric(join, 'rows_input', count)
        records = scan.matched_records(fragment, offset, batch, matched)
        cursor = 0
        try:
            from .checkpoint_window import growth_scope
            for index in range(count):
                reservation = remaining.pop(0) if remaining else None
                owner.reservation, owner.empty = reservation, False
                if cursor < len(matched) and matched[cursor].as_py() == index:
                    owner.retain(next(records))
                    self._frame_call(admit_workspace, 0, self.bounds)
                    with growth_scope(reservation):
                        yield from self._output_steps(source, owner.record)
                    owner.record = None
                    cursor += 1
                else:
                    self._metrics[source]['rows_output'] = self._next_metric(source, 'rows_output', 1)
                    self._note_input(join, 1)
                    self._dirty_metrics.update((source, join))
                owner.reader.acknowledge_native_rows(1)
                if reservation is not None:
                    reservation.release()
                    owner.reservation = None
                self._source_rows_since_cut += 1
                yield 1
        finally:
            records.close()
            batch = matched = item = None
            owner._native_values.close()
        if not self._source_overlap and self._source_rows_since_cut >= self._source_quantum:
            self._source_checkpoint_paused = self._paused = True
            self._flush_metrics()

    def _accept_arrow_result(self, terminal_occurrence, batch, *, positions, producer,
                             source_split, version):
        holder = SuspendedRecords()
        holder._init_record_roots(self)
        native = SuspendedNative(self)
        pending = getattr(self, '_arrow_pending_roots', None)
        if pending is None:
            pending = self._arrow_pending_roots = []
        pending.append((holder, native))
        self._arrow_current_records, self._arrow_current_native = holder, native
        native.replace((batch, positions))
        result = self._accept_arrow_result_owned(terminal_occurrence, batch, positions=positions,
            producer=producer, source_split=source_split, version=version)
        holder.native_records = ()
        native.close()
        pending.remove((holder, native))
        self._arrow_current_records = self._arrow_current_native = None
        return result

    def _accept_arrow_result_owned(self, terminal_occurrence, batch, *, positions, producer,
                                   source_split, version):
        """Seal each ordered output batch once and advertise that same leaf under ACK credit."""
        import pyarrow as pa
        from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
        from demiflow.execution.contracts.record_codec import admit_workspace
        from demiflow.execution.outputs.arrow_rows import pack_result, validate_row_sizes
        from demiflow.execution.storage.record_schema import RecordSchemas
        caps = sealed_execution_ceilings(self.e._graph)
        row_budget = min(self.bounds.max_row_bytes, producer.kernel.output_bound_bytes or self.bounds.max_row_bytes)
        validate_row_sizes(batch, row_budget)
        if not batch.num_rows:
            return
        self._next_metric(terminal_occurrence, 'rows_output', batch.num_rows)
        if self._track_input_progress:
            self._next_metric(terminal_occurrence, 'rows_input', batch.num_rows)
        if self._terminal_schema_ref is None:
            self._terminal_schema_ref = RecordSchemas(self.services).put(batch.schema)
            self._set_terminal_columns(batch.schema, schema=True)
        size_limit = min(self.bounds.max_batch_bytes, caps.get('inflight_bytes', self.bounds.max_batch_bytes))
        start = 0
        while start < batch.num_rows:
            count = min(batch.num_rows - start, caps.get('inflight_rows', batch.num_rows))
            while True:
                packed = pack_result(batch.slice(start, count), positions.slice(start, count),
                    source_id=source_split.source_id, split_id=source_split.split_id, version=version,
                    occurrence=producer.occurrence_id, sequence=self._terminal_rows, bounds=self.bounds)
                size = pa.ipc.get_record_batch_size(packed) + len(packed.schema.serialize()) + 8
                if size <= size_limit:
                    from .arrow_output import native_arrow_records
                    try:
                        native = native_arrow_records(packed, schema_ref=self._terminal_schema_ref,
                            bounds=self.bounds, admit=lambda size: self._frame_call(admit_workspace, size, self.bounds))
                        if native is not None:
                            self._arrow_current_records.native_records = native
                        break
                    except DataflowError as error:
                        if error.code != 'BUDGET_EXCEEDED' or count == 1:
                            raise
                elif count == 1:
                    raise DataflowError('BUDGET_EXCEEDED', 'terminal Arrow row exceeds admitted transfer bytes')
                count //= 2
            # Only one leased IPC leaf may await acknowledgement. Cursor movement
            # and cuts outside this call observe the complete processed source prefix.
            deadline = time.monotonic() + self.bounds.timeout_ms / 1000
            with self._condition:
                while self._credits:
                    if self.e._cancel_event.is_set():
                        raise DataflowError('CANCELLED', 'business execution cancelled')
                    if time.monotonic() >= deadline:
                        raise DataflowError('DEADLINE_EXCEEDED', 'terminal Arrow delivery credit deadline')
                    self._condition.wait(.01)
            self.services.check_stop()
            self._frame_call(admit_workspace,
                65536 if native is not None else packed.get_total_buffer_size() + 2 * size + 65536,
                self.bounds)
            first = self._terminal_rows
            ref = self._terminal_blocks.append_arrow_batch(packed, durable=native is None)
            self._terminal_rows, self._terminal_bytes = self._terminal_blocks.rows, self._terminal_blocks.bytes
            if native is None:
                delivery = self.e._next_operation_id('terminal')
                with self._condition:
                    self._credits[delivery] = (None, None)
                self._send('terminal', {'delivery_id': delivery, 'producer_partition': self.partition,
                    'result_batch': _artifact_json(ref), 'rows': count, 'sequence': first,
                    'schema_ref': _artifact_json(self._terminal_schema_ref)})
                self._terminal_delivery_sequence = first + count
            else:
                # The original blocks owner holds this native prefix for
                # capture; live output borrows those same calculated buffers.
                self._arrow_output_metadata_bytes = 0
                self._arrow_output_records, self._arrow_output_owner = native, packed
                offset, prefix = 0, len(native)
                while offset < len(native):
                    try:
                        self._publish_records(native[offset:offset + prefix], edge=None, spec=None,
                            target=None, delivery=None, first_sequence=None, last_sequence=None,
                            output_releases=())
                    except DataflowError as error:
                        split = error.context.get('delivery_split_at')
                        if error.code != 'CAPACITY_PENDING' or not isinstance(split, int) or not 0 < split < prefix:
                            raise
                        prefix = split
                        continue
                    offset += prefix
                    prefix = min(prefix, len(native) - offset)
            self._note_input(terminal_occurrence, count)
            self._metrics[terminal_occurrence]['rows_output'] = self._next_metric(terminal_occurrence, 'rows_output', count)
            self._dirty_metrics.add(terminal_occurrence)
            native = packed = None
            self._arrow_current_records.native_records = ()
            self._arrow_output_records = ()
            self._arrow_output_owner = None
            self._arrow_output_metadata_bytes = 0
            start += count

    def step(self, *, max_records, deadline_ms):
        with self._step_lock, self.e._frame_workspace.business_scope():
            # Local direct progress and the existing runner share this lock.
            # Once either caller fails, the other cannot resume the now-closed
            # business iterator while the original error reaches the Driver.
            # Keep no exception/traceback owner; cancellation still owns cleanup.
            if getattr(self, '_business_failed', False):
                return WorkerStep(0, True, False, ())
            try:
                from .terminal_stop import apply_authorized_closes
                apply_authorized_closes(self)
                from .work_frontier import publish_frontiers
                replay = getattr(self, '_operator_replay', None)
                if (replay is not None and not replay.closed
                        and (self._storage_pause_id is None or self._active_graph is not None)):
                    # Local replay bypasses _step_owned. A partial block must
                    # still release its output window when the deadline expires.
                    self._flush_delivery_blocks(reason='latency')
                    count = replay.step()
                    result = WorkerStep(count or 0, not bool(count), False, ())
                elif publish_frontiers(self):
                    result = WorkerStep(0, True, False, ())
                else:
                    result = self._step_owned(max_records=max_records, deadline_ms=deadline_ms)
                    publish_frontiers(self)
            except BaseException as error:
                if not isinstance(error, DataflowError) or error.code != 'CAPACITY_PENDING':
                    self._business_failed = True
                raise
            finally:
                delivery = getattr(self, '_active_delivery', None)
                self._active_command = None if delivery is None else delivery.command
                self._frame_metadata_bytes = None
            from demiflow.execution.contracts.record_codec import admit_workspace
            self._frame_call(admit_workspace, 0, self.bounds)
        # The original business stack and its temporary workspace have exited.
        # Merely setting the pause flag or cancelling a Future proves neither.
        with self._condition:
            if self._storage_pause_candidate and self._storage_pause_id is not None:
                self._storage_pause_ready = True
        if self._storage_pause_ready:
            self.e._wake_storage()
        admission = getattr(self, '_receiver_admission', None)
        if admission is not None:
            with self._condition:
                capacity = admission.capacity()
                peers = (self._direct.capacity_waiters() if capacity is not None
                         and getattr(self, '_direct', None) is not None else ())
            if peers:
                for grant in peers:
                    self._peer.control.send(grant, capacity)
            elif capacity is not None:
                self._send('ack', capacity)
        return result

    @property
    def _source_overlap(self):
        return self._publication_overlap or self._async_capture

    def captured_progress(self):
        """A fixed candidate allows progress within the unchanged hard credit."""
        with self._condition:
            self._async_capture = True
            if (self._source_checkpoint_paused and not self._park_requested
                    and self._cut is None and self._sealed_cut is None):
                self._source_checkpoint_paused = False
                self._paused = False
                self._idle_sent = False
        self.wake()

    def _step_owned(self, *, max_records, deadline_ms):
        if (type(max_records) is not int or not 0 < max_records < 2**63
                or type(deadline_ms) is not int or not 0 < deadline_ms < 2**63):
            raise DataflowError('INVALID_CONTRACT', 'step budgets must be positive')
        deadline = time.monotonic() + deadline_ms / 1000
        processed = 0
        if (getattr(self, '_active_kernel', None) is not None
                or getattr(self, '_active_delivery', None) is not None
                or getattr(self, '_active_input_handoff', None) is not None
                or getattr(self, '_active_source', None) is not None):
            # These commands already occupy the original priority head. A
            # suspended multi-output iterator must not hide downstream stop
            # until that possibly unbounded iterator reaches EOF.
            with self._condition:
                command = (self._queue[0] if self._queue
                    and self._queue[0]['kind'] in ('close_output', 'satisfy') else None)
                if command is not None:
                    self.services.check_stop()
                    self._remove_queued(command)
                    self._active_command = command
            if command is not None:
                self._apply_output_stop(command)
                return WorkerStep(1, False, False, ())
            # Continuations return before the normal end-of-step flush. Give
            # their buffered outputs the same latency bound before resuming
            # a slow generator, after priority close commands have been handled.
            self._flush_delivery_blocks(reason='latency')
        if getattr(self, '_active_kernel', None) is not None:
            processed = self._advance_kernel(max_records=max_records, deadline=deadline)
            return WorkerStep(processed, not bool(processed), False, ())
        if getattr(self, '_active_delivery', None) is not None:
            processed = self._advance_delivery(max_records=max_records, deadline=deadline)
            return WorkerStep(processed, not bool(processed), False, ())
        if getattr(self, '_active_source', None) is not None:
            processed = self._advance_source(max_records=max_records, deadline=deadline)
            return WorkerStep(processed, not bool(processed), False, ())
        if getattr(self, '_active_input_handoff', None) is not None:
            processed = self._advance_input_handoff(max_records=max_records, deadline=deadline)
            return WorkerStep(processed, not bool(processed), False, ())
        if getattr(self, '_active_graph', None) is not None:
            raise DataflowError('CAPACITY_PENDING', 'Failed original graph still requires cleanup')
        def remaining():
            return processed < max_records and time.monotonic() < deadline
        # These bodies were published before the pause. Keep their producer
        # FIFO moving without executing a receiver callback or new input. A
        # later control-thread fallback must not overtake this original queue.
        transport_only = (self._storage_pause_id is not None or self._paused
                          or self._sealed_cut is not None or self._inputs_sealed
                          or self._checkpoint_window is not None)
        with self._condition:
            control_pending = self._storage_pause_id is None and bool(self._cut_controls)
        if transport_only and not control_pending and remaining():
            processed += int(self._advance_local_delivery(material_only=True))
        if remaining():
            processed += self._advance_stopped_nodes(max_records=max_records-processed, deadline=deadline)
        if remaining() and self._closed_inputs and not self._closed_inputs_drained():
            processed += self._finite_input.drain_closed(max_records=max_records-processed, deadline=deadline)
        if self._storage_pause_id is not None:
            drained = self._drain_storage_pause(max_records=max_records-processed,
                deadline_ms=deadline_ms, _deadline=deadline)
            return WorkerStep(processed + drained.processed, drained.blocked and not processed,
                              drained.end_of_input, drained.events)
        for (occurrence, _), kernel in self.e._kernels.items():
            if not remaining():
                break
            if occurrence in self._finished or occurrence in getattr(self, '_stopping_nodes', ()):
                continue
            calls = getattr(kernel, '_calls', None)
            if calls is not None and calls._deferred_restore is not None:
                reserve = (None if self._checkpoint_window is None else
                    lambda occ=occurrence, port=kernel.spec.inputs[0].name:
                        self._reserve_checkpoint_entry((occ, port)))
                calls.activate_restored(reserve)
        if self.e._checkpoint_command is not None and self.e._checkpoint_handle is None:
            self._flush_delivery_blocks(reason='pause')
        if remaining():
            processed += int(self.e._capture_checkpoint_at_boundary(self))
        # Once idle was reported, freeze the observed output frontier until
        # receipt/resume. Native futures may complete, but their input remains
        # in the cut and no unobserved output may cross it.
        with self._condition:
            # Cut/receipt invalidate the notification so the driver gets a
            # fresh idle response, but are not permission to run business.
            # Polling a timer here can emit to a peer that already sealed this
            # cut, then wait forever for an ACK that requires resume. Earlier
            # business stays ahead of an active cut in the original FIFO.
            control_ready = bool(self._cut_controls or
                self._queue and self._queue[0]['kind'] == 'cut')
            independent_quiet = (self._park_mode and self._paused
                and getattr(self.e, '_operator_checkpoint_work', None) is not None
                and all(k.checkpoint_ready and not k.pending_calls for k in self.e._kernels.values()))
            poll_ready = (self._sealed_cut is None and not control_ready
                          and not independent_quiet and not (self._paused and self._idle_sent))
        if poll_ready:
            for (occurrence, _), kernel in self.e._kernels.items():
                if not remaining():
                    break
                if occurrence in self._finished or occurrence in getattr(self, '_stopping_nodes', ()):
                    continue
                from demiflow.execution.operator_bindings.checkpoint import checkpoint_batch_rows
                reservation, allow_batch = None, True
                if (self._checkpoint_window is not None and kernel._batch
                        and checkpoint_batch_rows(kernel.spec) is not None):
                    # Timer/replay flushes enter between input callbacks. They
                    # need the same complete output reservation as a final
                    # partial batch; draining an old call still uses its own.
                    if kernel.needs_batch_poll:
                        reservation = self._reserve_checkpoint_entry(
                            (occurrence, kernel.spec.inputs[0].name), finishing=True)
                    allow_batch = reservation is not None
                ready = getattr(kernel, 'poll_ready', None)
                if reservation is None and ready is not None and not ready(allow_batch=allow_batch):
                    continue
                if not self._start_kernel(occurrence, kernel, allow_batch=allow_batch, reservation=reservation):
                    continue
                processed += self._advance_kernel(max_records=max_records-processed, deadline=deadline)
                if self._active_kernel is not None:
                    return WorkerStep(processed, not bool(processed), False, ())
        # Material admission is independent of business admission. At most one
        # original queued block is adopted per step, with no callback/frontier
        # advancement. This lets a fixed gap save complete while UDF admission
        # is stopped at the hard checkpoint window.
        if self._checkpoint_window is not None and self._sealed_cut is None and remaining():
            processed += self._stage_checkpoint_ingress()
        reservation = None
        with self._condition:
            head = self._next_input_command() if remaining() else None
            reserve_data = (self._checkpoint_window is not None and head is not None
                and head['kind'] == 'data' and not self._cut_controls
                and self._sealed_cut is None)
        head_blocked = False
        if reserve_data:
            edge = next(edge for edge in self.e._graph.edges if edge.edge_id == head['edge_id'])
            if (head['delivery_id'] in self._checkpoint_ingress
                    or self._checkpoint_window.spec.capture_limits is not None):
                reservation = self._reserve_checkpoint_entry((edge.consumer, edge.input_port),
                    rows=head['block']['row_count'])
            head_blocked = reservation is None
        with self._condition:
            command = (None if not remaining() else
                       self._cut_controls.popleft() if self._cut_controls else
                       head if not head_blocked and self._sealed_cut is None else None)
            self._active_command = command
            self._frame_metadata_bytes = None
            if command is head and command is not None:
                self._remove_queued(command)
            if command is not None:
                # receive() may enqueue while the previous step is publishing
                # its idle notification. Consuming new work invalidates that
                # notification again, before any output crosses the frontier.
                self._idle_sent = False
        if reservation is not None and command is not head:
            for value in reversed(reservation):
                self._checkpoint_window.undo_empty(value)
            reservation = None
        if command:
            if command['kind'] == 'resume':
                self._resume_business(command)
            elif command['kind'] in {'source_chunk_accepted', 'source_chunk_consumed'}:
                from .source_chunks import receive_source_chunk
                receive_source_chunk(self, command)
            elif command['kind'] == 'data':
                self._start_delivery(command, reservations=reservation)
                count = self._advance_delivery(max_records=max_records-processed, deadline=deadline)
                return WorkerStep(processed + count, not bool(processed + count), False, ())
            elif command['kind'] == 'deliver_local':
                self._deliver_local(command)
            elif command['kind'] == 'finite_input':
                self._receive_finite(command)
            elif command['kind'] == 'edge_eoi':
                if self._direct is not None:
                    self._direct.check_end(self, command)
                self._edge_eoi(command['edge_id'], command['producer_partition'])
            elif command['kind'] == 'input_drained':
                self._input_drained(command['edge_id'], command['producer_partition'])
            elif command['kind'] in ('close_output', 'satisfy'):
                self._apply_output_stop(command)
            elif command['kind'] == 'receipt':
                if 'capture_id' in command:
                    self.install_checkpoint_prefix(command['next_prefix'])
                    if self._checkpoint_window is not None:
                        self._restore_output_holds(command)
                        self._checkpoint_window.acknowledge(command['cut_id'])
                self.e.accept_receipt(command['commit_id'], cut_id=command['cut_id'])
                self._source_window.acknowledge(command['cut_id'])
                self._cut_credit.pop(command['cut_id'], None)
                self._frame_metadata_bytes = None
            else:
                raise DataflowError('INVALID_CONTRACT', 'unknown business command')
            processed += 1
        replayed = False
        if remaining() and self._sealed_cut is None and not self._paused and not self._cut and self._replaying_checkpoint:
            count = self._checkpoint_replay.step(self, max_records=max_records-processed, _deadline=deadline)
            processed += count
            replayed = bool(count)
            if self._active_input_handoff is not None:
                return WorkerStep(processed, not bool(processed), False, ())
        if remaining() and not self._paused and not self._cut and self._sealed_cut is None:
            from .whole_inputs import advance_whole_inputs
            if advance_whole_inputs(self):
                processed += 1
        # Complete already admitted finite work before reading another source
        # row, with the same remaining quantum and absolute deadline.
        if (remaining() and self._sealed_cut is None and not (self._paused and self._idle_sent)
                and (command is None or command['kind'] not in ('cut', 'receipt'))
                and self._fixed_key_exclusion is None):
            processed += self._advance_input_completions(max_records=max_records-processed,
                deadline_ms=deadline_ms, _deadline=deadline)
            if self._active_input_handoff is not None:
                return WorkerStep(processed, not bool(processed), False, ())
        if remaining() and self._sealed_cut is None and not self._paused and not self._cut and not replayed:
            if self._fixed_key_exclusion is not None:
                processed += self._fixed_key_exclusion.step(self)
            for split_id, reader in (() if self._fixed_key_exclusion else self._source_readers.items()):
                if not remaining():
                    break
                if split_id in self._finished_splits:
                    continue
                self.services.check_stop()
                source = next(s.source_id for s in self._source_splits if s.split_id == split_id)
                outgoing = self._outgoing.get(source, ())
                if outgoing and all(edge.edge_id in self._closed_outputs for edge in outgoing):
                    # A close is demand backpressure, not source completion.
                    # Await the original stop proof without consuming more input.
                    continue
                from demiflow.execution.sources.source_readers import SourceChunkReader
                if type(reader) is SourceChunkReader:
                    from .source_chunks import advance_source_chunk
                    source = reader.split.source_id
                    processed += advance_source_chunk(self, source, split_id, reader,
                        max_records=max_records-processed,
                        deadline_ms=max(1, int((deadline-time.monotonic()) * 1000)))
                    break
                if not self._before_source_read(source=source):
                    if getattr(self, '_operator_units', None) is not None:
                        continue
                    break
                source = next(s.source_id for s in self._source_splits if s.split_id == split_id)
                if self._park_mode and not self._park_can_output(source):
                    self._paused = True
                    break
                if (getattr(self, '_operator_units', None) is None
                        and self._join_probe is not None and split_id == self._join_probe[0]):
                    if self._join_probe[1] not in self._finished_ports:
                        continue
                    probe = self._advance_join_probe(source, split_id,
                        max_records=max_records-processed, deadline=deadline)
                    if probe is not None:
                        processed += probe
                        break
                from .native_sources import advance_native_source
                native = (None if getattr(self, '_operator_units', None) is not None else
                    advance_native_source(self, source, split_id, reader,
                        max_records=max_records-processed, deadline=deadline))
                if native is not None:
                    processed += native
                    break
                reservation = self._reserve_checkpoint_entry((source, None))
                if self._checkpoint_window is not None and reservation is None:
                    break
                if not self._start_source(source, split_id, reader, reservation):
                    continue
                processed += self._advance_source(max_records=max_records-processed, deadline=deadline)
                if self._active_source is not None:
                    return WorkerStep(processed, not bool(processed), False, ())
                break
            # A partition can own no splits, e.g. more partitions than source blocks.
            for occ, node in self.e._node_specs.items():
                if not remaining():
                    break
                if (node.kind == 'source' and occ not in self._finished
                        and not any(s.source_id == occ for s in self._source_splits)):
                    self._finish_node(occ)
                    processed += 1
        if time.monotonic() - self._metrics_at >= .5:
            self._flush_metrics()
        done = set(self.e._node_specs).issubset(self._finished)
        # A resident non-source keeps its park request throughout normal
        # processing. Only a source pause or an actual barrier must force a
        # short block. Until the oldest tail expires we cannot claim idle.
        receiving = (self._park_mode and getattr(self, "_park_requested", False) and not self._source_splits
                     and getattr(self.e, '_operator_checkpoint_work', None) is not None)
        self._flush_delivery_blocks(reason='eoi' if done else
                                    'pause' if self._cut or self._paused and not receiving else 'latency')
        if self._direct is not None:
            self._direct.flush_tails(self)
        with self._condition:
            # Late business belongs to the next generation. It neither
            # changes the sealed frontier nor blocks its receipt/final recut.
            quiet = ((self._sealed_cut is not None or not self._queue)
                     and not self._delivery_blocks
                     # A live source can renew its input window while an
                     # adopted native view is still held downstream. Every
                     # actual receiver must validate EOF before phase exit.
                     and (self._direct is None or self._direct.drained()
                          or (self._source_splits and not done and not self._direct.inputs
                              and not self._park_requested and not self._direct.tails))
                     and not self._cut_controls and not self._replaying_checkpoint
                     and (not self._credits or self._parkable_credits())
                     and not (getattr(self, '_park_requested', False)
                              and getattr(self, '_park_finish_pending', False))
                     and all(k.checkpoint_ready for k in self.e._kernels.values())
                     # Ordinary drain must collect real results/END and release
                     # the original input holds before announcing idle. Native
                     # pending-call snapshots are available to local capture;
                     # they do not make an outstanding transfer quiescent.
                     and not any(k.pending_calls for k in self.e._kernels.values()))
            notify_done = (done and quiet and not self._done_sent
                           and (self._work_binding is None or self._closed_inputs_drained())
                           and not any(k.pending_calls for k in self.e._kernels.values()))
            # A non-source cohort can exhaust the input currently available
            # from an absent upstream without filling its output window. Once
            # its real calls drain, report that same authenticated quiet point
            # so the existing residency scheduler can run the upstream again.
            # New input invalidates this generation through the ordinary path.
            waiting_input = (self._park_mode and getattr(self, '_park_wait_authorized', False)
                             and not self._source_splits)
            notify_idle = quiet and (self._paused or done or waiting_input) and not self._idle_sent
            operator = getattr(self.e, '_operator_checkpoint_work', None)
            # Independent idle must still hand off output custody while the
            # original completion is pending. Its completion hint distinguishes
            # that path from a finished consumer whose upstream still needs a
            # Worker to drain; final local heads alone cannot distinguish them.
            idle_done = done if operator is None else done and self._closed_inputs_drained()
            idle_heads = None
            source_can_advance = False
            if notify_idle and operator is not None and self._park_mode:
                idle_heads = operator.quiet_heads()
                notify_idle = idle_heads is not None
                if notify_idle and not done and not self._park_requested:
                    # This is an output-room hint on the existing quiet reply,
                    # never permission to read. 03 must still lease the next
                    # original source window and invalidate this generation.
                    source_can_advance = any(
                        split.split_id not in self._finished_splits
                        and not operator.units[split.source_id].slot.final
                        and any(edge.edge_id not in self._closed_outputs
                                for edge in self._outgoing.get(split.source_id, ()))
                        and self._park_can_output(split.source_id)
                        for split in self._source_splits)
            # Reserve this frontier before publishing. A pause/resume/input
            # arriving during mailbox backpressure invalidates it under this
            # same lock; never overwrite that invalidation after send returns.
            # Keep the actual sends outside the lock so control stays live.
            if notify_done:
                self._done_sent = True
            if notify_idle:
                self._idle_sent = True
                self._operator_idle_heads = idle_heads
            idle_generation = getattr(self, '_activity_generation', 0)
            wait_notice = self._checkpoint_wait_notification()
        if wait_notice is not None:
            self._send('checkpoint_wait', wait_notice)
        if notify_done and (self._work_binding is None or self._work_binding[0].chunk is None):
            from demiflow.execution.contracts.checkpoint import cursor_json as _cursor_json
            from demiflow.execution.sources.chunk_reader import SourceChunkReader
            # The source chunk wrapper's snapshot also carries building/ready
            # material. Natural EOF reports only its actual underlying cursor;
            # the domain separately retains all accepted unconsumed chunks.
            self._send('eoi', {'scope': 'worker', 'cursors': [_cursor_json(
                (r.reader if type(r) is SourceChunkReader else r).snapshot())
                for r in self._source_readers.values()],
                'pruned_splits': [s.split_id for s in self._source_splits
                    if s.split_id in self._finished_splits and not self._source_readers[s.split_id].end_of_input]})
        if notify_idle:
            self._flush_metrics()
            self._send('idle', {'done': idle_done, 'activity_generation': idle_generation,
                'source_done': set(self._source_readers) <= self._finished_splits,
                **({} if idle_heads is None else {'operator_heads': idle_heads,
                                                'source_can_advance': source_can_advance})})
        if self.e._checkpoint_command is not None and self.e._checkpoint_handle is None:
            self._flush_delivery_blocks(reason='pause')
        if remaining():
            processed += int(self.e._capture_checkpoint_at_boundary(self))
        if self._work_binding is not None:
            with self._condition:
                self._drained_reason = (self._completion_reason()
                    if done and self._done_sent and self._whole_drained() else None)
        return WorkerStep(processed=processed, blocked=not bool(processed), end_of_input=done, events=())

    def _whole_drained(self):
        from .whole_inputs import whole_inputs_pending
        from .work_frontier import frontier_authorizations_pending
        if (getattr(self, '_direct', None) is not None and not self._direct.drained()
                or whole_inputs_pending(self) or frontier_authorizations_pending(self)
                or getattr(self, '_authorized_closes', None)):
            # A control callback may install stop authority after the step's
            # closure pass. The business owner must apply it before freezing
            # a natural completion or claiming that open inputs reached EOI.
            return False
        if (getattr(self, '_delivery_blocks', None) or getattr(self, '_active_delivery', None) is not None
                or getattr(self, '_active_kernel', None) is not None
                or getattr(self, '_active_graph', None) is not None
                or getattr(self, '_active_input_handoff', None) is not None
                or getattr(self, '_active_source', None) is not None):
            return False
        if self._work_binding is not None and self._work_binding[0].chunk is not None:
            return (not self.e._cancel_event.is_set() and self._finite_input.chunk_eof
                and set(self.e._node_specs) == self._finished
                and not self._queue and not self._cut_controls and self._cut is None
                and not self._cut_credit and not self._active_finishes and self._read_batch is None
                and not self._replaying_checkpoint and not self._credits and not self._credit_payloads
                and all(kernel.checkpoint_ready and not kernel.pending_calls for kernel in self.e._kernels.values()))
        return (not self.e._cancel_event.is_set()
                and set(self.e._node_specs) == self._finished
                and set(self._source_readers) == self._finished_splits
                and not self._queue and not self._cut_controls and self._cut is None
                # A fixed local capture can finish after the last business
                # row. Its real receipt must install that original prefix
                # before natural completion freezes the final certificate.
                and not getattr(self, '_cut_credit', {})
                and self._closed_inputs_drained()
                and (self.e._checkpoint_command is None or self.e._checkpoint_handle is not None)
                and not self._active_finishes and self._read_batch is None and not self._replaying_checkpoint
                and not (self._park_requested and self._park_finish_pending)
                and set(self._credits) == set(self._credit_payloads)
                and all(lease is not None and peer_key is None for lease, peer_key in self._credits.values())
                and all(kernel.checkpoint_ready and not kernel.pending_calls for kernel in self.e._kernels.values()))

    def _completion_reason(self):
        from .whole_inputs import whole_inputs_pending
        if whole_inputs_pending(self):
            return None
        reports = getattr(self, '_local_satisfaction_reports', {})
        if (getattr(self, '_local_satisfaction_pending', ())
                or not set(reports) <= set(getattr(self, '_terminal_stops', {}))):
            return None
        # Local pruning is not proof that the action's actual terminal demand
        # was fulfilled. Keep the original work pending until explicit authority
        # arrives; never turn cancellation or unread input into successful EOF.
        early = (self._closed_inputs or self._closed_outputs
            or any(not reader.end_of_input for reader in self._source_readers.values()))
        if early:
            if getattr(self, '_terminal_stop', None) is None:
                return None
            # The receiver already authenticated and froze this permission.
            # This is only a readiness poll while the asynchronous Saver may
            # still be running. Capture revalidates the original owner before
            # any completion IO; repeatedly decoding the entire downstream
            # proof here starves that Saver's journal/control threads.
            return 'terminal_satisfied'
        return ('chunk_exhausted' if self._work_binding is not None
                and self._work_binding[0].chunk is not None else 'source_exhausted')

    def _chunk_input_admitted(self, delivery):
        # The original physical table owns the body independently of this
        # runner. Admission merely wakes its business/control service.
        self.wake()

    def _closed_inputs_drained(self):
        return all((spec.edge_id, producer) in self._finished_inputs
                   or (spec.edge_id, producer) in self._drained_inputs
                   for spec in self.e._input_specs
                   if self.partition in spec.consumer_partitions and spec.edge_id in self._closed_inputs
                   for producer in self._input_producers(spec.edge_id))

    def _finish_source_split(self, split_id, source):
        self._finished_splits.add(split_id)
        if all(s.split_id in self._finished_splits for s in self._source_splits
               if s.source_id == source):
            self._finish_node(source)

    def _enter_node(self, occ):
        previous = self._busy_owner
        self._refresh_kernel_held(previous)
        self._busy_owner = occ
        return previous

    def _leave_node(self, previous):
        self._refresh_kernel_held(self._busy_owner)
        self._busy_owner = previous

    def _metrics_payload(self, occ):
        current = self._metrics[occ]
        fields = ('rows_input', 'rows_output') if self._track_input_progress else ('rows_output',)
        metrics = {name: current[name] for name in fields}
        if any(type(value) is not int or not 0 <= value < 2**63 for value in metrics.values()):
            raise DataflowError('BUDGET_EXCEEDED', 'Progress counters exceed their original int63 bound')
        return {'occurrence_id': occ, 'partition_id': self.partition,
                'metrics': metrics}

    @staticmethod
    def _check_metric(value):
        if type(value) is not int or not 0 <= value < 2**63:
            raise DataflowError('BUDGET_EXCEEDED', 'Progress counters exceed their original int63 bound')
        return value

    def _next_metric(self, occurrence, name, count):
        current = self._check_metric(self._metrics[occurrence][name])
        return self._check_metric(current + self._check_metric(count))

    def _flush_metrics(self, *, blocking=True):
        for occ in sorted(self._dirty_metrics):
            event = self.e._event('progress', payload=self._metrics_payload(occ),
                                 work_binding=self._work_binding or (None, None))
            diagnostics = getattr(self.services, 'diagnostics', None)
            if diagnostics is not None:
                from .diagnostics import attach_samples
                event = attach_samples(event, diagnostics=diagnostics, bounds=self.bounds)
            if blocking:
                self.e._mailbox.send(event)
            elif not self.e._mailbox.try_send(event):
                raise DataflowError('CAPACITY_PENDING', 'Final control progress awaits its original outbox',
                                    retryable=True)
            self._dirty_metrics.discard(occ)
        self._metrics_at = time.monotonic()

    def _graph_steps(self, record, iterator_factory, *, occurrence=None):
        if getattr(self, '_active_graph', None) is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original graph call stack is still active')
        from demiflow.execution.contracts.record_codec import admit_workspace
        self._frame_call(admit_workspace, 4096, self.bounds)
        handoff_rows = getattr(self, '_operator_handoff_rows', None)
        owner = self._active_graph = (_GraphContinuation(self, record) if handoff_rows is None else
            _OperatorGraphContinuation(self, record, rows_per_edge=handoff_rows))
        primary = None
        try:
            initial = iterator_factory(owner)
            owner.iterator = initial if handoff_rows is None else owner.begin(initial, occurrence)
            while True:
                self.services.check_stop()
                try:
                    count = owner.context.run(next, owner.iterator)
                except StopIteration:
                    break
                yield count
        except BaseException as error:
            primary = error
            raise
        finally:
            try:
                owner.close()
            except BaseException as cleanup:
                if primary is None or isinstance(primary, GeneratorExit):
                    raise
                primary.add_note(f'Original graph call cleanup remains pending: {cleanup!r}')
            else:
                self._active_graph = None
                # A reported error or normal GeneratorExit can retain this
                # Python frame. The closed owner has retired its real roots;
                # these temporary aliases must not keep an input borrow live.
                record = iterator_factory = initial = None
                if primary is None and handoff_rows is not None:
                    for edge_id, partition in owner.deferred_eoi:
                        self._edge_eoi(edge_id, partition)
            finally:
                primary = None

    def _output(self, occurrence, record):
        for _ in self._output_steps(occurrence, record):
            pass

    def _output_steps(self, occurrence, record, *, after_route=None):
        def initial(owner):
            yield from self._route_output_steps(occurrence, record, owner)
            if after_route is not None:
                after_route()
        yield from self._graph_steps(record, initial, occurrence=occurrence)

    def bind_operator_units(self, units, *, rows_per_edge):
        """Bind admitted unit owners before their first original graph input.

        Only an explicitly installed complete binding enables this protocol.
        Remote and native region routes require their own sealed token adapters;
        they cannot accidentally enter an untracked legacy fast path.
        """
        from .operator_unit import OperatorUnitBinding
        if (getattr(self, '_operator_units', None) is not None or getattr(self, '_active_graph', None) is not None
                or set(units) != set(self.e._node_specs)
                or type(rows_per_edge) is not int or not 0 < rows_per_edge <= self.bounds.max_pending_events):
            raise DataflowError('FENCED', 'Operator graph requires its complete original inactive binding')
        if getattr(self, '_region_members', ()):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Operator graph requires its native token adapter')
        from ..contracts.operator_routes import require_operator_incremental
        for spec in (*getattr(self.e, '_input_specs', ()), *getattr(self.e, '_output_specs', ())):
            require_operator_incremental(spec)
        # Only the producer uses live feedback. Neither a roster nor hints
        # belong in a checkpoint; sealed stream identities are sufficient.
        self._adaptive_outputs = {}
        for spec in getattr(self.e, '_output_specs', ()):
            if spec.routing == 'adaptive':
                edge = next(edge for edge in self.e._graph.edges if edge.edge_id == spec.edge_id)
                if len(self._outgoing[edge.producer]) != 1:
                    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Adaptive routing needs a single outgoing edge')
                self._adaptive_outputs[edge.producer] = (spec, spec.producer_partitions.index(self.partition))
        for occurrence, unit in units.items():
            if (type(unit) is not OperatorUnitBinding or unit.slot.unit['occurrence_id'] != occurrence
                    or unit.slot.unit['partition_id'] != self.partition or unit.slot.bounds != self.bounds
                    or unit.kernel is not self.e._kernels.get((occurrence, self.partition))):
                raise DataflowError('FENCED', 'Operator graph changed its original kernel or unit ownership')
        self._operator_units = dict(units)
        self._operator_handoff_rows = rows_per_edge

    def _retain_operator_output(self, occurrence, record, edges, routes):
        """Retain one original output and its tokens before any local delivery.

        Capacity yields preserve the suspended original callback and Record.
        The existing control pump can drain this unit's output-only window;
        neither a callback re-invocation nor a completed input is synthesized.
        """
        unit = self._operator_units[occurrence]
        streams = {}
        for edge in edges:
            spec = self._exchange[edge.edge_id] if edge.consumer not in self.e._node_specs else None
            for target in ((self.partition,) if spec is None else (target for target, _ in routes[edge.edge_id])):
                streams[(edge.edge_id, target)] = dict(producer_unit_id=unit.slot.unit_id, edge_id=edge.edge_id,
                    output_port=edge.output_port, target_partition=target, route_epoch=0 if spec is None else spec.route_epoch)
        if not streams:
            return {}
        while True:
            try:
                with unit.slot.mutation():
                    _, positions = unit.outputs.append(record, streams=list(streams.values()))
            except DataflowError as error:
                if error.code != 'CAPACITY_PENDING':
                    raise
                self._checkpoint_wait_notification()
                yield 0
            else:
                return {key: (stream, position) for (key, stream), (_, position)
                        in zip(streams.items(), positions)}

    def _choose_ready_target(self, spec, start, size):
        """Pick the least backed-up live reader, preferring a local tie.

        The sole producer iterator owns its staged rows. An ACK can free
        more room while we inspect it, but only publication consumes credit.
        """
        work, epoch = self._work_binding
        host = self._peer.endpoint.host_id
        readers = spec.consumer_partitions
        best = selected = None
        live = False
        for offset in range(len(readers)):
            target = readers[(start + offset) % len(readers)]
            credit = self.e._channels.live_credit(spec.channel_id, target)
            if credit is None:
                continue
            live = True
            rows, remaining = credit
            if not rows or remaining < size:
                continue
            pending, staged = self._delivery_blocks.pending_usage(spec.edge_id, target, spec.route_epoch)
            if rows <= pending or remaining - staged < size:
                continue
            route = self.e._transport_routes.get((work.work_id, epoch, spec.edge_id, target, spec.route_epoch))
            local = route is not None and route[1].host_id == host
            score = (rows - pending, remaining - staged, local)
            if best is None or score > best:
                best, selected = score, target
                if local and score[0] == spec.credit_rows:
                    break
        if not live:
            raise DataflowError('CANCELLED', 'All adaptive channel readers were cancelled')
        return selected

    def _adaptive_target_steps(self, spec, offset, size):
        """Wait without consuming a route ordinal or holding a unit mutation."""
        if size > spec.credit_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'record exceeds the channel byte window')
        start = offset + self.e._channels.routing.current_ordinal(spec.channel_id)
        deadline = None
        while spec.edge_id not in self._closed_outputs:
            target = self._choose_ready_target(spec, start, size)
            if target is not None:
                return target
            self.services.check_stop()
            if self.e._cancel_event.is_set():
                raise DataflowError('CANCELLED', 'business execution cancelled')
            if deadline is None:
                deadline = time.monotonic() + self.bounds.timeout_ms / 1000
            if time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'adaptive channel credit deadline')
            # A partial block can own the last available bytes. Send it
            # before yielding to the normal ACK/stop/checkpoint control pump.
            self._flush_delivery_blocks(reason='full', edge_id=spec.edge_id)
            if not self._advance_local_delivery():
                yield 0

    def _operator_output_routes(self, occurrence, record, edges, routes, *, selected_target=None):
        """Choose original remote routes once, before retaining or sending output.

        Only small target/delivery identities survive a full output window.
        Routing may temporarily materialize a key; the original Record remains
        the saved and published value, without a second retained payload copy.
        """
        for edge in edges:
            if edge.consumer in self.e._node_specs:
                continue
            spec = self._exchange[edge.edge_id]
            from ..contracts.record_codec import admit_workspace
            self._frame_call(admit_workspace, 4096 * len(spec.consumer_partitions), self.bounds)
            routed_input = record
            if spec.routing in ('hash', 'target') and record.inline is None:
                from ..contracts.dataflow import clone_record
                from ..storage.streams import materialize_row
                from ..contracts.record_codec import row_bytes
                row = materialize_row(record, store=self.services.store, bounds=self.bounds,
                    assignment=getattr(self.services, 'assignment', None))
                routed_input = clone_record(record, inline=row, payload_ref=None,
                    encoded_bytes=row_bytes(row, max_bytes=self.bounds.max_row_bytes))
            ordinal = self._operator_units[occurrence].outputs.next_positions.get(edge.output_port, 0)
            if self.e._channels.routing.current_ordinal(spec.channel_id) != ordinal:
                raise DataflowError('FENCED', 'Original routing counter differs from retained producer output')
            selected, _ = self._frame_call(_route_record_document, routed_input, spec=spec,
                state=self.e._channels.routing, bounds=self.bounds, producer_partition=self.partition,
                encode=False, selected_target=selected_target)
            routes[edge.edge_id] = tuple((value.reader_id, value.delivery_id) for value in selected)
            self._frame_metadata_bytes = None
            selected = routed_input = row = None

    def capture_operator_runtime(self, occurrence):
        """Capture one unit's runner facts under its original mutation lock."""
        from ..contracts.operator_runtime import SCHEMA, decode_operator_runtime
        unit = self._operator_units[occurrence]
        if not unit.safe():
            raise DataflowError('CAPACITY_PENDING', 'Operator runner still owns an active continuation')
        incoming = {edge.edge_id for edge in self._incoming.get(occurrence, ())}
        outgoing = {edge.edge_id for edge in self._outgoing.get(occurrence, ())}
        # Walk immutable topology and query membership, never iterate another
        # unit's concurrently growing work-wide EOI sets.
        if sum(len(self._exchange[edge_id].producer_partitions)
               if edge_id in getattr(self, '_exchange', {}) else 1
               for edge_id in incoming) > self.bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Operator input completion exceeds its sealed membership bound')
        members = tuple((edge_id, producer) for edge_id in sorted(incoming)
            for producer in (self._exchange[edge_id].producer_partitions
                             if edge_id in getattr(self, '_exchange', {}) else (self.partition,)))
        return decode_operator_runtime(dict(schema=SCHEMA, output_positions=unit.outputs.next_positions,
            metrics={name: self._metrics[occurrence].get(name, 0) for name in ('rows_input', 'rows_output')},
            finished=occurrence in self._finished,
            closed_inputs=sorted(edge for edge in incoming if edge in getattr(self, '_closed_inputs', ())),
            closed_outputs=sorted(edge for edge in outgoing if edge in self._closed_outputs),
            emitted_eoi=sorted(edge for edge in outgoing if edge in getattr(self, '_emitted_eoi', ())),
            finished_ports=sorted(edge for edge in incoming if edge in getattr(self, '_finished_ports', ())),
            input_eoi=sorted(item for item in members if item in getattr(self, '_finished_inputs', ())),
            input_drained=sorted(item for item in members if item in getattr(self, '_drained_inputs', ()))),
            bounds=self.bounds)

    def _route_output_steps(self, occurrence, record, owner):
        if (self._direct_collection is not None
                and occurrence == self._direct_collection[0]
                and record.sequence >= self._direct_collection[1]):
            maximum = self._direct_collection[1]
            raise ValueError(f'Dataset contains more than the take_all limit of {maximum} rows')

        # Check the bounded counter before any effect, but publish progress
        # only once every original output edge has accepted this record.
        outgoing = self._outgoing.get(occurrence, ())
        if outgoing and all(edge.edge_id in self._closed_outputs for edge in outgoing):
            return  # An already admitted input may finish after its demand closes.
        if isinstance(owner, _OperatorGraphContinuation):
            # Backpressure belongs to an actual next output, not to the next
            # iterator step: that step may only close the producer's current
            # call. In a one-slot handoff, gating cleanup on free queue space
            # starts the consumer before its producer can become snapshotable.
            while not owner.handoff.can_publish(edge.edge_id for edge in outgoing
                    if edge.consumer in self.e._node_specs and edge.edge_id not in self._closed_outputs):
                yield 0
            if outgoing and all(edge.edge_id in self._closed_outputs for edge in outgoing):
                return
        selected_target = None
        if getattr(self, '_adaptive_outputs', None) and occurrence in self._adaptive_outputs:
            spec, offset = self._adaptive_outputs[occurrence]
            selected_target = yield from self._adaptive_target_steps(spec, offset, record.encoded_bytes)
            if selected_target is None:
                return  # Original demand closed while waiting for credit.
        following = self._next_metric(occurrence, 'rows_output', 1)
        active = getattr(self, '_active_outputs', None)
        if active is None:
            active = self._active_outputs = {}
        if occurrence in active:
            raise DataflowError('INVALID_CONTRACT', 'A DAG output cannot reenter its own producer')
        # Local demand may recursively finish this producer while its record
        # is still crossing another edge. Keep only bounded control flags;
        # the original business stack retains the actual record.
        pending = active[occurrence] = [False, False, {}]
        self._frame_metadata_bytes = None
        try:
            positions = None
            if getattr(self, '_operator_units', None) is not None:
                if not isinstance(owner, _OperatorGraphContinuation):
                    raise DataflowError('FENCED', 'Operator outputs require their original bounded handoff')
                edges = [edge for edge in outgoing if edge.edge_id not in self._closed_outputs]
                self._operator_output_routes(occurrence, record, edges, pending[2], selected_target=selected_target)
                positions = yield from self._retain_operator_output(occurrence, record, edges, pending[2])
            for edge in self._outgoing.get(occurrence, ()):
                if edge.edge_id in self._closed_outputs:
                    continue
                if edge.consumer in self.e._node_specs:
                    if isinstance(owner, _OperatorGraphContinuation):
                        owner.enqueue(edge, record, input_position=None if positions is None else positions[(edge.edge_id, self.partition)])
                    else:
                        yield from self._push_node_steps(edge.consumer, edge.input_port, record, owner)
                    continue
                spec = self._exchange[edge.edge_id]
                if positions is not None:
                    from ..contracts.recovery_contract import identity
                    for target, delivery_id in pending[2][edge.edge_id]:
                        self._publish(record, edge=edge, spec=spec, target=target,
                            delivery=identity(['producer-delivery-v3', self.partition, delivery_id]),
                            route_sequence=positions[(edge.edge_id, target)][1])
                    continue
                if self._work_binding is not None and self._work_binding[0].chunk is not None:
                    if self._chunk_output is None or spec != self._chunk_output.spec:
                        raise DataflowError('FENCED', 'Chunk output differs from its original sealed edge')
                    self._chunk_output.append(record)
                    continue
                routed_input = record
                if spec.routing in ('hash', 'target') and record.inline is None:
                    from demiflow.execution.contracts.dataflow import clone_record
                    from demiflow.execution.storage.streams import materialize_row as _materialize_row
                    from demiflow.execution.contracts.record_codec import row_bytes as _row_bytes
                    row = _materialize_row(record, store=self.services.store, bounds=self.services.bounds, assignment=getattr(self.services, 'assignment', None))
                    routed_input = clone_record(record, inline=row, payload_ref=None,
                        encoded_bytes=_row_bytes(row, max_bytes=self.bounds.max_row_bytes))
                route_sequence = self.e._channels.routing.values().get(spec.channel_id, 0)
                routes, raw = self._frame_call(_route_record_document, routed_input, spec=spec,
                    state=self.e._channels.routing, bounds=self.bounds, producer_partition=self.partition,
                    encode=False)
                for routed in routes:
                    from demiflow.execution.contracts.recovery_contract import identity
                    self._publish(routed.record, edge=edge, spec=spec, target=routed.reader_id,
                                  delivery=identity(["producer-delivery-v3", self.partition, routed.delivery_id]),
                                  route_sequence=route_sequence, validated_raw=raw)
            self._metrics[occurrence]['rows_output'] = following
            self._dirty_metrics.add(occurrence)
        finally:
            del active[occurrence]
            self._frame_metadata_bytes = None
        # Failure exits above: neither a completed counter nor deferred EOF
        # escapes, and an already accepted fanout branch is never retried.
        if pending[0]:
            self._finish_node(occurrence)
        if pending[1]:
            self._close_inputs(occurrence)

    def _retained_kernel_bytes(self):
        if len(self.e._kernels) <= 1:
            # A single owner is already a constant-time query. Keep no
            # secondary index (or its holding) for that common small work.
            return sum(getattr(kernel, 'retained_resident_bytes', 0)
                       for kernel in self.e._kernels.values())
        cached = getattr(self, '_kernel_held_values', None)
        if cached is None:
            from demiflow.execution.kernels.operator import OperatorKernel
            cached, fallback = {}, []
            for key, kernel in self.e._kernels.items():
                if (type(kernel) is OperatorKernel and not kernel._measured_task and kernel._calls is None
                        and key[0] not in getattr(self, '_region_members', ())):
                    cached[key[0]] = [kernel, kernel.retained_resident_bytes]
                else:
                    fallback.append(kernel)
            if not cached:
                # Unknown mutable owners keep the immediate original query;
                # no aggregate index is retained when there is nothing to cache.
                return sum(getattr(kernel, 'retained_resident_bytes', 0) for kernel in fallback)
            self._kernel_held_values = cached
            self._kernel_held_fallback = tuple(fallback)
            self._kernel_held_total = sum(value[1] for value in cached.values())
            import sys
            # Only newly allocated index/list/number shells: keys and kernels
            # are existing references, never recursively traversed here.
            self._kernel_held_metadata = (sys.getsizeof(cached)
                + sum(sys.getsizeof(value) + 36 for value in cached.values())
                + sys.getsizeof(self._kernel_held_fallback) + 64)
        WorkerGraphRunner._refresh_kernel_held(self, getattr(self, '_busy_owner', None))
        return self._kernel_held_metadata + self._kernel_held_total + sum(getattr(kernel, 'retained_resident_bytes', 0)
            for kernel in self._kernel_held_fallback)

    def _refresh_kernel_held(self, occurrence):
        cached = getattr(self, '_kernel_held_values', None)
        if cached is not None and occurrence in cached:
            item = cached[occurrence]
            actual = item[0].retained_resident_bytes
            self._kernel_held_total += actual - item[1]
            item[1] = actual

    def _retained_frame_control_bytes(self):
        """Cache the original owned metadata union until a real owner changes.

        This scalar is not a grant. Aliased queued/active/prefetched descriptors
        retain the same exact union as before; no per-command duplicated sums.
        """
        with self._condition:
            cached = getattr(self, '_frame_metadata_bytes', None)
            if cached is not None:
                return cached
            retained = sum(unit.outputs.retained_bytes
                           for unit in (getattr(self, '_operator_units', None) or {}).values())
            from demiflow.execution.contracts.record_codec import metadata_bytes
            active_outputs = getattr(self, '_active_outputs', None)
            if active_outputs:
                retained += metadata_bytes(active_outputs)
            stopping = getattr(self, '_stopping_nodes', None)
            if stopping:
                import sys
                retained += sys.getsizeof(stopping) + sum(sys.getsizeof(occ) for occ in stopping)
            source_window = getattr(self, '_source_window', None)
            if source_window is not None:
                retained += source_window.retained_bytes
                retained += metadata_bytes(self._cut_credit)
            receipts = getattr(self, '_source_chunk_receipts', None)
            if receipts:
                retained += metadata_bytes(receipts)
            with self._condition:
                retained += sum(metadata_bytes(item['payload']) + 256
                    + (len(item['raw']) if item['raw'] is not None else 0)
                    for item in getattr(self, '_checkpoint_ingress', {}).values())
            # Popping a command transfers ownership to the business stack;
            # it does not release its descriptor. Prefetched commands also
            # remain in the original batch until that batch really exits.
            with self._condition:
                command = getattr(self, '_active_command', None)
                controls = tuple(getattr(self, '_cut_controls', ()))
                cut_roots = [value for value in (*self._queue, *controls) if value['kind'] == 'cut']
                if command is not None and command['kind'] == 'cut':
                    cut_roots.append(command)
                    command = None
                pending = getattr(self, '_cut', None)
                if pending is not None:
                    cut_roots.append(pending)
                if cut_roots:
                    from demiflow.execution.contracts.control_memory import owned_control_memory
                    # Queue, active command and pending snapshot borrow the
                    # same immutable DTO. Keep that real union across steps,
                    # but not the identity walk that has already exited.
                    retained += owned_control_memory(tuple(cut_roots),
                        maximum=self.bounds.max_resident_bytes, unique=True, retained_only=True)
                active = getattr(self, '_active_input_values', ())
                if command is not None:
                    active = (command, *active)
                batch = getattr(self, '_read_batch', None)
                if batch is not None:
                    active += tuple(batch[0][:batch[2]])
                from .receiver_admission import is_reserved
                queued = tuple(value for value in (*self._queue, *controls)
                    if value['kind'] != 'cut' and not is_reserved(value))
                # One actual object graph includes the queue and active
                # stack. Shared immutable keys/locators do not become new
                # allocations when ownership moves or a batch references
                # the same pending command. Distinct decoded copies remain
                # distinct objects and are still charged by metadata_bytes.
                descriptions = (*queued, *active)
                if descriptions:
                    retained += metadata_bytes(descriptions)
                # A transferred queued command retains its closed admission
                # digest/slots until the real business stack exits.
                from .receiver_admission import QueuedInput
                retained += sum(metadata_bytes(value.signature) + 64
                    for value in {id(value): value for value in active
                                  if type(value) is QueuedInput}.values())
            self._frame_metadata_bytes = retained
            return retained

    def _frame_call(self, function, *args, _frame_retained=0, _frame_reader_growth=False,
                    _frame_source_reader_growth=None, _frame_check_stop=None, _frame_checkpoint_reader=None,
                    _frame_optional_capture=False, _frame_block_rows=0, **kwargs):
        """Original peer ACKs release codec room; never add another grant."""
        from .frame_workspace import original_growth_peak
        args, _frame_retained = original_growth_peak(function, args, _frame_retained)
        deadline = time.monotonic() + self.bounds.timeout_ms / 1000
        while True:
            (self.services.check_stop if _frame_check_stop is None else _frame_check_stop)()
            with self._condition:
                generation = self._wake_generation
                peer_bytes = self.e._frame_workspace.provider_bytes(self._peer)
            kernel_bytes = WorkerGraphRunner._retained_kernel_bytes(self)
            reader = getattr(self, '_finite_input', None)
            reader_bytes = reader.retained_bytes if reader is not None else 0
            if _frame_reader_growth and reader is not None:
                # _ReplayLines' proposed peak already includes its old buffer,
                # new storage, held chunk and extracted line. Count it once.
                reader_bytes -= reader.buffered_bytes
            # 05/11 snapshots already own their complete body/layout and
            # residual. Do not subtract native facts from historical totals.
            for provider in self._source_readers.values():
                self.e._frame_workspace.provider_extra_bytes(provider)
            source_bytes = 0
            replay = getattr(self, '_checkpoint_replay', None)
            replay_bytes = replay.retained_bytes if replay is not None else 0
            if replay is not None and _frame_checkpoint_reader is replay:
                replay_bytes -= replay.reader_bytes  # This reader's actual codec hook includes its own buffer.
            if replay is not None and any(value is replay._yielded_record for value in args):
                replay_bytes -= replay._yielded_bytes  # The codec already measures its actual Record argument.
            restored_bytes = (self._checkpoint_window.restored_metadata_bytes
                              if self._checkpoint_window is not None else 0)
            retained = (restored_bytes + kernel_bytes + reader_bytes + source_bytes + _frame_retained
                        + self._checkpoint_metadata_bytes + replay_bytes)
            operator_replay = getattr(self, '_operator_replay', None)
            if operator_replay is not None and not operator_replay.closed:
                retained += operator_replay.retained_bytes
            completion_capture = getattr(self, '_completion_capture', None)
            if completion_capture is not None:
                retained += completion_capture.retained
            from .snapshot import capture_extra_bytes
            retained += sum(capture_extra_bytes(root, self.e._frame_workspace)
                            for root in getattr(self, '_capture_cleanup_roots', ()))
            delivery = getattr(self, '_active_delivery', None)
            if delivery is not None:
                retained += delivery.retained_bytes
                if delivery.record is not None and any(value is delivery.record for value in args):
                    retained -= delivery.record_bytes
            continuation = getattr(self, '_active_kernel', None)
            if continuation is not None:
                retained += continuation.retained_bytes
                if continuation.record is not None and any(value is continuation.record for value in args):
                    retained -= continuation.record_bytes
            graph = getattr(self, '_active_graph', None)
            if graph is not None:
                retained += graph.retained_bytes(args)
            source = getattr(self, '_active_source', None)
            if source is not None:
                retained += source.retained_bytes
                if (source.record is not None and any(value is source.record for value in args)
                        and source.record is not source.reader.pending_record):
                    retained -= source.record_bytes
            handoff = getattr(self, '_active_input_handoff', None)
            if handoff is not None:
                retained += handoff.retained_bytes
                if handoff.record is not None and any(value is handoff.record for value in args):
                    retained -= handoff.extra_record_bytes
            retained += sum(holder.held_record_bytes + native.retained_bytes
                for holder, native in getattr(self, '_arrow_pending_roots', ()))
            # Logical channel byte credit may describe a large durable
            # reference. Only this ledger's actual descriptions/buffer add
            # to the work's physical owners; the peer owns its real body.
            channels = getattr(self.e, '_channels', None)
            if channels is not None:
                retained += channels.resident_bytes
            output = getattr(self, '_chunk_output', None)
            if output is not None:
                retained += output.retained_bytes
            blocks = getattr(self, '_delivery_blocks', None)
            if blocks:
                retained += blocks.retained_bytes
            admission = getattr(self, '_receiver_admission', None)
            if admission is not None:
                retained += admission.retained_bytes
            retained += WorkerGraphRunner._retained_frame_control_bytes(self)
            terminal = getattr(self, '_terminal_blocks', None)
            if terminal is not None and terminal._workspace_limit is not None:
                retained += self.e._frame_workspace.provider_extra_bytes(terminal)
            workspace = self.e._frame_workspace
            workspace.observe_business(retained)
            call_args = args
            if _frame_source_reader_growth is not None:
                #05's explicit growth port defines this integer peak as old
                #buffer + proposed increment. Its complete current snapshot
                #already owns that exact buffer. This is not old retained
                #minus native facts, and never discounts an unknown codec.
                from demiflow.execution.contracts.record_codec import admit_workspace
                buffered = _frame_source_reader_growth.buffered_bytes
                if (function is not admit_workspace or not args or type(args[0]) is not int
                        or type(buffered) is not int or not 0 <= buffered <= args[0]
                        or not any(_frame_source_reader_growth is source for source in self._source_readers.values())):
                    raise DataflowError('INVALID_CONTRACT', 'Source growth lacks its exact original buffer basis')
                call_args = (args[0] - buffered, *args[1:])
            try:
                from demiflow.execution.contracts.record_codec import codec_workspace_scope
                with codec_workspace_scope(lambda peak, held, maximum, *, native_basis: workspace.claim('business', peak, held, maximum, native_basis=native_basis)):
                    return function(*call_args, resident_bytes=workspace.business_limit, retained=retained, **kwargs)
            except DataflowError as exc:
                if _frame_block_rows > 1 and exc.code == 'BUDGET_EXCEEDED':
                    # No body/lease was published: seal a smaller original
                    # prefix, preserving every row, callback and route ID.
                    raise DataflowError('CAPACITY_PENDING', 'Original block representation needs a smaller window',
                        context={'delivery_split_at': _frame_block_rows // 2}, retryable=True) from exc
                if _frame_optional_capture and exc.code in ('BUDGET_EXCEEDED', 'CAPACITY_PENDING'):
                    raise DataflowError('CAPACITY_PENDING',
                        'Optional capture awaits its original physical workspace') from exc
                peak = exc.context.get('codec_workspace_bytes')
                limit = exc.context.get('resident_limit_bytes')
                checkpoint_bytes = exc.context.get('checkpoint_workspace_bytes', 0)
                queued_bytes = exc.context.get('queued_workspace_bytes', 0)
                if (exc.code == 'BUDGET_EXCEEDED' and queued_bytes and peak is not None
                        and peak - queued_bytes <= limit and admission is not None):
                    # No future queue descriptor remains on this measurement
                    # stack when its original holding is actually returned.
                    if admission.revoke(peak - limit):
                        continue
                # This synchronous input cannot exit before this codec/callback
                # returns. Only other peers can release credit while we wait.
                pinned = min(peer_bytes, getattr(self, '_frame_input_hold_bytes', 0))
                waitable_peer = peer_bytes - pinned
                if (exc.code != 'BUDGET_EXCEEDED' or peak is None or not (waitable_peer or checkpoint_bytes)
                        or peak - waitable_peer - checkpoint_bytes > limit):
                    raise
                if time.monotonic() >= deadline:
                    raise DataflowError('DEADLINE_EXCEEDED', 'record codec credit deadline') from exc
                if self._advance_local_delivery():
                    continue
                with self._condition:
                    if generation == self._wake_generation:
                        self._condition.wait(.01)

    def _publish(self, record, *, edge=None, spec=None, target=None, delivery=None,
                 route_sequence=None, validated_raw=None):
        output_release = None
        if self._checkpoint_window is not None:
            from demiflow.execution.worker.checkpoint_window import GROWTH_RESERVATION
            reservation = GROWTH_RESERVATION.get()
            if reservation is None or reservation.window is not self._checkpoint_window:
                raise DataflowError('INVALID_CONTRACT', 'Output has no original whole invocation reservation')
            output_release = reservation.output(edge.edge_id if edge is not None else None, record.encoded_bytes)
        if spec is not None and spec.mode == 'finite_sealed':
            stream = self._finite_buffer(spec)
            size, chunks = self._frame_call(frame_parts, record, self.bounds,
                                            target=target, raw=validated_raw)
            units = getattr(self, '_operator_units', None)
            unit = units.get(edge.producer) if units else None
            if unit is not None:
                from ..contracts.operator_checkpoint_spec import operator_finite_frame_capacity
                capacity = operator_finite_frame_capacity(unit.outputs.limits or {})
                if capacity is not None and size > capacity:
                    chunks.close()
                    raise DataflowError('BUDGET_EXCEEDED', 'Finite output frame exceeds its sealed reader capacity')
            if stream.bytes + size > spec.storage_bytes:
                chunks.close()
                raise DataflowError('BUDGET_EXCEEDED', 'finite producer exceeds reserved storage')
            stream.append_parts(record, chunks, size=size)
            return
        if spec is not None or getattr(self, '_operator_units', None) is not None:
            # The independent terminal already owns its original durable
            # results. Use the same bounded ordinary transport buffer for
            # live delivery, including its existing 10 ms/EOI/full flushes.
            self._delivery_blocks.append(record, edge=edge, spec=spec, target=target,
                delivery=delivery, sequence=route_sequence, release=output_release)
            return
        self._publish_records((record,), edge=edge, spec=spec, target=target, delivery=delivery,
            first_sequence=route_sequence, last_sequence=route_sequence,
            output_releases=(output_release,), validated_raw=validated_raw)

    def _flush_delivery_blocks(self, *, reason, edge_id=None):
        blocks = getattr(self, '_delivery_blocks', None)
        if blocks:
            blocks.flush(reason=reason, edge_id=edge_id)

    def _hold_output_wait(self, edge):
        # Only the producer of this blocked publication and its actual local
        # call stack are affected. Buffered flushes retain edge provenance;
        # unrelated branches and old works do not acquire a new demand fact.
        occurrences = set(getattr(self, '_active_outputs', ()))
        if edge is not None:
            occurrences.add(edge.producer)
        releases = []
        try:
            for occurrence in occurrences:
                kernel = self.e._kernels.get((occurrence, self.partition))
                calls = getattr(kernel, '_calls', None)
                if calls is not None and calls.execution_slots is not None:
                    releases.append(calls.hold_output_wait())
        except BaseException:
            for release in releases:
                release()
            raise
        return releases

    def _publish_records(self, records, *, edge, spec, target, delivery,
                         first_sequence, last_sequence, output_releases, validated_raw=None):
        row_count = len(records)
        encoded_bytes = sum(record.encoded_bytes for record in records)
        callbacks = tuple(callback for callback in output_releases if callback is not None)
        def output_release():
            for callback in callbacks:
                callback()
        output_release = output_release if callbacks else None
        delivery = delivery or self.e._next_operation_id('terminal')
        deadline = time.monotonic() + self.bounds.timeout_ms / 1000
        output_wait = None
        try:
            while True:
                self.services.check_stop()
                if self.e._cancel_event.is_set():
                    raise DataflowError('CANCELLED', 'business execution cancelled')
                with self._condition:
                    generation = self._wake_generation
                try:
                    if (len(self._credits) >= self._credit_limit
                            or not self.e._transport.has_capacity):
                        raise DataflowError('CAPACITY_PENDING', 'data credit exhausted', retryable=True)
                    lease = (reserve_credit(spec.channel_id, target, rows=row_count, size_bytes=encoded_bytes,
                               operation_id=delivery, state=self.e._channels) if spec is not None else None)
                    break
                except DataflowError as exc:
                    if not exc.retryable:
                        raise
                    if output_wait is None:
                        output_wait = self._hold_output_wait(edge)
                    if (self._park_mode and spec is not None and not (
                            spec.mode == 'memory_incremental'
                            and len(self._credits) < self._credit_limit)):
                        raise DataflowError('RESOURCE_INFEASIBLE',
                            'one operator invocation exceeds the parked durable credit window; co-resident execution required') from exc
                    if time.monotonic() >= deadline:
                        raise DataflowError('DEADLINE_EXCEEDED', 'data delivery credit deadline') from exc
                    if self._advance_local_delivery():
                        continue
                    with self._condition:
                        if (generation == self._wake_generation
                                and not self.e._cancel_event.is_set()):
                            self._condition.wait(.01)
        finally:
            for release in output_wait or ():
                release()
        payload = {'delivery_id': delivery, 'producer_partition': self.partition,
                   'target_partition': target, 'edge_id': edge.edge_id if edge else None,
                   'route_epoch': spec.route_epoch if spec is not None else TERMINAL_ROUTE_EPOCH,
                   'first_route_sequence': first_sequence if spec is not None else self._terminal_delivery_sequence,
                   'last_route_sequence': last_sequence if spec is not None else self._terminal_delivery_sequence + row_count - 1}
        from demiflow.execution.contracts.dataflow import TransferBlock
        from demiflow.execution.contracts.dataflow_codec import encode_wire
        key = None
        release_started = False
        try:
            if spec is None or spec.mode == 'memory_incremental':
                force_frames = False
                while True:
                    body, format, carriers = self._prepare_transfer_records(records, edge=edge, spec=spec,
                        target=target, validated_raw=validated_raw, force_frames=force_frames)
                    while self._advance_local_delivery():
                        pass
                    output_wait = None
                    try:
                        while True:
                            self.services.check_stop()
                            if self.e._cancel_event.is_set():
                                raise DataflowError('CANCELLED', 'business execution cancelled')
                            with self._condition:
                                generation = self._wake_generation
                            try:
                                locator = self._peer.put(body, format=format, row_count=row_count,
                                    encoded_bytes=encoded_bytes, carriers=carriers,
                                    deadline_ms=max(1, int((deadline - time.monotonic()) * 1000)))
                                break
                            except DataflowError as exc:
                                # This exact prepared body and channel lease remain on
                                # the original business stack. No key/physical owner
                                # has been installed and no source/kernel is rerun.
                                if (exc.code != 'CAPACITY_PENDING' or not exc.retryable
                                        or not exc.context.get('transport_publication_pending')):
                                    raise
                                if output_wait is None:
                                    output_wait = self._hold_output_wait(edge)
                                # A terminal's consumer is the live Driver,
                                # even when this Worker can park. Its ACK can
                                # release the same physical window, just as
                                # the already co-resident memory edge can.
                                if time.monotonic() >= deadline:
                                    raise DataflowError('DEADLINE_EXCEEDED', 'physical output release deadline') from exc
                                if self._advance_local_delivery():
                                    continue
                                with self._condition:
                                    if generation == self._wake_generation and not self.e._cancel_event.is_set():
                                        self._condition.wait(.01)
                    finally:
                        for release in output_wait or ():
                            release()
                    key = locator['key']
                    block = TransferBlock('demiflow.transfer_block.v1', delivery, row_count,
                                          encoded_bytes, None, locator)
                    payload['block'] = json.loads(encode_wire(block, type_name='TransferBlock', bounds=self.bounds))['payload']
                    if self._transfer_descriptor_fits(payload, terminal=edge is None):
                        break
                    release_started = True
                    self._peer.release(key)
                    release_started = False
                    key = None
                    if row_count > 1:
                        raise DataflowError('CAPACITY_PENDING', 'Original control descriptor needs a smaller transfer prefix',
                            context={'delivery_split_at': row_count // 2}, retryable=True)
                    if format == 'buffer_views' and (spec is None or spec.transport_requirement == 'any'):
                        force_frames = True
                        continue
                    raise DataflowError('RESOURCE_INFEASIBLE', 'Transfer descriptor exceeds its bound driver control receiver')
            else:
                frame = self._encode_transfer_frames(records, validated_raw)
                from contextlib import closing, nullcontext
                purpose = (closing(self.services.store.scoped(None, bounds=self.bounds, operator_delivery_id=delivery))
                    if getattr(self, '_operator_units', None) is not None else nullcontext(self.services.store))
                with purpose as transport_store:
                    ref = transport_store.put(iter([frame]), max_bytes=len(frame),
                                              media_type=RECORD_FRAMES_MEDIA_TYPE)
                units = getattr(self, '_operator_units', None)
                if units is not None:
                    unit = units[edge.producer]
                    stream = dict(producer_unit_id=unit.slot.unit_id, edge_id=edge.edge_id,
                        output_port=edge.output_port, target_partition=target, route_epoch=spec.route_epoch)
                    with unit.slot.lock:
                        unit.outputs.reuse_delivery(ref, records, stream=stream, first=first_sequence)
                    self._frame_metadata_bytes = None
                block = TransferBlock('demiflow.transfer_block.v1', delivery, row_count,
                                      encoded_bytes, ref, None)
            payload['block'] = json.loads(encode_wire(block, type_name='TransferBlock', bounds=self.bounds))['payload']
            if key is None and not self._transfer_descriptor_fits(payload, terminal=edge is None):
                raise DataflowError('RESOURCE_INFEASIBLE', 'Durable descriptor exceeds its bound driver control receiver')
            if key is not None or output_release is not None or getattr(self, '_operator_units', None) is not None:
                work, epoch = self._work_binding
                self.e._transport.publish(delivery, owner=(work.work_id, epoch),
                    partition=self.partition, key=key, lease=lease, channels=self.e._channels,
                    notify=self._peer_admitted, payload=payload,
                    receiver=self._delivery_receiver(edge, spec, target), on_released=output_release)
                pending = getattr(self, '_delivery_blocks', None)
                if pending is not None:
                    pending.handed_off(callbacks)
        except BaseException:
            if release_started:
                raise  # The original physical owner and credit remain live for cleanup.
            if key is not None:
                self._peer.release(key)
            if lease is not None:
                self.e._channels.release(lease)
            raise
        with self._condition:
            self._credits[delivery] = (lease, key)
            if spec is not None and spec.mode == 'durable_incremental':
                self._credit_payloads[delivery] = payload
        if edge is not None:
            self._remember_checkpoint_block(payload, output=True)
        if edge is None or self._direct is None or not self._direct.publish(payload):
            self._send('terminal' if edge is None else 'data', payload)
        if spec is None:
            self._terminal_delivery_sequence += row_count
        else:
            self._transport_tails[(edge.edge_id, target)] = last_sequence

    def _transfer_descriptor_fits(self, payload, *, terminal):
        if not terminal and self._direct is not None:
            key = payload['edge_id'], payload['target_partition']
            if key in self._direct.outputs:
                from ..exchange.peer_control import MAX_FRAME
                return len(json.dumps(payload, separators=(',', ':'), allow_nan=False)) <= MAX_FRAME
        from .control_delivery import transfer_event_fits
        limits = self.e._driver_control_limits
        if limits is None:
            raise DataflowError('FENCED', 'Output precedes its actual driver control binding')
        event = self.e._event('terminal' if terminal else 'data', payload=payload,
            operation_id=payload['delivery_id'], work_binding=self._work_binding)
        return transfer_event_fits(event, bounds=self.bounds, limits=limits)

    def _delivery_receiver(self, edge, spec, target):
        if spec is None:
            return None
        work, epoch = self._work_binding
        route = self.e._transport_routes.get((work.work_id, epoch, edge.edge_id, target, spec.route_epoch))
        if route is None:
            return None
        fields, endpoint, _ = route
        return endpoint.identity, fields['receiver_work_id'], fields['receiver_assignment_epoch']

    def _deliver_local(self, command):
        active = (self.e._work_binding == self._work_binding and not self._paused
                  and self._sealed_cut is None and not self._inputs_sealed
                  and not self.e._cancel_event.is_set())
        self.e._deliver_local(command, direct=active)

    def _advance_local_delivery(self, *, material_only=False):
        """Move one already published body while preserving business order.

        Credit or checkpoint pressure can block the business command ahead of
        a transport request for output already issued by this same work. Move
        that original request to its receiver without executing either queued
        input: otherwise the producer waits for credit which only this request
        can return. Crossing a queue member always uses enqueue-only delivery.
        """
        with self._condition:
            command = next((item for item in self._queue if item['kind'] == 'deliver_local'), None)
            if command is None:
                return False
            enqueue_only = material_only or command is not self._queue[0]
            self._remove_queued(command)
        if enqueue_only:
            self.e._deliver_local(command, direct=False)
        else:
            self._deliver_local(command)
        return True

    def _encode_transfer_frame(self, record, raw=None):
        from demiflow.execution.contracts.record_codec import encode_frame, admit_workspace
        if raw is None:
            return self._frame_call(encode_frame, record, self.bounds)
        size, chunks = self._frame_call(frame_parts, record, self.bounds, raw=raw)
        from demiflow.execution.contracts.record_codec import retained_record_bytes
        self._frame_call(admit_workspace,
            3 * size + len(raw) + retained_record_bytes(record, self.bounds) + 4096, self.bounds)
        return b''.join(chunks)

    def _prepare_transfer(self, record, *, edge, spec, target, validated_raw):
        return self._prepare_transfer_records((record,), edge=edge, spec=spec,
            target=target, validated_raw=validated_raw)

    def _encode_transfer_frames(self, records, raw=None):
        if len(records) == 1:
            return self._encode_transfer_frame(records[0], raw)
        from demiflow.execution.contracts.record_codec import admit_workspace, encode_frame
        frames, size = [], 0
        for index, record in enumerate(records):
            frame = self._frame_call(encode_frame, record, self.bounds, _frame_retained=size,
                _frame_block_rows=len(records))
            if size + len(frame) > self.bounds.max_batch_bytes:
                raise DataflowError('CAPACITY_PENDING', 'Seal the original bounded frame prefix',
                    context={'delivery_split_at': index}, retryable=True)
            frames.append(frame)
            size += len(frame)
        self._frame_call(admit_workspace, 2 * size + 64 + len(frames) * 8, self.bounds,
            _frame_block_rows=len(records))
        return b''.join(frames)

    def _prepare_transfer_records(self, records, *, edge, spec, target, validated_raw, force_frames=False):
        from demiflow.execution.contracts.dataflow import describe_buffer_block
        from demiflow.execution.contracts.record_codec import admit_workspace
        from demiflow.execution.exchange.dataflow_transport import select_transport

        pending = getattr(self, '_delivery_blocks', None)
        arrow_owner = getattr(self, '_arrow_output_owner', None)
        native_arrow = arrow_owner is not None and all(
            getattr(getattr(record.inline, 'block', None), 'owner', None) is arrow_owner for record in records)
        buffered = native_arrow or pending is not None and pending.owns_records(records)
        producer = self._peer.endpoint
        if producer is None:
            raise DataflowError('FENCED', 'Output precedes physical transport installation')
        route = None
        if spec is not None:
            work, epoch = self._work_binding
            route = self.e._transport_routes.get((work.work_id, epoch, edge.edge_id,
                                                  target, spec.route_epoch))
        elif self.e._terminal_transport is not None:
            endpoint, shared_allowed = self.e._terminal_transport
            route = (None, endpoint, shared_allowed)
        receiver = route[1] if route is not None else None
        requirement = spec.transport_requirement if spec is not None else 'any'
        if force_frames:
            if requirement != 'any':
                raise DataflowError('RESOURCE_INFEASIBLE', 'Required native representation has no frame fallback')
            return self._encode_transfer_frames(records, validated_raw), 'record_frames', ('tcp',)
        if requirement != 'any':
            from demiflow.execution.contracts.transport_requirements import validate_transport_pair
            validate_transport_pair(requirement, producer, receiver, shared_allowed=route is not None and route[2])
        same_process = receiver is not None and (producer.host_id, producer.process_key) == (
            receiver.host_id, receiver.process_key)
        if (same_process and route[2] and 'records' in receiver.formats and not native_arrow
                and requirement != 'same_host_shared'):
            from demiflow.execution.contracts.record_codec import retained_records_bytes
            self._frame_call(admit_workspace,
                (64 + 8 * len(records) if buffered else retained_records_bytes(records, self.bounds)) + 4096,
                self.bounds, _frame_block_rows=len(records))
            candidates = ('local_ref', 'local_channel') if receiver.controller_id is None else ('local_channel',)
            return records, 'records', tuple(carrier for carrier in candidates
                if carrier in producer.carriers and carrier in receiver.carriers)
        block = describe_buffer_block(records, bounds=self.bounds)
        if block is None or receiver is not None and 'buffer_views' not in receiver.formats:
            if requirement != 'any':
                raise DataflowError('RESOURCE_INFEASIBLE', 'Output representation cannot use its required shared carrier')
            return self._encode_transfer_frames(records, validated_raw), 'record_frames', ('tcp',)
        if native_arrow:
            from demiflow.execution.contracts.buffer_layout import BufferBlock
            # The freshly copied complete descriptor is self-contained. This
            # known Arrow owner needs only its original packed buffers, not
            # the temporary Record shells and source layout that described it.
            from demiflow.execution.contracts.buffer_layout import retained_buffer_bytes
            block = BufferBlock(block.layout, block.buffers, arrow_owner,
                max(arrow_owner.get_total_buffer_size(), retained_buffer_bytes(block.buffers)))
        body_bytes = sum(len(view) for view in block.buffers)
        from demiflow.execution.contracts.buffer_layout import buffer_transport_residency, layout_bytes
        from demiflow.execution.contracts.record_codec import metadata_structure_bound, resident_limit
        from demiflow.execution.exchange.dataflow_transport import _packing
        _, packed_bytes = _packing(block.layout, tuple(view.nbytes for view in block.buffers))
        with self._peer._lock:
            output = self._peer._native_output(block.buffers, block.layout)
            direct = output is not None and output.fd is not None
        common = dict(layout_encoded_bytes=len(layout_bytes(block.layout)),
            layout_resident_bytes=metadata_structure_bound(block.layout), buffer_count=len(block.buffers))
        private = buffer_transport_residency(backing_bytes=block.resident_bytes,
            shared_backing=False, direct_output=False, **common)
        shared = buffer_transport_residency(backing_bytes=packed_bytes,
            shared_backing=True, direct_output=direct, source_backing_bytes=block.resident_bytes, **common)
        # Subtract only a body already held by this same original work. The
        # publication still needs its new descriptors; private -> shared also
        # needs the complete source parent beside the packed destination.
        held_body = block.resident_bytes if buffered else 0
        if held_body:
            from demiflow.execution.contracts.buffer_layout import BufferRowRef, buffer_block_resident_charge
            if any(type(record.inline) is BufferRowRef
                   and buffer_block_resident_charge(record.inline.block) == 0 for record in records):
                # A borrowed shared input has only shells in this work's
                # ledger. Do not subtract its remote producer's body again.
                held_body = 0
        if output is not None:
            held_body = max(held_body, output.size)
        private_bytes = max(0, private.preparation_bytes - min(held_body, block.resident_bytes))
        shared_bytes = max(0, shared.preparation_bytes - min(held_body,
            packed_bytes if direct else block.resident_bytes))
        def fits(size, *, resident_bytes=None, retained=0):
            return size + retained <= resident_limit(self.bounds, resident_bytes)
        private_fits = self._frame_call(fits, private_bytes)
        shared_fits = self._frame_call(fits, shared_bytes)
        if receiver is None:
            self._frame_call(admit_workspace, private_bytes, self.bounds, _frame_block_rows=len(records))
            return block, 'buffer_views', ('tcp',)
        available = set(producer.carriers) & set(receiver.carriers)
        local = same_process and route[2] and 'local_channel' in available
        shared_candidate = route[2] and 'shm' in available and (
            body_bytes >= self.e.assignment.exchange_shared_min_bytes or requirement != 'any')
        eligible_costs = ([private_bytes] if local or requirement == 'any' and 'tcp' in available else [])
        if shared_candidate:
            eligible_costs.append(shared_bytes)
        if eligible_costs and not ((local or requirement == 'any') and private_fits
                                   or shared_candidate and shared_fits):
            # Let the original frame owner wait for real prior releases or
            # request a smaller bounded block. No new grant or forced TCP.
            self._frame_call(admit_workspace, min(eligible_costs), self.bounds,
                _frame_block_rows=len(records))
            private_fits = self._frame_call(fits, private_bytes)
            shared_fits = self._frame_call(fits, shared_bytes)
        offers = tuple(carrier for carrier in producer.carriers
            if (carrier == 'shm' and shared_fits
                or carrier == 'tcp' and private_fits and requirement == 'any'
                or carrier in ('local_ref', 'local_channel') and private_fits))
        carrier = select_transport(mode='memory_incremental', producer=producer,
            consumer=receiver, format='buffer_views', size_bytes=body_bytes,
            offers=offers, direct_ready=False, independent_progress=True,
            shared_allowed=route[2], shared_budget_fits=shared_fits, tcp_budget_fits=private_fits,
            shm_min_bytes=self.e.assignment.exchange_shared_min_bytes, requirement=requirement)
        if carrier == 'pending':
            raise DataflowError('CAPACITY_PENDING', 'No admitted transport representation', retryable=True)
        self._frame_call(admit_workspace, shared_bytes if carrier == 'shm' else private_bytes,
            self.bounds, _frame_block_rows=len(records))
        fallbacks = ('shm', 'tcp') if carrier == 'shm' and requirement == 'any' and private_fits else (carrier,)
        return block, 'buffer_views', fallbacks

    def _receive_data(self, command, *, reservations=None):
        # Reading and decoding a delivery is the consuming node's own work.
        edge = next((e for e in self.e._graph.edges if e.edge_id == command['edge_id']), None)
        if edge is None or edge.consumer not in self.e._node_specs:
            return self._receive_delivery(command, reservations=reservations)
        previous = self._enter_node(edge.consumer)
        try:
            return self._receive_delivery(command, reservations=reservations)
        finally:
            self._leave_node(previous)

    def _restore_output_holds(self, command):
        value = command.get('restored_output_holds')
        window = self._checkpoint_window
        if value is None:
            if window is not None and window._restore_cut_id is not None:
                raise DataflowError('FENCED', 'Recovered work lacks its original output occupancy')
            return
        from demiflow.execution.contracts.checkpoint_control import decode_restored_output_holds
        value = decode_restored_output_holds(value, bounds=self.bounds)
        work, epoch = self._work_binding
        if (window is None or (command.get('work_id'), command.get('assignment_epoch')) != (work.work_id, epoch)):
            raise DataflowError('FENCED', 'Output occupancy differs from its current work binding')
        window.restore_outputs(value)

    def _reserve_checkpoint_entry(self, entry, *, finishing=False, rows=None):
        window = getattr(self, '_checkpoint_window', None)
        if window is None:
            return None
        reservation = (window.reserve(entry, finishing=finishing) if rows is None else
                       window.reserve_many(entry, rows, finishing=finishing))
        if reservation is None:
            notice = window.pressure(self.partition)
            if notice is not None:
                self._send('checkpoint_pressure', notice)
        return reservation

    def _stage_checkpoint_ingress(self):
        """Adopt one original queued body without processing any of its rows."""
        from demiflow.execution.contracts.transport import validate_transfer_payload
        with self._condition:
            command = next((value for value in self._queue if value['kind'] == 'data'
                and value['delivery_id'] not in self._checkpoint_ingress), None)
        if command is None:
            return 0
        payload = {key: value for key, value in command.items()
            if key not in ('kind', 'work_id', 'assignment_epoch', 'activity_generation')}
        block = validate_transfer_payload(payload)
        spec = self._exchange.get(payload['edge_id'])
        edge = next((value for value in self.e._graph.edges if value.edge_id == payload['edge_id']), None)
        limit = self._checkpoint_window.spec.ingress.get(payload['edge_id'])
        work, epoch = self._work_binding
        if (spec is None or edge is None or edge.consumer not in self.e._node_specs
                or limit is None or not 0 < block.row_count <= self._checkpoint_window.spec.admission_units
                or (command.get('work_id'), command.get('assignment_epoch')) != (work.work_id, epoch)
                or type(command.get('assignment_epoch')) is not int
                or self.partition not in spec.consumer_partitions
                or payload['producer_partition'] not in spec.producer_partitions
                or payload['target_partition'] != self.partition
                or payload['route_epoch'] != spec.route_epoch):
            raise DataflowError('FENCED', 'Material admission differs from its sealed input stream')
        with self._condition:
            originals = tuple(item for item in self._checkpoint_ingress.values()
                              if item['payload']['edge_id'] == payload['edge_id'])
        from demiflow.execution.contracts.record_codec import metadata_bytes
        metadata = metadata_bytes(payload) + 256
        wire = block.peer['bytes'] if block.peer is not None else block.artifact.size_bytes
        dynamic = self._checkpoint_window.spec.capture_limits is not None
        proposed_body = block.row_count * (limit.body_bytes // limit.rows)
        if not dynamic and (wire > block.row_count * (limit.frame_bytes // limit.rows)
                or metadata > limit.metadata_bytes // limit.rows):
            raise DataflowError('INVALID_CONTRACT', 'Original transfer exceeds its sealed material admission bound')
        if (len(originals) + 1 > limit.descriptor_limit
                or sum(item['payload']['block']['row_count'] for item in originals) + block.row_count > limit.rows
                or sum(item['payload']['block']['encoded_bytes'] for item in originals) + block.encoded_bytes > limit.payload_bytes
                or sum(item['metadata_bytes'] for item in originals) + metadata > limit.metadata_bytes
                or sum(item['wire_bytes'] for item in originals) + wire > limit.frame_bytes
                or sum(item['body_bytes'] for item in originals) + proposed_body > limit.body_bytes):
            return 0
        release = self.e._transport.consumer(command, owner=(work.work_id, epoch), rows=block.row_count)
        delivery = payload['delivery_id']
        def physical_release():
            release.release()
            with self._condition:
                self._checkpoint_ingress.pop(delivery, None)
                self._frame_metadata_bytes = None
            self.wake()
        borrowed = raw = records = None
        previous_input_hold = getattr(self, '_frame_input_hold_bytes', 0)
        try:
            if block.peer is not None:
                from demiflow.execution.contracts.record_codec import admit_workspace
                borrowed = read_peer(block.peer, bounds=self.bounds, receiver=self._peer.endpoint,
                    transport=self._peer, deadline_ms=self.bounds.timeout_ms, on_released=physical_release,
                    requirement=spec.transport_requirement, frame_call=self._frame_call)
                self._frame_input_hold_bytes = max(previous_input_hold, borrowed.held_bytes)
                records = self._transfer_records(borrowed.body, borrowed.format, body_is_retained=True)
            else:
                raw = self._frame_call(read_document, block.artifact, self.services.store,
                    self.bounds, _maximum=self.bounds.max_batch_bytes)
                records = self._transfer_records(raw, 'record_frames')
            count = logical_bytes = 0
            for record in records:
                count += 1
                logical_bytes += record.encoded_bytes
                if count > block.row_count or logical_bytes > block.encoded_bytes:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Material admission exceeds original transfer body')
            record = None
            if (count, logical_bytes) != (block.row_count, block.encoded_bytes):
                raise DataflowError('CORRUPT_ARTIFACT', 'Material admission differs from original transfer body')
            body_bytes = borrowed.held_bytes if borrowed is not None else len(raw)
            if body_bytes > proposed_body:
                raise DataflowError('INVALID_CONTRACT', 'Original body exceeds its sealed material admission bound')
            self.e._capture_delivery_gap(payload, borrowed)
            with self._condition:
                self._checkpoint_ingress[delivery] = dict(payload=payload, borrowed=borrowed,
                    raw=raw, release=release, processing=False, body_bytes=body_bytes,
                    metadata_bytes=metadata, wire_bytes=wire)
                self._frame_metadata_bytes = None
            borrowed = None  # Same queue item now owns the original physical root.
            release.admit(0)
            return 1
        finally:
            try:
                if records is not None:
                    records.close()
                if borrowed is not None:
                    borrowed.close()
            finally:
                self._frame_input_hold_bytes = previous_input_hold

    def _start_delivery(self, command, *, prefetched=None, reservations=None):
        if getattr(self, '_active_delivery', None) is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original delivery still owns its input iterator')
        from demiflow.execution.contracts.record_codec import admit_workspace
        try:
            self._frame_call(admit_workspace, 4096, self.bounds)
            self._active_delivery = _DeliveryContinuation(self, command,
                prefetched=prefetched, reservations=reservations)
        except BaseException:
            if reservations is not None:
                for value in reservations:
                    value.release()
            raise
        self._active_input_values = (command,)
        self._frame_metadata_bytes = None

    def _start_source(self, source, split_id, reader, reservation):
        if getattr(self, '_active_source', None) is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original source handoff is still active')
        from demiflow.execution.contracts.record_codec import admit_workspace
        try:
            self._frame_call(admit_workspace, 4096, self.bounds)
            unit = (getattr(self, '_operator_units', None) or {}).get(source)
            if unit is None:
                self._active_source = _SourceContinuation(self, source, split_id, reader, reservation)
            else:
                with unit.slot.lock:
                    # A capture may have stopped the grant since the earlier
                    # readiness observation. Admission and active ownership
                    # must be atomic with that source's local capture.
                    if (unit.source_window is None or not unit.ready_for_input()
                            or not unit.source_window.can_read()):
                        return False
                    self._active_source = _SourceContinuation(self, source, split_id, reader, reservation)
            return True
        except BaseException:
            if reservation is not None:
                self._checkpoint_window.undo_empty(reservation)
            raise

    def _start_input_handoff(self, reader, occurrence, factory):
        if getattr(self, '_active_input_handoff', None) is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original input handoff is still active')
        from demiflow.execution.contracts.record_codec import admit_workspace
        self._frame_call(admit_workspace, 4096, self.bounds)
        self._active_input_handoff = _InputHandoff(self, reader, occurrence, factory)

    def _advance_input_handoff(self, *, max_records, deadline):
        owner = self._active_input_handoff
        if self._work_binding != owner.binding or self.e._work_binding != owner.binding:
            raise DataflowError('FENCED', 'Input handoff lost its original work binding')
        previous = self._enter_node(owner.occurrence)
        processed = 0
        try:
            while not owner.done and processed < max_records and time.monotonic() < deadline:
                self.services.check_stop()
                try:
                    count = owner.context.run(next, owner.iterator)
                    processed += count
                    if not count:  # Original capacity yield: let control/Saver advance.
                        break
                except StopIteration as result:
                    processed += result.value or 0
                    owner.done = True
            if owner.done:
                owner.close()
                self._active_input_handoff = None
            return processed
        except BaseException as primary:
            try:
                owner.close()
            except BaseException as cleanup:
                primary.add_note(f'Original input handoff cleanup remains pending: {cleanup!r}')
            else:
                self._active_input_handoff = None
            raise
        finally:
            self._leave_node(previous)

    def _advance_source(self, *, max_records, deadline):
        owner = self._active_source
        if self._work_binding != owner.binding or self.e._work_binding != owner.binding:
            raise DataflowError('FENCED', 'Source continuation lost its original work binding')
        previous = self._enter_node(owner.source)
        processed = 0
        try:
            while not owner.done and processed < max_records and time.monotonic() < deadline:
                self.services.check_stop()
                try:
                    count = owner.context.run(next, owner.iterator)
                    processed += count
                    if not count:  # Original capacity yield: let control/Saver advance.
                        break
                except StopIteration as result:
                    processed += result.value or 0
                    owner.done = True
            if owner.done:
                owner.close()
                self._active_source = None
            return processed
        except BaseException as primary:
            try:
                owner.close()
            except BaseException as cleanup:
                primary.add_note(f'Original source handoff cleanup remains pending: {cleanup!r}')
            else:
                self._active_source = None
            raise
        finally:
            self._leave_node(previous)

    def _start_kernel(self, occurrence, kernel, *, port=None, edge_id=None, allow_batch=True, reservation=None):
        if getattr(self, '_active_kernel', None) is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original kernel iterator is still active')
        unit = (getattr(self, '_operator_units', None) or {}).get(occurrence)
        if unit is not None and kernel.spec.kind == 'StreamGroupBatchesOp':
            # Timers and EOF can flush several groups in one continuation,
            # just like push. Reuse its existing local admission boundary so
            # that an earlier output-only spool is captured before more work.
            with unit.slot.lock:
                if not unit.ready_for_input():
                    return False
        from demiflow.execution.contracts.record_codec import admit_workspace
        try:
            self._frame_call(admit_workspace, 4096, self.bounds)
            self._active_kernel = _KernelContinuation(self, occurrence, kernel, port=port,
                edge_id=edge_id, allow_batch=allow_batch, reservation=reservation)
        except BaseException:
            if reservation is not None:
                self._checkpoint_window.undo_empty(reservation)
            raise
        return True

    def _advance_kernel(self, *, max_records, deadline):
        owner = self._active_kernel
        if self._work_binding != owner.binding or self.e._work_binding != owner.binding:
            raise DataflowError('FENCED', 'Kernel continuation lost its original work binding')
        previous = self._enter_node(owner.occurrence)
        processed = 0
        try:
            while not owner.done and processed < max_records and time.monotonic() < deadline:
                self.services.check_stop()
                try:
                    count = owner.context.run(next, owner.iterator)
                    processed += count
                    if not count:  # Original capacity yield: let control/Saver advance.
                        break
                except StopIteration:
                    owner.done = True
                    if owner.edge_id is not None:
                        processed += 1  # The original port EOI also uses this quantum.
            if owner.done:
                owner.close()
                self._active_kernel = None
                if owner.edge_id is not None:
                    self._finished_ports.add(owner.edge_id)
                if owner.finish_requested:
                    self._finish_node(owner.occurrence)
                if owner.inputs_requested:
                    self._close_inputs(owner.occurrence)
            return processed
        except BaseException as primary:
            try:
                owner.close()
            except BaseException as cleanup:
                primary.add_note(f'Original kernel iteration cleanup remains pending: {cleanup!r}')
            else:
                self._active_kernel = None
            raise
        finally:
            self._leave_node(previous)

    def _advance_delivery(self, *, max_records, deadline):
        owner = self._active_delivery
        if self._work_binding != owner.binding or self.e._work_binding != owner.binding:
            raise DataflowError('FENCED', 'Delivery continuation lost its original work binding')
        edge = next((edge for edge in self.e._graph.edges
                     if edge.edge_id == owner.command['edge_id']), None)
        previous = self._enter_node(edge.consumer) if edge is not None else self._busy_owner
        processed = 0
        try:
            while not owner.done and processed < max_records and time.monotonic() < deadline:
                self.services.check_stop()
                try:
                    count = owner.context.run(next, owner.iterator)
                    processed += count
                    if not count:  # Original capacity yield: let control/Saver advance.
                        break
                except StopIteration as result:
                    processed += result.value or 0
                    owner.done = True
            if owner.done:
                owner.close()
                self._active_delivery = None
                self._active_input_values = ()
                self._frame_metadata_bytes = None
            return processed
        except BaseException as primary:
            try:
                owner.close()
            except BaseException as cleanup:
                primary.add_note(f'Original delivery cleanup remains pending: {cleanup!r}')
            else:
                self._active_delivery = None
                self._active_input_values = ()
                self._frame_metadata_bytes = None
            raise
        finally:
            self._leave_node(previous)

    def _receive_delivery(self, command, *, prefetched=None, reservations=None):
        # The original direct-call entry remains synchronous. Queued input
        # uses the same iterator but returns between actual accepted rows.
        self._start_delivery(command, prefetched=prefetched, reservations=reservations)
        while self._active_delivery is not None:
            self._advance_delivery(max_records=self.bounds.max_pending_events,
                                   deadline=time.monotonic() + self.bounds.timeout_ms / 1000)

    def _receive_delivery_owned(self, command, *, prefetched=None, reservations=None, owner):
        from demiflow.execution.contracts.transport import validate_transfer_payload
        from demiflow.execution.contracts.record_codec import admit_workspace
        payload = {key: value for key, value in command.items()
                   if key not in ('kind', 'work_id', 'assignment_epoch', 'activity_generation')}
        block = validate_transfer_payload(payload)
        from .whole_inputs import validate_fixed_payload
        validate_fixed_payload(self, payload)
        self._active_input_values = (command, payload, block)
        self._frame_metadata_bytes = None
        self._frame_call(admit_workspace, 0, self.bounds)
        row_count, encoded_bytes, artifact = block.row_count, block.encoded_bytes, block.artifact
        # Validation temporarily constructs a frozen DTO. Keep the already
        # validated original locator, not a second full locator throughout
        # decoding and the business callback. The caller still owns command.
        original = payload['block']
        peer = original.peer if type(original) is TransferBlock else original['peer']
        del block
        self._active_input_values = (command, payload, artifact)
        self._frame_metadata_bytes = None
        edge_id = command['edge_id']
        edge = next((e for e in self.e._graph.edges if e.edge_id == edge_id), None)
        spec = self._exchange.get(edge_id)
        if (edge is None or spec is None or edge.consumer not in self.e._node_specs
                or command['producer_partition'] not in spec.producer_partitions
                or self.partition not in spec.consumer_partitions
                or command['target_partition'] != self.partition
                or command['route_epoch'] != spec.route_epoch):
            raise DataflowError('FENCED', 'delivery is outside assigned physical edge')
        memory = spec.mode == 'memory_incremental'
        operator_stream = None
        if getattr(self, '_operator_units', None) is not None:
            from ..contracts.operator_routes import input_stream
            operator_stream = input_stream(self.e._physical, edge, spec,
                run_id=self.e.assignment.run_id, action_id=self.e.assignment.action_id,
                partition=self.partition, bounds=self.bounds, producer_partition=command['producer_partition'])
            if (type(command['first_route_sequence']) is not int
                    or command['last_route_sequence'] != command['first_route_sequence'] + row_count - 1):
                raise DataflowError('FENCED', 'Independent forward transfer lost its exact contiguous input positions')
        if memory or operator_stream is not None:
            sequence = command['first_route_sequence']
            if (type(sequence) is not int or sequence < 0
                    or type(command.get('route_epoch')) is not int or command['route_epoch'] != spec.route_epoch):
                raise DataflowError('FENCED', 'memory delivery lacks its original routing frontier')
            previous = self._memory_frontiers.get(edge_id, {}).get(command['producer_partition'], -1)
            if operator_stream is not None and sequence != previous + 1:
                raise DataflowError('FENCED', 'Independent forward transfer skipped its original input prefix')
            if sequence <= previous:
                # Live forward inputs are ordered. Independent cold replay
                # already installed the selected logical prefix; it never
                # redelivers old physical blocks. Reject duplicate transport
                # before reading a released body or repeating a callback.
                raise DataflowError('INVALID_CONTRACT', 'duplicate or reordered memory delivery')
        consumed = self._consumed_deliveries.get(command['delivery_id'])
        if consumed is not None and (memory or consumed != spec.channel_id):
            raise DataflowError('FENCED', 'Delivery consumption belongs to another channel')
        work, epoch = self._work_binding
        release = self.e._transport.consumer(command, owner=(work.work_id, epoch), rows=row_count)
        staged = getattr(self, '_checkpoint_ingress', {}).get(command['delivery_id'])
        if staged is not None:
            if staged['processing']:
                raise DataflowError('FENCED', 'Original queued material has already entered its callback')
            staged['processing'] = True
            prefetched, release = staged['borrowed'], staged['release']
        borrowed = owner.borrowed = prefetched
        records = None
        count = 0
        admission_complete = False
        primary = None
        previous_input_hold = getattr(self, '_frame_input_hold_bytes', 0)
        try:
            if prefetched is not None and staged is None:
                borrowed.bind_release(release.release)
            elif prefetched is None and peer is not None:
                from demiflow.execution.contracts.record_codec import admit_workspace
                # 11 selects the actual carrier, then admits its allocation
                # against this original work before mapping/copying any body.
                batch = self._read_batch
                if batch is not None and batch[2] < len(batch[0]) and batch[0][batch[2]] is command:
                    release = batch[3][batch[2]]
                    borrowed = owner.borrowed = next(batch[1])
                    batch[2] += 1
                    self._frame_metadata_bytes = None
                else:
                    borrowed = owner.borrowed = read_peer(peer, bounds=self.bounds,
                        receiver=self._peer.endpoint, transport=self._peer,
                        deadline_ms=self.bounds.timeout_ms, on_released=release.release,
                        requirement=spec.transport_requirement if spec is not None else 'any',
                        frame_call=self._frame_call)
            if borrowed is None:
                raw = (staged['raw'] if staged is not None else
                    self._frame_call(read_document, artifact, self.services.store,
                        self.bounds, _maximum=self.bounds.max_batch_bytes))
                owner.raw = raw
                records = owner.records = self._transfer_records(raw, 'record_frames',
                    body_is_retained=True, owner=owner)
                if staged is None:
                    release.release()
            else:
                # Nested direct delivery may alias a native parent. The largest
                # original live borrow is a safe floor, not another byte charge.
                self._frame_input_hold_bytes = max(previous_input_hold, borrowed.held_bytes)
                records = owner.records = self._transfer_records(borrowed.body, borrowed.format,
                    body_is_retained=True, owner=owner)
            if staged is not None:
                def retire_staged():
                    if borrowed is None:
                        release.release()
                        staged['raw'] = None
                        self._checkpoint_ingress.pop(command['delivery_id'], None)
                    else:
                        staged['borrowed'] = None
                    self._frame_metadata_bytes = None
                owner.after_close = retire_staged
            self.e._capture_delivery_gap(payload, borrowed)
            if prefetched is None and self._read_batch is None:
                # The body/capture now owns every physical dependency. This
                # queued command only needs its completion identity. Replace
                # the owned field without changing the shared producer block.
                # Prefetch retains its locator until the batch actually exits.
                completed_block = {name: original[name] for name in
                    ('block_id', 'row_count', 'encoded_bytes')} if isinstance(original, Mapping) else {
                    'block_id': original.block_id, 'row_count': row_count, 'encoded_bytes': encoded_bytes}
                command['block'] = payload['block'] = completed_block
                peer = original = artifact = None
                self._active_input_values = (command, payload)
                self._frame_metadata_bytes = None
            count = logical_bytes = 0
            for record in records:
                if count >= row_count:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Transfer contains excess records')
                if record.encoded_bytes > encoded_bytes - logical_bytes:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Transfer exceeds its declared logical bytes')
                owner.record = record
                self._frame_call(admit_workspace, 0, self.bounds)
                from .whole_inputs import fixed_row_progress
                already_processed, progress = ((False, None) if memory else fixed_row_progress(self, payload, count))
                if (memory or consumed is None) and not already_processed:
                    position = {} if operator_stream is None else dict(
                        input_position=(operator_stream, command['first_route_sequence'] + count))
                    if reservations is None:
                        yield from self._push_steps(edge.consumer, edge.input_port, record, **position)
                    else:
                        from .checkpoint_window import growth_scope
                        with growth_scope(reservations[count]):
                            yield from self._push_steps(edge.consumer, edge.input_port, record, **position)
                    if progress is not None:
                        self._record_recovered_input(*progress)
                count += 1
                logical_bytes += record.encoded_bytes
                # The last row also verifies the decoder's actual EOF before
                # returning. Earlier rows retain this exact iterator, body
                # and checkpoint reservation until the next business step.
                if count < row_count:
                    yield 1
            if count != row_count or logical_bytes != encoded_bytes:
                raise DataflowError('CORRUPT_ARTIFACT', 'Transfer record count/bytes differ from declaration')
            if memory or operator_stream is not None:
                self._memory_frontiers.setdefault(edge_id, {})[command['producer_partition']] = command['last_route_sequence']
            elif consumed is None:
                if len(self._consumed_deliveries) >= self.bounds.max_pending_events:
                    raise DataflowError('BUDGET_EXCEEDED', 'consumer delivery frontier exceeds bounded window')
                self._consumed_deliveries[command['delivery_id']] = spec.channel_id
            self._remember_checkpoint_block(payload, output=False)
            self._receiver_admission.complete(command)
            admission_complete = True
            release.admit(count)
            return int(bool(count))
        except BaseException as error:
            primary = error
            if count and not admission_complete and (memory or consumed is None):
                # A failed later callback does not erase the earlier actual
                # handoffs. Report that prefix without granting admission or
                # checkpoint success, once per failed block rather than once
                # per row in the bounded control outbox.
                try:
                    release.progress(count)
                except BaseException as progress:
                    primary.add_note(f'Original consumed prefix notification remains pending: {progress!r}')
            raise
        finally:
            try:
                owner.close_roots()
            except BaseException as cleanup:
                if primary is None or isinstance(primary, GeneratorExit):
                    raise
                primary.add_note(f'Original delivery roots remain pending: {cleanup!r}')
            else:
                # The actual decoder/borrow and after-close hook have exited.
                # An exception traceback must retain diagnostics, not these
                # extra Record aliases after their original owners closed.
                record = records = raw = borrowed = prefetched = None
            finally:
                self._frame_input_hold_bytes = previous_input_hold
                primary = None

    def _remember_checkpoint_block(self, payload, *, output):
        """Keep exact original block ranges until their checkpoint proof exists.

        A route tail is not evidence for the records inside a block. This table
        is bounded control metadata, with no body/peer/native-array retention.
        """
        if not self._checkpoint_exact or getattr(self, '_operator_units', None) is not None:
            # Independent heads retain exact logical positions and original
            # bodies. Natural completion verifies those confirmed facts; do
            # not retain another lifetime of per-delivery cut descriptors.
            return
        block = payload['block']
        if not block['row_count']:
            return
        descriptor = dict(delivery_id=payload['delivery_id'], block_id=block['block_id'],
            first_route_sequence=payload['first_route_sequence'], last_route_sequence=payload['last_route_sequence'],
            row_count=block['row_count'], rows=[[0, block['row_count']]])
        if output:
            key = payload['edge_id']
            stream = {name: payload[name] for name in ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')}
            value = dict(stream=dict(kind='edge', **stream), block=descriptor)
            table = self._checkpoint_output_blocks
        else:
            from ..exchange.boundary_prefix import covered_by_prefix, prefix_maps
            from ..contracts.local_boundary import checkpoint_stream_id
            stream = dict(kind='edge', **{name: payload[name] for name in
                ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')})
            if covered_by_prefix(descriptor, prefix_maps(self._checkpoint_prefix)['inputs'].get(
                    checkpoint_stream_id(stream))):
                return  # The same authenticated prefix already owns this count.
            key = (payload['edge_id'], payload['producer_partition'])
            value, table = descriptor, self._checkpoint_input_blocks
        values = table.setdefault(key, {})
        old = values.get(payload['delivery_id'])
        if old is not None:
            if old != value:
                raise DataflowError('FENCED', 'Checkpoint block identity changed after actual delivery')
            return
        count = sum(len(items) for group in (self._checkpoint_input_blocks, self._checkpoint_output_blocks)
                    for items in group.values())
        if getattr(self, '_natural_frontier_limit', None) is not None and count >= self._natural_frontier_limit:
            raise DataflowError('BUDGET_EXCEEDED', 'Natural frontier exceeds its original control descriptor window')
        if count >= self.bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Unconfirmed exact block coverage exceeds the original bounded window')
        if self._checkpoint_window is not None and count >= self._checkpoint_window.spec.descriptor_limit:
            raise DataflowError('INVALID_CONTRACT', 'Actual descriptors exceed the admitted checkpoint window')
        from demiflow.execution.contracts.record_codec import metadata_bytes
        size = metadata_bytes(value)
        self._frame_call(admit_checkpoint_metadata, size, self.bounds)
        values[payload['delivery_id']] = value
        self._checkpoint_metadata_bytes += size

    @property
    def _replaying_checkpoint(self):
        replay = getattr(self, '_checkpoint_replay', None)
        local = getattr(self, '_operator_replay', None)
        return ((replay is not None and replay.pending)
                or (local is not None and not local.closed))

    def _prepare_recovered_input(self, stream, block, index, spec):
        """Validate and prepare metadata before invoking the original callback."""
        from demiflow.execution.contracts.local_boundary import merge_checkpoint_ranges, checkpoint_block_matches
        from demiflow.execution.contracts.record_codec import metadata_bytes
        key = (stream['edge_id'], stream['producer_partition'])
        values = self._checkpoint_input_blocks.setdefault(key, {})
        previous = values.get(block['delivery_id'])
        if previous is not None and not checkpoint_block_matches(previous, block):
            raise DataflowError('CORRUPT_ARTIFACT', 'Recovered input changed original block identity')
        ranges = [] if previous is None else list(previous['rows'])
        value = {**block, 'rows': merge_checkpoint_ranges(ranges + [[index, index + 1]])}
        delta = metadata_bytes(value) - (metadata_bytes(previous) if previous else 0)
        return stream, spec, values, value, delta

    def _record_recovered_input(self, stream, spec, values, value, delta):
        """Only actual whole-block completion advances its original route tail."""
        values[value['delivery_id']] = value
        self._checkpoint_metadata_bytes += delta
        if list(map(list, value['rows'])) == [[0, value['row_count']]]:
            if spec.mode == 'memory_incremental':
                frontiers = self._memory_frontiers.setdefault(stream['edge_id'], {})
                frontiers[stream['producer_partition']] = max(
                    frontiers.get(stream['producer_partition'], -1), value['last_route_sequence'])
            elif spec.mode == 'durable_incremental':
                self._consumed_deliveries[value['delivery_id']] = spec.channel_id

    def checkpoint_exchange_coverage(self):
        """Project actual boundary streams, including reachable empty streams."""
        from .operator_restore import completion_prefix
        completion_prefix(self)
        from demiflow.execution.exchange.streams import exchange_stream_producers, exchange_stream_targets
        from demiflow.execution.contracts.local_boundary import checkpoint_stream_id
        from demiflow.execution.contracts.dataflow import thaw_json
        from .terminal_stop import completion_satisfactions
        result = {'inputs': [], 'outputs': [], 'prefix': thaw_json(self._checkpoint_prefix)}
        for direction, specs in (('inputs', self.e._input_specs), ('outputs', self.e._output_specs)):
            prefixes = {checkpoint_stream_id(item['stream']): item['through_route']
                        for item in self._checkpoint_prefix[direction]}
            for spec in specs:
                if spec.mode == 'finite_sealed':
                    from demiflow.execution.exchange.finite_boundary import project_finite_completion_coverage
                    positions = (self._finite_input.checkpoint_positions(spec)
                                 if direction == 'inputs' else None)
                    projected = project_finite_completion_coverage(spec=spec, partition=self.partition,
                        channel_state=self.e._channels, consumed_positions=positions,
                        store=self.services.store, bounds=self.bounds, frame_call=self._finite_frame_call,
                        work_satisfactions=completion_satisfactions(self))
                    result[direction].extend(projected[direction])
                    if direction == 'inputs' and 'unused_inputs' in projected:
                        result.setdefault('unused_inputs', []).extend(projected['unused_inputs'])
                    continue
                members = (exchange_stream_producers(spec, self.partition) if direction == 'inputs'
                           else exchange_stream_targets(spec, self.partition))
                for member in members:
                    producer, target = ((member, self.partition) if direction == 'inputs' else (self.partition, member))
                    stream = dict(kind='edge', edge_id=spec.edge_id, producer_partition=producer,
                                  target_partition=target, route_epoch=spec.route_epoch)
                    if direction == 'inputs':
                        blocks = list(self._checkpoint_input_blocks.get((spec.edge_id, producer), {}).values())
                    else:
                        blocks = [item['block'] for item in self._checkpoint_output_blocks.get(spec.edge_id, {}).values()
                                  if item['stream'] == stream]
                    result[direction].append(dict(stream=stream, coverage=dict(kind='edge',
                        through_route=prefixes.get(checkpoint_stream_id(stream), 0), blocks=blocks)))
        return result

    def install_checkpoint_prefix(self, prefix):
        """Use validated original confirmation to retire whole descriptors.

        The caller owns the business step, or is constructing its restored
        runner before startup. Independent restoration derives only exact
        forward prefixes from selected heads and actual completed replay.
        Bodies and unconsumed gap roots are untouched.
        """
        from demiflow.execution.contracts.local_boundary import decode_checkpoint_prefix, checkpoint_stream_id
        from demiflow.execution.exchange.boundary_prefix import prefix_maps, covered_by_prefix
        from demiflow.execution.contracts.record_codec import metadata_bytes
        value = decode_checkpoint_prefix(prefix, bounds=self.bounds)
        previous, current = prefix_maps(self._checkpoint_prefix), prefix_maps(value)
        for direction in ('inputs', 'outputs'):
            for key, old in previous[direction].items():
                new = current[direction].get(key)
                if new is None or new['rows'] < old['rows'] or new['through_route'] < old['through_route']:
                    raise DataflowError('FENCED', 'Confirmed checkpoint prefix moved backwards')
        positions = {tuple(item[name] for name in ('occurrence_id', 'partition_id', 'output_port')):
                     item['end_output'] for item in value['output_positions']}
        for item in self._checkpoint_prefix['output_positions']:
            key = tuple(item[name] for name in ('occurrence_id', 'partition_id', 'output_port'))
            if positions.get(key, -1) < item['end_output']:
                raise DataflowError('FENCED', 'Confirmed checkpoint output position moved backwards')
        for key, blocks in self._checkpoint_input_blocks.items():
            edge_id, producer = key
            spec = next(spec for spec in self.e._input_specs if spec.edge_id == edge_id)
            stream = dict(kind='edge', edge_id=edge_id, producer_partition=producer,
                          target_partition=self.partition, route_epoch=spec.route_epoch)
            limit = current['inputs'].get(checkpoint_stream_id(stream))
            for delivery, block in tuple(blocks.items()):
                if (list(map(list, block['rows'])) == [[0, block['row_count']]]
                        and covered_by_prefix(block, limit)):
                    del blocks[delivery]
                    self._consumed_deliveries.pop(delivery, None)
        for blocks in self._checkpoint_output_blocks.values():
            for delivery, item in tuple(blocks.items()):
                block = item['block']
                if (list(map(list, block['rows'])) == [[0, block['row_count']]]
                        and covered_by_prefix(block, current['outputs'].get(checkpoint_stream_id(item['stream'])))):
                    del blocks[delivery]
        self._checkpoint_prefix = value
        self._checkpoint_metadata_bytes = metadata_bytes(value) + sum(metadata_bytes(item)
            for table in (self._checkpoint_input_blocks, self._checkpoint_output_blocks)
            for blocks in table.values() for item in blocks.values())

    def _transfer_records(self, body, format, *, body_is_retained=False, owner=None):
        if format == 'records':
            yield from body
        elif format == 'buffer_views':
            from demiflow.execution.contracts.dataflow import restore_buffer_block
            yield from restore_buffer_block(body.layout, body.buffers, owner=body.owner, bounds=self.bounds)
        elif format == 'record_frames':
            from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
            import re
            # A live peer borrow already pays for this exact body through
            # _peer.retained_bytes. Artifact bytes and conversion copies have
            # their own owner here; no transport credit is returned early.
            body_bytes = 0 if body_is_retained else len(body)
            if type(body) not in (bytes, bytearray, memoryview) or (
                    type(body) is memoryview and (not body.c_contiguous or body.ndim != 1 or body.itemsize != 1)):
                raise DataflowError('INVALID_CONTRACT', 'Record transfer requires a contiguous byte buffer')
            # The transport lends a view rooted in its original borrow. Scan
            # it directly; copying the entire body would coexist with that
            # still-live parent merely to extract one bounded frame.
            newline = re.compile(b'\n') if type(body) is memoryview else None
            offset = 0
            while offset < len(body):
                match = newline.search(body, offset) if newline is not None else None
                end = (-1 if match is None else match.start()) if newline is not None else body.find(b'\n', offset)
                if end < 0:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Transfer ends inside a record frame')
                if type(body) is bytes and offset == 0 and end + 1 == len(body):
                    line = body
                else:
                    self._frame_call(admit_workspace, end + 1 - offset + 512, self.bounds,
                                     _frame_retained=body_bytes)
                    line = bytes(memoryview(body)[offset:end + 1])
                raw, metadata = self._frame_call(decode_frame, line, self.bounds,
                                                 _frame_retained=body_bytes)
                # The outer envelope is no longer needed when decoding its
                # document. Keep only the original body and actual metadata.
                del line, match
                record = self._frame_call(decode_document, raw,
                    record_id=metadata['record_id'], sequence=metadata['sequence'],
                    bounds=self.bounds, _frame_retained=body_bytes + metadata_bytes(metadata))
                if owner is not None:
                    owner.decoder_bytes = len(raw) + metadata_bytes(metadata)
                try:
                    yield record
                finally:
                    if owner is not None:
                        owner.decoder_bytes = 0
                del record
                del raw, metadata
                offset = end + 1
        else:
            raise DataflowError('INVALID_CONTRACT', 'Unknown prepared transfer format')

    def _push(self, occ, port, record):
        self._push_node(occ, port, record)

    def _push_steps(self, occ, port, record, *, input_position=None):
        yield from self._graph_steps(record, lambda owner: self._push_node_steps(occ, port, record, owner,
            input_position=input_position), occurrence=occ)

    def _note_input(self, occurrence, count):
        if self._track_input_progress:
            self._metrics[occurrence]['rows_input'] = self._next_metric(occurrence, 'rows_input', count)

    def _push_node(self, occ, port, record):
        for _ in self._push_steps(occ, port, record):
            pass

    def _drain_operator_calls(self, occ, kernel, unit, owner, frame):
        # This input has not been admitted. Its original graph frame can also
        # own the ordinary poll iterator while earlier invocations retire.
        # Starting a second graph/queue here would lose the existing handoff.
        with unit.slot.lock:
            unit.begin_activity(frame)
        frame.results = kernel.poll(allow_batch=False)
        ended = False
        try:
            while not ended:
                previous = self._enter_node(occ)
                try:
                    with unit.slot.lock:
                        before = kernel.checkpoint_poll_progress
                        with unit.slot.mutation(changed=lambda: kernel.checkpoint_poll_progress != before):
                            try:
                                frame.output = next(frame.results)
                            except StopIteration:
                                ended = True
                finally:
                    self._leave_node(previous)
                if not ended:
                    yield from self._route_output_steps(occ, frame.output, owner)
                    frame.output = None
                    yield 1
        finally:
            frame.results.close()
            frame.results = frame.output = None
            with unit.slot.lock:
                unit.finish_activity(frame, completed=ended)
            if ended and not unit.slot.failed and unit.slot.dirty and unit.slot._wake is not None:
                unit.slot._wake()

    def _push_node_steps(self, occ, port, record, owner, *, frame=None, input_position=None):
        if occ in self._finished or occ in getattr(self, '_stopping_nodes', ()):
            if frame is not None:
                frame.close()
                owner.frames.remove(frame)
                if frame.finish_requested:
                    self._finish_node(occ)
                if frame.inputs_requested:
                    self._close_inputs(occ)
            return
        kernel = self.e._kernels.get((occ, self.partition))
        frame = frame if frame is not None else owner.retain(occ, record, kernel)
        unit = (getattr(self, '_operator_units', None) or {}).get(occ)
        admission = None
        if unit is not None:
            if not isinstance(input_position, tuple) or len(input_position) != 2:
                raise DataflowError('FENCED', 'Operator input requires its original stream and position')
            while admission is None:
                if occ in self._finished or occ in getattr(self, '_stopping_nodes', ()):
                    frame.close()
                    owner.frames.remove(frame)
                    if frame.finish_requested:
                        self._finish_node(occ)
                    if frame.inputs_requested:
                        self._close_inputs(occ)
                    return
                with unit.slot.lock:
                    if unit.ready_for_input(stream=input_position[0]):
                        with unit.slot.mutation():
                            admission = unit.inputs.begin(input_position[0], port, input_position[1])
                if admission is None:
                    if kernel is not None and kernel.pending_calls and not kernel.can_snapshot_pending:
                        yield from self._drain_operator_calls(occ, kernel, unit, owner, frame)
                    self._checkpoint_wait_notification()
                    yield 0
        self._note_input(occ, 1)
        self._dirty_metrics.add(occ)
        if (self._track_input_progress and self._observation_rows and self.e._node_specs[occ].kind == 'transform'
                and self._metrics[occ]['rows_input'] % self._observation_rows == 0):
            self._send('progress', self._metrics_payload(occ))
        if self.e._node_specs[occ].kind == 'terminal':
            previous = self._enter_node(occ)
            try:
                if unit is None:
                    self._accept_terminal_record(occ, record)
                else:
                    with unit.slot.mutation():
                        self._accept_terminal_record(occ, record)
            finally:
                self._leave_node(previous)
            frame.close()
            owner.frames.remove(frame)
            if unit is not None:
                with unit.slot.mutation():
                    unit.inputs.absorbed(admission)
            if frame.finish_requested:
                self._finish_node(occ)
            if frame.inputs_requested:
                self._close_inputs(occ)
            yield 1
            return
        frame.raw = kernel.push(port, record, **({} if admission is None else {'input_token': admission.token}))
        frame.results = self._business_results(occ, kernel, frame.raw)
        ended = False
        from .work_frontier import active_frontier_supported
        directed_stop = unit is not None and active_frontier_supported(self)
        while True:
            if occ in getattr(self, '_stopping_nodes', ()):
                break
            if (directed_stop
                    and (getattr(self, '_local_satisfaction_pending', None)
                         or getattr(self, '_local_satisfaction_reports', None))
                    and self._outgoing[occ] and all(edge.edge_id in self._closed_outputs
                        or edge.consumer in self._finished for edge in self._outgoing[occ])):
                # All local consumers have stopped admitting output. Keep
                # this original iterator suspended until existing authority
                # arrives; queued work for live sibling branches still runs.
                yield 0
                continue
            previous = self._enter_node(occ)
            try:
                if unit is None:
                    try:
                        out = next(frame.results)
                    except StopIteration:
                        break
                else:
                    ended = False
                    with unit.slot.mutation():
                        try:
                            out = next(frame.results)
                        except StopIteration:
                            ended = True
                    if ended:
                        break
            except BaseException:
                if unit is not None:
                    unit.slot.failed = True
                raise
            finally:
                self._leave_node(previous)
            frame.output = out
            yield from self._route_output_steps(occ, out, owner)
            yield 1
            frame.output = None
            del out
            if occ in self._finished or occ in getattr(self, '_stopping_nodes', ()):
                break
        frame.close()
        owner.frames.remove(frame)
        if unit is not None:
            with unit.slot.mutation():
                if ended:
                    unit.inputs.absorbed(admission)
                elif (occ in self._stopping_nodes
                        and all(edge.edge_id in self._closed_outputs for edge in self._outgoing[occ])):
                    # The original iterator has physically closed above.
                    # Its partial input is represented, never completed; only
                    # the authenticated final demand head may save it.
                    if not unit.stop_inputs(admission=admission):
                        raise DataflowError('FENCED', 'Stopped iterator lost its original input owner')
                else:
                    # A stopped iterator needs the separately authenticated
                    # demand-completion fact; closing it does not absorb input.
                    unit.slot.failed = True
        if (frame.finish_requested
                or kernel._spec.kind == 'LimitOp' and kernel._emitted >= kernel._spec.configuration['limit']):
            self._finish_node(occ)
            frame.inputs_requested = True
        if frame.inputs_requested:
            self._close_inputs(occ)

    def _accept_terminal_record(self, occ, record):
        if self._terminal_spec.kind == 'take_all':
            maximum = self._terminal_spec.configuration['arguments']['max_rows']
            if maximum is not None and self._terminal_rows >= maximum:
                # This partition alone proves global overflow. Keep the
                # restored prefix; do not decode/encode/spool the probe.
                # Cross-partition totals remain the driver's responsibility.
                raise ValueError(f'Dataset contains more than the take_all limit of {maximum} rows')
        from demiflow.execution.contracts.record_codec import is_arrow_record
        from demiflow.execution.storage.arrow_payload import batch_cache
        if is_arrow_record(record):
            # Actual worker delivery uses the transfer codec directly.
            # Authenticate and bind the shared payload before accepting its
            # row bytes/schema into terminal state, even for co-location.
            batch_cache(self.services.store, self.bounds, assignment=getattr(self.services, 'assignment', None)).locate(record)
        elif record.inline is None and self._terminal_spec.configuration.get('input_carrier') == 'stored_typed_row.v1':
            # Only the sealed pure-join carrier may defer hydration to the
            # native driver. Authenticate the complete original payload
            # before this worker ACKs its compact Record metadata.
            ref = record.payload_ref
            if (ref.media_type != 'application/octet-stream'
                    or ref.size_bytes != record.encoded_bytes
                    or not 0 <= ref.size_bytes <= self.bounds.max_row_bytes):
                raise DataflowError('CORRUPT_ARTIFACT', 'stored terminal row differs from its sealed payload bound')
            chunks = self.services.store.read(ref, max_bytes=self.bounds.max_row_bytes, chunk_bytes=4096)
            chunk = None
            try:
                for chunk in chunks:
                    self.services.check_stop()
            finally:
                chunks.close()
            del chunk
        elif record.inline is None:
            from demiflow.execution.contracts.dataflow import clone_record
            from demiflow.execution.storage.streams import materialize_row as _materialize_row
            from demiflow.execution.contracts.record_codec import row_bytes as _row_bytes
            row = _materialize_row(record, store=self.services.store, bounds=self.services.bounds, assignment=getattr(self.services, 'assignment', None))
            record = clone_record(record, inline=row, payload_ref=None,
                encoded_bytes=_row_bytes(row, max_bytes=self.bounds.max_row_bytes))
        if self._limit is not None and self._terminal_rows >= self._limit:
            return
        next_output = self._next_metric(occ, 'rows_output', 1)
        if record.inline is not None and not isinstance(record.inline, Mapping):
            # Unknown columns alone do not prove a value collection: a
            # historical payload_ref can also defer table metadata.
            self._terminal_non_mapping_values = True
            self._terminal_columns = self._terminal_schema_ref = None
            self._terminal_blocks.retain_columns(None)
        elif self._terminal_columns is None and not self._terminal_non_mapping_values:
            if isinstance(record.inline, Mapping):
                self._set_terminal_columns(record.inline, row=record.inline, sort=True)
            elif record.schema_ref is not None:
                from demiflow.execution.storage.record_schema import RecordSchemas
                self._set_terminal_columns(RecordSchemas(self.services).read(record.schema_ref), schema=True)
        raw = self._frame_call(encode_document, record, self.bounds)
        size, chunks = self._frame_call(frame_parts, record, self.bounds, raw=raw)
        if self._terminal_bytes + size > self.bounds.max_spill_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'terminal durable spool exceeds disk bound')
        self._terminal_blocks.append_parts(record, chunks, size=size)
        self._terminal_bytes += size
        self._terminal_rows += 1
        self._metrics[occ]['rows_output'] = next_output
        if (self._work_binding[0].chunk is None
                and self._terminal_spec.kind in ('take', 'take_all', 'iter_rows', 'iter_batches')):
            self._publish(record, validated_raw=raw)
        del raw
        if self._limit is not None and self._terminal_rows >= self._limit:
            self._finish_node(occ)
            self._close_inputs(occ)
        return

    def _close_inputs(self, occurrence, *, ports=None):
        from .terminal_stop import permit_logical_close
        if not permit_logical_close(self, occurrence, ports=ports):
            return
        active = getattr(self, '_active_outputs', {}).get(occurrence)
        if active is not None:
            active[1] = True
            self._frame_metadata_bytes = None
            return
        graph = getattr(self, '_active_graph', None)
        if graph is not None:
            for frame in reversed(graph.frames):
                if frame.occurrence == occurrence:
                    frame.inputs_requested = True
                    return
        continuation = getattr(self, '_active_kernel', None)
        if continuation is not None and continuation.occurrence == occurrence:
            continuation.inputs_requested = True
            return
        # Satisfied downstream demand can stop a finite result iterator just
        # after its yield. The finished node will never be stepped again, but
        # its suspended generator still owns the real fold/native resources.
        # Close that original iterator before declaring its input stop. A
        # failed close retains the entry and fails the work; no synthetic EOF
        # or successful completion substitutes for physical cleanup.
        keys = [edge.edge_id for edge in self._incoming.get(occurrence, ())]
        keys.extend(region.plan.region_id for region in self._relational_regions.values()
                    if region.plan.exit_occurrence == occurrence)
        for key in keys:
            iterator = self._active_finishes.get(key)
            if iterator is not None:
                iterator.close()
                del self._active_finishes[key]
        for owner in getattr(self, '_kernel_held_values', ()):
            self._refresh_kernel_held(owner)
        from .terminal_stop import authorized_ports
        permitted = authorized_ports(self)
        for edge in self._incoming.get(occurrence, ()):
            if ports is not None and edge.input_port not in ports:
                continue
            if edge.producer not in self.e._node_specs and (edge.consumer, edge.input_port) not in permitted:
                continue
            if edge.edge_id in self._closed_inputs:
                # A later Limit authorization may now cover a shared source
                # whose output had already closed. Revisit its original
                # upstream stop without sending another input_satisfied.
                if edge.producer in self.e._node_specs:
                    self._close_output(edge.edge_id)
                continue
            unit = (getattr(self, '_operator_units', None) or {}).get(occurrence)
            if unit is None:
                self._closed_inputs.add(edge.edge_id)
            elif unit.slot.final:
                continue  # Its saved natural end already closes this input.
            else:
                with unit.slot.mutation():
                    self._closed_inputs.add(edge.edge_id)
            if edge.producer in self.e._node_specs:
                self._close_output(edge.edge_id)
            self._send('eoi', {'scope': 'input_satisfied', 'edge_id': edge.edge_id,
                               'consumer_partition': self.partition})
        self._finalize_operator(occurrence)

    def _apply_output_stop(self, command):
        """Apply an already authenticated original stop on the business thread."""
        if command['kind'] == 'close_output':
            owner = getattr(self.e, '_operator_checkpoint_work', None)
            if owner is not None and command.get('demand') is not None:
                owner.retain_output_demand(command['edge_id'], command['demand'])
            self._close_output(command['edge_id'])
        else:
            for occ, node in self.e._node_specs.items():
                if node.kind == 'terminal':
                    self._finish_node(occ)
                    self._close_inputs(occ)

    def _close_output(self, edge_id):
        edge = next(e for e in self.e._graph.edges if e.edge_id == edge_id)
        if edge.producer not in self.e._node_specs:
            raise DataflowError('FENCED', 'closed output is not assigned to this worker')
        unit = (getattr(self, '_operator_units', None) or {}).get(edge.producer)
        if unit is not None and unit.slot.final:
            return  # Natural EOF or an already applied stop is immutable.
        self._flush_delivery_blocks(reason='close', edge_id=edge_id)
        if edge_id not in self._closed_outputs:
            if unit is None:
                self._closed_outputs.add(edge_id)
            else:
                with unit.slot.mutation():
                    self._closed_outputs.add(edge_id)
        producer = edge.producer
        if (edge_id in self._exchange and edge.consumer not in self.e._node_specs
                and edge_id not in self._emitted_eoi and edge_id not in self._reported_output_stops):
            # All prior sends on this producer's FIFO precede the stop. The
            # closed edge can never receive another output from this runner.
            self._send('eoi', {'scope': 'output_stopped', 'edge_id': edge_id,
                               'producer_partition': self.partition})
            self.e._channels.mark_output_stopped(self._exchange[edge_id].channel_id, self.partition)
            self._reported_output_stops.add(edge_id)
        if all(e.edge_id in self._closed_outputs for e in self._outgoing[producer]):
            from .terminal_stop import authorized_ports
            if (self.e._node_specs[producer].kind == 'source'
                    and (producer, None) not in authorized_ports(self)
                    and any(not self._source_readers[s.split_id].end_of_input for s in self._source_splits
                            if s.source_id == producer)):
                return
            if not hasattr(self, '_stopping_nodes'):
                self._stopping_nodes = set()
            self._stopping_nodes.add(producer)
            self._frame_metadata_bytes = None
            for split in self._source_splits:
                if split.source_id == producer:
                    self._finished_splits.add(split.split_id)
            self._finish_node(producer)
            self._close_inputs(producer)

    def _input_drained(self, edge_id, producer_partition):
        spec = self._exchange.get(edge_id)
        if (spec is None or spec not in self.e._input_specs or edge_id not in self._closed_inputs
                or self.partition not in spec.consumer_partitions or producer_partition not in spec.producer_partitions):
            raise DataflowError('FENCED', 'Stopped producer is outside the original closed input')
        self._drained_inputs.add((edge_id, producer_partition))

    def _input_producers(self, edge_id):
        """Use actual sealed routes when deciding whether this input has ended."""
        spec = self._exchange.get(edge_id)
        if spec is None:
            return (self.partition,)
        from ..exchange.streams import exchange_stream_producers
        return exchange_stream_producers(spec, self.partition)

    def _edge_eoi(self, edge_id, producer_partition):
        edge = next(e for e in self.e._graph.edges if e.edge_id == edge_id)
        spec = self._exchange.get(edge_id)
        producers = spec.producer_partitions if spec is not None else (self.partition,)
        if producer_partition not in producers:
            raise DataflowError('FENCED', 'EOI from an undeclared edge producer')
        admission = getattr(self, '_receiver_admission', None)
        if admission is not None:
            stream = edge_id, producer_partition
            if stream in admission.blocked:
                raise DataflowError('FENCED', 'EOI overtook an original deferred input')
            # Producer EOI does not prove that the driver has received this
            # consumer's queue receipt. A gap handoff may still retry that
            # exact last offer. Retain its bounded per-stream digest until the
            # original work's receiver admission owner actually retires.
        if edge.producer not in self.e._node_specs and spec is not None:
            if (edge.consumer not in self.e._node_specs or self.partition not in spec.consumer_partitions
                    or spec not in self.e._input_specs):
                raise DataflowError('FENCED', 'EOI is outside the assigned input channel')
            self.e._channels.mark_eoi(spec.channel_id, producer_partition)
        self._finished_inputs.add((edge_id, producer_partition))
        # EOI is an input fact, not permission to block this runner while a
        # callback waits for another co-resident node's timer or output.

    def _region_member_inputs(self, occurrence, inputs):
        if self._track_input_progress:
            self._metrics[occurrence]['rows_input'] = self._check_metric(inputs)
        self._dirty_metrics.add(occurrence)

    def _region_member_completed(self, occurrence, outputs, inputs):
        outputs = self._check_metric(outputs)
        if self._track_input_progress:
            inputs = self._check_metric(inputs)
        if self._track_input_progress:
            self._metrics[occurrence]['rows_input'] = inputs
        self._metrics[occurrence]['rows_output'] = outputs
        self._dirty_metrics.add(occurrence)
        # A reference relation has actually been calculated, including its
        # output-budget/collision validation, before this original EOI appears.
        self._finish_node(occurrence)

    def _next_finite_output(self, occurrence, edge_id, iterator):
        unit = (getattr(self, '_operator_units', None) or {}).get(occurrence)
        if unit is None:
            return next(iterator)
        # The original finish cursor is legal only after this exact output
        # has crossed every original edge. It is not safe during next().
        ended = False
        with unit.slot.mutation():
            unit.begin_activity(iterator)
            try:
                record = next(iterator)
            except StopIteration:
                # Clearing the kernel cursor and ending this port are one
                # local boundary; capture must never see only the former.
                self._finished_ports.add(edge_id)
                unit.finish_activity(iterator, completed=True)
                ended = True
            except BaseException:
                unit.finish_activity(iterator, completed=False)
                raise
        if ended:
            raise StopIteration
        return record

    def _finish_output_handoff(self, owner, occurrence, record, kernel):
        unit = (getattr(self, '_operator_units', None) or {}).get(occurrence)
        activity = None if unit is None else unit.active
        complete = False
        try:
            owner.retain(record)
            yield from self._output_steps(occurrence, record)
            if self._park_requested and kernel.finish_replayable:
                self._park_finish_pending = self._park_can_output(occurrence)
            complete = True
            return 1
        finally:
            if unit is not None:
                with unit.slot.mutation():
                    unit.finish_activity(activity, completed=complete)

    def _advance_regions(self, *, max_records, deadline_ms, drain_only=False, _deadline=None):
        processed = 0
        deadline = time.monotonic() + deadline_ms / 1000 if _deadline is None else _deadline
        for region in self._relational_regions.values():
            if processed >= max_records or time.monotonic() >= deadline:
                return processed
            occurrence = region.plan.exit_occurrence
            if occurrence in self._finished:
                continue
            if any(not all((entry.edge_id, p) in self._finished_inputs
                           for p in self._exchange[entry.edge_id].producer_partitions)
                   for entry in region.plan.inputs):
                continue
            if drain_only and region.plan.region_id not in self._active_finishes:
                continue
            kernel = region.root
            if kernel.finish_replayable and self._paused and (not self._park_requested or self._cut is not None):
                continue
            if self._park_mode and self._park_requested and not self._park_can_output(occurrence):
                self._paused = True
                continue
            key = region.plan.region_id
            iterator = self._active_finishes.get(key)
            if iterator is None:
                # External ports own their original verified finite artifacts;
                # internal ports carry no duplicate payload or invented seal.
                for member in region.kernels.values():
                    for port in member._ports.values():
                        port.finish()
                port = (kernel._finish_cursor['port'] if kernel._finish_cursor is not None
                        else kernel._port_order[0])
                iterator = self._finite_finish_iterator(occurrence, kernel, port)
                self._active_finishes[key] = iterator
            while True:
                if processed >= max_records or time.monotonic() >= deadline:
                    return processed
                previous = self._enter_node(occurrence)
                try:
                    record = next(iterator)
                except StopIteration:
                    self._leave_node(previous)
                    iterator.close()
                    self._active_finishes.pop(key)
                    for member in region.plan.occurrences:
                        for edge in self._incoming.get(member, ()):
                            self._finished_ports.add(edge.edge_id)
                        self._finish_node(member)
                    break
                except BaseException:
                    self._leave_node(previous)
                    raise
                try:
                    self._start_input_handoff(iterator, occurrence,
                        lambda owner: self._finish_output_handoff(owner, occurrence, record, kernel))
                    processed += self._advance_input_handoff(max_records=max_records-processed,
                        deadline=deadline)
                finally:
                    self._leave_node(previous)
                if self._active_input_handoff is not None:
                    return processed
                if occurrence in self._finished:
                    break  # The actual downstream stop closed this iterator.
                if processed >= max_records or time.monotonic() >= deadline:
                    return processed
        return processed

    def _advance_input_completions(self, *, max_records, deadline_ms, drain_only=False, _deadline=None):
        # One deadline covers input reading, regions and port completion. An
        # admitted callback may return after it; that does not grant another
        # full quantum to the next independent phase.
        deadline = time.monotonic() + deadline_ms / 1000 if _deadline is None else _deadline
        self._park_finish_pending = False
        processed = 0 if drain_only else self._finite_input.step(max_records=max_records,
            deadline_ms=deadline_ms, _deadline=deadline)
        if getattr(self, '_active_input_handoff', None) is not None:
            return processed
        if self._work_binding is not None and self._work_binding[0].chunk is not None and self._finite_input.chunk_eof:
            self._chunk_closed_ports.add(self._finite_input._chunk.edge.edge_id)
        if processed >= max_records or time.monotonic() >= deadline:
            return processed
        processed += self._advance_regions(max_records=max_records - processed,
            deadline_ms=deadline_ms, drain_only=drain_only, _deadline=deadline)
        if (getattr(self, '_active_input_handoff', None) is not None
                or processed >= max_records or time.monotonic() >= deadline):
            return processed
        outputs = processed
        # Graph membership bounds this state. A completed node may close its
        # local outgoing edges, so visit until no further synchronous EOI can
        # advance; pending callbacks return to the ordinary bounded poll loop.
        while True:
            advanced = False
            for occurrence, edges in self._incoming.items():
                if processed >= max_records or time.monotonic() >= deadline:
                    return processed
                if (occurrence not in self.e._node_specs or occurrence in self._finished
                        or occurrence in self._region_members
                        or occurrence in getattr(self, '_stopping_nodes', ())):
                    continue
                node = self.e._node_specs[occurrence]
                kernel = self.e._kernels[(occurrence, self.partition)] if node.kind != 'terminal' else None
                if kernel is not None and kernel.pending_calls:
                    continue
                for edge in edges:
                    if processed >= max_records or time.monotonic() >= deadline:
                        return processed
                    if drain_only and edge.edge_id not in self._active_finishes:
                        continue
                    if edge.edge_id in self._finished_ports:
                        continue
                    producers = self._input_producers(edge.edge_id)
                    closed = (edge.edge_id in self._chunk_closed_ports
                              if self._work_binding is not None and self._work_binding[0].chunk is not None else
                              all((edge.edge_id, p) in self._finished_inputs for p in producers))
                    if not closed:
                        continue
                    replay = getattr(self, '_checkpoint_replay', None)
                    if replay is not None and any(replay.blocks_stream(edge.edge_id, p) for p in producers):
                        continue
                    if kernel is not None and getattr(kernel, 'recovery_waits_for_live_drain', False):
                        members = kernel._shared_actor.live_members
                        if (self._queue or any(k.pending_calls for (o, _), k in self.e._kernels.items() if o in members)
                                or any((incoming.edge_id, p) not in self._finished_inputs
                                    for o in members for incoming in self._incoming.get(o, ())
                                    if incoming.producer not in members
                                    for p in (self._exchange[incoming.edge_id].producer_partitions
                                        if incoming.edge_id in self._exchange else (self.partition,)))):
                            continue
                    if kernel is not None and kernel.cooperative_finish:
                        unit = (getattr(self, '_operator_units', None) or {}).get(occurrence)
                        if unit is not None:
                            with unit.slot.lock:
                                if not unit.ready_for_input():
                                    continue
                        if kernel.finish_replayable:
                            if self._paused and (not self._park_requested or self._cut is not None):
                                continue
                            if self._park_mode and not self._park_can_output(occurrence):
                                # Original ACK may resume a restored producer
                                # before the next park command arrives. Bound
                                # that interval too; never depend on timing.
                                self._paused = True
                                continue
                        iterator = self._active_finishes.get(edge.edge_id)
                        if iterator is None:
                            iterator = self._finite_finish_iterator(occurrence, kernel, edge.input_port)
                            self._active_finishes[edge.edge_id] = iterator
                        previous = self._enter_node(occurrence)
                        try:
                            out = self._next_finite_output(occurrence, edge.edge_id, iterator)
                        except StopIteration:
                            self._leave_node(previous)
                            iterator.close()
                            self._active_finishes.pop(edge.edge_id)
                        except BaseException:
                            self._leave_node(previous)
                            raise
                        else:
                            try:
                                self._start_input_handoff(iterator, occurrence,
                                    lambda owner: self._finish_output_handoff(owner, occurrence, out, kernel))
                                count = self._advance_input_handoff(max_records=max_records-processed,
                                    deadline=deadline)
                            finally:
                                self._leave_node(previous)
                            processed += count
                            outputs += count
                            if self._active_input_handoff is not None:
                                return processed
                            advanced = True
                            if outputs >= max_records or time.monotonic() >= deadline:
                                return processed
                            continue
                    elif kernel is not None:
                        reservation = None
                        from demiflow.execution.operator_bindings.checkpoint import checkpoint_batch_rows
                        if (self._checkpoint_window is not None and kernel._batch
                                and checkpoint_batch_rows(kernel.spec) is not None):
                            reservation = self._reserve_checkpoint_entry((occurrence, edge.input_port), finishing=True)
                            if reservation is None:
                                continue
                        if not self._start_kernel(occurrence, kernel, port=edge.input_port,
                                edge_id=edge.edge_id, reservation=reservation):
                            continue
                        processed += self._advance_kernel(max_records=max_records-processed, deadline=deadline)
                        advanced = True
                        if self._active_kernel is not None or processed >= max_records or time.monotonic() >= deadline:
                            return processed
                        if kernel.pending_calls:
                            break
                        continue
                    self._finished_ports.add(edge.edge_id)
                    processed += 1
                    advanced = True
                    # A final partial batch can launch an asynchronous call.
                    # Its output and cleanup must drain before downstream EOI.
                    if kernel is not None and kernel.pending_calls:
                        break
                if processed >= max_records or time.monotonic() >= deadline:
                    return processed
                if (all(edge.edge_id in self._finished_ports for edge in edges)
                        and (kernel is None or not kernel.pending_calls)):
                    self._finish_node(occurrence)
                    processed += 1
                    advanced = True
            if not advanced:
                return processed

    def _advance_stopped_nodes(self, *, max_records, deadline):
        processed = 0
        for occurrence in tuple(getattr(self, '_stopping_nodes', ())):
            if processed >= max_records or time.monotonic() >= deadline:
                break
            kernel = self.e._kernels.get((occurrence, self.partition))
            calls = getattr(kernel, '_calls', None)
            unit = (getattr(self, '_operator_units', None) or {}).get(occurrence)
            if unit is not None and unit.slot.final:
                # _close_output may have finished a drained node immediately.
                # Retire only the pending bookkeeping, never stop its calls or
                # widen its already finalized input/output state a second time.
                self._stopping_nodes.remove(occurrence)
                self._frame_metadata_bytes = None
                processed += 1
                continue
            if calls is not None:
                if unit is None:
                    if not calls.stop_output():
                        continue
                else:
                    with unit.slot.mutation():
                        if not unit.stop_inputs() or not calls.stop_output():
                            continue
            self._close_inputs(occurrence)
            self._finish_node(occurrence)
            self._stopping_nodes.remove(occurrence)
            self._frame_metadata_bytes = None
            processed += 1
        return processed

    def _finish_node(self, occurrence):
        active = getattr(self, '_active_outputs', {}).get(occurrence)
        if active is not None:
            active[0] = True
            self._frame_metadata_bytes = None
            return
        graph = getattr(self, '_active_graph', None)
        if graph is not None:
            for frame in reversed(graph.frames):
                if frame.occurrence == occurrence:
                    frame.finish_requested = True
                    return
        continuation = getattr(self, '_active_kernel', None)
        if continuation is not None and continuation.occurrence == occurrence:
            continuation.finish_requested = True
            return
        if occurrence in self._finished:
            self._finalize_operator(occurrence)
            return
        kernel = getattr(self.e, '_kernels', {}).get((occurrence, self.partition))
        if kernel is not None and kernel.pending_calls:
            if occurrence in getattr(self, '_stopping_nodes', ()):
                return
            raise DataflowError('CAPACITY_PENDING', 'Node completion awaits its original calls', retryable=True)
        self._dirty_metrics.add(occurrence)
        self._flush_metrics()
        if self._work_binding is not None and self._work_binding[0].chunk is not None:
            self._chunk_closed_ports.update(edge.edge_id for edge in self._outgoing.get(occurrence, ())
                                           if edge.consumer in self.e._node_specs)
            # Current-work EOF is never whole producer-partition EOI.
        else:
            for edge in self._outgoing.get(occurrence, ()):
                if edge.edge_id in self._closed_outputs:
                    continue
                if edge.consumer in self.e._node_specs:
                    if isinstance(graph, _OperatorGraphContinuation):
                        notice = (edge.edge_id, self.partition)
                        if notice not in graph.deferred_eoi:
                            graph.deferred_eoi.append(notice)
                    else:
                        self._edge_eoi(edge.edge_id, self.partition)
                elif self._exchange[edge.edge_id].mode == 'finite_sealed':
                    self._seal_finite_producer(self._exchange[edge.edge_id])
                else:
                    spec = self._exchange[edge.edge_id]
                    self._flush_delivery_blocks(reason='eoi', edge_id=edge.edge_id)
                    for target in spec.consumer_partitions:
                        tail = {'scope': 'edge', 'edge_id': edge.edge_id,
                            'producer_partition': self.partition, 'target_partition': target,
                            'route_epoch': spec.route_epoch,
                            'last_route_sequence': self._transport_tails.get((edge.edge_id, target))}
                        if self._direct is None or not self._direct.finish(tail):
                            self._send('eoi', tail)
                    self._emitted_eoi.add(edge.edge_id)

        # A failed flush/seal/send still owns its original output. Retrying
        # must not skip that responsibility because of an early finished bit.
        unit = (getattr(self, '_operator_units', None) or {}).get(occurrence)
        if unit is None:
            self._finished.add(occurrence)
        else:
            # No neighboring kernel is entered while holding this lock. The
            # same local boundary publishes runtime EOF and final dirty state.
            with unit.slot.lock:
                self._finished.add(occurrence)
            self._finalize_operator(occurrence)
        if self.e._node_specs[occurrence].kernel.configuration.get('graph_observe'):
            payload = self._metrics_payload(occurrence)
            payload['node_finished'] = True
            self._send('progress', payload)

    def _finalize_operator(self, occurrence):
        """Confirmable end follows actual EOI or authorized input closure.

        A Limit/take can finish producing before its stop authority arrives.
        Keep that semantic end local until its original inputs have really
        closed; a final checkpoint cannot later be widened to add authority.
        """
        unit = (getattr(self, '_operator_units', None) or {}).get(occurrence)
        if unit is None or unit.slot.final or occurrence not in self._finished:
            return
        for edge in self._incoming.get(occurrence, ()):
            if edge.edge_id in self._closed_inputs:
                continue
            producers = self._input_producers(edge.edge_id)
            if any((edge.edge_id, producer) not in self._finished_inputs for producer in producers):
                return
        unit.slot.complete()

    def _finite_buffer(self, spec):
        from demiflow.execution.contracts.dataflow import ExchangeSpec, PartitionWork
        binding = self._work_binding
        if (binding is None or type(binding[0]) is not PartitionWork
                or binding != self.e._work_binding or binding[0].partition_id != self.partition):
            raise DataflowError('FENCED', 'Finite output lost its original work binding')
        if (binding[0].chunk is not None or type(spec) is not ExchangeSpec
                or spec.mode != 'finite_sealed' or spec.chunk_domain_id is not None):
            raise DataflowError('INVALID_CONTRACT', 'Finite producer spool requires whole work')
        if (self._exchange.get(spec.edge_id) != spec or spec not in self.e._output_specs
                or self.partition not in spec.producer_partitions):
            raise DataflowError('FENCED', 'Finite output differs from the sealed producer membership')
        from demiflow.execution.exchange.segments import finite_buffer
        created = spec.channel_id not in self._finite
        stream = finite_buffer(self._finite, spec, store=self.services.store, bounds=self.bounds,
            assignment=getattr(self.services, 'assignment', None), check_stop=self.services.check_stop,
            partition=self.partition, frame_call=self._frame_call,
            coalesce_allowed=lambda: len(self._finite) <= 1 and not self._terminal_blocks.blocks)
        if created:
            from functools import partial
            stream.bind_native_accounting(
                partial(self.e._frame_workspace.account_native, bounds=self.bounds), bounds=self.bounds)
        return stream

    def _seal_finite_producer(self, spec):
        units = getattr(self, '_operator_units', None)
        if units is None:
            return self._seal_finite_producer_body(spec)
        edge = next(edge for edge in self.e._graph.edges if edge.edge_id == spec.edge_id)
        unit = units[edge.producer]
        with unit.slot.mutation():
            unit.begin_activity(spec)
        failed = True
        try:
            self._seal_finite_producer_body(spec)
            failed = False
        finally:
            with unit.slot.mutation():
                unit.finish_activity(spec, completed=not failed)

    def _seal_finite_producer_body(self, spec):
        stream = self._finite_buffer(spec)
        from demiflow.execution.contracts.dataflow import ProducerCompletion
        from demiflow.execution.exchange.segments import seal_finite_blocks
        ref, count = seal_finite_blocks(stream)
        self._send('eoi', {'scope': 'finite', 'edge_id': spec.edge_id,
            'producer_partition': self.partition, 'manifest_ref': _artifact_json(ref),
            'last_sequence': count - 1})
        self.e._channels.register_completion(spec.channel_id, ProducerCompletion(
            partition_id=self.partition, generation=spec.route_epoch, status='succeeded',
            manifest_ref=ref, last_sequence=count - 1))
        self._emitted_eoi.add(spec.edge_id)

    def _finite_frame_call(self, function, *args, retained=0, **kwargs):
        return self._frame_call(function, *args,
                                _frame_retained=retained + kwargs.pop('_frame_retained', 0),
                                _frame_check_stop=self.e._finite_services.check_stop, **kwargs)

    def _receive_finite(self, command):
        self.e._finite_services.check_stop()
        spec = self._exchange[command['edge_id']]
        ref = ArtifactRef(**command['seal_ref'])
        self._adopt_finite_input(spec, ref)
        self._ack_finite_delivery(command['delivery_id'])

    def _adopt_finite_input(self, spec, ref):
        from .whole_inputs import require_finite_input
        require_finite_input(self.services, spec, ref)
        edge = next(e for e in self.e._graph.edges if e.edge_id == spec.edge_id)
        kernel = self.e._kernels.get((edge.consumer, self.partition))
        if kernel is not None and kernel.accepts_finite_reference(edge.input_port):
            from demiflow.execution.worker.finite_input import validate_finite_members
            # All members are authenticated before mutating the kernel port.
            entries = validate_finite_members(self.e._finite_services, ref, spec, target=self.partition,
                                             frame_call=self._finite_frame_call)
            # The seal and borrowed port cover every producer. Only reachable
            # producers own a logical input stream for this target.
            reachable = self._input_producers(spec.edge_id)
            all_reachable = reachable == spec.producer_partitions
            if not all_reachable and any(entry['producer'] not in reachable and (entry['rows'] or entry['bytes'])
                                         for entry in entries):
                raise DataflowError('FENCED', 'Unreachable finite producer has data for this target')
            unit = (getattr(self, '_operator_units', None) or {}).get(edge.consumer)
            if unit is not None:
                from ..contracts.operator_routes import input_stream
                with unit.slot.lock if unit.slot.final else unit.slot.mutation():
                    self.e._channels.set_seal(spec.channel_id, ref)
                    for entry in entries:
                        stream = None
                        if all_reachable or entry['producer'] in reachable:
                            stream = input_stream(self.e._physical, edge, spec,
                                run_id=self.e.assignment.run_id, action_id=self.e.assignment.action_id,
                                partition=self.partition, producer_partition=entry['producer'], bounds=self.bounds)
                        if (spec.edge_id, entry['producer']) not in self._finished_inputs:
                            if edge.consumer in self._finished:
                                raise DataflowError('FENCED', 'Finished finite owner lost its absorbed original input')
                            following = (self._next_metric(edge.consumer, 'rows_input', entry['rows'])
                                         if self._track_input_progress else None)
                            kernel.adopt_finite_reference(edge.input_port, entry)
                            if self._track_input_progress:
                                self._metrics[edge.consumer]['rows_input'] = following
                            self._dirty_metrics.add(edge.consumer)
                        if stream is not None:
                            if unit.slot.final:
                                represented = next((item['represented'] for item in unit.capture_inputs()
                                    if item['stream'] == stream and item['input_port'] == edge.input_port), ())
                                expected = () if not entry['rows'] else ((0, entry['rows']),)
                                if represented != expected:
                                    raise DataflowError('FENCED', 'Final finite owner changed its original input membership')
                            else:
                                unit.inputs.absorb_finite(stream, edge.input_port, entry['rows'])
                        self._edge_eoi(spec.edge_id, entry['producer'])
                return
            self.e._finite_services.check_stop()
            track = self._track_input_progress and edge.consumer not in self._finished
            if track:
                # This branch adopts the whole selected finite port without
                # passing each row through _push_node. Preflight its complete
                # metric delta before mutating the port or channel frontier.
                self._next_metric(edge.consumer, 'rows_input', sum(entry['rows'] for entry in entries
                    if (spec.edge_id, entry['producer']) not in self._finished_inputs))
            self.e._channels.set_seal(spec.channel_id, ref)
            for entry in entries:
                self.e._finite_services.check_stop()
                if (spec.edge_id, entry['producer']) in self._finished_inputs:
                    continue
                if edge.consumer not in self._finished:
                    following = self._next_metric(edge.consumer, 'rows_input', entry['rows']) if track else None
                    kernel.adopt_finite_reference(edge.input_port, entry)
                    if track:
                        self._metrics[edge.consumer]['rows_input'] = following
                    # Input admission is a control count, not a consumed
                    # cursor, callback completion or permission to release W.
                    self._dirty_metrics.add(edge.consumer)
                self._edge_eoi(spec.edge_id, entry['producer'])
            self.e._finite_services.check_stop()
            return
        # ACK adopts immutable, fully authenticated references. Consumption
        # proceeds in bounded steps; its cursor shares the original worker cut.
        self._finite_input.adopt(spec.edge_id, ref)
        self.e._finite_services.check_stop()
        self.e._channels.set_seal(spec.channel_id, ref)

    def _ack_finite_delivery(self, delivery_id):
        if delivery_id not in self._finite_delivery_acks:
            self._send('ack', {'delivery_id': delivery_id, 'producer_partition': None})
            self._finite_delivery_acks.add(delivery_id)

    def _already_adopted_finite(self, command):
        from demiflow.execution.contracts.recovery_contract import identity

        edge_id = command.get('edge_id')
        spec = self._exchange.get(edge_id) if type(edge_id) is str else None
        if (spec is None or spec.mode != 'finite_sealed' or spec not in self.e._input_specs
                or self.partition not in spec.consumer_partitions):
            return False
        original = self.e._channels.seal_ref(spec.channel_id)
        return (original is not None and command.get('seal_ref') == _artifact_json(original)
                and command.get('delivery_id') == identity([original.digest, self.partition, 'scope-delivery']))

    def _parkable_credits(self):
        return self._park_mode and set(self._credits) == set(self._credit_payloads)

    def _terminal_manifests(self, *, final, retained):
        from .snapshot import capture_completion_terminal
        capture = capture_completion_terminal(self)
        if capture is None:
            return {}
        return capture.persist(final=final, retained=retained)

    def _capture_channel_frontier(self):
        """Called under the same condition as ACKs and incoming work admission."""
        from demiflow.execution.exchange.dataflow_state import ChannelSetState, RoutingCounters

        original = self.e._channels
        captured = ChannelSetState(original.specs, bounds=original.bounds)
        captured.bind_routing(RoutingCounters(values=original.routing.values(), route_epoch=original.route_epoch))
        for spec in original.specs:
            channel = spec.channel_id
            captured.restore_channel(channel, original.snapshot_document(channel))
            for completion in original.completions(channel).values():
                captured.register_completion(channel, completion)
            for sequence, encoded in original.buffer_items(channel):
                captured.enqueue(channel, sequence, encoded)
            seal = original.seal_ref(channel)
            if seal is not None:
                captured.set_seal(channel, seal)
        input_edges = {spec.edge_id for spec in self.e._input_specs if self.partition in spec.consumer_partitions}
        output_edges = {spec.edge_id for spec in self.e._output_specs if self.partition in spec.producer_partitions}
        return captured, {'closed_inputs': sorted(self._closed_inputs & input_edges),
                          'emitted_eoi': sorted(self._emitted_eoi & output_edges),
                          'durable_deliveries': dict(self._credit_payloads),
                          'consumed_deliveries': dict(self._consumed_deliveries),
                          'transport_tails': self._transport_tail_document()}

    def _transport_tail_document(self):
        result = {}
        for (edge, target), sequence in self._transport_tails.items():
            result.setdefault(edge, {})[target] = sequence
        return result

    def capture_work_completion(self, *, reason):
        """Hold immutable evidence from this runner's naturally finished work."""
        if self._storage_pause_id is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original storage pause precedes natural completion persistence')
        if self._work_binding is not None and self._work_binding[0].chunk is not None:
            from .chunk_output import capture_chunk_completion
            return capture_chunk_completion(self, reason=reason)
        from demiflow.execution.sources.source_readers import SourceChunkReader
        if any(type(reader) is SourceChunkReader for reader in self._source_readers.values()):
            from .source_chunks import capture_source_completion
            return capture_source_completion(self, reason=reason)
        return self._capture_natural_completion(reason=reason)

    def _capture_natural_completion(self, *, reason, source_chunk=False):
        """Use one natural writer for whole work and independent source work."""
        binding = self._work_binding
        if binding is None or binding[0].chunk is not None or self._thread is not threading.current_thread():
            raise DataflowError('FENCED', 'Completion needs the assigned whole business work')
        if reason not in ('source_exhausted', 'terminal_satisfied') or reason != self._drained_reason:
            raise DataflowError('INVALID_CONTRACT', 'Completion reason differs from the drained runner')
        with self._condition:
            if self._pending_completion_ref is not None:
                return self._pending_completion_ref
            if not self._whole_drained():
                raise DataflowError('CAPACITY_PENDING', 'Whole work still owns active input, output or callbacks')
            for spec in self.e._input_specs:
                if source_chunk and spec.chunk_domain_id is not None:
                    continue
                if (self.partition in spec.consumer_partitions and spec.edge_id not in self._closed_inputs
                        and not set(self._input_producers(spec.edge_id)) <= set(self.e._channels.eoi_partitions(spec.channel_id))):
                    raise DataflowError('CAPACITY_PENDING', 'Whole work is missing original input EOI')
            for spec in self.e._output_specs:
                if source_chunk and spec.chunk_domain_id is not None:
                    continue
                if (self.partition in spec.producer_partitions and spec.edge_id not in self._closed_outputs
                        and spec.edge_id not in self._emitted_eoi):
                    raise DataflowError('CAPACITY_PENDING', 'Whole work is missing original output EOI')
            capture = getattr(self, '_completion_capture', None)
            channels, frontier = (self._capture_channel_frontier() if capture is None
                                  else (capture.channels, capture.frontier))
            self._inputs_sealed = True
            admission = getattr(self, '_receiver_admission', None)
            if admission is not None:
                admission.completed.clear()
                admission.blocked.clear()
                admission.wait_generation = admission.wait_bytes = None
                self._receiver_admission = None
                del admission
        from .snapshot import capture_completion_state, persist_work_completion
        deadline = time.monotonic() + self.bounds.timeout_ms / 1000
        with self.e._frame_workspace.business_scope():
            if capture is None:
                capture = capture_completion_state(self, reason=reason, channels=channels, frontier=frontier,
                    source_chunk=source_chunk, deadline=deadline)
                self._completion_capture = capture
            while True:
                if self.e._cancel_event.is_set():
                    raise DataflowError('CANCELLED', 'Natural completion stopped with its original frozen owners')
                if time.monotonic() >= deadline:
                    raise DataflowError('DEADLINE_EXCEEDED', 'Natural completion exceeded its original writer deadline')
                self.services.check_stop()
                try:
                    result = persist_work_completion(self, capture)
                    break
                except DataflowError as failure:
                    peak = failure.context.get('native_workspace_bytes')
                    limit = failure.context.get('resident_limit_bytes')
                    overlap = failure.context.get('checkpoint_workspace_bytes', 0)
                    terminal = getattr(self, '_terminal_capture', None)
                    if (failure.code != 'CAPACITY_PENDING' or not failure.retryable
                            or peak is None or limit is None or not overlap or peak - overlap > limit
                            or terminal is not None and terminal.save_roots):
                        raise
                    # The pure writer has unwound and its temporary storage
                    # owners closed. Keep the same frozen snapshot and saved
                    # prefix; no user snapshot/callback may run again. The
                    # business scope and immutable roots remain fully charged.
                    import traceback
                    traceback.clear_frames(failure.__traceback__)
                with self._condition:
                    if not self.e._cancel_event.is_set():
                        self._condition.wait(.01)
        # The reliable closure now owns the saved facts. Drop actual image
        # roots before publishing newly available memory to the active saver.
        del capture, channels, frontier
        from demiflow.execution.contracts.record_codec import admit_workspace
        self._frame_call(admit_workspace, 0, self.bounds)
        return result

    def await_work_release(self, *, deadline):
        """Wait for the original natural exit and durable ACKs under one deadline."""
        thread = self._thread
        if thread is None or thread is threading.current_thread() or self._pending_completion_ref is None:
            raise DataflowError('FENCED', 'Work release needs its original completed runner')
        if self._business_owner is not None:
            self._business_owner.wait_done(deadline=deadline)
        else:
            thread.join(timeout=max(0, deadline - time.monotonic()))
        if self._business_running():
            raise DataflowError('DEADLINE_EXCEEDED', 'Original business thread has not naturally exited')
        with self._condition:
            while self._credits or self._credit_payloads:
                if self.e._cancel_event.is_set():
                    raise DataflowError('CANCELLED', 'Work release interrupted with original delivery owners')
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise DataflowError('CAPACITY_PENDING', 'Original durable deliveries still need acknowledgement')
                self._condition.wait(remaining)

    def take_completion_receipts(self):
        """Drain receipts for an original contribution after the business loop exits."""
        with self._condition:
            receipts = tuple(command for command in self._cut_controls if command['kind'] == 'receipt')
            self._cut_controls.clear()
            self._frame_metadata_bytes = None
            return receipts

    def _business_running(self):
        owner = self._business_owner
        return (not owner.done.is_set()) if owner is not None else (
            self._thread is not None and self._thread.is_alive())

    def close(self, *, cancel=True, deadline=None):
        if getattr(self, '_closed_locally', False):
            return
        local_deadline = time.monotonic() + self.bounds.timeout_ms / 1000
        deadline = local_deadline if deadline is None else min(deadline, local_deadline)
        if cancel:
            self.e._cancel_event.set()
            from demiflow.execution.contracts.control_errors import cooperative_stop_error
            if cooperative_stop_error(self.e._cancel_reason) is None:
                self.e._mailbox.cancel_pending()
            self.wake()
            if self._thread is not None and self._thread is not threading.current_thread():
                if self._business_owner is not None:
                    self._business_owner.wait_done(deadline=deadline)
                else:
                    self._thread.join(timeout=max(0, deadline - time.monotonic()))
                if self._business_running():
                    raise DataflowError('DEADLINE_EXCEEDED', 'Business thread still owns its scratch buffers')
        else:
            with self._condition:
                if (self._pending_completion_ref is None or self._thread is None or self._business_running()
                        or not self._inputs_sealed or self._queue or self._credits or self._credit_payloads):
                    raise DataflowError('CAPACITY_PENDING', 'Finished work still has an original runner or delivery owner '
                        f'(thread={self._business_running()}, '
                        f'sealed={self._inputs_sealed}, queue={[item["kind"] for item in tuple(self._queue)[:8]]}, '
                        f'credits={len(self._credits)}, payloads={len(self._credit_payloads)})')
        # A local producer can still be executing this receiver's callback
        # under the same step lock after the receiver's own thread has exited.
        # Cancellation closes direct admission; only the actual lock handoff
        # proves those borrowed inputs and callable resources can be retired.
        if not self._step_lock.acquire(timeout=max(0, deadline - time.monotonic())):
            raise DataflowError('DEADLINE_EXCEEDED', 'Direct business callback still owns its original work resources')
        try:
            if getattr(self, '_closed_locally', False):
                return
            # The original thread/direct callback has actually exited. Flush
            # its last dirty counters into the same outbox without waiting on
            # this control thread. A full outbox keeps dirty facts and the
            # runner reachable for the original IO drain and close retry.
            self._flush_metrics(blocking=False)
            from .snapshot import close_capture_cleanup_roots
            failures = []
            for close_roots in (lambda: close_capture_cleanup_roots(self), self._close_business_roots):
                try:
                    close_roots()
                except BaseException as error:
                    failures.append(error)
            if len(failures) == 1:
                raise failures[0]
            if failures:
                raise BaseExceptionGroup('Original runner roots have not all closed', failures)
            from .terminal_stop import release_terminal_stop
            release_terminal_stop(self)
            from .work_frontier import release_frontiers
            release_frontiers(self)
            self._completion_capture = None
            self._closed_locally = True
        finally:
            self._step_lock.release()

    def _close_business_roots(self):
        """Retry failed original owners while independently retiring healthy ones."""
        if getattr(self, '_business_roots_closed', False):
            return
        failures = []

        def close(owner):
            try:
                owner.close()
            except BaseException as error:
                failures.append(error)
                return False
            return True

        graph = getattr(self, '_active_graph', None)
        replay = getattr(self, '_operator_replay', None)
        if replay is not None and close(replay):
            self._operator_replay = None
        if graph is not None and close(graph):
            self._active_graph = None

        handoff = getattr(self, '_active_input_handoff', None)
        if handoff is not None and close(handoff):
            self._active_input_handoff = None

        source = getattr(self, '_active_source', None)
        if source is not None and close(source):
            self._active_source = None

        continuation = getattr(self, '_active_kernel', None)
        if continuation is not None and close(continuation):
            self._active_kernel = None

        delivery = getattr(self, '_active_delivery', None)
        if delivery is not None and close(delivery):
            self._active_delivery = None
            self._active_input_values = ()
            self._active_command = None
            self._frame_input_hold_bytes = 0

        # A failed iterator still owns its input readers/spools. Keep those
        # dependencies until its actual close succeeds, while other roots can
        # retire independently. Successful iterators are never closed twice.
        for key, iterator in tuple(self._active_finishes.items()):
            handoff = getattr(self, '_active_input_handoff', None)
            if handoff is not None and handoff.reader is iterator:
                continue
            if close(iterator):
                del self._active_finishes[key]
        for name in ('_fixed_key_exclusion',):
            owner = getattr(self, name, None)
            if owner is not None and close(owner):
                setattr(self, name, None)
        if self._join_probe is not None and close(self._join_probe[3]):
            self._join_probe_values = self._join_probe = None
        if (not self._active_finishes and getattr(self, '_active_delivery', None) is None
                and getattr(self, '_active_kernel', None) is None
                and getattr(self, '_active_graph', None) is None
                and getattr(self, '_active_input_handoff', None) is None
                and getattr(self, '_active_source', None) is None):
            for name in ('_checkpoint_replay', '_chunk_output', '_delivery_blocks'):
                owner = getattr(self, name, None)
                if owner is not None and close(owner):
                    setattr(self, name, None)
            reader = getattr(self, '_finite_input', None)
            if reader is not None and close(reader):
                self._finite_input = None
            for key, stream in tuple(self._finite.items()):
                if close(stream):
                    del self._finite[key]
        with self._condition:
            ingress = tuple(getattr(self, '_checkpoint_ingress', {}).items())
        for key, item in ingress:
            if item['borrowed'] is None or close(item['borrowed']):
                with self._condition:
                    del self._checkpoint_ingress[key]
        try:
            self._close_queued_roots()
        except BaseException as error:
            failures.append(error)
        terminal = getattr(self, '_terminal_blocks', None)
        if (not self._active_finishes and getattr(self, '_active_delivery', None) is None
                and getattr(self, '_active_kernel', None) is None
                and getattr(self, '_active_graph', None) is None
                and getattr(self, '_active_input_handoff', None) is None
                and getattr(self, '_active_source', None) is None
                and not getattr(self, '_terminal_cleanup_closed', False)
                and terminal is not None and close(terminal)):
            # Finite stream cleanup may still query this original terminal's
            # closed metadata. Keep that immutable shell, not another close.
            self._terminal_cleanup_closed = True
        self._frame_metadata_bytes = None
        if len(failures) == 1:
            raise failures[0]
        if failures:
            raise BaseExceptionGroup('Original business roots have not all closed', failures)
        # The business thread and all dependent callbacks have actually exited.
        for holder, native in getattr(self, '_arrow_pending_roots', ()):
            holder.native_records = ()
            native.close()
        self._arrow_pending_roots = []
        self._arrow_current_records = self._arrow_current_native = None
        self._arrow_output_records = ()
        self._arrow_output_owner = None
        self._business_roots_closed = True

    def _close_queued_roots(self):
        """Return the original queue claim only as its actual roots retire."""
        with self._condition:
            from .receiver_admission import is_reserved
            queued_bytes = sum(value.queue_bytes for value in self._queue if is_reserved(value))
            if queued_bytes:
                self.e._frame_workspace.release_queue(queued_bytes)
            self._queue.clear()
            self._queue_metadata_bytes = 0
            self._frame_metadata_bytes = None
            admission = getattr(self, '_receiver_admission', None)
            if admission is not None:
                admission.blocked.clear()
                admission.completed.clear()
                admission._retained_bytes = None


def admit_checkpoint_metadata(size, bounds, **kwargs):
    from demiflow.execution.contracts.record_codec import admit_workspace
    return admit_workspace(size, bounds, **kwargs)
