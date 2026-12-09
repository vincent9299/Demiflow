"""Assemble one immutable unit capture for the Worker's existing Saver."""
from dataclasses import asdict, dataclass, field
import time

from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import (
    MANIFEST_MEDIA, MANIFEST_SCHEMA, INLINE_MANIFEST_MEDIA, INLINE_MANIFEST_SCHEMA,
    KERNEL_MANIFEST_MEDIA, KERNEL_MANIFEST_SCHEMA,
    decode_operator_candidate, decode_operator_completion, decode_operator_outputs,
    encode_operator_manifest, merge_operator_ranges, operator_candidate_id, operator_stream_id,
)
from ..contracts.operator_runtime import MEDIA as RUNTIME_MEDIA, decode_operator_runtime
from ..contracts.record_codec import admit_workspace
from ..contracts.recovery_contract import document
from ..kernels.operator import IMAGE_MEDIA_TYPE
from ..sources.source_readers import capture_source_state, persist_source_state
from .operator_output import merge_operator_output_deltas


def _check_deadline(deadline):
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Operator save reached its original deadline')


def _coverage(outputs):
    return tuple(dict(stream=value['stream'], coverage=value['coverage'], segments=())
                 for value in outputs)


@dataclass
class OperatorSnapshotHandle:
    """Only immutable values and original capture roots cross into the Saver.

    No live kernel, reader, runner or callback is consulted while persisting.
    Actual failed writer/capture roots remain reachable for the original stop
    path to close; this handle never declares a version confirmed.
    """
    candidate: object
    inputs: object
    runtime: object
    image: object
    source: object
    output: object
    staged: object
    base: object
    coverage: object
    completion: object
    store: object
    bounds: object
    capture_bytes: int
    deadline: float
    terminal: object = None
    limits: object = None
    services: object = None
    demand: object = None
    finite: object = None
    terminal_base: object = None
    saved_terminal_base: object = None
    save_roots: list = field(default_factory=list)
    closed: bool = False

    @property
    def retained_bytes(self):
        """Complete ordinary capture holdings beside original native accounts."""
        if self.closed:
            return 0
        from ..contracts.record_codec import metadata_bytes
        return (1024 + (0 if self.image is None else len(self.image)) + self.output.retained_bytes
            + (0 if self.source is None else self.source.unaccounted_bytes)
            + (0 if self.terminal is None else self.terminal.retained_bytes)
            + (0 if self.finite is None else self.finite.retained_bytes)
            + sum(base.retained_bytes for base in (self.terminal_base, self.saved_terminal_base) if base is not None)
            + metadata_bytes((self.candidate, self.inputs, self.runtime, self.staged, self.base,
                              self.coverage, self.completion, self.demand)))

    def check_deadline(self):
        """Use the original save deadline for all immutable forest writers."""
        _check_deadline(self.deadline)

    def frame_call(self, function, *args, retained=0, _frame_retained=0, **kwargs):
        """Admit codecs beside this exact already held immutable capture."""
        _check_deadline(self.deadline)
        capacity = self.bounds.max_resident_bytes
        if self.limits is not None and 'format_capacity_bytes' in self.limits:
            capacity = min(capacity, self.capture_bytes + self.limits['save_bytes'])
        return function(*args, resident_bytes=capacity,
            retained=self.capture_bytes + retained + max(0, _frame_retained), **kwargs)

    def persist(self):
        """Persist one local manifest without querying a live business owner."""
        if self.closed:
            raise DataflowError('FENCED', 'Closed operator capture cannot persist')
        _check_deadline(self.deadline)
        states = {}
        if self.finite is not None:
            from .operator_terminal import OperatorSaveServices
            from .snapshot import save_finite_outputs
            self.services = OperatorSaveServices(self.store, self.bounds, self.finite.assignment,
                                                self.finite.work, self.deadline)
            saved = {}
            save_finite_outputs(self, self.finite.blocks, saved, services=self.services)
            states.update((key, asdict(ref)) for key, ref in saved.items())
        if self.terminal is not None:
            from .operator_terminal import OperatorSaveServices
            from .dataflow_graph_runner import _capture_sink_manifests
            frozen = self.terminal.outputs
            self.services = OperatorSaveServices(self.store, self.bounds, self.terminal.assignment,
                                                 frozen.work, self.deadline)
            saved = _capture_sink_manifests(frozen, services=self.services,
                final=self.completion is not None, retained_metadata=(self.candidate, self.inputs, self.runtime),
                save_owner=self, terminal_base=self.terminal_base)
            sink = frozen.terminal_spec.configuration.get('sink_id', frozen.terminal_spec.kind)
            if set(saved) != {sink}:
                raise DataflowError('FENCED', 'Terminal snapshot lost its original sink manifest')
            states['terminal'] = asdict(saved[sink])
            if self.completion is None:
                from .operator_terminal import TerminalPrefixBase
                from ..contracts.record_codec import metadata_bytes
                self.frame_call(admit_workspace, 1024 + metadata_bytes(saved[sink]), self.bounds)
                self.saved_terminal_base = TerminalPrefixBase.saved(frozen, saved[sink])
        kernel = None
        if self.image is not None:
            from ..contracts.operator_kernel_image import PURE_BYTES, compact_kernel_image
            from ..contracts.state_codec import image_decode_workspace
            if len(self.image) <= PURE_BYTES and not any(item['pending'] for item in self.inputs):
                try:
                    self.frame_call(admit_workspace, image_decode_workspace(self.image), self.bounds)
                    kernel = compact_kernel_image(self.image, candidate=self.candidate, bounds=self.bounds)
                except DataflowError as error:
                    if error.code != 'BUDGET_EXCEEDED':
                        raise
            if kernel is None:
                states['kernel'] = asdict(self.store.put(iter((self.image,)), max_bytes=len(self.image),
                                                        media_type=IMAGE_MEDIA_TYPE))
        completion = thaw_json(self.completion)
        if self.demand is not None:
            from ..contracts.operator_demand import MEDIA as DEMAND_MEDIA
            raw = document(thaw_json(self.demand), min(self.bounds.max_state_bytes, self.bounds.max_control_bytes))
            reference = self.store.put(iter((raw,)), max_bytes=len(raw), media_type=DEMAND_MEDIA)
            states['demand'] = asdict(reference)
            if completion is not None:
                completion['evidence_refs'] = [asdict(reference)]
            del raw
        cursor = None
        if self.source is not None:
            cursor, building, ready = persist_source_state(self.source, store=self.store, bounds=self.bounds)
            if building is not None or ready:
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Chunk source requires its original chunk-state adapter')
            cursor = dict(split_id=cursor.split_id, offset=thaw_json(cursor.offset),
                next_sequence=cursor.next_sequence, end_of_input=cursor.end_of_input,
                lease_ref=None if cursor.lease_ref is None else asdict(cursor.lease_ref),
                pending_refs=[asdict(ref) for ref in cursor.pending_refs])
        unit = self.candidate['unit']
        delta = self.output.persist(store=self.store, partition_id=unit['partition_id'],
            check_stop=lambda: _check_deadline(self.deadline), frame_call=self.frame_call)
        outputs = merge_operator_output_deltas(self.staged, delta, unit_id=self.output.unit_id, bounds=self.bounds)
        outputs = merge_operator_output_deltas(self.base, outputs, unit_id=self.output.unit_id, bounds=self.bounds)
        if self.limits is not None:
            from ..contracts.operator_checkpoint_spec import validate_operator_output_limits
            validate_operator_output_limits(outputs, limits=self.limits)
        if _coverage(outputs) != self.coverage:
            raise DataflowError('FENCED', 'Saved output differs from its immutable captured positions')
        value = dict(schema=INLINE_MANIFEST_SCHEMA, candidate=thaw_json(self.candidate),
            inputs=thaw_json(self.inputs), outputs=thaw_json(outputs), state_refs=states,
            source_cursor=cursor, completion=completion)
        from ..contracts.operator_runtime import compact_operator_runtime
        value['runtime'] = compact_operator_runtime(self.runtime,
            finished=completion is not None, bounds=self.bounds)
        media, raw = INLINE_MANIFEST_MEDIA, None
        if kernel is not None:
            value.update(schema=KERNEL_MANIFEST_SCHEMA, kernel=kernel)
            try:
                raw = encode_operator_manifest(value, bounds=self.bounds)
                media = KERNEL_MANIFEST_MEDIA
            except DataflowError as error:
                if error.code != 'BUDGET_EXCEEDED':
                    raise
                # Same state bytes and limits, with the original individual
                # image when the combined control document cannot fit.
                value.pop('kernel')
                kernel = None
                value['schema'] = INLINE_MANIFEST_SCHEMA
                states['kernel'] = asdict(self.store.put(iter((self.image,)), max_bytes=len(self.image),
                                                        media_type=IMAGE_MEDIA_TYPE))
        try:
            if raw is None:
                raw = encode_operator_manifest(value, bounds=self.bounds)
        except DataflowError as error:
            if error.code != 'BUDGET_EXCEEDED':
                raise
            # Keep the original separate format when the combined document
            # cannot fit. Packing must not lower an existing source/state cap.
            value.pop('runtime')
            raw = document(thaw_json(self.runtime), min(self.bounds.max_state_bytes, self.bounds.max_control_bytes))
            states['runtime'] = asdict(self.store.put(iter((raw,)), max_bytes=len(raw), media_type=RUNTIME_MEDIA))
            del raw
            value['schema'], media = MANIFEST_SCHEMA, MANIFEST_MEDIA
            raw = encode_operator_manifest(value, bounds=self.bounds)
        _check_deadline(self.deadline)
        return self.store.put(iter((raw,)), max_bytes=len(raw), media_type=media)

    def close(self):
        """Release captures only after their real writers/readers have exited."""
        if self.closed:
            return
        from .chunk_snapshot import close_save_roots
        close_save_roots(self)
        self.output.close()
        if self.source is not None:
            self.source.close()
        if self.terminal is not None:
            self.terminal.close()
        if self.finite is not None:
            self.finite.close()
        self.store.close()
        self.image = self.source = self.runtime = self.inputs = None
        self.terminal = self.services = None
        self.finite = None
        self.terminal_base = self.saved_terminal_base = None
        self.staged = self.base = self.coverage = self.completion = None
        self.demand = None
        self.closed = True


class OperatorSnapshot:
    """Attach one unit's capture/persist/confirmation to its original owners.

    ``store`` is the unscoped existing work writer. The unit and its spool have
    already been admitted. ``metadata_bytes`` is a separate finite original
    workspace for confirmed and one pending coverage description. Compilation
    must include it beside the input-progress, output and shared Saver peaks.
    """

    def __init__(self, unit, *, store, workspace, runtime, metadata_bytes,
                 image_bytes, image_workspace, source=None, terminal=None, source_window=None,
                 previous=(), completion=lambda: None, captured=None, demand=None, finite=None):
        bounds = unit.slot.bounds
        from ..sources.chunk_reader import SourceChunkReader
        if isinstance(source, SourceChunkReader):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Chunk source requires its original state adapter')
        if (unit.slot.current is not None or unit.slot.on_confirm is not None
                or unit.outputs.workspace is not workspace
                or type(metadata_bytes) is not int or not 4096 <= metadata_bytes <= bounds.max_resident_bytes
                or any(type(size) is not int or not 0 <= size <= bounds.max_resident_bytes
                       for size in (image_bytes, image_workspace))
                or (unit.kernel is not None and (not image_bytes or not image_workspace))
                or (unit.kernel is None and (image_bytes or image_workspace))
                or (terminal is not None and not callable(terminal))
                or (finite is not None and not callable(finite))
                or (source_window is not None and source is None)
                or metadata_bytes < 4096
                or (unit.slot.unit['scope_kind'] == 'source') != (source is not None)
                or sum((unit.kernel is not None, source is not None, terminal is not None)) != 1):
            raise DataflowError('FENCED', 'Operator snapshot requires its original unit, state adapter and workspace')
        if not workspace.hold_queue(metadata_bytes):
            raise DataflowError('CAPACITY_PENDING', 'Operator snapshot metadata awaits its original workspace', retryable=True)
        self.workspace, self.metadata_bytes = workspace, metadata_bytes
        self.unit, self.store, self.runtime = unit, store, runtime
        self.bounds, self.source = bounds, source
        self.terminal = terminal
        self.finite = finite
        self.source_window = source_window
        self.captured = captured
        self.image_bytes, self.image_workspace = image_bytes, image_workspace
        self.completion = completion
        self.demand = demand
        self.pending = None
        self.terminal_base = self.pending_terminal_base = None
        self.closed = False
        try:
            previous = decode_operator_outputs(previous, unit_id=unit.slot.unit_id, bounds=bounds)
            self.previous = _coverage(previous)
            self._admit_metadata(self.previous)
        except BaseException:
            workspace.release_queue(metadata_bytes)
            raise
        unit.slot.capture, unit.slot.accept_capture = self.capture, self.accept_capture
        unit.slot.persist = self.persist
        unit.slot.close_capture = lambda handle: handle.close()
        unit.slot.on_confirm = self.confirm

    def _admit_metadata(self, value, *, terminal_bases=None):
        from ..contracts.control_memory import json_memory
        bases = (self.terminal_base, self.pending_terminal_base) if terminal_bases is None else terminal_bases
        retained = sum(base.retained_bytes for base in bases if base is not None)
        if 4096 + retained + 6 * json_memory(value, maximum=self.metadata_bytes) > self.metadata_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Operator coverage exceeds its original metadata workspace')

    def capture(self, candidate):
        """Freeze only this unit while its slot holds the local mutation lock."""
        unit, bounds = self.unit, self.bounds
        candidate = decode_operator_candidate(candidate, bounds=bounds)
        if (self.closed or self.pending is not None or candidate['unit'] != unit.slot.unit or not unit.safe()):
            raise DataflowError('FENCED', 'Operator capture lacks its original safe unit')
        inputs = unit.capture_inputs()
        runtime = thaw_json(self.runtime())
        if not unit.slot.final and runtime['finished']:
            raise DataflowError('CAPACITY_PENDING', 'Closed operator is draining to its authorized final boundary')
        if self.source_window is not None:
            from ..contracts.execution_shares import encode_source_window_usage
            if 'source_window_usage' in runtime:
                raise DataflowError('FENCED', 'Source usage must come from its original live grant owner')
            runtime['source_window_usage'] = encode_source_window_usage(self.source_window.snapshot(), bounds=bounds)
        runtime = decode_operator_runtime(runtime, bounds=bounds)
        if runtime['output_positions'] != unit.outputs.next_positions:
            raise DataflowError('FENCED', 'Runtime counters differ from the original output owner')
        image = None
        if unit.kernel is not None:
            image = unit.kernel.snapshot(capture_bytes=self.image_bytes, capture_workspace=self.image_workspace,
                capture_admit=lambda size: admit_workspace(size, bounds))
        source = output = terminal = finite = store = None
        try:
            staged = () if unit.slot.output_saver is None else unit.slot.output_saver.outputs
            unit.outputs.check_segment_window(staged)
            output = unit.outputs.capture()
            live = {}
            for _, _, _, routes in output.rows:
                for stream_id, ordinal in routes:
                    live.setdefault(stream_id, []).append([ordinal, ordinal + 1])
            live = [dict(stream=output.streams[key], coverage=merge_operator_ranges(value, bounds=bounds), segments=[])
                    for key, value in sorted(live.items())]
            coverage = merge_operator_output_deltas(self.previous, _coverage(staged), unit_id=unit.slot.unit_id, bounds=bounds)
            coverage = merge_operator_output_deltas(coverage, live, unit_id=unit.slot.unit_id, bounds=bounds)
            if unit.outputs.limits is not None:
                from ..contracts.operator_checkpoint_spec import validate_operator_output_limits
                validate_operator_output_limits(coverage, limits=unit.outputs.limits)
            self._admit_metadata((self.previous, coverage))
            completion = decode_operator_completion(self.completion(), bounds=bounds)
            if unit.slot.final != (completion is not None) or runtime['finished'] != unit.slot.final:
                raise DataflowError('FENCED', 'Unit completion lacks its original runtime/evidence agreement')
            demand = None
            if runtime['closed_inputs'] or runtime['closed_outputs']:
                from ..contracts.operator_demand import SCHEMA, decode_operator_demand
                if self.demand is None:
                    raise DataflowError('FENCED', 'Independent demand lost its original stop owner')
                evidence = self.demand()
                if not evidence['satisfactions'] and evidence['outputs'] is None:
                    raise DataflowError('CAPACITY_PENDING', 'Closed output awaits original directed stop authority', retryable=True)
                demand = decode_operator_demand(dict(schema=SCHEMA, candidate=thaw_json(candidate),
                    **thaw_json(evidence)), bounds=bounds)
            store = self.store.scoped(None, bounds=bounds,
                operator_candidate_id=operator_candidate_id(candidate, bounds=bounds))
            if self.source is not None:
                source = capture_source_state(self.source, bounds=bounds)
            if self.terminal is not None:
                from .operator_terminal import OperatorTerminalCapture
                terminal = self.terminal()
                if (type(terminal) is not OperatorTerminalCapture
                        or terminal.outputs.work.work_id != candidate['origin']['work_id']
                        or terminal.outputs.work.partition_id != candidate['unit']['partition_id']):
                    raise DataflowError('FENCED', 'Terminal capture changed its original work')
            if self.finite is not None:
                from .operator_finite import OperatorFiniteCapture
                finite = self.finite()
                if (type(finite) is not OperatorFiniteCapture
                        or finite.work.work_id != candidate['origin']['work_id']
                        or finite.work.partition_id != candidate['unit']['partition_id']):
                    raise DataflowError('FENCED', 'Finite capture changed its original work')
            captured = unit.slot.capture_bytes
            if unit.outputs.limits is not None:
                # Capture construction used the complete sealed peak. Once
                # frozen, unused output/image capacity owns no bytes. Keep
                # all original metadata, source/forest and save-copy room;
                # only these immutable body sizes can narrow the held peak.
                captured -= max(0, unit.outputs.memory_bytes - output.retained_bytes)
                captured -= max(0, self.image_bytes - (0 if image is None else len(image)))
            return OperatorSnapshotHandle(candidate, inputs, runtime, image, source, output, staged,
                self.previous, coverage, completion, store, bounds, captured, 0,
                terminal=terminal, limits=unit.outputs.limits, demand=demand, finite=finite,
                terminal_base=self.terminal_base)
        except BaseException:
            if output is not None:
                output.close()
            if source is not None:
                source.close()
            if terminal is not None:
                terminal.close()
            if finite is not None:
                finite.close()
            if store is not None:
                store.close()
            raise

    def accept_capture(self, handle):
        """Transfer original output roots after the controller admits capture."""
        key = operator_candidate_id(handle.candidate, bounds=self.bounds)
        if self.source_window is not None:
            from ..contracts.execution_shares import decode_source_window_usage
            expected = decode_source_window_usage(thaw_json(handle.runtime['source_window_usage']), bounds=self.bounds)
            self.source_window.freeze(cut_id=key, expected=expected)
            if self.captured is not None:
                self.captured(handle.candidate, handle.runtime['source_window_usage'], done=handle.completion is not None)
        self.unit.outputs.accept(handle.output)
        if self.unit.slot.output_saver is not None:
            self.unit.slot.output_saver.accept_checkpoint(handle.staged)
        self.pending = key, handle.coverage

    def persist(self, handle, *, candidate, deadline):
        """Run only immutable persistence in the existing physical Saver."""
        if handle.candidate != candidate:
            raise DataflowError('FENCED', 'Operator persistence changed its original capture')
        handle.deadline = deadline
        reference = handle.persist()
        base = handle.saved_terminal_base
        if base is not None:
            try:
                self._admit_metadata((self.previous, handle.coverage), terminal_bases=(self.terminal_base, base))
            except DataflowError as error:
                if error.code != 'BUDGET_EXCEEDED':
                    raise
                # A hint cannot lower the capacity of an already sealed plan.
                base = None
        # The original single in-flight slot prevents another capture/confirm
        # until physical persist AND close have exited and poll posts saved.
        self.pending_terminal_base = base
        return reference

    def confirm(self, candidate, reference):
        """Advance local coverage only after the original 13/15 confirmation."""
        key = operator_candidate_id(candidate, bounds=self.bounds)
        if self.pending is None or self.pending[0] != key:
            raise DataflowError('FENCED', 'Operator coverage receipt has another candidate')
        if self.source_window is not None:
            self.source_window.acknowledge(key)
        self.previous = self.pending[1]
        self.pending = None
        self.terminal_base = self.pending_terminal_base
        self.pending_terminal_base = None

    def close(self):
        """Drop metadata after the original controller/Saver has really stopped."""
        if not self.closed:
            self.previous = self.pending = None
            self.terminal_base = self.pending_terminal_base = None
            self.runtime = self.source = self.terminal = self.completion = self.source_window = self.captured = None
            self.finite = None
            self.workspace.release_queue(self.metadata_bytes)
            self.closed = True
