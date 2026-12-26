"""Fixed local capture and one physical Worker's original checkpoint saver.

The save call has its own real lifetime. A completed Future, cancellation request
or a still-resident saver thread is not evidence that an I/O call has exited.
The original control pump collects the result after that call returns; physical
close separately joins this registered thread before releasing its allocation.
"""
from dataclasses import dataclass, field
from contextvars import copy_context
from types import MappingProxyType
from copy import copy
import hashlib
import threading
import time

from demiflow.execution.contracts.dataflow import CutContribution, thaw_json, stage_resident_bytes
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields, compute_participant_id
from demiflow.execution.contracts import local_boundary as boundary_contract
from demiflow.execution.contracts.record_codec import admit_workspace
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.storage.block_capture import restore_record_blocks


def read_worker_frontier(ref, *, services, frame_call):
    """Read the original state-sized frontier within its existing codec grant.

    A worker frontier has the state bound, not the row-frame bound. Admit the
    original read buffer and final bytes before I/O, then use the shared JSON
    decoder's measured parse admission before constructing the metadata tree.
    """
    from demiflow.execution.contracts.record_codec import decode_metadata, read_chunk_bytes
    from demiflow.execution.storage.objects import RunArtifactStore
    bounds, store, size = services.bounds, services.store, ref.size_bytes
    if type(size) is not int or not 0 <= size <= bounds.max_state_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Worker frontier exceeds its original state byte bound')
    services.check_stop()
    chunk_size = min(size, read_chunk_bytes(bounds, stage_resident_bytes(services.assignment)))
    options = {'chunk_bytes': max(1, chunk_size)} if isinstance(store, RunArtifactStore) else {}
    if not options:
        chunk_size = size  # Legacy stores may return the whole original body.
    frame_call(admit_workspace, 2 * size + 2 * chunk_size + 512, bounds)
    output = bytearray(size)
    destination = memoryview(output)
    digest, offset = hashlib.sha256(), 0
    chunks = store.read(ref, max_bytes=bounds.max_state_bytes, **options)
    primary = None
    try:
        for chunk in chunks:
            services.check_stop()
            if type(chunk) is not bytes or offset + len(chunk) > size:
                raise DataflowError('CORRUPT_ARTIFACT', 'Worker frontier differs from its reference size')
            destination[offset:offset + len(chunk)] = chunk
            digest.update(chunk)
            offset += len(chunk)
        chunk = None
        if offset != size or digest.hexdigest() != ref.digest:
            raise DataflowError('CORRUPT_ARTIFACT', 'Worker frontier length or digest differs')
        raw = bytes(output)
    except BaseException as error:
        primary = error
        raise
    finally:
        try:
            close = getattr(chunks, 'close', None)
            if close is not None:
                close()
        except BaseException as cleanup:
            if primary is None:
                raise
            primary.add_note(f'Original worker frontier read cleanup failed: {cleanup!r}')
    del destination, output, chunks
    return frame_call(decode_metadata, raw, bounds)


def _freeze(value):
    if isinstance(value, dict):
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    return value


def _check_deadline(deadline):
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Original checkpoint capture save deadline')


def _bind_gap_admission(handle):
    # A gap belongs to the handle. Its accounting callback must not retain
    # that same handle and all stable images after their actual release.
    from functools import partial
    import weakref
    owner = weakref.ref(handle)
    def admit(index, size):
        actual = owner()
        if actual is None:
            raise DataflowError('FENCED', 'Gap lost its original capture memory owner')
        actual.admit_gap_metadata(index, size)
    for index, gap in enumerate(handle.gaps):
        gap.bind_capture_admission(partial(admit, index))


@dataclass(frozen=True)
class FrozenTerminalOutputs:
    """One original output prefix; no live writer or callback is captured."""
    work: object
    action_id: str
    plan_id: str
    plan_revision: int
    terminal_spec: object
    blocks: object
    schema_ref: object
    non_mapping_values: bool
    prepared_sinks: object
    metadata_bytes: int
    native_workspace: object = None

    @property
    def retained_bytes(self):
        charge = (self.blocks.retained_bytes if self.native_workspace is None else
                  self.native_workspace.provider_extra_bytes(self.blocks))
        return charge + self.metadata_bytes

    def close(self):
        self.blocks.close()


def freeze_prepared_sinks(values, *, frame_call, bounds):
    from collections.abc import Mapping
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
    if (not isinstance(values, Mapping) or len(values) > bounds.max_nodes
            or any(type(key) is not str or type(ref) is not ArtifactRef or ref.media_type != MANIFEST_MEDIA
                   for key, ref in values.items())):
        raise DataflowError('INVALID_CONTRACT', 'Prepared outputs require original work manifest references')
    charge = owned_control_memory(values, maximum=bounds.max_resident_bytes,
                                  unique=True, retained_only=True) + 256 + 64 * len(values)
    frame_call(admit_workspace, charge, bounds)
    return MappingProxyType(dict(values)), charge


def frozen_terminal_outputs(*, work, services, terminal_spec, blocks, schema_ref,
                            non_mapping_values, prepared_sinks, metadata_bytes):
    """Project only values already fixed under the business boundary lock."""
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.storage.block_capture import FrozenRecordBlocks
    assignment = services.assignment
    if type(work) is not PartitionWork or type(blocks) is not FrozenRecordBlocks:
        raise DataflowError('INVALID_CONTRACT', 'Output capture requires original work and frozen roots')
    if blocks.partition_id != work.partition_id:
        raise DataflowError('FENCED', 'Output capture changed its original logical partition')
    return FrozenTerminalOutputs(work, assignment.action_id, assignment.plan_id, assignment.plan_revision,
        terminal_spec, blocks, schema_ref, non_mapping_values, prepared_sinks, metadata_bytes)


class _CompletionTerminalCapture:
    """Natural completion's original business owner, including failed save roots."""
    workspace = None  # The original business_scope retains failed peaks.

    def __init__(self, frozen, services, frame_call):
        self.frozen, self.services, self._frame_call = frozen, services, frame_call
        self.save_roots, self.saved = [], None
        self._saved_bytes = 0
        self.closed = False

    @property
    def retained_bytes(self):
        return 0 if self.closed else self.frozen.retained_bytes + 1024 + self._saved_bytes

    def frame_call(self, function, *args, retained=0, _frame_retained=0, **kwargs):
        return self._frame_call(function, *args, _frame_retained=retained + _frame_retained, **kwargs)

    def close(self):
        if self.closed:
            return
        from .chunk_snapshot import close_save_roots
        close_save_roots(self)
        self.frozen.close()
        # The runner keeps a closed marker to reject reuse. Drop the actual
        # prefix, services and bound call only after every real owner closes.
        self.frozen = self.services = self._frame_call = self.saved = None
        self._saved_bytes = 0
        self.closed = True

    def persist(self, *, final, retained):
        from .dataflow_graph_runner import _capture_sink_manifests
        from demiflow.execution.contracts.control_memory import owned_control_memory
        if self.closed:
            raise DataflowError('FENCED', 'Original terminal capture has already closed')
        if self.saved is None:
            saved = _capture_sink_manifests(self.frozen, services=self.services, final=final,
                retained_metadata=retained, save_owner=self)
            charge = owned_control_memory(saved, maximum=self.services.bounds.max_resident_bytes,
                                          unique=True, retained_only=True)
            self.frame_call(admit_workspace, charge, self.services.bounds)
            self.saved, self._saved_bytes = saved, charge
        return dict(self.saved)


def _completion_native_capture(runner, function, *args, deadline, **kwargs):
    """Retry only a refused passive copy beside removable checkpoint owners.

    The original business invocation and state images are already fixed. This
    loop surrounds only the native capture operation, never a kernel snapshot
    or business callback, and keeps the completion's first absolute deadline.
    """
    while True:
        if deadline is not None:
            _check_deadline(deadline)
            runner.services.check_stop()
        try:
            return function(*args, **kwargs)
        except DataflowError as failure:
            peak = failure.context.get('native_workspace_bytes')
            limit = failure.context.get('resident_limit_bytes')
            overlap = failure.context.get('checkpoint_workspace_bytes', 0)
            if (deadline is None or failure.code != 'CAPACITY_PENDING' or not failure.retryable
                    or peak is None or limit is None or not overlap or peak - overlap > limit
                    or getattr(failure, '__notes__', ())):
                raise
            import traceback
            traceback.clear_frames(failure.__traceback__)
        with runner._condition:
            if runner.e._cancel_event.is_set():
                raise DataflowError('CANCELLED', 'Natural capture stopped with its original owners')
            runner._condition.wait(min(.01, max(0, deadline - time.monotonic())))


def capture_completion_terminal(runner, *, deadline=None):
    """Freeze once before natural/chunk completion persistence can write."""
    current = getattr(runner, '_terminal_capture', None)
    if current is not None:
        if current.closed or current.frozen.work != runner._work_binding[0]:
            raise DataflowError('FENCED', 'Natural output capture lost its original work')
        return current
    if runner._terminal_spec is None:
        if getattr(runner.e, '_prepared_sinks', {}):
            raise DataflowError('FENCED', 'Prepared output has no original terminal')
        return None
    from demiflow.execution.storage.block_capture import capture_record_blocks
    close_capture_cleanup_roots(runner)
    prepared, metadata = freeze_prepared_sinks(getattr(runner.e, '_prepared_sinks', {}),
        frame_call=runner._frame_call, bounds=runner.bounds)
    runner._frame_call(admit_workspace, metadata + 1024, runner.bounds)
    blocks = _completion_native_capture(runner, capture_record_blocks, runner._terminal_blocks,
        bounds=runner.bounds, deadline=deadline)
    roots = getattr(runner, '_capture_cleanup_roots', None)
    if roots is None:
        roots = runner._capture_cleanup_roots = []
    roots.append(blocks)  # Retain the real prefix before any fallible validation.
    if (blocks.rows, blocks.size) != (runner._terminal_rows, runner._terminal_bytes):
        raise DataflowError('CORRUPT_ARTIFACT', 'Frozen output totals differ from their original work')
    frozen = frozen_terminal_outputs(work=runner._work_binding[0], services=runner.services,
        terminal_spec=runner._terminal_spec, blocks=blocks, schema_ref=runner._terminal_schema_ref,
        non_mapping_values=runner._terminal_non_mapping_values, prepared_sinks=prepared, metadata_bytes=metadata)
    object.__setattr__(frozen, 'native_workspace', runner.e._frame_workspace)
    owner = _CompletionTerminalCapture(frozen, runner.services, runner._frame_call)
    roots[-1] = owner
    runner._terminal_capture = owner
    return owner


@dataclass(frozen=True)
class SnapshotHandle:
    """In-process immutable boundary; never a serialized runner or authority."""
    command: object
    work: object
    services: object
    deadline: float
    boundary_digest: str
    inputs: tuple
    outputs: tuple
    images: object
    source_captures: tuple
    channels: object  # Independent original ChannelSetState, never the live set.
    frontier: bytes
    terminal_blocks: object
    terminal_spec: object
    terminal_schema_ref: object
    terminal_non_mapping_values: bool
    finite_blocks: tuple
    effects: tuple
    retained_bytes: int
    source_window_usage: tuple | None = field(default=None, kw_only=True)
    gaps: tuple = ()
    finite_gaps: tuple = field(default=(), kw_only=True)
    terminal_occurrences: tuple = ()
    workspace: object = None
    prefix: object = None
    pending_inputs: tuple = ()
    physical: object = None
    graph: object = None
    chunk_input: object = None
    chunk_output: object = None
    chunk_retained: object = None
    chunk_progress: object = None
    completion_refs: dict = field(default_factory=dict, compare=False)
    completion_lock: object = field(default_factory=threading.Lock, compare=False)
    saved: dict = field(default_factory=dict, compare=False)  # Single saver-owned persistence progress.
    growth_holds: dict = field(default_factory=dict, compare=False)
    closed_roots: set = field(default_factory=set, compare=False)
    save_roots: list = field(default_factory=list, compare=False, repr=False)
    prepared_sinks: object = field(default_factory=lambda: MappingProxyType({}), kw_only=True)
    prepared_sink_bytes: int = field(default=0, kw_only=True)
    gap_handoff: object = field(default=None, kw_only=True)

    @property
    def work_binding(self):
        return self.work, self.command.assignment_epoch

    def output_frontier(self):
        value = dict(work_id=self.work.work_id, outputs=[thaw_json(item) for item in self.outputs])
        if self.prefix is not None:
            value.update(schema=boundary_contract.LOGICAL_FRONTIER_SCHEMA_V2, prefix=thaw_json(self.prefix))
        return value

    def register_completed_frontier(self, ref):
        """Control only retains a bounded immutable ref; no artifact read here."""
        from demiflow.execution.contracts.record_codec import metadata_bytes
        with self.completion_lock:
            if ref in self.completion_refs:
                return False
            if len(self.completion_refs) >= self.services.bounds.max_pending_events:
                raise DataflowError('CAPACITY_PENDING', 'Completed frontier references fill the original capture window')
            proposed = tuple(self.completion_refs) + (ref,)
            charge = metadata_bytes(proposed)
            if charge > self.services.bounds.max_control_bytes:
                raise DataflowError('CAPACITY_PENDING', 'Completed frontier metadata exceeds its original bound')
            if self.workspace is not None:
                self.workspace.hold_capture(self.command.capture_id,
                    self.retained_bytes + charge + sum(self.growth_holds.values()))
            self.completion_refs[ref] = False
        return True

    @property
    def retained_control_bytes(self):
        from demiflow.execution.contracts.record_codec import metadata_bytes
        with self.completion_lock:
            return ((metadata_bytes(tuple(self.completion_refs)) if self.completion_refs else 0)
                    + sum(self.growth_holds.values()))

    def admit_gap_metadata(self, key, size):
        """Retain a bounded high-water claim until this actual handle exits.

        This only claims bytes in the original physical allocation; it never
        enlarges its grant or assumes that an outstanding business call exited.
        Failure leaves the old claim and all original body owners intact.
        """
        from demiflow.execution.contracts.record_codec import metadata_bytes
        with self.completion_lock:
            charge = max(size, self.growth_holds.get(key, 0))
            total = (self.retained_bytes + sum(self.growth_holds.values())
                     - self.growth_holds.get(key, 0) + charge
                     + (metadata_bytes(tuple(self.completion_refs)) if self.completion_refs else 0))
            if self.workspace is not None:
                try:
                    self.workspace.hold_capture(self.command.capture_id, total)
                except DataflowError as error:
                    if error.code != 'CAPACITY_PENDING':
                        raise
                    # This envelope cannot be retried by dropping its real
                    # delivery owner. Fail the candidate within its existing
                    # resource boundary, preserving the last acknowledged cut.
                    raise DataflowError('BUDGET_EXCEEDED',
                        'Late checkpoint metadata cannot fit its original allocation') from error
            self.growth_holds[key] = charge

    def check_deadline(self):
        if time.monotonic() >= self.deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Original checkpoint capture save deadline')

    def close_roots(self):
        from .chunk_snapshot import close_save_roots
        # A failed temporary iterator can still borrow these captured inputs.
        # Close its actual owners before releasing any dependency root.
        close_save_roots(self)
        failures = []
        roots = (self.chunk_input, self.chunk_output, self.chunk_retained,
                 *self.source_captures, *self.gaps, self.terminal_blocks, *(frozen for _, frozen in self.finite_blocks))
        for capture in roots:
            if capture is None or id(capture) in self.closed_roots:
                continue
            try:
                capture.close()
            except BaseException as error:
                failures.append(error)
            else:
                self.closed_roots.add(id(capture))
        if len(failures) == 1:
            raise failures[0]
        if failures:
            raise BaseExceptionGroup('Original checkpoint roots have not all closed', failures)

    def frame_call(self, function, *args, retained=0, _frame_retained=0, **kwargs):
        self.check_deadline()
        if self.workspace is not None:
            from .frame_workspace import original_growth_peak
            args, _frame_retained = original_growth_peak(function, args, _frame_retained)
        return function(*args, resident_bytes=stage_resident_bytes(self.services.assignment),
                        retained=self.retained_bytes + self.retained_control_bytes + retained + max(0, _frame_retained)
                        + (1024 if self.save_roots else 0), **kwargs)


@dataclass(frozen=True)
class CompletionCapture:
    """One natural whole boundary, held by its original business runner."""
    work_binding: tuple
    reason: str
    images: object
    source_captures: tuple
    channels: object
    frontier: object
    exact: object
    inputs: tuple
    outputs: tuple
    prefix: object
    effects: tuple
    retained_bytes: int
    source_window_usage: tuple = field(kw_only=True)
    source_domain_id: str | None = field(default=None, kw_only=True)
    work_satisfactions: tuple = field(default=(), kw_only=True)
    saved: dict = field(default_factory=dict, compare=False)

    @property
    def retained(self):
        from demiflow.execution.contracts.record_codec import metadata_bytes
        return self.retained_bytes + metadata_bytes(self.saved)


def _capture_demand_channels(runner, channels, *, retained=0):
    """Install the original authorized flat table in this frozen channel set."""
    facts=tuple(value['satisfaction'] for value,_ in getattr(runner,'_terminal_stops',{}).values()
        if value['satisfaction']['schema']=='demiflow.work_satisfaction.v3')
    if not facts or not channels.specs:
        return
    from .completion_budget import validate_completion_members
    limits=runner.e._completion_limits
    validate_completion_members(runner,limits)
    from ..exchange.demand_evidence import demand_evidence_format_bound
    proof=demand_evidence_format_bound(satisfaction_limit=limits['work_satisfactions'],copies=len(channels.specs))
    if proof is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY','Original channel demand evidence has no complete format proof')
    runner._frame_call(admit_workspace,proof['peak_bytes'],runner.bounds,
        _frame_retained=retained+channels.resident_bytes)
    for fact in facts:
        channels.record_demand_evidence(dict(origins=fact['origins'],demand_edges=fact['demand_edges']))


def capture_completion_state(runner, *, reason, channels, frontier, source_chunk=False, deadline=None):
    """Freeze actual whole facts once, before any completion storage write."""
    from demiflow.execution.kernels.operator import kernel_image_bound, kernel_working_bytes, measured_finite_capture
    from demiflow.execution.sources.source_readers import capture_source_state
    from demiflow.execution.contracts.record_codec import metadata_bytes
    from .terminal_stop import terminal_stop_for_completion
    terminal_stop_for_completion(runner, reason)
    e, bounds = runner.e, runner.bounds
    work, _ = runner._work_binding
    from .completion_budget import validate_completion_members
    limits = e._completion_limits
    if limits is None:
        raise DataflowError('FENCED', 'Natural whole completion lacks its pre-business member proof')
    validate_completion_members(runner, limits)
    runner._frame_call(admit_workspace, e._completion_format.peak_bytes, bounds)
    if not runner._checkpoint_exact and (e._input_specs or e._output_specs):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Natural whole boundary lacks original exact stream evidence')
    replay = getattr(runner, '_checkpoint_replay', None)
    pending, gaps = replay.remaining() if replay is not None else ((), ())
    if pending or gaps:
        raise DataflowError('CAPACITY_PENDING', 'Natural whole completion still owns replay input')
    if any(not kernel.checkpoint_ready for kernel in e._kernels.values()):
        raise DataflowError('CAPACITY_PENDING', 'Natural whole completion awaits original kernel state')
    independent = getattr(e, '_operator_checkpoint_work', None)
    if independent is not None and not independent.finalized():
        raise DataflowError('CAPACITY_PENDING', 'Physical completion awaits original final unit receipts')
    # Independent heads already own the immutable state and its exact input
    # positions. 13 checks every final receipt before accepting this physical
    # release. Re-snapshotting here would call hooks again and save a second,
    # potentially different state version with no recovery purpose.
    kernels = {} if independent is not None else e._kernels
    image_bounds = {key[0]: kernel_image_bound(kernel.spec, bounds=bounds)
                    for key, kernel in kernels.items()}
    window = getattr(runner, '_checkpoint_window', None)
    dynamic = None if window is None else window.spec.capture_limits
    encoding_workspace = 0
    if window is not None:
        from .checkpoint_budget import checkpoint_kernel_image_bounds, checkpoint_kernel_capture_workspace
        physical = e._physical
        stage = next(value for value in physical.stages if value.stage_id == work.stage_id)
        image_bounds = checkpoint_kernel_image_bounds(e._graph, stage, exchanges=physical.exchanges,
            policy=physical.policy, bounds=physical.bounds, stages=physical.stages,
            sources=physical.sources, splits=physical.splits)
        encoding_workspace = checkpoint_kernel_capture_workspace(e._graph, stage,
            exchanges=physical.exchanges, policy=physical.policy, bounds=physical.bounds, stages=physical.stages,
            sources=physical.sources, splits=physical.splits)
    # Static capture windows reserve the passive maximum. Quiescent whole
    # completion admits each actual image and its encoding before allocation;
    # a general image's format ceiling is not its current retained size.
    fixed = (sum(image_bounds[key[0]] for key, kernel in kernels.items()
                 if not measured_finite_capture(kernel.spec)) if dynamic is not None else 0)
    runner._frame_call(admit_workspace, fixed + encoding_workspace, bounds)
    images = {}
    def admit_image(workspace):
        runner._frame_call(admit_workspace, workspace, bounds,
                          _frame_retained=sum(len(raw) for raw in images.values()))
    for key, kernel in kernels.items():
        workspace = encoding_workspace if dynamic is not None else e._frame_workspace.business_limit
        # A whole-work completion may have more room than an individual
        # measured kernel. Respect the same bound used to start that kernel.
        if kernel.spec.uses_measured_workspace(e._physical.bounds):
            workspace = min(workspace, kernel_working_bytes(kernel.spec))
        raw = kernel.snapshot(capture_bytes=image_bounds[key[0]], capture_workspace=workspace,
                              capture_admit=admit_image)
        if type(raw) is not bytes or len(raw) > image_bounds[key[0]]:
            raise DataflowError('INVALID_CONTRACT', 'Natural kernel image exceeds its original passive proof')
        images[key[0]] = raw
    from .operator_restore import completion_prefix
    completion_prefix(runner)
    capture_completion_terminal(runner, deadline=deadline)
    for reader in runner._source_readers.values():
        reader.acknowledge_output()
    sources = []
    cleanup = getattr(runner, '_capture_cleanup_roots', None)
    if cleanup is None:
        cleanup = runner._capture_cleanup_roots = []
    for reader in runner._source_readers.values():
        source = _completion_native_capture(runner, capture_source_state, reader,
            bounds=bounds, deadline=deadline)
        cleanup.append(source)
        sources.append(source)
    sources = tuple(sources)
    from demiflow.execution.contracts.checkpoint import cursor_json
    for source in sources:
        # 05's cursor grammar was proved before open. Recheck before any save
        # or completion collection, including native provenance and refs.
        document([cursor_json(source.cursor)], limits['sources'].encoded_bytes)
    if any(source.pending_records for source in sources):
        raise DataflowError('CAPACITY_PENDING', 'Natural whole source has an unprocessed pending record')
    if reason == 'source_exhausted' and any(not source.cursor.end_of_input for source in sources):
        raise DataflowError('CAPACITY_PENDING', 'Whole work has an unproven source EOF')
    source_domain = None
    if source_chunk:
        from demiflow.execution.sources.source_readers import SourceChunkReader
        readers = tuple(runner._source_readers.values())
        if (reason not in ('source_exhausted', 'terminal_satisfied') or work.chunk is not None or len(readers) != 1
                or type(readers[0]) is not SourceChunkReader or len(sources) != 1
                or reason == 'source_exhausted' and not readers[0].input_exhausted or sources[0].chunk_state is None
                or sources[0].chunk_state.building is not None or sources[0].chunk_state.ready
                or work.source_split_ids != (readers[0].split.split_id,) or e._kernels or e._input_specs
                or any(spec.chunk_domain_id != readers[0].policy.domain_id for spec in e._output_specs)
                or set(e._node_specs) != {readers[0].split.source_id} or e._effect_refs):
            raise DataflowError('FENCED', 'Source completion changed its original independent chunk stage')
        source_domain = readers[0].policy.domain_id
        if reason == 'terminal_satisfied':
            from .terminal_stop import validate_satisfaction_boundary
            actual_inputs, _, _, _ = capture_boundary_facts(runner, sources=sources,
                state_ids=images, chunk_mode=True, prefix=runner._checkpoint_prefix)
            validate_satisfaction_boundary(runner, actual_inputs)
        # This source progress belongs to its domain's original chunk custody,
        # not to ordinary whole input/output conservation. Its explicit source
        # boundary below retains the real cursor; no zero output is invented.
        inputs, outputs, prefix, exact = (), (), None, None
    else:
        inputs, outputs, finite_gaps, prefix = capture_boundary_facts(runner, sources=sources,
            state_ids=images, chunk_mode=False, prefix=runner._checkpoint_prefix)
        if reason == 'terminal_satisfied':
            from .terminal_stop import validate_satisfaction_boundary
            validate_satisfaction_boundary(runner, inputs)
        exact = runner.checkpoint_exchange_coverage()
        if finite_gaps:
            from .terminal_stop import validate_unused_finite_tails
            validate_unused_finite_tails(runner, finite_gaps, exact, reason=reason)
    _capture_demand_channels(runner, channels, retained=sum(len(raw) for raw in images.values())
        + sum(source.unaccounted_bytes for source in sources))
    retained = (sum(len(raw) for raw in images.values()) + sum(source.unaccounted_bytes for source in sources)
        + channels.resident_bytes + metadata_bytes(dict(inputs=inputs, outputs=outputs,
            prefix=prefix, frontier=frontier, exact=exact, source_domain=source_domain, effects=e._effect_refs)))
    runner._frame_call(admit_workspace, retained, bounds)
    usage = runner._source_window.freeze()
    if len(usage) > limits['source_window_usage'].count:
        raise DataflowError('BUDGET_EXCEEDED', 'Completion source grants exceed their original member proof')
    from demiflow.execution.contracts.control_memory import owned_control_memory
    retained += owned_control_memory(usage, maximum=bounds.max_resident_bytes, unique=True, retained_only=True)
    from .terminal_stop import completion_satisfactions
    satisfactions = completion_satisfactions(runner)
    # These frozen facts are a new capture-owned copy. The original accepted
    # control messages remain charged to their queue until their own exit.
    if satisfactions:
        retained += owned_control_memory(satisfactions, maximum=bounds.max_resident_bytes,
                                         unique=True, retained_only=True)
    runner._frame_call(admit_workspace, retained, bounds)
    # Natural completion uses the same fixed terminal inputs as a periodic
    # save. No later storage retry may inspect the running writer again.
    capture_completion_terminal(runner)
    return CompletionCapture(runner._work_binding, reason, MappingProxyType(images), sources, channels,
        _freeze(frontier), _freeze(exact), tuple(_freeze(value) for value in sorted(inputs, key=lambda v:v['input_id'])),
        tuple(_freeze(value) for value in outputs), _freeze(prefix), tuple(e._effect_refs), retained,
        source_window_usage=usage, source_domain_id=source_domain,
        work_satisfactions=satisfactions)


def persist_work_completion(runner, capture):
    """Save only its frozen state; retries cannot reenter a user snapshot hook."""
    from demiflow.execution.contracts.dataflow import WorkCompletion, WORK_COMPLETION_SCHEMA_V5, WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.checkpoint import cursor_json
    from demiflow.execution.contracts.record_codec import metadata_bytes
    from demiflow.execution.kernels.image_pack import snapshot_kernel_images
    from demiflow.execution.sources.source_readers import persist_source_state
    from demiflow.execution.exchange.dataflow_channels import snapshot_channels
    from demiflow.execution.exchange.local_capture import persist_completion_boundary
    from .terminal_stop import terminal_stop_for_completion
    terminal_stop_for_completion(runner, capture.reason)
    work, epoch = capture.work_binding
    if capture.work_binding != runner._work_binding:
        raise DataflowError('FENCED', 'Natural completion changed its original frozen work')
    services, bounds = runner.services, runner.bounds
    from .completion_budget import validate_completion_members
    from demiflow.execution.contracts.completion_bounds import validate_work_completion_limits
    validate_completion_members(runner, runner.e._completion_limits)
    assignment, store = services.assignment, services.store
    lease, saved = assignment.lease, capture.saved
    if 'states' not in saved:
        saved['states'] = snapshot_kernel_images(capture.images, store=store, bounds=bounds, partition_id=work.partition_id)
    source_chunk = capture.source_domain_id is not None
    if 'sources' not in saved:
        # Source EOF has no building/ready/pending Record bodies: capture
        # checked those original owners. Its immutable cursor already names
        # all reliable references. Retained W belongs to the registered driver
        # saver, so natural completion must not allocate a second material P.
        saved['sources'] = (tuple(source.cursor for source in capture.source_captures) if source_chunk else
            tuple(persist_source_state(source, store=store, bounds=bounds)[0]
                  for source in capture.source_captures))
    if 'channels' not in saved:
        saved['channels'] = ({} if source_chunk else snapshot_channels(capture.channels, cut=None, store=store,
            work_id=work.work_id, frontier=thaw_json(capture.frontier), exact_coverage=thaw_json(capture.exact)))
    refs = saved['channels']
    buffers = (() if source_chunk else tuple(completion.manifest_ref for spec in runner.e._output_specs
                    for completion in capture.channels.completions(spec.channel_id).values()))
    if 'sinks' not in saved:
        saved['sinks'] = ({} if source_chunk else runner._terminal_manifests(
            final=True, retained=(refs, buffers, saved['sources'])))
    if source_chunk and 'boundary_ref' not in saved:
        from demiflow.execution.exchange.local_capture import persist_completed_source_boundary
        cursor, = saved['sources']
        ids = tuple(fact['satisfaction_id'] for fact in capture.work_satisfactions)
        stopped = capture.reason == 'terminal_satisfied'
        value = dict(schema='demiflow.completed_source_boundary.v2' if stopped else 'demiflow.completed_source_boundary.v1',
                     work_id=work.work_id, domain_id=capture.source_domain_id, source_cursor=cursor_json(cursor),
                     **(dict(completion_reason=capture.reason, satisfaction_ids=list(ids)) if stopped else {}))
        runner._frame_call(admit_workspace, 4 * metadata_bytes(value), bounds)
        raw = document(value, bounds.max_control_bytes)
        runner._frame_call(admit_workspace, 4 * metadata_bytes(value) + 2 * len(raw), bounds)
        saved['boundary_ref'] = persist_completed_source_boundary(work=work,
            domain_id=capture.source_domain_id, source_cursor=cursor, store=store, bounds=bounds,
            satisfaction_ids=ids if stopped else ())
    if 'boundary_ref' not in saved:
        inputs = [thaw_json(value) for value in capture.inputs]
        by_split = {cursor.split_id: cursor for cursor in saved['sources']}
        for value in inputs:
            if value['stream']['kind'] == 'source':
                value['cursor'] = cursor_json(by_split[value['stream']['split_id']])
        outputs = [thaw_json(value) for value in capture.outputs]
        terminals = {occ for occ, node in runner.e._node_specs.items() if node.kind == 'terminal'}
        for value in outputs:
            value['data_ref'] = None
            if value['rows'] and value['occurrence_id'] in terminals:
                spec = runner._terminal_spec
                sink = spec.configuration.get('sink_id', spec.kind)
                value['data_ref'] = artifact_reference_fields(saved['sinks'][sink])
            for block in value['blocks']:
                block['material'] = None
        runner._frame_call(admit_workspace, 4 * metadata_bytes((inputs, outputs)), bounds)
        saved['boundary_ref'] = persist_completion_boundary(work=work, inputs=inputs, outputs=outputs,
            pending_inputs=[], gaps=[], prefix=thaw_json(capture.prefix), state_ids=sorted(capture.images),
            store=store, bounds=bounds)
    from .terminal_stop import terminal_stop_for_completion, validate_terminal_completion, completion_satisfactions
    terminal_stop = terminal_stop_for_completion(runner, capture.reason)
    completion = WorkCompletion(schema=WORK_COMPLETION_SCHEMA_V5, run_id=assignment.run_id,
        action_id=assignment.action_id, attempt=assignment.attempt, fence=assignment.fence, plan_id=assignment.plan_id,
        plan_revision=assignment.plan_revision, stage_id=work.stage_id, partition_id=work.partition_id,
        work_id=work.work_id, participant_id=compute_participant_id(work.stage_id, work.partition_id),
        allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=epoch,
        sources=saved['sources'], operator_states=saved['states'],
        channels={channel: {'kind':'whole_frontier', 'state_ref':artifact_reference_fields(ref)}
                  for channel, ref in refs.items()}, buffers=buffers, effects=capture.effects,
        sinks=saved['sinks'], completion_reason=capture.reason, boundary_ref=saved['boundary_ref'],
        source_window_usage=capture.source_window_usage,
        terminal_stop_digest=None,
        work_satisfactions=capture.work_satisfactions)
    validate_terminal_completion(runner, completion)
    validate_work_completion_limits(completion, runner.e._completion_limits, bounds=bounds)
    from demiflow.execution.contracts.control_memory import owned_control_memory
    completion_memory = owned_control_memory(completion, maximum=bounds.max_resident_bytes,
                                             unique=True, retained_only=True)
    runner._frame_call(admit_workspace, 4 * completion_memory, bounds)
    raw = encode_wire(completion, type_name='WorkCompletion', bounds=bounds)
    if len(raw) > bounds.max_state_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Whole work completion exceeds the original state budget')
    owner = identity(['work-completion-owner-v1', assignment.run_id, assignment.action_id,
                      lease.allocation_id, lease.boot_id, work.work_id, epoch])
    ref = saved.get('completion_ref')
    if ref is None:
        ref = saved['completion_ref'] = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
    if store.retain_closure(ref, owner=owner).present is not True:
        raise DataflowError('UNKNOWN_EFFECT', 'Whole work completion closure was not confirmed')
    runner._completion_owner, runner._pending_completion_ref = owner, ref
    for source in capture.source_captures:
        source.close()
        cleanup = getattr(runner, '_capture_cleanup_roots', [])
        cleanup[:] = [root for root in cleanup if root is not source]
    runner._completion_capture = None
    return ref


def capture_boundary_facts(runner, *, sources, state_ids, chunk_mode, prefix, active_frontier=False):
    """Project the one already-frozen business boundary without storage or a cut.

    Active capture and natural completion must use the same original cursors,
    logical counts and stream membership. No output count comes from routing.
    """
    from demiflow.execution.contracts.checkpoint import cursor_json
    from demiflow.execution.exchange.streams import exchange_stream_producers
    e, services, bounds = runner.e, runner.services, runner.bounds
    work, _ = runner._work_binding
    inputs, outputs, finite_gaps = [], [], []
    states = sorted(state_ids)
    for source in sources:
        snapshot = services.source_snapshots[source.source_id]
        stream = dict(kind='source', source_id=source.source_id, split_id=source.cursor.split_id,
                      source_version=boundary_contract.checkpoint_source_version(snapshot))
        port = dict(occurrence_id=source.source_id, input_port=None)
        inputs.append(dict(input_id=boundary_contract.checkpoint_input_id(work.work_id, port, stream),
            port=port, stream=stream, coverage=dict(kind='source', through=source.cursor.next_sequence, complete=[]),
            cursor=cursor_json(source.cursor), state_ids=states))
    finite = (runner._finite_input.checkpoint_inputs(active_frontier=True)
              if active_frontier and any(spec.mode == 'finite_sealed' for spec in e._input_specs)
              else runner._finite_input.checkpoint_inputs())
    for port, stream, coverage, gap in finite:
        inputs.append(dict(input_id=boundary_contract.checkpoint_input_id(work.work_id, port, stream),
            port=port, stream=stream, coverage=coverage, cursor=None, state_ids=states))
        if gap is not None:
            finite_gaps.append(gap)
    for spec in e._input_specs:
        if chunk_mode and spec.chunk_domain_id is not None:
            continue
        if spec.mode == 'finite_sealed':
            continue  # The original drain or finished borrower supplied exact facts above.
        edge = next(edge for edge in e._graph.edges if edge.edge_id == spec.edge_id)
        for producer in exchange_stream_producers(spec, work.partition_id):
            stream = dict(kind='edge', edge_id=edge.edge_id, producer_partition=producer,
                          target_partition=work.partition_id, route_epoch=spec.route_epoch)
            port = dict(occurrence_id=edge.consumer, input_port=edge.input_port)
            blocks = list(runner._checkpoint_input_blocks.get((edge.edge_id, producer), {}).values())
            through = next((item['through_route'] for item in runner._checkpoint_prefix['inputs']
                            if item['stream'] == stream), 0)
            inputs.append(dict(input_id=boundary_contract.checkpoint_input_id(work.work_id, port, stream),
                port=port, stream=stream, coverage=dict(kind='edge', through_route=through, blocks=blocks),
                cursor=None, state_ids=states))
    selections = [dict(input_id=value['input_id'], coverage=value['coverage']) for value in inputs]
    ports = {}
    for spec in e._output_specs:
        edge = next(edge for edge in e._graph.edges if edge.edge_id == spec.edge_id)
        ports.setdefault((edge.producer, edge.output_port), []).extend(
            runner._checkpoint_output_blocks.get(edge.edge_id, {}).values())
    for occurrence, node in e._node_specs.items():
        if node.kind == 'terminal':
            ports.setdefault((occurrence, 'main'), [])
    for (occurrence, port), blocks in ports.items():
        count = runner._metrics[occurrence]['rows_output']
        start = next((item['end_output'] for item in runner._checkpoint_prefix['output_positions']
                      if (item['occurrence_id'], item['partition_id'], item['output_port'])
                      == (occurrence, work.partition_id, port)), 0)
        output = dict(output_id='0' * 64, occurrence_id=occurrence, partition_id=work.partition_id,
            output_port=port, start_output=start, end_output=count, rows=count-start,
            input_slices=selections, blocks=list(blocks))
        output['output_id'] = boundary_contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
        outputs.append(output)
    # Restored dictionaries and multiple producer streams need not have the
    # contract's canonical order. Fix this constructed frontier once, using
    # the same neutral algorithm that computed every original output ID.
    # Receivers still reject noncanonical wire/history rather than repairing it.
    logical = dict(work_id=work.work_id, outputs=outputs)
    if prefix is not None:
        logical.update(schema=boundary_contract.LOGICAL_FRONTIER_SCHEMA_V2, prefix=prefix)
    logical = boundary_contract.normalize_logical_output_frontier(logical, bounds=bounds)
    outputs = [thaw_json(value) for value in logical['outputs']]
    prefix = thaw_json(logical['prefix']) if 'prefix' in logical else None
    return inputs, outputs, finite_gaps, prefix


def close_capture_cleanup_roots(runner):
    """Retry failed partial captures on their original business owner.

    A successful close removes only that root. Other independent roots are
    still attempted, and failed roots remain reachable for the next cleanup.
    The business step lock excludes any new capture while this list is held.
    """
    roots = getattr(runner, '_capture_cleanup_roots', [])
    failures, pending, seen = [], [], set()
    for capture in roots:
        if id(capture) in seen:
            continue
        seen.add(id(capture))
        try:
            capture.close()
        except BaseException as error:
            pending.append(capture)
            failures.append(error)
    runner._capture_cleanup_roots = pending
    if len(failures) == 1:
        raise failures[0]
    if failures:
        raise BaseExceptionGroup('Original partial capture roots have not all closed', failures)


def capture_finite_outputs(runner, *, capture_limit, captures, occurrence=None):
    """Freeze original finite prefixes, or one independent producer's outputs.

    A local version also keeps already sealed outputs: its final receipt may
    survive an exit before the original finite completion reaches the Driver.
    """
    from demiflow.execution.storage.block_capture import capture_record_blocks
    finite = []
    routed = runner.e._channels.routing.values()
    for spec in runner.e._output_specs:
        if (spec.mode != 'finite_sealed'
                or occurrence is None and spec.edge_id in runner._emitted_eoi
                or occurrence is not None and not any(edge.edge_id == spec.edge_id
                    and edge.producer == occurrence for edge in runner.e._graph.edges)):
            continue
        if spec.channel_id not in runner._finite and routed.get(spec.channel_id, 0):
            raise DataflowError('CORRUPT_ARTIFACT', 'Finite output lost its routed original body')
        stream = runner._finite_buffer(spec)
        frozen = capture_record_blocks(stream, bounds=runner.bounds, capture_limit=capture_limit)
        captures.append(frozen)
        finite.append((spec, frozen))
    return tuple(finite)


def save_finite_outputs(handle, finite, states, *, services):
    """Save immutable original finite prefixes using their existing descriptor."""
    from ..storage.block_capture import restore_record_blocks
    from ..storage.segments import RecordBlocks
    from ..exchange.segments import seal_finite_blocks
    from .chunk_snapshot import save_owners
    for spec, frozen in finite:
        key = identity(['finite-spool', spec.channel_id])
        if key in states:
            continue
        handle.check_deadline()
        services.check_stop()
        handle.frame_call(admit_workspace, 2 * frozen.retained_bytes, services.bounds)
        with save_owners(handle) as owner:
            blocks = owner.own(2, restore_record_blocks(frozen, services=services,
                frame_call=handle.frame_call, blocks_type=RecordBlocks))
            ref, count = seal_finite_blocks(blocks)
            raw = document(dict(ref=artifact_reference_fields(ref), count=count, bytes=frozen.size))
            states[key] = _put(services.store, raw, 'application/json')


def capture_snapshot(runner, command, *, deadline):
    """Called only under the original business step lock; perform no writes."""
    if getattr(runner, '_active_delivery', None) is not None:
        raise DataflowError('CAPACITY_PENDING', 'Capture awaits original delivery row iterator')
    if getattr(runner, '_active_kernel', None) is not None:
        raise DataflowError('CAPACITY_PENDING', 'Capture awaits original kernel output iterator')
    if getattr(runner, '_active_source', None) is not None:
        raise DataflowError('CAPACITY_PENDING', 'Capture awaits original source output handoff')
    if getattr(runner, '_active_input_handoff', None) is not None:
        raise DataflowError('CAPACITY_PENDING', 'Capture awaits original input row handoff')
    if getattr(runner, '_active_graph', None) is not None:
        raise DataflowError('CAPACITY_PENDING', 'Capture awaits original graph call stack')
    close_capture_cleanup_roots(runner)
    captures = []
    try:
        # The immutable cut still carries completed downstream context. Its
        # material is saved once by 03's admitted driver slot; this Worker
        # captures only its original active work and does not attach children.
        return _capture_snapshot(runner, command, deadline=deadline, captures=captures)
    except BaseException as primary:
        # Keep the actual roots before any fallible release. No handle was
        # published, so the original runner remains their sole cleanup owner.
        runner._capture_cleanup_roots = captures
        try:
            close_capture_cleanup_roots(runner)
        except BaseException as cleanup:
            primary.add_note(f'Original partial capture cleanup remains pending: {cleanup!r}')
        raise


def _capture_snapshot(runner, command, *, deadline, captures):
    from demiflow.execution.sources.source_readers import capture_source_state
    from demiflow.execution.storage.block_capture import capture_record_blocks
    from demiflow.execution.kernels.operator import kernel_image_bound, measured_finite_capture
    from demiflow.execution.contracts.worker_frontier import worker_frontier_roots
    from demiflow.execution.exchange.gap_capture import GapCapture
    e, services, bounds = runner.e, runner.services, runner.bounds
    if command.role == 'material_only':
        from .material_capture import capture_material
        return capture_material(runner, command, deadline=deadline, captures=captures)
    from demiflow.execution.exchange.boundary_prefix import has_prefix
    from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA
    chunk_mode = command.cut.schema == CUT_SCHEMA
    prefix = (runner._checkpoint_prefix if chunk_mode or has_prefix(runner._checkpoint_prefix)
              or any(spec.mode == 'finite_sealed' for spec in e._input_specs) else None)
    work, epoch = runner._work_binding
    if not chunk_mode and not runner._checkpoint_exact and (e._input_specs or e._output_specs):
        raise DataflowError('INCOMPATIBLE_HISTORY',
            'Legacy whole recovery lacks exact edge evidence for a new local checkpoint')
    if chunk_mode:
        from demiflow.execution.contracts.checkpoint_control import validate_checkpoint_capture_owner
        validate_checkpoint_capture_owner(command, assignment=e.assignment, work=work, assignment_epoch=epoch)
    if any(not kernel.checkpoint_ready for kernel in e._kernels.values()):
        raise DataflowError('CAPACITY_PENDING', 'Capture awaits original kernel semantic safe point')
    window = getattr(runner, '_checkpoint_window', None)
    if window is not None and not window.snapshot_ready:
        raise DataflowError('CAPACITY_PENDING', 'Capture awaits original non-snapshot output owner')
    if window is not None and window._restore_cut_id is not None and window._restore_sequence is None:
        raise DataflowError('CAPACITY_PENDING', 'Capture awaits original restored output occupancy')
    if runner._checkpoint_finishes:
        raise DataflowError('CAPACITY_PENDING', 'Capture awaits original finite invocation safe point')
    dynamic = None if window is None else window.spec.capture_limits
    if dynamic is not None:
        # Admit the complete metadata construction/freeze peak before making
        # any new list/channel/forest/image tree. The caller holds the same
        # business step lock until this peak becomes an immutable capture hold.
        from demiflow.execution.worker.checkpoint_budget import work_snapshot_bounds
        physical = e._physical
        proofs = work_snapshot_bounds(e._graph, physical.stages,
            exchanges=physical.exchanges, splits=physical.splits, sources=physical.sources,
            policy=physical.policy, bounds=physical.bounds, chunk_policies=physical.chunk_policies)
        proof = None if proofs is None else proofs.get(work.stage_id)
        if proof is None:
            raise DataflowError('INVALID_CONTRACT', 'Capture lost its sealed complete workspace proof')
        runner._frame_call(admit_workspace,
            proof.memory.additional_bytes, bounds, _frame_optional_capture=True)
    forest_limit = None if dynamic is None else dynamic['forest']
    terminal = capture_record_blocks(runner._terminal_blocks, bounds=bounds, capture_limit=forest_limit)
    captures.append(terminal)
    if runner._terminal_spec is not None and (terminal.rows, terminal.size) != (
            runner._terminal_rows, runner._terminal_bytes):
        raise DataflowError('CORRUPT_ARTIFACT', 'Snapshot output totals differ from their original work')
    prepared_sinks, prepared_sink_bytes = freeze_prepared_sinks(e._prepared_sinks,
        frame_call=runner._frame_call, bounds=bounds)
    finite = capture_finite_outputs(runner, capture_limit=forest_limit, captures=captures)
    # These hard bounds are admitted before running any user state hook. The
    # same retained capture is added to ordinary business codec admission.
    image_bounds = {key[0]: kernel_image_bound(kernel.spec, bounds=bounds)
                    for key, kernel in e._kernels.items()}
    encoding_workspace = 0
    if window is not None or chunk_mode:
        from demiflow.execution.worker.checkpoint_budget import (
            checkpoint_kernel_image_bounds, checkpoint_kernel_capture_workspace)
        physical = e._physical
        stage = next(value for value in physical.stages if value.stage_id == work.stage_id)
        image_bounds = checkpoint_kernel_image_bounds(e._graph, stage, exchanges=physical.exchanges,
            policy=physical.policy, bounds=physical.bounds, stages=physical.stages,
            sources=physical.sources, splits=physical.splits)
        encoding_workspace = checkpoint_kernel_capture_workspace(e._graph, stage,
            exchanges=physical.exchanges, policy=physical.policy, bounds=physical.bounds, stages=physical.stages,
            sources=physical.sources, splits=physical.splits)
    maximum = sum(image_bounds[key[0]] for key, kernel in e._kernels.items()
                  if not measured_finite_capture(kernel.spec)) + encoding_workspace
    maximum += terminal.retained_bytes + sum(value.retained_bytes for _, value in finite)
    if dynamic is None:
        runner._frame_call(admit_workspace, maximum, bounds)
    images = {}
    def admit_image(workspace):
        # A byte ceiling is not a claim that this actual image needs its
        # maximum codec. Measure first, then atomically admit the full actual
        # peak beside all images and forest roots already fixed in this step.
        fixed = terminal.retained_bytes + sum(value.retained_bytes for _, value in finite)
        fixed += sum(len(raw) for raw in images.values())
        runner._frame_call(admit_workspace, workspace + fixed, bounds, _frame_optional_capture=True)
    for key, kernel in e._kernels.items():
        images[key[0]] = (kernel.snapshot(capture_bytes=image_bounds[key[0]],
            capture_workspace=encoding_workspace if dynamic is not None else bounds.max_resident_bytes,
            capture_admit=admit_image)
            if dynamic is not None or measured_finite_capture(kernel.spec) else kernel.snapshot())
    if any(len(image) > image_bounds[occurrence] for occurrence, image in images.items()):
        raise DataflowError('INVALID_CONTRACT', 'Kernel image exceeds its original passive format proof')
    for reader in runner._source_readers.values():
        # The step lock proves the last source output has already crossed its
        # operator boundary; this acknowledges it without reading or writing.
        reader.acknowledge_output()
    sources = []
    for reader in runner._source_readers.values():
        source = capture_source_state(reader, bounds=bounds)
        captures.append(source)
        sources.append(source)
    sources = tuple(sources)
    chunk_input = chunk_output = chunk_retained = chunk_progress = None
    if chunk_mode:
        from .chunk_snapshot import capture_input, capture_output, capture_source_retained, captured_progress
        from demiflow.execution.sources.chunk_capture import captured_chunk_progress
        if work.chunk is not None:
            if runner._finite_input._chunk is None:
                raise DataflowError('CAPACITY_PENDING', 'Chunk capture awaits its original adopted input')
            chunk_input = capture_input(runner._finite_input._chunk, capture_roots=captures)
            if runner._chunk_output is not None:
                chunk_output = capture_output(runner._chunk_output, capture_roots=captures)
        elif work.source_split_ids:
            ready = tuple(chunk for source in sources for chunk in captured_chunk_progress(source)[0])
            chunk_retained = capture_source_retained(e, work=work, epoch=epoch, cut=command.cut,
                                                    capture_roots=captures, excluded=ready)
        else:
            raise DataflowError('FENCED', 'Chunk local capture requires its original source or compute work')
        chunk_progress = captured_progress(work, input_capture=chunk_input, output_capture=chunk_output,
            source_captures=sources, retained_capture=chunk_retained, bounds=bounds)
    if any(source.pending_records for source in sources):
        raise DataflowError('CAPACITY_PENDING', 'Source has not reached its original processed boundary')
    from demiflow.execution.contracts.execution_shares import encode_source_window_usage
    source_usage = runner._source_window.snapshot()
    with runner._condition:
        channels, _ = runner._capture_channel_frontier()
        _capture_demand_channels(runner, channels, retained=sum(len(raw) for raw in images.values())
            + sum(source.unaccounted_bytes for source in sources))
        frontier_value = dict(schema='demiflow.worker-frontier.v7',
            source_window_usage=encode_source_window_usage(source_usage, bounds=bounds),
            **({'fixed_key_batches': True} if runner._fixed_key_exclusion is not None else {}),
            nodes=sorted(runner._finished),
            # Runtime finished_splits also contains authorized unused prefixes.
            # This frontier's split list asserts EOF. The original channel
            # demand evidence above carries pruning; the source cursor stays exact.
            splits=sorted(split for split in runner._finished_splits
                          if runner._source_readers[split].end_of_input),
            inputs=[list(value) for value in sorted(runner._finished_inputs)],
            finished_ports=sorted(runner._finished_ports), closed_inputs=sorted(runner._closed_inputs),
            closed_outputs=sorted(runner._closed_outputs), durable_deliveries=runner._credit_payloads,
            emitted_eoi=sorted(runner._emitted_eoi), metrics={occ: {'rows_output': value['rows_output']} for occ, value in runner._metrics.items()}, event_sequence=e._event_sequence,
            consumed_deliveries=runner._consumed_deliveries, memory_frontiers=runner._memory_frontiers,
            transport_tails=runner._transport_tail_document(),
            finite_reads={} if work.chunk is not None else runner._finite_input.snapshot())
        worker_frontier_roots(frontier_value, bounds=bounds)
        frontier = document(frontier_value, bounds.max_state_bytes)
    replay = getattr(runner, '_checkpoint_replay', None)
    pending_inputs, old_gaps = replay.remaining() if replay is not None else ((), ())
    inputs, outputs, finite_gaps, prefix = capture_boundary_facts(runner,
        sources=sources, state_ids=images, chunk_mode=chunk_mode, prefix=prefix)
    digest = boundary_contract.local_boundary_digest(cut_id=command.cut.cut_id, work_id=work.work_id,
        plan_revision=command.cut.plan_revision, inputs=inputs, outputs=outputs, pending_inputs=pending_inputs,
        state_digests={key: hashlib.sha256(raw).hexdigest() for key, raw in images.items()}, bounds=bounds,
        prefix=prefix, chunk_progress=chunk_progress)
    gaps = tuple(GapCapture(cut_id=command.cut.cut_id, capture_id=command.capture_id,
        work_id=work.work_id, assignment_epoch=epoch, stream=value['stream'], downstream_boundary=digest,
        processed=value['coverage'], pending=next((item['coverage'] for item in pending_inputs
            if item['stream'] == value['stream']), dict(kind='edge', through_route=0, blocks=[])), bounds=bounds)
        for value in inputs if value['coverage']['kind'] == 'edge')
    finite_gaps = [dict(value, downstream_boundary=digest) for value in finite_gaps]
    captures.extend(gaps)
    with runner._condition:
        ingress = tuple(getattr(runner, '_checkpoint_ingress', {}).values())
    for gap in gaps:
        for previous in old_gaps:
            if previous['stream'] == gap.stream:
                gap.adopt_saved_gap(previous)
        # Inputs already admitted to the original queue still have no business
        # progress. Give the saver a second actual body root, without changing
        # their processed coverage or moving their original queue positions.
        for item in ingress:
            payload, borrowed = item['payload'], item['borrowed']
            if item['processing'] or any(payload[name] != gap.stream[name] for name in
                    ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')):
                continue
            hold = None if borrowed is None else borrowed.retain()
            try:
                gap.adopt(payload, hold)
            except BaseException:
                if hold is not None:
                    hold.close()
                raise
    from demiflow.execution.contracts.record_codec import metadata_bytes
    from demiflow.execution.contracts.dataflow_codec import _project_payload
    context_bytes = metadata_bytes(_project_payload(command.cut, "CutRequest", bounds=bounds)) if chunk_mode else 0
    from demiflow.execution.contracts.control_memory import owned_control_memory
    usage_retained = owned_control_memory(source_usage, maximum=bounds.max_resident_bytes,
                                         unique=True, retained_only=True)
    retained = (context_bytes + usage_retained + prepared_sink_bytes + sum(len(raw) for raw in images.values()) + len(frontier) + e._frame_workspace.provider_extra_bytes(terminal)
                + sum(e._frame_workspace.provider_extra_bytes(value) for _, value in finite)
                + sum(value.unaccounted_bytes for value in sources) + sum(gap.retained_bytes for gap in gaps)
                + sum(value.retained_bytes for value in (chunk_input, chunk_output, chunk_retained) if value is not None)
                + metadata_bytes(dict(inputs=inputs, outputs=outputs, prefix=prefix, pending_inputs=pending_inputs, finite_gaps=finite_gaps,
                    chunk_progress=chunk_progress,
                    channels=[channels.snapshot_document(spec.channel_id) for spec in channels.specs])))
    runner._frame_call(admit_workspace, retained, bounds)
    # Capture writes use the registered P purpose on this exact work journal.
    # A durable work's business store already wraps the chunk L purpose; it
    # must not wrap a second, incompatible checkpoint command authority.
    capture_store = e._instance_store.with_journal(services.journal)
    scoped = capture_store.scoped(getattr(services.store, 'allocation_scope_id', None),
                                   bounds=bounds, checkpoint_id=command.cut.cut_id,
                                   checkpoint_capture_id=command.capture_id)
    captured_services = copy(services)
    object.__setattr__(captured_services, 'store', scoped)
    handle = SnapshotHandle(command, work, captured_services, deadline, digest,
        tuple(_freeze(value) for value in inputs),
        tuple(_freeze(value) for value in outputs), MappingProxyType(images), sources,
        channels, frontier, terminal, runner._terminal_spec, runner._terminal_schema_ref,
        runner._terminal_non_mapping_values, finite, tuple(e._effect_refs), retained, gaps,
        tuple(occurrence for occurrence, node in e._node_specs.items() if node.kind == 'terminal'),
        e._frame_workspace, prefix=prefix, pending_inputs=tuple(_freeze(item) for item in pending_inputs), physical=e._physical,
        finite_gaps=tuple(_freeze(value) for value in finite_gaps), graph=e._graph,
        chunk_input=chunk_input, chunk_output=chunk_output, chunk_retained=chunk_retained, chunk_progress=_freeze(chunk_progress),
        source_window_usage=source_usage, prepared_sinks=prepared_sinks, prepared_sink_bytes=prepared_sink_bytes)
    from functools import partial
    _bind_gap_admission(handle)
    from .gap_handoff import GapHandoff
    object.__setattr__(handle, 'gap_handoff', GapHandoff(handle,
        require_sets=getattr(e, '_checkpoint_saver_sets_required', False)))
    object.__setattr__(captured_services, 'check_stop', partial(_check_deadline, deadline))
    # The original step lock still excludes all source reads. Only after the
    # complete capture has been admitted do we stop the grant whose exact use
    # is already fixed in both the frontier and the handle's early event.
    runner._source_window.freeze(cut_id=command.cut.cut_id, expected=source_usage)
    return handle


def _put(store, raw, media):
    return store.put(iter((raw,)), max_bytes=len(raw), media_type=media)


def _persist_terminal(handle, retained):
    from .dataflow_graph_runner import _capture_sink_manifests
    if handle.terminal_spec is None and not handle.prepared_sinks:
        return {}
    frozen = frozen_terminal_outputs(work=handle.work, services=handle.services,
        terminal_spec=handle.terminal_spec, blocks=handle.terminal_blocks,
        schema_ref=handle.terminal_schema_ref, non_mapping_values=handle.terminal_non_mapping_values,
        prepared_sinks=handle.prepared_sinks, metadata_bytes=handle.prepared_sink_bytes)
    return _capture_sink_manifests(frozen, services=handle.services, final=handle.command.cut.final,
                                  retained_metadata=retained, save_owner=handle)


def _apply_completed_frontiers(handle):
    """Authenticate original completion bytes in the sole actual saving call."""
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import decode_wire, compute_whole_work_id
    from demiflow.execution.contracts.record_codec import decode_metadata, json_copy_workspace, metadata_bytes
    from demiflow.execution.storage.reading import read_sealed_chunks
    from demiflow.execution.exchange.finite_boundary import project_completed_streams
    with handle.completion_lock:
        pending = tuple(ref for ref, done in handle.completion_refs.items() if not done)
    for ref in pending:
        handle.check_deadline()
        bounds = handle.services.bounds
        handle.frame_call(admit_workspace, 2 * ref.size_bytes + 512, bounds)
        raw = b''.join(read_sealed_chunks(handle.services.store, ref,
            media_type=WORK_COMPLETION_MEDIA, max_bytes=min(bounds.max_control_bytes, bounds.max_state_bytes)))
        # Use the original JSON format measurement before decode_wire copies
        # and freezes its nested closed data. This executes no user program.
        shape = handle.frame_call(decode_metadata, raw, bounds)
        handle.frame_call(admit_workspace, len(raw) + 2 * json_copy_workspace(shape), bounds,
                          retained=metadata_bytes(shape))
        completion = decode_wire(raw, type_name='WorkCompletion', bounds=bounds)
        # The closed wire's actual shape bounds its reconstructed and frozen
        # metadata. Preserve that per-value charge without copying the DTO on
        # every nested read/codec call.
        completion_workspace = 2 * json_copy_workspace(shape)
        del raw, shape
        assignment = handle.services.assignment
        if ((completion.run_id, completion.action_id, completion.plan_id, completion.plan_revision)
                != (assignment.run_id, assignment.action_id, assignment.plan_id, assignment.plan_revision)
                or completion.work_id != compute_whole_work_id(assignment.action_id,
                    assignment.plan_revision, completion.stage_id, completion.partition_id)):
            raise DataflowError('FENCED', 'Completed frontier differs from the original run/action/plan/work')
        def call(function, *args, retained=0, **kwargs):
            return handle.frame_call(function, *args,
                retained=completion_workspace + retained, **kwargs)
        streams = tuple(gap.stream for gap in handle.gaps
                        if gap.stream['producer_partition'] == completion.partition_id)
        if not streams:
            raise DataflowError('FENCED', 'Completed frontier has no original receiver input stream')
        projected = project_completed_streams(completion, physical=handle.physical,
            store=handle.services.store, bounds=bounds, frame_call=call, output_streams=streams)
        matched = [gap for gap in handle.gaps if any(item['stream'] == gap.stream
                                                    for item in projected['outputs'])]
        if not matched:
            raise DataflowError('FENCED', 'Completed frontier has no original receiver input stream')
        for gap in matched:
            gap.set_completed_frontier(projected)
        with handle.completion_lock:
            handle.completion_refs[ref] = True


def persist_snapshot(handle):
    """Persist fixed values only; every temporary writer exits before return.

    The supplied store is the original work writer scoped to its already
    registered capture/P purpose. It remains valid across logical work release.
    The caller sends checkpoint_saved only after collecting this call's result.
    """
    from demiflow.execution.kernels.image_pack import snapshot_kernel_images
    from demiflow.execution.sources.source_readers import persist_source_state
    from demiflow.execution.exchange.dataflow_channels import snapshot_channels
    from demiflow.execution.storage.segments import RecordBlocks
    from demiflow.execution.exchange.segments import seal_finite_blocks
    from .chunk_snapshot import close_save_roots, save_owners
    close_save_roots(handle)
    handle.check_deadline()
    services, command = handle.services, handle.command
    store, bounds = services.store, services.bounds
    if command.role == 'material_only':
        gap, = handle.gaps
        if 'gap' not in handle.saved:
            gap.persist(store=store, owner=command.capture_id, frame_call=handle.frame_call)
            handle.saved['gap'] = gap.snapshot()
        if handle.saved['gap'] is None:
            raise DataflowError('FENCED', 'Selected material capture cannot save an empty gap')
        return handle.saved['gap']
    _apply_completed_frontiers(handle)
    if handle.gap_handoff is not None:
        handle.gap_handoff.apply()
        handle.gap_handoff.require_complete()
    states = handle.saved.get('states')
    if states is None:
        states = snapshot_kernel_images(handle.images, store=store, bounds=bounds,
                                        partition_id=handle.work.partition_id)
        handle.saved['states'] = states
    save_finite_outputs(handle, handle.finite_blocks, states, services=services)
    sources = handle.saved.get('sources')
    if sources is None:
        from .chunk_snapshot import source_material_limit
        source_states = []
        for source in handle.source_captures:
            options = {}
            if source.chunk_state is not None and source.chunk_state.policy.handoff_mode == 'memory_incremental':
                options['maximum_material_bytes'] = source_material_limit(handle)
            source_states.append(persist_source_state(source, store=store, bounds=bounds, **options))
        source_states = tuple(source_states)
        sources = tuple(value[0] for value in source_states)
        handle.saved['source_states'] = source_states
        handle.saved['sources'] = sources
    frontier_id = identity(['worker-frontier', handle.work.partition_id])
    if frontier_id not in states:
        states[frontier_id] = _put(store, handle.frontier, 'application/json')
    metadata = [handle.channels.snapshot_document(spec.channel_id) for spec in handle.channels.specs]
    from demiflow.execution.contracts.record_codec import metadata_bytes
    handle.frame_call(admit_workspace, 4 * metadata_bytes(metadata) + 65536, bounds)
    refs = handle.saved.get('channels')
    if refs is None:
        from demiflow.execution.contracts.record_codec import decode_metadata
        original = handle.frame_call(decode_metadata, handle.frontier, bounds)
        fields = {name: original[name] for name in ('closed_inputs', 'emitted_eoi',
            'durable_deliveries', 'consumed_deliveries', 'transport_tails')}
        # Logical EOI includes fused internal edges; only physical channels
        # belong to 11. Keep the complete worker frontier above for recovery.
        stage = next(stage for stage in handle.physical.stages
                     if stage.stage_id == handle.work.stage_id)
        members = set(stage.occurrences)
        internal = {edge.edge_id for edge in handle.graph.edges
                    if edge.producer in members and edge.consumer in members}
        for name in ('closed_inputs', 'emitted_eoi'):
            edges = fields[name]
            if (type(edges) not in (tuple, list) or any(type(edge) is not str for edge in edges)
                    or len(edges) != len(set(edges))):
                raise DataflowError('INVALID_CONTRACT', 'Worker EOI frontier has invalid or repeated edges')
            fields[name] = [edge for edge in edges if edge not in internal]
        refs = snapshot_channels(handle.channels, cut=command.cut, store=store,
            work_id=handle.work.work_id, frontier=fields)
        del fields, original
        handle.saved['channels'] = refs
    sinks = handle.saved.get('sinks')
    if sinks is None:
        sinks = _persist_terminal(handle, (states, refs, sources))
        handle.saved['sinks'] = sinks
    gaps = [thaw_json(value) for value in handle.finite_gaps]
    for gap in handle.gaps:
        handle.check_deadline()
        gap.persist(store=store, owner=command.capture_id, frame_call=handle.frame_call)
        result = gap.snapshot()
        if result is not None:
            gaps.append(thaw_json(result))
    saved_inputs = [thaw_json(value) for value in handle.inputs]
    by_split = {cursor.split_id: cursor for cursor in sources}
    from demiflow.execution.contracts.checkpoint import cursor_json as source_cursor_json
    for value in saved_inputs:
        if value['stream']['kind'] == 'source':
            value['cursor'] = source_cursor_json(by_split[value['stream']['split_id']])
    outputs = [thaw_json(value) for value in handle.outputs]
    for output in outputs:
        output['data_ref'] = None
        if output['rows'] and output['occurrence_id'] in handle.terminal_occurrences:
            sink_id = handle.terminal_spec.configuration.get('sink_id', handle.terminal_spec.kind)
            output['data_ref'] = artifact_reference_fields(sinks[sink_id])
        for block in output['blocks']:
            block['material'] = None
    local = dict(schema=(boundary_contract.LOCAL_BOUNDARY_SCHEMA_V2 if handle.prefix is not None
                         else boundary_contract.LOCAL_BOUNDARY_SCHEMA), cut_id=command.cut.cut_id,
        work_id=handle.work.work_id, plan_revision=command.cut.plan_revision,
        inputs=saved_inputs, outputs=outputs, pending_inputs=thaw_json(handle.pending_inputs), gaps=gaps,
        state_ids=sorted(handle.images))
    if handle.prefix is not None:
        local['prefix'] = thaw_json(handle.prefix)
    chunk_mode = handle.chunk_progress is not None
    if chunk_mode:
        from .chunk_snapshot import persist_chunk_state
        local['schema'] = boundary_contract.LOCAL_BOUNDARY_SCHEMA_V3
        local['chunk_state'] = persist_chunk_state(handle)
    handle.frame_call(admit_workspace, 4 * metadata_bytes(local), bounds)
    raw = boundary_contract.encode_local_boundary(local, bounds=bounds)
    local_ref = _put(store, raw, boundary_contract.LOCAL_BOUNDARY_MEDIA_V3 if chunk_mode else
        boundary_contract.LOCAL_BOUNDARY_MEDIA_V2 if handle.prefix is not None else boundary_contract.LOCAL_BOUNDARY_MEDIA)
    from demiflow.execution.exchange.boundary_prefix import next_boundary_prefix
    handle.saved['next_prefix'] = next_boundary_prefix(local, bounds=bounds)
    handle.check_deadline()
    from demiflow.execution.contracts.chunk_checkpoint import CONTRIBUTION_SCHEMA, participant
    return CutContribution(schema=CONTRIBUTION_SCHEMA if chunk_mode else 'demiflow.dataflow_cut_contribution.v5',
        cut_id=command.cut.cut_id, participant_id=participant(handle.work),
        boot_id=services.assignment.lease.boot_id, sources=sources, operator_states=states,
        channels={key: artifact_reference_fields(ref) for key, ref in refs.items()}, buffers=tuple(refs.values()),
        effects=handle.effects, sinks=sinks, final=command.cut.final, work_id=handle.work.work_id,
        allocation_id=services.assignment.lease.allocation_id, assignment_epoch=command.assignment_epoch,
        local_boundary_ref=local_ref, chunk=handle.work.chunk)


def _clear_error_stacks(failure):
    """Drop temporary stacks, including nested cleanup failures, before refund."""
    pending, seen = [failure], set()
    while pending:
        item = pending.pop()
        if id(item) in seen:
            continue
        seen.add(id(item))
        item.__traceback__ = None
        pending.extend(value for value in (item.__cause__, item.__context__) if value is not None)
        if isinstance(item, BaseExceptionGroup):
            pending.extend(item.exceptions)


class CheckpointSaver:
    """One registered physical thread, one real save call, no executor/pool."""
    def __init__(self, wake):
        self._condition = threading.Condition()
        self._wake = wake
        self._thread = None
        self._pending = self._running = self._completed = None
        self._stopping = False

    def submit(self, handle, *, operation=None):
        """Use the one physical saver for either version's owned save operation.

        ``operation`` is an internal 09 persister over an immutable capture.
        It owns its existing workspace/physical cleanup, never live business
        state. Omitting it preserves the original snapshot persistence path.
        """
        if operation is not None and not callable(operation):
            raise DataflowError('INVALID_CONTRACT', 'Checkpoint save operation must be an original callable')
        with self._condition:
            if self._stopping:
                raise DataflowError('FENCED', 'Physical checkpoint saver is closing')
            if self._pending is not None or self._running is not None or self._completed is not None:
                raise DataflowError('CAPACITY_PENDING', 'Physical checkpoint save slot is occupied')
            if self._thread is None:
                context = copy_context()
                self._thread = threading.Thread(target=context.run, args=(self._run,),
                                                name='dataflow-checkpoint-save', daemon=True)
                try:
                    self._thread.start()
                    from demiflow.resources.capacity import track_owned_thread
                    track_owned_thread(self._thread)
                except BaseException:
                    # The condition excludes entry into _run. A failed start
                    # or registration must never expose this handle to a real
                    # writer after submit has reported failure to its owner.
                    self._stopping = True
                    if self._thread.ident is None and not self._thread.is_alive():
                        self._thread = None
                    self._condition.notify_all()
                    raise
            self._pending = handle, operation
            self._condition.notify_all()

    @property
    def busy(self):
        with self._condition:
            return any(value is not None for value in (self._pending, self._running, self._completed))

    def _run(self):
        while True:
            with self._condition:
                self._condition.wait_for(lambda: self._pending is not None or self._stopping)
                if self._pending is None:
                    return
                (handle, operation), self._pending = self._pending, None
                self._running = handle
            result = error = None
            from contextlib import nullcontext
            try:
                if operation is not None:
                    result = operation(handle)
                else:
                    from .chunk_snapshot import close_save_roots
                    close_save_roots(handle)
                    scope = (nullcontext() if handle.workspace is None else handle.workspace.save_scope(
                        key=handle.command.capture_id, retained_roots=lambda: bool(handle.save_roots)))
                    with scope:
                        try:
                            result = persist_snapshot(handle)
                        except BaseException as failure:
                            # The stack can own temporary buffers even after their
                            # writers closed. Clear it before save_scope refunds.
                            error = failure
                            _clear_error_stacks(error)
            except BaseException as failure:
                # Real temporary owners stay on the original handle. Stack
                # removal cannot release their save peak or capture inputs.
                error = failure
                _clear_error_stacks(error)
            with self._condition:
                self._running = None
                self._completed = handle, result, error
                self._condition.notify_all()
            del handle, operation, result, error
            self._wake()

    def take_completed(self):
        """Only the original physical control pump consumes real call exit."""
        with self._condition:
            result, self._completed = self._completed, None
            return result

    def stop(self, *, deadline):
        """Stop admission, then join actual I/O exit; a timeout retains owners."""
        with self._condition:
            self._stopping = True
            self._condition.notify_all()
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(max(0, deadline - time.monotonic()))
            if thread.is_alive():
                raise DataflowError('DEADLINE_EXCEEDED', 'Checkpoint save still owns its original I/O and capture')

    def discard_stopped_completion(self):
        """Cleanup consumes only an exited save after its service pump joins.

        This releases the result carrier, not a capture root, storage purpose,
        contribution or receipt. The physical owner closes those original
        resources separately; cancellation cannot impersonate actual I/O exit.
        """
        with self._condition:
            if (not self._stopping or self._thread is not None and self._thread.is_alive()
                    or self._pending is not None or self._running is not None):
                raise DataflowError('FENCED', 'Checkpoint completion still has an original live saver')
            self._completed = None


def capture_extra_bytes(capture, workspace):
    """05/14 complete owners share the native account; local capture shells
    and11's explicit descriptor-only gap projection remain separate charges.
    """
    from demiflow.execution.storage.block_capture import FrozenRecordBlocks
    from demiflow.execution.exchange.gap_capture import GapCapture
    from .chunk_snapshot import CapturedChunkInput, CapturedChunkOutput, CapturedSourceRetained
    from demiflow.execution.sources.source_readers import SourceCapture
    if isinstance(capture, (FrozenRecordBlocks, SourceCapture)):
        return workspace.provider_extra_bytes(capture)
    if isinstance(capture, (GapCapture, CapturedChunkInput, CapturedChunkOutput,
                            CapturedSourceRetained, FrozenTerminalOutputs, _CompletionTerminalCapture)):
        return capture.retained_bytes
    raise DataflowError('INVALID_CONTRACT', 'Unknown original capture holding projection')
