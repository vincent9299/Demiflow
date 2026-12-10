"""Driver-side global cut orchestration for the unified dataflow runtime (D).

``DataflowCheckpointCoordinator`` is the single driver owner of cut sequencing,
the fixed participant table and the prepared/unknown/confirmed image. It is an
orchestration *consumer* of the native :class:`CommitCoordinator`: every durable
prepare/publish/receipt/ACK still flows through the one native RunJournal. This
module keeps no second persistent ledger and opens no database of its own.

The original ``dataflow-cut-v3`` state participant carries either a historical
v3 cut or the current whole-work v5 RecoveryImage and its residency metadata.
The scalar :class:`SourcePosition` handed to the native coordinator is a fixed
virtual source (``identity(['dataflow-vector', action_id])``) whose ordinal is the
cut sequence — never a business row number. The real per-source cursors are the
vector, and recovery must read them rather than skip sources by the scalar.
"""
from __future__ import annotations

from demiflow.execution.contracts.checkpoint import (
    artifact_from_json as _artifact_from_json,
    cursor_json as _cursor_json,
    cursor_from_json as _cursor_from_json,
    cut_json as _cut_json,
    cut_from_json as _cut_from_json,
    contribution_json as _contribution_json,
    contribution_from_json as _contribution_from_json,
    contribution_digest as _contribution_digest,
)

import threading
import time
import weakref
import hashlib
from dataclasses import dataclass
from collections.abc import Mapping

from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow import (
    ArtifactRef, CutContribution, CutRequest, PhysicalDataflow, RECOVERY_IMAGE_SCHEMA,
    RecoveryImage, RuntimePolicy, SourceCursor, recovery_material_lower_bound, thaw_json,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import MAX_SINKS, MAX_STATES, RecoveryContractError, UnresolvedCommit, SourcePosition, document, identifier, identity
from demiflow.execution.pipeline.run_context import RunAction
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.storage.state_artifacts import StateArtifacts

# Reserved vector slot named by ARCHITECTURE §6. It is nested inside the
# native-safe carrier below because native state identifiers forbid '.'.
SOURCE_VECTOR_KEY = "dataflow.sources.v3"
_CUT_STATE_KEY = "dataflow-cut-v3"
_CUT_STATE_SCHEMA = "demiflow.dataflow_cut.v3"
_WHOLE_CUT_STATE_SCHEMA = "demiflow.dataflow_cut.v6"
_READABLE_WHOLE_CUT_SCHEMAS = (_WHOLE_CUT_STATE_SCHEMA, "demiflow.dataflow_cut.v5")


def checkpoint_storage_bound(graph, stages, *, bounds, exchanges=(), residency=None,
                             unconfirmed_window=None, policy=None, splits=(),
                             sources=(), chunk_policy=None, chunk_policies=None):
    """Additional bytes for a proved local capture, or no optional proof.

    Every term belongs to an existing writer and format. Multi-work captures
    use enforced aggregate windows; a completed finite prefix contributes its
    existing material references and bounded new channel wrappers. Neither an
    instantaneous credit nor the checkpoint trigger is an output bound.
    ``chunk_policies`` contains every domain of this same complete graph. The
    legacy singular input is one domain; supplying both forms is invalid.
    Provider queries receive the original sources and full graph unchanged.
    """
    from demiflow.execution.outputs.sinks import publication_storage_bound
    from demiflow.execution.kernels.operator import kernel_image_bound
    from demiflow.execution.contracts.state_codec import packed_member_storage_bound
    from demiflow.execution.contracts.record_codec import line_limit
    from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
    from demiflow.execution.storage.staging import staging_growth_step
    from demiflow.execution.contracts.dataflow import ChunkPolicy
    if chunk_policy is not None and chunk_policies is not None:
        raise DataflowError('INVALID_CONTRACT', 'Checkpoint bound accepts one domain-policy form')
    if chunk_policies is None:
        if chunk_policy is not None and type(chunk_policy) is not ChunkPolicy:
            raise DataflowError('INVALID_CONTRACT', 'Checkpoint domain requires its original typed policy')
        chunk_policies = {} if chunk_policy is None else {chunk_policy.domain_id: chunk_policy}
    if (not isinstance(chunk_policies, Mapping)
            or any(type(value) is not ChunkPolicy or key != value.domain_id
                   for key, value in chunk_policies.items())):
        raise DataflowError('INVALID_CONTRACT', 'Checkpoint domain map changes its original identity')
    chunk = None
    if chunk_policies:
        from demiflow.execution.worker.checkpoint_budget import chunk_snapshot_overhead
        if policy is None:
            return None
        chunk = chunk_snapshot_overhead(graph, stages, exchanges=exchanges,
            sources=sources, splits=splits, policy=policy, bounds=bounds, chunk_policies=chunk_policies)
        if chunk is None or chunk.memory.additional_bytes > bounds.max_resident_bytes:
            return None
    if len(stages) > 1 or chunk_policies:
        from demiflow.execution.worker.checkpoint_budget import work_snapshot_bounds
        if policy is None:
            return None
        works = work_snapshot_bounds(graph, stages, exchanges=exchanges,
            sources=sources, splits=splits, policy=policy, bounds=bounds,
            **({'chunk_policies': chunk_policies} if chunk_policies else {}))
        tails = {}
        if chunk_policies:
            from demiflow.execution.worker.checkpoint_budget import (
                checkpoint_work_windows, checkpoint_row_format_bound,
            )
            windows = checkpoint_work_windows(graph, stages, exchanges=exchanges, sources=sources,
                splits=splits, policy=policy, bounds=bounds, chunk_policies=chunk_policies)
            row_format = checkpoint_row_format_bound(graph, exchanges=exchanges, sources=sources,
                splits=splits, policy=policy, bounds=bounds)
            if windows is None or row_format is None:
                return None
            for stage in stages:
                if any(set(stage.occurrences) <= set(cp.occurrences) for cp in chunk_policies.values()):
                    window = windows[stage.stage_id]
                    # Drained ranges reuse full original roots; at most the
                    # first and last work contribute a partial range tail.
                    tails[stage.stage_id] = max(2, window.admission_units) * max(
                        entry.terminal_rows for entry in window.entries.values()) * row_format[0]
        publication = publication_storage_bound(graph, stages, bounds=bounds, terminal_tail_bytes=tails)
        if works is None or publication is None:
            return None
        # This optional path cannot fit if its extra immutable capture/saver
        # alone exceeds the whole sealed run memory limit. This necessary
        # condition does not read or double-count already enlarged grants;
        # the compiler separately proves complete simultaneous residency.
        if any(value.memory.additional_bytes > bounds.max_resident_bytes for value in works.values()):
            return None
        # These are sums before any writer starts. The existing global state
        # ceiling cannot be reused once per Worker or clipped after saving.
        # Uniform per-stage bounds apply to every original logical writer,
        # including partitions that cycle through fewer physical instances.
        members = [works[stage.stage_id] for stage in stages if stage.stage_id in works
                   for _ in stage.partitions]
        states = sum(value.state_bytes for value in members)
        local = sum(value.local_bytes + 68 for value in members) + 2
        if states > bounds.max_state_bytes or local > bounds.max_state_bytes:
            return None
        channels = sum(value.channel_bytes for value in members)
        gaps = sum(value.gap_bytes for value in members)
        # All savers may coexist. Each original put retains its settled body
        # and may request its next staging extent before settlement. Driver
        # publication follows those savers, but using their sum is safe for
        # both phases and includes atomic RecoveryImage/native-carrier copies.
        staging = len(members) * staging_growth_step(bounds.max_spill_bytes)
        # Prefix completions already own their durable bodies. Adoption writes
        # both the cut-bound channel wrappers and the local v4 wrapper of the
        # original natural boundary. The two writers enforce separate limits;
        # their simultaneous durable bytes must both fit the same original P.
        prefix = [stage for stage in stages if stage.stage_id not in works]
        channel_wrapper = min(bounds.max_control_bytes, bounds.max_state_bytes)
        local_wrapper = min(channel_wrapper, MAX_DOCUMENT_BYTES)
        completion_wrappers = sum(len(stage.partitions) for stage in prefix) * (channel_wrapper + local_wrapper)
        if prefix:
            staging += staging_growth_step(bounds.max_spill_bytes)
        total = (states + local + channels + gaps + publication + completion_wrappers
                 + 2 * bounds.max_state_bytes + staging)
        if chunk is not None:
            if states + local + chunk.local_bytes + chunk.frontier_bytes > bounds.max_state_bytes:
                return None
            total += chunk.material_bytes + 2 * (chunk.frontier_bytes + chunk.local_bytes)
            if any(value.handoff_mode == 'memory_incremental' for value in chunk_policies.values()):
                # Drained adds one original range forest/manifest before the
                # ordinary combine. The same 12 writer-format query bounds it;
                # payload still belongs to the worker/run, never this P reserve.
                total += publication
        from demiflow.execution.outputs.sinks import completion_business_minimum
        if (total >= 2**63
                or total + completion_business_minimum(bounds=bounds) > bounds.max_spill_bytes):
            # Optional asynchronous capture cannot invalidate the already
            # feasible ordinary execution. No full-row/P proof is clipped.
            return None
        return total
    if (len(stages) != 1 or len(stages[0].partitions) != 1 or graph.jobs
            or set(stages[0].occurrences) != {node.occurrence_id for node in graph.nodes}):
        return None
    # 03 _assignment excludes logical edges wholly inside the fused stage.
    # Only real boundary ports create channel writers or cross-work gaps.
    partitions = set(stages[0].partitions)
    if any(set(ex.producer_partitions) - partitions or set(ex.consumer_partitions) - partitions for ex in exchanges):
        return None
    publication = publication_storage_bound(graph, stages, bounds=bounds)
    if publication is None:
        return None
    from demiflow.execution.worker.checkpoint_budget import fused_state_storage_bound
    complete_state = fused_state_storage_bound(graph, stages[0], bounds=bounds, splits=splits)
    if complete_state is None or complete_state > bounds.max_state_bytes:
        return None
    kernels = [node for node in graph.nodes if node.kind not in ('source', 'terminal')]
    # Packing may add one header/newline per member and a fixed carrier prefix.
    # Count a prefix per member: the real pack has at least one, at most eight.
    images = sum(packed_member_storage_bound(kernel_image_bound(node.kernel, bounds=bounds))
                 for node in kernels)
    pending = sum(node.kind == 'source' for node in graph.nodes) * line_limit(bounds)
    # One worker frontier, one durable LocalBoundary, and the original native
    # RecoveryImage carrier with both temporary and final paths admitted.
    metadata = bounds.max_state_bytes + min(bounds.max_state_bytes, bounds.max_control_bytes, MAX_DOCUMENT_BYTES)
    # One saver writes sequentially; publication starts after it has exited.
    # The active put may reserve its next extent before bytes are settled.
    staging = staging_growth_step(bounds.max_spill_bytes)
    return images + pending + metadata + 2 * bounds.max_state_bytes + publication + staging


_MAX_CONTRIBUTION_REFS = 4096

# One live coordinator per action in this process; the native run lease already
# excludes a second driver process. Weak values so a closed owner is not pinned.
_OWNERS: "weakref.WeakValueDictionary[str, DataflowCheckpointCoordinator]" = (
    weakref.WeakValueDictionary())
_OWNERS_LOCK = threading.Lock()


def _whole_cut_id(run_id, action_id, attempt, fence, revision, route_epoch, sequence):
    """A candidate is owned by one driver attempt, independent of commit numbering."""
    return identity(['dataflow-cut-v4', run_id, action_id, attempt, fence,
                     revision, route_epoch, sequence])


def _validate_ref(ref, *, what: str) -> None:
    if not isinstance(ref, ArtifactRef):
        raise DataflowError("INVALID_CONTRACT", what + " must be a durable ArtifactRef")
    if (type(ref.digest) is not str or len(ref.digest) != 64
            or any(c not in "0123456789abcdef" for c in ref.digest)):
        raise DataflowError("INVALID_CONTRACT", what + " has an invalid digest")
    if type(ref.key) is not str or not ref.key or ".." in ref.key.split("/"):
        raise DataflowError("INVALID_CONTRACT", what + " has an invalid store key")
    if type(ref.size_bytes) is not int or ref.size_bytes < 0:
        raise DataflowError("INVALID_CONTRACT", what + " has an invalid size")


class _PendingCut:
    __slots__ = ("request", "contributions", "digests", "boots", "aborted", "residency", "inherited",
                 "completion_contributions", "owned_refs", "uncertain_refs", "pending_receipts",
                 "storage_key", "logical_units", "captures", "capture_plans", "initial_request",
                 "saved_captures", "publication_store", "captured_events", "driver_completed", "completed_captures",
                 "gap_saved", "gap_adopted", "gap_saver_sets", "local_boundaries", "boundary_digests", "chunk_projection", "drained_outputs", "preparation_uncertain", "memory_retirements")

    def __init__(self, request: CutRequest):
        self.request = request
        self.contributions: dict[str, CutContribution] = {}
        self.digests: dict[str, str] = {}
        self.boots: dict[str, str] = {}
        self.aborted = False
        self.residency = None
        self.inherited = ()
        self.completion_contributions = {}
        self.owned_refs = {}
        self.uncertain_refs = set()
        self.pending_receipts = {}
        self.storage_key = None
        self.logical_units = {}
        self.captures = {}
        self.capture_plans = {}
        self.initial_request = request
        self.saved_captures = {}
        self.publication_store = None
        self.captured_events = {}
        self.driver_completed = {}
        self.completed_captures = {}
        self.gap_saved = {}
        self.gap_adopted = {}
        self.gap_saver_sets = {}
        self.local_boundaries = {}
        self.boundary_digests = {}
        self.chunk_projection = None
        self.drained_outputs = ()
        self.preparation_uncertain = False
        self.memory_retirements = ()


@dataclass(frozen=True)
class _RetainedRoot:
    ref: ArtifactRef
    owner: str
    allocation_scope_id: str | None
    receipt: object


@dataclass(frozen=True)
class CaptureRegistration:
    """One unit's immutable authority membership and read-only cut context."""

    capture_id: str
    role: str
    request: CutRequest | None
    logical_unit: tuple[str, str]
    work_ids: frozenset[str]
    native_binding: Mapping | None = None


class DataflowCheckpointCoordinator:
    """The driver's single global cut/commit orchestrator (C08).

    Persistence is delegated to the native ``CommitCoordinator``; this class only
    sequences cuts, admits contributions from the current boot, and assembles the
    recovery image. Workers cannot construct it: it requires a live driver
    ``RunAction`` and only one instance may own an action at a time.
    """

    __slots__ = ("_action", "_physical", "_store", "_commit", "_artifacts",
                 "_participants", "_route_epoch", "_lock", "_eoi_lock", "_sequence",
                 "_pending", "_last_acked_sequence", "_source_eoi", "_operator_complete", "_closed",
                 "_fence", "_owner_key", "residency", "_last_image", "_last_image_origin", "_recovered_residency_digest",
                 "_last_boundary_proof", "_driver_service", "_closed_service", "_previous_owner", "__weakref__")

    def __init__(self, action: RunAction, physical: PhysicalDataflow, *, store, driver_service=None) -> None:
        if not isinstance(action, RunAction):
            raise DataflowError("INVALID_CONTRACT",
                                "Checkpoint coordinator requires a driver RunAction")
        context = action.context
        if not getattr(context, "active", False) or getattr(context, "journal", None) is None:
            raise DataflowError("FENCED", "Checkpoint coordinator requires the live driver context")
        if not isinstance(physical, PhysicalDataflow):
            raise DataflowError("INVALID_CONTRACT", "Checkpoint coordinator requires a PhysicalDataflow")
        # 03 supplies its original action service when constructing this owner,
        # just as it supplies the action's original store. No other module's
        # private action/fence fields are an ownership contract.
        if driver_service is not None:
            from demiflow.execution.journal.dataflow_authority import DriverJournalService
            if type(driver_service) is not DriverJournalService or driver_service.physically_stopped():
                raise DataflowError('FENCED', 'Checkpoint owner requires its original live driver service')
        from demiflow.execution.contracts.dataflow_codec import compute_participant_id
        participants = []
        for stage in physical.stages:
            for partition in stage.partitions:
                participants.append(compute_participant_id(stage.stage_id, partition))
        if not participants:
            raise DataflowError("INVALID_CONTRACT", "Physical plan has no cut participants")
        if len(participants) != len(set(participants)):
            raise DataflowError("INVALID_CONTRACT", "Duplicate cut participant identity")
        if len(participants) > MAX_STATES:
            raise DataflowError("BUDGET_EXCEEDED", "Cut participant count exceeds state budget")
        self._owner_key = (context.ref.run_id, action.action_id)
        self._action = action
        self._physical = physical
        self._store = store
        self._commit = CommitCoordinator(action)
        self._artifacts = StateArtifacts(context)
        self._participants = tuple(participants)
        self._route_epoch = max((e.route_epoch for e in physical.exchanges), default=0)
        self._lock = threading.RLock()
        self._eoi_lock = threading.Lock()
        self._sequence = 0
        self._pending: dict[str, _PendingCut] = {}
        self._last_acked_sequence = 0
        self._source_eoi: dict[str, bool] = {}
        self._operator_complete = set()
        self._closed = False
        self._fence = context.fence
        self.residency = None
        self._last_image = None
        self._last_image_origin = None
        self._recovered_residency_digest = None
        self._last_boundary_proof = None
        self._driver_service = driver_service
        self._closed_service = None
        self._previous_owner = None
        # Publish ownership only after initialization succeeds. A failed state
        # adapter must not leave a partially initialized coordinator discoverable.
        with _OWNERS_LOCK:
            existing = _OWNERS.get(self._owner_key)
            if existing is not None and not existing._closed:
                raise DataflowError("INVALID_CONTRACT",
                                    "Action already has a live checkpoint coordinator")
            if existing is not None:
                previous = existing if existing._pending else existing._previous_owner
                if previous is not None and previous._pending and previous._fence == self._fence:
                    if (previous._physical != physical
                            or previous._action.context is not context):
                        raise DataflowError('FENCED', 'Closed checkpoint ownership changed before reconciliation')
                    self._previous_owner = previous
            _OWNERS[self._owner_key] = self

    def should_checkpoint(self, *, progress_rows: int, pending_work_count: int,
                          elapsed_ms: int, policy: RuntimePolicy, pressure: bool = False) -> bool:
        """Decide whether unconfirmed work needs a periodic cut under its sealed policy.

        Progress and elapsed time are nonnegative integers. Pending work includes
        completed but unconfirmed work; pressure can protect a zero-output prefix.
        This decision neither starts a capture nor authorizes a final checkpoint.
        """
        if (any(type(value) is not int or value < 0
                for value in (progress_rows, pending_work_count, elapsed_ms))
                or type(pressure) is not bool
                or type(policy) is not RuntimePolicy or policy != self._physical.policy):
            raise DataflowError('INVALID_CONTRACT', 'Checkpoint trigger requires original policy and bounded progress')
        # Publication can hold this lock while waiting for Driver-pumped
        # control replies. A periodic query must never stop that same pump.
        if not self._lock.acquire(blocking=False):
            return False
        try:
            previous = getattr(self, '_previous_owner', None)
            if (getattr(self, '_closed', False) or self._pending or pending_work_count == 0
                    or previous is not None and previous._pending):
                return False
            return (pressure or progress_rows >= policy.checkpoint_rows
                    or elapsed_ms >= policy.checkpoint_interval_ms)
        finally:
            self._lock.release()

    # -- internal helpers -------------------------------------------------
    def _check_open(self) -> None:
        if self._closed:
            raise DataflowError("CANCELLED", "Checkpoint coordinator is closed")
        if self._action.context.fence != self._fence:
            raise DataflowError("FENCED", "Checkpoint coordinator fence is stale")

    def _merge_source_vector(self, contributions) -> tuple[SourceCursor, ...]:
        by_split: dict[str, SourceCursor] = {}
        for contribution in contributions:
            for cursor in contribution.sources:
                prior = by_split.get(cursor.split_id)
                if prior is not None and prior != cursor:
                    raise DataflowError("SOURCE_CHANGED",
                                        "Conflicting source cursors for one split in a cut")
                by_split[cursor.split_id] = cursor
        return tuple(by_split[k] for k in sorted(by_split))

    def _record_eoi(self, contributions) -> None:
        for contribution in contributions:
            for cursor in contribution.sources:
                if cursor.end_of_input:
                    self._source_eoi[cursor.split_id] = True

    def sources_exhausted(self) -> bool:
        # A zero-source (literal_empty) plan is trivially exhausted. Otherwise every
        # declared source split must have reported end_of_input.
        splits = {s.split_id for s in self._physical.splits}
        if not splits:
            return True
        return all(self._source_eoi.get(split, False) for split in splits)

    def is_latest_image(self, image):
        with self._lock:
            return image is not None and image is self._last_image

    def confirmed_source_window_usage(self, image):
        """Return original stopped grants covered by this exact verified ACK.

        Old-attempt coordinates remain old. The run share owner alone decides
        whether a matching current grant can be returned; this query does no
        accounting and never infers missing historical usage from cursors.
        """
        with self._lock:
            self._check_open()
            if image is None or image is not self._last_image:
                raise DataflowError('FENCED', 'Source usage requires the exact latest verified ACK image')
            if self._last_image_origin is None:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Source usage lacks its original ACK authority')
            return self._source_window_usage_rows(self._last_image_origin, image.cut, image.contributions)

    def recovery_members(self, image, *, bounds, deadline):
        """Return the bounded original resume/parked set of the exact last ACK.

        ``bounds`` cannot exceed the sealed plan; ``deadline`` is monotonic.
        Each immutable member contains work, participant_id, phase,
        origin_commit_id, origin_image_ref, assignment_epoch and contribution.
        Only the current ACK and its typed member roots are read. This grants no new work epoch
        or business IO permission and does not retire any previous root.
        """
        from .recovery_members import select
        with self._lock:
            self._check_open()
            return select(self, image, bounds=bounds, deadline=deadline)

    def whole_parked_inputs(self, image, work, *, bounds, deadline):
        """Return original typed parked channel refs for a whole work.

        The immutable mapping is channel_id to an ordered tuple of refs from
        this exact authenticated image or its original saved LocalBoundary.
        Bounds and the monotonic deadline cover projection and material reads.
        Finite inputs remain separately bound by 11; streaming work need not
        await a future finite seal. This query grants no delivery ACK.
        """
        from .parked_inputs import project
        with self._lock:
            self._check_open()
            return project(self, image, work, bounds=bounds, deadline=deadline)

    def project_restore_index(self, image, *, image_ref, restore_refs):
        """Authenticate the exact read-only physical startup index before writing it.

        03 supplies its original serialized image/work carriers. The returned 16
        document includes every typed material edge and has a proven encode/load
        bound; the original driver writer and 14 closure protect the saved index.
        This neither authorizes business-state reads nor creates a second ACK.
        """
        from collections.abc import Mapping
        from dataclasses import asdict
        from demiflow.execution.contracts.control_memory import owned_control_memory
        from demiflow.execution.contracts.dataflow_codec import decode_wire, wire_digest
        from demiflow.execution.contracts.record_codec import admit_workspace
        from demiflow.execution.contracts.restore_index import freeze_restore_index, restore_index_format_bound
        from demiflow.execution.storage.reading import read_sealed_chunks
        with self._lock:
            self._check_open()
            if (image is None or image is not self._last_image or not isinstance(restore_refs, Mapping)
                    or len(restore_refs) > self._physical.bounds.max_pending_events):
                raise DataflowError('FENCED', 'Restore index requires the exact latest verified resume mapping')
            bounds = self._physical.bounds
            deadline = min(time.monotonic() + bounds.timeout_ms / 1000,
                time.monotonic() + max(0, self._action.context.deadline - time.time()))
            authenticated = self.recovery_members(image, bounds=bounds, deadline=deadline)
            if set(restore_refs) != {member['work'].work_id for member in authenticated}:
                raise DataflowError('FENCED', 'Restore index differs from the latest verified full original resume/parked set')
            if any(member['phase']=='parked' and member['origin_image_ref'].media_type !=
                    'application/x-demiflow-recovery-member-origin-v1' for member in authenticated):
                raise DataflowError('INCOMPATIBLE_HISTORY',
                    'Historical ACK lacks a minimal member root for a new v3 startup index; confirmed results remain readable')
            pending_live = (self._pending_control_values(), authenticated)
            held = owned_control_memory((self._physical, image, pending_live, image_ref, restore_refs),
                                        maximum=bounds.max_resident_bytes, unique=True)
            def read(ref, media, retained):
                if time.monotonic() >= deadline:
                    raise DataflowError('DEADLINE_EXCEEDED', 'Physical restore index verification expired')
                self._action.context.check_stop()
                if type(ref) is not ArtifactRef or ref.media_type != media or ref.size_bytes > bounds.max_control_bytes:
                    raise DataflowError('FENCED', 'Restore index requires its original typed carrier')
                admit_workspace(2 * ref.size_bytes + 256, bounds, retained=retained)
                try:
                    raw = b''.join(read_sealed_chunks(self._store, ref, media_type=media, max_bytes=ref.size_bytes))
                except (FileNotFoundError, KeyError) as exc:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Original restore index carrier is missing') from exc
                if len(raw) != ref.size_bytes or hashlib.sha256(raw).hexdigest() != ref.digest:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Restore index carrier differs from its exact original bytes')
                return raw
            raw = read(image_ref, 'application/x-demiflow-recovery-image-v3', held)
            original = decode_wire(raw, type_name='RecoveryImage', bounds=bounds,
                                   resident_bytes=bounds.max_resident_bytes, retained=held)
            if original != image:
                raise DataflowError('FENCED', 'Physical restore image differs from its original authenticated ACK')
            del original, raw
            contributions = {member['work'].work_id: member for member in authenticated}
            members = []
            for key in sorted(restore_refs):
                member = contributions[key]
                work, value = member['work'], member['contribution']
                if value.completion_ref is not None:
                    raise DataflowError('FENCED', 'Physical index cannot turn completed work into resumable work')
                retained = owned_control_memory((self._physical, image, pending_live, image_ref, restore_refs, contributions, members),
                                                maximum=bounds.max_resident_bytes, unique=True)
                ref = restore_refs[key]
                if work.chunk is not None or image.schema == 'demiflow.dataflow_recovery_image.v6':
                    from demiflow.execution.contracts.chunk_restore import MEDIA, decode_chunk_restore
                    raw = read(ref, MEDIA, retained)
                    # The public decoder owns its entire nested DTO workspace.
                    from dataclasses import replace
                    available = bounds.max_resident_bytes - retained - len(raw)
                    if available <= 0:
                        raise DataflowError('BUDGET_EXCEEDED', 'Restore carrier has no remaining workspace')
                    restored, frontier = decode_chunk_restore(raw, work=work,
                        bounds=replace(bounds, max_resident_bytes=available))
                    if work.source_split_ids:
                        candidates = [item for item in image.chunk_frontiers.values()
                            if set(work.source_split_ids) <= {cursor.split_id for cursor in item.source_cursors}]
                        if len(candidates) != 1:
                            raise DataflowError('FENCED', 'Physical source restore changed its original ACKed frontier')
                        self._validate_restore_source_frontier(image, candidates[0], frontier,
                            retained=(pending_live, image_ref, restore_refs, contributions, members, raw, restored),
                            deadline=deadline)
                        del candidates
                    del frontier
                else:
                    raw = read(ref, 'application/x-demiflow-cut-contribution-v4', retained)
                    restored = decode_wire(raw, type_name='CutContribution', bounds=bounds,
                                           resident_bytes=bounds.max_resident_bytes, retained=retained)
                if restored != value:
                    raise DataflowError('FENCED', 'Physical index changed the original work restore carrier')
                del raw, restored
                # Public 16 copy admission covers projection, JSON text, bytes
                # and codec validation without borrowing a whole frame ceiling.
                workspace = owned_control_memory((work, work, work, work),
                    maximum=bounds.max_resident_bytes - retained)
                admit_workspace(workspace, bounds, retained=retained)
                from dataclasses import replace
                available = replace(bounds, max_resident_bytes=bounds.max_resident_bytes-retained)
                members.append(dict(participant_id=value.participant_id, work_id=key,
                    stage_id=work.stage_id, partition_id=work.partition_id,
                    work_digest=wire_digest(work, 'PartitionWork', available), restore_ref=asdict(ref),
                    phase=member['phase'], origin_commit_id=member['origin_commit_id'],
                    origin_image_ref=asdict(member['origin_image_ref']),
                    prior_assignment_epoch=member['assignment_epoch']))
            context = self._action.context
            document = dict(schema='demiflow.participant_restore_index.v3', run_id=context.ref.run_id,
                action_id=self._action.action_id, plan_id=self._physical.plan_id,
                plan_revision=self._physical.plan_revision, commit_id=image.commit_id,
                image_ref=asdict(image_ref), members=sorted(members, key=lambda m: (m['participant_id'], m['work_id'])))
            retained = owned_control_memory((self._physical, image, pending_live, image_ref, restore_refs, contributions, members, document),
                                            maximum=bounds.max_resident_bytes, unique=True)
            from dataclasses import replace
            if retained >= bounds.max_resident_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Restore index has no remaining original workspace')
            available = replace(bounds,max_resident_bytes=bounds.max_resident_bytes-retained)
            proof = restore_index_format_bound(document, bounds=available)
            admit_workspace(proof['load_peak_bytes'], bounds, retained=retained)
            return freeze_restore_index(document, bounds=available)

    def _validate_restore_source_frontier(self, image, original, current, *, retained, deadline=None):
        """Permit only original ACK positions whose native custody is settled.

        03 may reconcile physical collection after the immutable ACK. Its
        source carrier can drop those retained deliveries, but cannot change
        cursors, unfinished work, output consumption or any other ACK fact.
        """
        from dataclasses import fields
        from demiflow.execution.contracts.control_memory import owned_control_memory
        from demiflow.execution.contracts.dataflow_codec import compute_chunk_allocation_scope_id
        from demiflow.execution.contracts.record_codec import admit_workspace
        from .chunk_inheritance import read
        if current == original:
            return
        bounds, context = self._physical.bounds, self._action.context
        if (current is None or not original.released_position < current.released_position
                <= (original.next_split_ordinal, original.next_chunk_ordinal)
                or any(getattr(current, field.name) != getattr(original, field.name)
                    for field in fields(original) if field.name not in ('released_position', 'retained_deliveries'))):
            raise DataflowError('FENCED', 'Physical source restore changed an immutable ACK frontier fact')
        # The page API is fenced and returns at most two fixed-size scope IDs
        # for limit=1. Seek immediately before the exact public SHA256 identity;
        # never walk an unbounded action history to prove a bounded W prefix.
        deadline = min(time.monotonic() + bounds.timeout_ms / 1000 if deadline is None else deadline,
            time.monotonic() + max(0, context.deadline - time.time()))
        live = (self._physical, image, original, current, retained)
        positions, kept = {}, {}
        remaining = bounds.max_control_bytes
        for key, ref in original.retained_deliveries.items():
            if image.cut.handoff_completions.get(key) != ref:
                raise DataflowError('FENCED', 'Released source range lacks its original ACK handoff')
            if time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Physical restore settlement verification expired')
            value = read(self, key, ref, maximum=remaining, retained=(live, positions, kept))
            remaining -= ref.size_bytes
            chunk = value.chunk
            position = chunk.split_ordinal, chunk.chunk_ordinal
            if chunk.domain_id != original.domain_id or position < original.released_position:
                raise DataflowError('FENCED', 'Released source range changed its original domain or position')
            held = owned_control_memory((live, positions, kept, value),
                maximum=bounds.max_resident_bytes, unique=True)
            # Reserve a second table during dictionary growth plus one fixed
            # SHA256/ref or int63 coordinate entry before inserting it.
            growth = owned_control_memory((positions, kept), maximum=bounds.max_resident_bytes)
            admit_workspace(growth + 1024, bounds, retained=held)
            if position >= current.released_position:
                kept[key] = ref
            else:
                after = (chunk.split_ordinal + 1, 0) if chunk.last_in_split else (chunk.split_ordinal, chunk.chunk_ordinal + 1)
                if position in positions and positions[position] != after:
                    raise DataflowError('FENCED', 'Released source range has conflicting original split ends')
                positions[position] = after
            del value
        if kept != current.retained_deliveries:
            raise DataflowError('FENCED', 'Physical source restore dropped an unsettled retained delivery')
        position = original.released_position
        while position < current.released_position:
            after = positions.get(position)
            if after is None or not position < after <= current.released_position:
                raise DataflowError('FENCED', 'Physical source restore skips an unproved original source range')
            if time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Physical restore settlement verification expired')
            scope = compute_chunk_allocation_scope_id(context.ref.run_id, self._action.action_id,
                original.domain_id, *position)
            held = owned_control_memory((live, positions, kept, scope),
                maximum=bounds.max_resident_bytes, unique=True)
            admit_workspace(1024, bounds, retained=held)
            number = int(scope, 16)
            before = format(number - 1, '064x') if number else ''
            settled, _ = context.journal.settled_artifact_scopes(self._fence,
                self._action.action_id, after=before, limit=1)
            if time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Physical restore settlement verification expired')
            if settled != (scope,):
                raise DataflowError('FENCED', 'Physical source restore lacks the original settled custody fact')
            position = after

    def assert_recovered_parked_custody(self, image: RecoveryImage, prior: dict) -> None:
        """Require an unchanged old ACK and independently recovered row owners.

        ``image`` and ``prior`` must be the exact image and residency returned
        by this coordinator's completed recovery. This assertion authorizes
        only their material custody; it neither restores producer credit nor
        manufactures a consumer ACK or releases a parked body.
        """
        from demiflow.execution.checkpoint.residency import SCHEMAS
        with self._lock:
            self._check_open()
            context = self._action.context
            if (image is None or image is not self._last_image
                    or prior is not self.residency or type(prior) is not dict
                    or prior.get('schema') not in SCHEMAS):
                raise DataflowError('FENCED', 'Parked custody requires the exact recovered image and residency')
            origin = self._last_image_origin
            if (origin is None or origin[0] != context.ref.run_id
                    or not 1 <= origin[1] < context.attempt
                    or self._recovered_residency_digest is None):
                raise DataflowError('FENCED', 'Parked custody requires an authenticated prior-attempt ACK')
            if self._residency_digest(prior) != self._recovered_residency_digest:
                raise DataflowError('FENCED', 'Recovered parked residency changed after verification')
            # 01 opens this gate only after 08 has confirmed cleanup of every
            # previous row scope. The old ACK alone says nothing about exit.
            # Superseded producers in that ACK's lawful history also precede
            # this entry; no current assignment is used as their birth proof.
            context.assert_execution_control_ready()

    def _residency_digest(self, residency):
        return hashlib.sha256(document(residency, maximum=self._physical.bounds.max_state_bytes)).digest()

    def sealed_source_window_usage(self, cut_id):
        """Expose original stop-use facts without proving publication or refund.

        Each captured event can also be consumed immediately through the
        original observe_captured result. This aggregate waits for every fresh
        source member to have its own frozen fact, never for its ACK.
        """
        with self._lock:
            self._check_open()
            pending = self._pending.get(cut_id)
            if pending is None or pending.aborted:
                raise DataflowError('FENCED', 'Source usage requires its original pending cut')
            context = self._action.context
            return self._source_window_usage_rows((context.ref.run_id, context.attempt, self._fence),
                pending.request, (*pending.inherited, *pending.contributions.values()),
                events=pending.captured_events, completed=pending.completed_captures)

    def assert_source_window_recovery(self, image):
        """Check the selected original prefix before this action borrows a grant.

        01 separately proves the entire run's prior material disposition. This
        action check neither opens that gate nor converts old grants to credit.
        A run without an ACK has no prefix to restore; its old unconfirmed tail
        must still pass that independent run-wide check.
        """
        with self._lock:
            self._check_open()
            if image is not self._last_image:
                raise DataflowError('FENCED', 'Source recovery requires the exact latest verified ACK')
            if image is not None:
                self.confirmed_source_window_usage(image)

    def _material_source_window_usage(self, work, contribution, origin, *, retained=()):
        if contribution.completion_ref is not None:
            value = self._read_boundary_completion(contribution)
            if (value.run_id, value.attempt, value.fence) != origin:
                raise DataflowError('FENCED', 'Source completion differs from its original cut authority')
            if value.schema not in ('demiflow.work_completion.v3', 'demiflow.work_completion.v4', 'demiflow.work_completion.v5'):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Original completion has no source window usage proof')
            return value.source_window_usage
        from demiflow.execution.storage.reading import read_json_artifact
        from demiflow.execution.contracts.worker_frontier import worker_frontier_source_window_usage
        from demiflow.execution.contracts.control_memory import owned_control_memory
        ref = contribution.operator_states.get(identity(['worker-frontier', work.partition_id]))
        if ref is None or contribution.local_boundary_ref is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Source boundary lacks its original saved worker frontier')
        bounds = self._physical.bounds
        held = owned_control_memory((self._physical, self._last_image, work, contribution, retained,
            tuple((pending.request, pending.contributions, pending.inherited, pending.captured_events)
                  for pending in self._pending.values())), maximum=bounds.max_resident_bytes, unique=True)
        value = read_json_artifact(self._store, ref, max_bytes=bounds.max_state_bytes,
                                  bounds=bounds, retained=held)
        usage = worker_frontier_source_window_usage(value, bounds=self._physical.bounds)
        cursors = {cursor.split_id: cursor for cursor in contribution.sources}
        # Frontier.splits records finished splits, not every assigned source.
        # The original contribution carries membership and the actual cursor
        # for a still-running source whose grant was just stopped at this cut.
        if (set(cursors) != set(work.source_split_ids) or not set(value['splits']) <= cursors.keys()
                or any(not cursors[key].end_of_input for key in value['splits'])):
            raise DataflowError('FENCED', 'Source usage frontier differs from its original work splits')
        return usage

    def _source_window_usage_rows(self, origin, cut, contributions, *, events=None, completed=None):
        from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_captured
        from demiflow.execution.contracts.execution_shares import encode_source_window_usage
        import json
        if cut.work_specs is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Source usage has no original logical work membership')
        by_work = {value.work_id: value for value in contributions}
        bounds, result, size = self._physical.bounds, [], 2
        for work_id, work in cut.work_specs.items():
            if not work.source_split_ids:
                continue
            contribution = by_work.get(work_id)
            if contribution is not None and contribution.cut_id != cut.cut_id:
                continue  # This unchanged earlier ACK is not a fresh grant refund.
            if contribution is not None:
                self._validate_contribution_owner(cut, contribution)
                if contribution.completion_ref is not None:
                    from .chunk_completion import is_source_completion
                    original = self._read_boundary_completion(contribution)
                    if is_source_completion(original) and original.attempt < origin[1]:
                        # The source remains completed after cold recovery.
                        # Its saved W is current material, not a current grant.
                        continue
                usage = self._material_source_window_usage(work, contribution, origin,
                    retained=(cut, contributions, events, completed, by_work, result))
            elif events is not None and work_id in events:
                event = events[work_id]
                _, capture = self._capture_event(event)
                if (capture.request.work_specs[work_id] != work
                        or cut.work_assignments[work_id]
                        != (event.allocation_id, event.boot_id, event.assignment_epoch)):
                    raise DataflowError('FENCED', 'Source stop-use fact differs from its original cut work')
                facts = decode_checkpoint_captured(event, bounds=bounds)
                if 'source_window_usage' not in facts:
                    raise DataflowError('INCOMPATIBLE_HISTORY', 'Original capture has no source stop-use proof')
                usage = facts['source_window_usage']
            elif completed is not None and work_id in completed:
                _, value, request = completed[work_id]
                self._validate_completion_owner(request, value)
                if value.schema not in ('demiflow.work_completion.v3', 'demiflow.work_completion.v4', 'demiflow.work_completion.v5'):
                    raise DataflowError('INCOMPATIBLE_HISTORY', 'Original completion has no source stop-use proof')
                usage = value.source_window_usage
            else:
                raise DataflowError('CAPACITY_PENDING', 'Source member has no original frozen stop-use fact')
            allocation, boot, epoch = cut.work_assignments[work_id]
            owner = (*origin, self._action.action_id, allocation, boot, work_id, epoch)
            payload = encode_source_window_usage(usage, bounds=bounds)
            for value, encoded in zip(usage, payload):
                size += len(json.dumps([owner, encoded], ensure_ascii=True,
                                       separators=(',', ':')).encode('utf-8')) + 1
                if len(result) >= bounds.max_pending_events or size > bounds.max_control_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Source usage projection exceeds its original control bound')
                result.append((owner, value))
        return tuple(sorted(result, key=lambda item: (item[0], int(item[1].grant.grant_id))))

    def satisfied_splits(self):
        return tuple(sorted(self._operator_complete))

    def confirmed_chunk_handoffs(self, works, frontiers):
        with self._lock:
            self._check_open()
            from .chunk_inheritance import select
            return select(self, works, frontiers)

    def confirmed_chunk_sources(self, works, frontiers):
        with self._lock:
            self._check_open()
            from .chunk_sources import select
            values = select(self, works, frontiers)
            image = self._last_image
            return tuple((image.cut.work_specs[value.work_id],
                          image.cut.work_assignments[value.work_id], value) for value in values)

    def confirmed_chunk_completions(self, image):
        from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA
        from .chunk_inheritance import read, validate_roles
        with self._lock:
            self._check_open()
            if image is not self._last_image or image.schema != IMAGE_SCHEMA:
                raise DataflowError('FENCED', 'Chunk handoffs require the original coordinator ACK')
            remaining, result = self._physical.bounds.max_control_bytes, {}
            for key, ref in image.cut.handoff_completions.items():
                if key in image.completed_work:
                    continue  # Source EOF is not a compute handoff.
                result[key] = read(self, key, ref, maximum=remaining, retained=(image, result))
                remaining -= ref.size_bytes
            validate_roles(image.cut, result)
            return result

    def drained_plans(self, cut_id, *, terminal_prefix=None):
        """Select only complete actual windows within this registered cut."""
        from .chunk_projection import project_candidate
        from .drained import members, confirmed_work
        with self._lock:
            pending = self._pending[cut_id]
            if pending.request.schema != 'demiflow.dataflow_cut_request.v5':
                return ()
            self._require_capture_scope(pending)
            if set(pending.contributions) | {c.participant_id for c in pending.inherited} != set(pending.request.participants):
                raise DataflowError('FENCED', 'Drained preparation precedes the original complete capture')
            if pending.publication_store is None:
                pending.publication_store = self._store.for_checkpoint(pending.storage_key)
            if pending.chunk_projection is None:
                pending.chunk_projection = project_candidate(self, pending, store=pending.publication_store)
            projection, result = pending.chunk_projection, []
            from .memory_retirement import plans as memory_plans
            result.extend(memory_plans(self, pending))
            retired_keys = {(item['domain_id'], item['sink_id']) for item in result}
            terminal_key = None
            if terminal_prefix is not None:
                from .drained import qualify_terminal
                prefix, facts, starts, ends = qualify_terminal(self, projection.request,
                    projection.completions, terminal_prefix)
                terminal_key = prefix['domain_id'], prefix['sink_id']
                result = [item for item in result if (item['domain_id'], item['sink_id']) != terminal_key]
                result.append(dict(domain_id=terminal_key[0], sink_id=terminal_key[1],
                    start_cursors=starts, end_cursors=ends, completion='terminal_satisfied', cut_id=cut_id,
                    confirmed_work={key: ArtifactRef(**value) for key, value in prefix['confirmed_work'].items()},
                    terminal_prefix=prefix))
            for domain, frontier in projection.request.chunk_frontiers.items():
                if (frontier.ready_work or frontier.completed or frontier.building_chunks
                        or not frontier.retained_deliveries):
                    continue
                if any(work.chunk is not None and work.chunk.domain_id == domain and key not in projection.completions
                       for key, work in projection.request.work_specs.items()):
                    continue
                sinks = {sink for key in frontier.retained_deliveries
                         for sink in projection.completions[key].sinks}
                for sink in sorted(sinks):
                    if (domain, sink) == terminal_key or (domain, sink) in retired_keys:
                        continue
                    facts, starts, ends = members(self, projection.request, projection.completions, domain, sink)
                    result.append(dict(domain_id=domain, sink_id=sink, start_cursors=starts, end_cursors=ends,
                        completion='source_exhausted' if frontier.finished else 'prefix', cut_id=cut_id,
                        confirmed_work=confirmed_work(self, {work.work_id for work, _ in facts}, sink)))
            return tuple(result)

    def confirmed_terminal_work(self, image, sink_id):
        """Return only this exact ACK's unconsumed current terminal window.

        Compressed history and already consumed retained members do not create
        fresh terminal work. 12 still proves each actual cumulative range.
        """
        from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA
        with self._lock:
            self._check_open()
            if image is not self._last_image or sink_id not in image.confirmed_sinks:
                raise DataflowError('FENCED', 'Terminal window requires the original coordinator ACK')
            if image.schema != IMAGE_SCHEMA:
                return ()
            graph = self._boundary_graph()
            occurrences = {node.occurrence_id for node in graph.nodes if node.kind == 'terminal'
                and node.kernel.configuration.get('sink_id', node.kernel.kind) == sink_id}
            stages = {stage.stage_id for stage in self._physical.stages if occurrences.intersection(stage.occurrences)}
            retained = {key for frontier in image.chunk_frontiers.values() for key in frontier.retained_deliveries}
            works = self._publication_work(image.cut, image.contributions)
            completions = self.confirmed_chunk_completions(image)
            from .chunk_inheritance import identity_work
            for frontier in image.chunk_frontiers.values():
                for key in frontier.completed:
                    works.setdefault(key, identity_work(completions[key]))
            works = self._sort_publication_work(works)
            contributions = {value.work_id: value for value in image.contributions}
            result = []
            for key, work in works.items():
                if work.stage_id not in stages or key in retained:
                    continue
                value = contributions.get(key)
                completion = completions.get(key)
                sinks = value.sinks if value is not None else completion.sinks
                if work.chunk is None or set(sinks) != {sink_id}:
                    raise DataflowError('FENCED', 'Terminal window omits its original empty or nonempty contribution')
                if completion is not None and key not in image.chunk_frontiers[work.chunk.domain_id].completed:
                    raise DataflowError('FENCED', 'Terminal completion lacks its original current-window role')
                result.append((work, sinks[sink_id], completion))
            return tuple(result)

    def confirmed_prefix(self, image, work_id):
        """Project one work only from this coordinator's actual current ACK.

        The process-local proof is installed after publication, or rebuilt by
        recovery from the original ACK and its current material closure.
        """
        with self._lock:
            self._check_open()
            proof = self._last_boundary_proof
            if (image is not self._last_image or proof is None
                    or (proof.cut_id, proof.action_id, proof.sequence)
                    != (image.cut.cut_id, self._action.action_id, image.cut.sequence)
                    or work_id not in proof.next_prefixes):
                raise DataflowError('FENCED', 'Checkpoint prefix has no original confirmed boundary')
            return proof.next_prefixes[work_id]

    def confirmed_open_blocks(self, image):
        """Read the original ACK's unconsumed whole-block custody certificate."""
        with self._lock:
            self._check_open()
            proof = self._last_boundary_proof
            if (image is not self._last_image or proof is None
                    or (proof.cut_id, proof.action_id, proof.sequence)
                    != (image.cut.cut_id, self._action.action_id, image.cut.sequence)):
                raise DataflowError('FENCED', 'Open blocks lack their original confirmed boundary')
            return proof.open_blocks

    def _durable_metadata(self, cut, inputs):
        from .residency import durable_metadata, WORK_SCHEMA
        required = {'schema', 'epoch', 'active_work_assignments', 'completed_work_ids', 'chunk_frontiers',
                    'phase_done', 'finite_seals', 'satisfied_splits', 'deliveries', 'edge_eoi', 'satisfied_inputs'}
        if type(inputs) is not dict or set(inputs) != required or inputs['schema'] != WORK_SCHEMA:
            raise DataflowError('INVALID_CONTRACT', 'Durable residency requires explicit original work facts')
        return durable_metadata(self._physical, cut=cut, confirmed_image=self._last_image,
                                bounds=self._physical.bounds, **inputs)

    def update_residency(self, cut: CutRequest, residency=None, *, residency_inputs=None) -> None:
        import copy
        with self._lock:
            self._check_open()
            pending = self._pending.get(cut.cut_id)
            if (pending is None or cut is not pending.request and cut is not pending.initial_request or pending.aborted
                    or pending.residency is None):
                raise DataflowError("FENCED", "residency update does not own an active parked cut")
            if residency_inputs is not None:
                if residency is not None:
                    raise DataflowError('INVALID_CONTRACT', 'Residency update has two membership sources')
                if (not pending.request.chunk_frontiers
                        and set(pending.request.participants) <= pending.contributions.keys()):
                    from .residency import captured_residency_inputs
                    residency_inputs = captured_residency_inputs(residency_inputs,
                        (*pending.inherited, *pending.contributions.values()),
                        physical=self._physical, store=self._store, prior=self.residency)
                residency = self._durable_metadata(pending.request, residency_inputs)
            if pending.residency.get('schema') == 'demiflow.durable_residency.v3':
                from .residency import validate_work_residency
                if type(residency) is not dict or residency.get('schema') != pending.residency['schema']:
                    raise DataflowError('FENCED', 'Work residency cannot revert to historical membership')
                validate_work_residency(self._physical, pending.request, residency, confirmed_image=self._last_image)
            document(residency, self._physical.bounds.max_state_bytes)
            pending.residency = copy.deepcopy(residency)

    def abort_pending(self, cut: CutRequest, *, reason: str) -> None:
        with self._lock:
            pending = self._pending.get(cut.cut_id)
            if pending is not None and (pending.request is cut or pending.initial_request is cut):
                self.abort(cut.cut_id, reason=reason)

    def observe_source_eoi(self, cursors):
        """Driver has authenticated the worker and exact split ownership first."""
        declared = {s.split_id for s in self._physical.splits}
        with self._eoi_lock:
            self._check_open()
            for cursor in cursors:
                if cursor.split_id not in declared:
                    raise DataflowError("FENCED", "EOI names an undeclared source split")
                if cursor.end_of_input:
                    self._source_eoi[cursor.split_id] = True

    def observe_input_satisfied(self, split_ids):
        """Driver proved every outgoing path was closed by a sealed limit."""
        declared = {s.split_id for s in self._physical.splits}
        with self._eoi_lock:
            self._check_open()
            satisfied = set()
            for split_id in split_ids:
                if type(split_id) is not str or split_id not in declared:
                    raise DataflowError("FENCED", "input completion names undeclared splits")
                satisfied.add(split_id)
            self._operator_complete |= satisfied

    def inputs_complete(self):
        closed = getattr(self, "_operator_complete", set())
        return all(self._source_eoi.get(s.split_id, False) or s.split_id in closed
                   for s in self._physical.splits)

    # -- D002 -------------------------------------------------------------
    def begin(self, *, final: bool, work_specs, work_assignments, completed_work,
              chunk_frontiers, handoff_completions, participants=None, residency=None, logical_units=None,
              checkpoint_storage_bytes=None, inherited_sources=(), residency_inputs=None,
              memory_retirements=()) -> CutRequest:
        """Freeze a candidate's actual work membership and original owner triples.

        Current callers supply every work map, including empty whole-work maps.
        Confirmed work comes only from the immediate prior ACK and keeps its
        original contribution. An empty active set can only publish a final
        cut whose entire work set was already confirmed.
        Historical participant-only cuts remain readable through the historical
        decoders; they do not authorize a new execution candidate.
        Memory retirements are original 03/12 local custody facts for W already
        released before ACK. Their source member still captures (or inherits an
        authenticated source boundary); retired compute work never recaptures.
        The candidate must durably cover these ranges before it can commit.
        """
        with self._lock:
            self._check_open()
            if type(final) is not bool:
                raise DataflowError("INVALID_CONTRACT", "final must be a bool")
            if final and not self.inputs_complete():
                raise DataflowError("INVALID_CONTRACT",
                                    "final cut requires end-of-input evidence for every source")
            if self._pending or (self._previous_owner is not None and self._previous_owner._pending):
                raise DataflowError('CAPACITY_PENDING', 'A checkpoint candidate is still owned')
            from collections.abc import Mapping
            if any(not isinstance(value, Mapping) for value in
                   (work_specs, work_assignments, completed_work, chunk_frontiers, handoff_completions)):
                raise DataflowError('INVALID_CONTRACT', 'Cut requires all explicit logical work maps')
            if type(memory_retirements) not in (tuple, list):
                raise DataflowError('INVALID_CONTRACT', 'Memory retirements require a bounded original fact sequence')
            from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA, participant
            chunk_cut = bool(self._physical.chunk_policies)
            selected = ((tuple(participant(work) for work in work_specs.values()) if chunk_cut else self._participants)
                        if participants is None else tuple(participants))
            if len(set(selected)) != len(selected) or not chunk_cut and not set(selected) <= set(self._participants):
                raise DataflowError("INVALID_CONTRACT", "invalid active cut participant set")
            sequence = self._sequence + 1
            cut_id = _whole_cut_id(self._action.context.ref.run_id,
                self._action.action_id, self._action.context.attempt, self._fence,
                self._physical.plan_revision, self._route_epoch, sequence)
            if not set(completed_work) <= set(work_specs):
                raise DataflowError('INVALID_CONTRACT', 'Completed work is outside the candidate membership')
            if inherited_sources:
                handoff_completions = dict(handoff_completions)
                for value in inherited_sources:
                    if value.completion_ref is None:
                        continue
                    if (value.work_id in handoff_completions
                            and handoff_completions[value.work_id] != value.completion_ref):
                        raise DataflowError('FENCED', 'Inherited source changed its original completion')
                    handoff_completions[value.work_id] = value.completion_ref
            work_fields = dict(schema=CUT_SCHEMA if chunk_cut else 'demiflow.dataflow_cut_request.v4',
                work_specs=work_specs, work_assignments=work_assignments,
                chunk_frontiers=chunk_frontiers, handoff_completions=handoff_completions)
            request = CutRequest(cut_id=cut_id, sequence=sequence,
                                 plan_revision=self._physical.plan_revision,
                                 route_epoch=self._route_epoch,
                                 participants=selected, final=final, **work_fields)
            self._validate_work_membership(request)
            if residency_inputs is not None:
                if residency is not None:
                    raise DataflowError('INVALID_CONTRACT', 'Residency has two competing membership sources')
                residency = self._durable_metadata(request, residency_inputs)
            pending = _PendingCut(request)
            if memory_retirements:
                from .memory_retirement import register
                pending.memory_retirements = register(self, request, memory_retirements)
            if inherited_sources:
                if not chunk_cut:
                    raise DataflowError('FENCED', 'Inherited chunk sources require their explicit cut')
                pending.inherited = tuple(inherited_sources)
                from .chunk_sources import validate
                validate(self, pending)
            if not chunk_cut:
                pending.inherited = self._inherit_whole_participants(request, residency)
            if residency is not None:
                document(residency, self._physical.bounds.max_state_bytes)
                import copy
                pending.residency = copy.deepcopy(residency)
            self._pending[cut_id] = pending
            self._sequence = sequence
            try:
                self._register_storage(pending, logical_units, checkpoint_storage_bytes)
                for work_id, ref in (completed_work or {}).items():
                    value = self._read_completion(request, ref)
                    if value.work_id != work_id:
                        raise DataflowError('FENCED', 'Completed map key differs from its original evidence')
                    from .chunk_completion import is_source_completion
                    if is_source_completion(value):
                        # EOF does not save the source's outstanding W bodies.
                        # Its original registered driver saver must do that.
                        continue
                    self.contribute_completion(cut_id, ref)
            except BaseException as error:
                # No local request escaped this failed begin. Close the original
                # candidate, keeping any unconfirmed cleanup for reconciliation.
                # Continuing here could skip the native commit sequence or reuse
                # an already closed storage purpose in this same attempt.
                try:
                    self.close()
                except BaseException as cleanup:
                    error.add_note('Failed checkpoint initialization cleanup: ' + str(cleanup))
                raise
            return request

    def _register_storage(self, pending, logical_units, reserved_bytes):
        from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
        from demiflow.execution.contracts.local_boundary import checkpoint_logical_unit_id, checkpoint_storage_key
        coordinates = {(stage.stage_id, partition) for stage in self._physical.stages for partition in stage.partitions}
        inherited_units = self._final_inherited_units(pending)
        current_units = {(work.stage_id, work.partition_id) for work in pending.request.work_specs.values()}
        selected = (tuple((stage, partition) for stage, partition in sorted(coordinates)
                    if (stage, partition) in current_units
                    or (stage, partition) in inherited_units)
                    if logical_units is None else tuple(logical_units))
        if (not selected or any(type(unit) is not tuple or len(unit) != 2 or unit not in coordinates for unit in selected)
                or len(selected) != len(set(selected))):
            raise DataflowError('FENCED', 'Checkpoint logical scope differs from the sealed stage partitions')
        units = [dict(unit_id=checkpoint_logical_unit_id(plan_revision=self._physical.plan_revision,
                    stage_id=stage, partition_id=partition), stage_id=stage, partition_id=partition)
                 for stage, partition in selected]
        context = self._action.context
        # Every capture needs its original candidate/work authorization. None
        # keeps ordinary writes on the existing run budget; it is not zero P.
        root = dict(schema=('demiflow.checkpoint_storage.v2' if reserved_bytes is None
                            else 'demiflow.checkpoint_storage.v1'), run_id=context.ref.run_id,
            action_id=self._action.action_id, attempt=context.attempt, fence=self._fence,
            cut_id=pending.request.cut_id, plan_id=self._physical.plan_id,
            plan_revision=self._physical.plan_revision, physical_digest=compute_physical_digest(self._physical),
            reserved_bytes=reserved_bytes, logical_units=sorted(units, key=lambda unit: unit['unit_id']))
        key = checkpoint_storage_key(root['action_id'], root['cut_id'])
        pending.storage_key = key
        try:
            registered = context.journal.register_checkpoint_storage(self._fence, binding=root,
                                                                      bounds=self._physical.bounds)
        except BaseException as error:
            # The call may have committed before losing its response. Only the
            # original journal's absence proves there is no storage owner to close.
            try:
                if context.journal.source_binding(key) is None:
                    pending.storage_key = None
            except BaseException as inspection:
                error.add_note('Checkpoint registration observation remains unknown: ' + str(inspection))
            raise
        if registered != key:
            raise DataflowError('FENCED', 'Checkpoint storage registration returned another owner')
        pending.logical_units = {unit['unit_id']: unit for unit in units}

    def _final_inherited_units(self, pending):
        """An empty final publication owns only the preceding ACK's closed units."""
        from demiflow.execution.contracts.dataflow_codec import compute_participant_id
        request = pending.initial_request
        if request.schema != 'demiflow.dataflow_cut_request.v4' or not request.final or request.participants:
            return frozenset()
        prior = self._last_image
        if (prior is None or not pending.inherited or any(value not in prior.contributions
                or prior.completed_work.get(value.work_id) != value.completion_ref
                or value.completion_ref is None for value in pending.inherited)):
            raise DataflowError('FENCED', 'Empty final publication lacks original ACKed completion scope')
        participants = {value.participant_id for value in pending.inherited}
        return frozenset((stage.stage_id, partition) for stage in self._physical.stages
                         for partition in stage.partitions
                         if compute_participant_id(stage.stage_id, partition) in participants)

    def _initial_chunk_delivery(self, pending, domain, observed, works, completed):
        """Prove a first range still owned upstream of the ordered terminal.

        Its original active work is authenticated by register_capture below.
        In a linear chunk domain a terminal cannot consume that same first
        range before its upstream work completes. Empty maps alone do not
        establish this fact, nor can a later/previously ACKed range use it.
        """
        if self._last_image is not None or pending.initial_request.final:
            return False
        policy = self._physical.chunk_policies[domain]
        initial = pending.initial_request.chunk_frontiers.get(domain)
        def zero(value):
            return (value is not None and value.next_split_ordinal == value.next_chunk_ordinal == 0
                and value.head_output_rows == 0 and value.released_position == (0, 0)
                and not value.finished and not value.completed and not value.retained_deliveries)
        if not policy.ordered or not zero(initial) or not zero(observed):
            return False
        stages = {stage.stage_id: stage for stage in self._physical.stages}
        for key, work in works.items():
            if (key not in completed and work == pending.initial_request.work_specs.get(key)
                    and work.chunk is None and policy.source_split_ids[0] in work.source_split_ids):
                first = policy.source_split_ids[0]
                cursors = [next((cursor for cursor in frontier.source_cursors if cursor.split_id == first), None)
                           for frontier in (initial, observed)]
                if all(cursor is not None and cursor.next_sequence == 0 and not cursor.end_of_input
                       for cursor in cursors):
                    return True  # The original source has dispatched no first range.
                if any(ready in initial.ready_work and ready.chunk is not None
                       and (ready.chunk.split_ordinal, ready.chunk.chunk_ordinal) == (0, 0)
                       for ready in observed.ready_work):
                    return True  # Its original first range is still undispatched.
            if (work == pending.initial_request.work_specs.get(key)
                    and work.chunk is not None and work.chunk.domain_id == domain
                    and (work.chunk.split_ordinal, work.chunk.chunk_ordinal) == (0, 0)
                    and policy.occurrences[-1] not in stages[work.stage_id].occurrences):
                if key not in completed:
                    return True
                from demiflow.execution.contracts.dataflow import WorkCompletion
                value = completed[key]
                if type(value) is WorkCompletion and value.chunk == work.chunk:
                    roots = tuple(output['root_ref'] for output in value.channels.values())
                    # The first upstream work may have finished while its
                    # successor is still genuinely ready (not dispatched).
                    # Require its exact original handoff, not an empty map.
                    if any(ready in initial.ready_work and ready.chunk == work.chunk
                           and ready.input_refs == roots and roots
                           for ready in observed.ready_work):
                        return True
        return False

    def _unchanged_ack_delivery(self, pending, domain, observed):
        """Outside a proved initial range, retain the exact previous ACK boundary.

        This does not infer an empty terminal, advance consumption or manufacture
        a current completion. Changed delivery must still be captured by its
        actual terminal owner before any upstream unit is admitted.
        """
        from dataclasses import replace
        from .chunk_inheritance import read
        previous = self._last_image
        original = (previous.chunk_frontiers.get(domain) if previous is not None
                    and previous.schema == 'demiflow.dataflow_recovery_image.v6' else None)
        fields = ('next_split_ordinal', 'next_chunk_ordinal', 'head_output_rows',
                  'released_position', 'finished')
        if (original is None or any(getattr(observed, name) != getattr(original, name) for name in fields)
                or any(set(getattr(observed, name)) != set(getattr(original, name))
                       for name in ('completed', 'retained_deliveries'))):
            raise DataflowError('CAPACITY_PENDING', 'Chunk capture awaits its original terminal delivery boundary')
        remaining, evidence, value = self._physical.bounds.max_control_bytes, {}, None
        for name in ('completed', 'retained_deliveries'):
            for key, ref in getattr(original, name).items():
                if previous.cut.handoff_completions.get(key) != ref:
                    raise DataflowError('FENCED', 'Inherited delivery lost its original ACK handoff')
                actual = getattr(observed, name)[key]
                if actual != ref:
                    value = read(self, key, ref, maximum=remaining,
                                 retained=(pending.request, observed, evidence, value))
                    remaining -= ref.size_bytes
                    if actual != value:
                        raise DataflowError('FENCED', 'Inherited delivery differs from its original ACK completion')
                evidence[key] = ref
        return replace(observed, completed=original.completed,
                       retained_deliveries=original.retained_deliveries), evidence

    def _chunk_capture_request(self, pending, *, logical_unit, works, owners,
                               completed, frontiers, handoffs):
        """Freeze this unit, carrying only previously fixed downstream context.

        Domain delivery belongs to the first terminal admission. Source fields
        belong to their actual source unit; the saved source boundary supplies
        the final building/ready ranges. The begin observation is not authority
        over work that naturally changes before this unit can be captured.
        """
        from collections.abc import Mapping
        from dataclasses import replace
        from demiflow.execution.contracts.chunk_checkpoint import participant
        from demiflow.execution.contracts.dataflow import ChunkFrontier
        if not isinstance(frontiers, Mapping) or not isinstance(handoffs, Mapping):
            raise DataflowError('INVALID_CONTRACT', 'Chunk capture requires its actual frontier and handoff maps')
        stage = next(stage for stage in self._physical.stages if stage.stage_id == logical_unit[0])
        domains = {key: policy for key, policy in self._physical.chunk_policies.items()
                   if set(stage.occurrences) <= set(policy.occurrences)}
        if (len(domains) != 1 or set(frontiers) != set(domains)
                or any(type(value) is not ChunkFrontier or value.domain_id != key
                       for key, value in frontiers.items())
                or len(set(works) - set(completed)) > 1):
            raise DataflowError('FENCED', 'Chunk capture differs from its original domain or active unit')
        for key, value in completed.items():
            if handoffs.get(key) != value:
                raise DataflowError('FENCED', 'Completed capture differs from its actual handoff evidence')
        inherited = {value.work_id for value in pending.inherited}
        if inherited & set(works):
            raise DataflowError('FENCED', 'Inherited source cannot acquire new capture authority')
        specs = {key: pending.initial_request.work_specs[key] for key in inherited}
        assignments = {key: pending.initial_request.work_assignments[key] for key in inherited}
        registrations = [value for value in pending.captures.values() if value.role == 'business']
        for capture in registrations:
            for key in capture.work_ids:
                specs[key] = capture.request.work_specs[key]
                assignments[key] = capture.request.work_assignments[key]
        if set(works) & set(specs):
            raise DataflowError('FENCED', 'Chunk capture repeats an already fixed original work')
        specs.update(works)
        assignments.update(owners)
        selected = dict(pending.request.chunk_frontiers) if registrations else {}
        evidence = dict(pending.request.handoff_completions) if registrations else {}
        for value in pending.inherited:
            if value.completion_ref is not None:
                evidence[value.work_id] = value.completion_ref
        own_splits = {key for work in works.values() for key in work.source_split_ids}
        for key, policy in domains.items():
            observed = frontiers[key]
            provided = dict(handoffs)
            fixed = key in selected
            if not fixed:
                if policy.occurrences[-1] not in stage.occurrences:
                    if not self._initial_chunk_delivery(pending, key, observed, works, completed):
                        observed, confirmed = self._unchanged_ack_delivery(pending, key, observed)
                        provided.update(confirmed)
                # Reading a terminal's observation does not capture its source.
                inherited_splits = {split for work_id in inherited
                                    for split in specs[work_id].source_split_ids}
                prior = pending.initial_request.chunk_frontiers.get(key)
                cursors = (() if prior is None else tuple(value for value in prior.source_cursors
                    if value.split_id in inherited_splits))
                selected[key] = replace(observed, source_cursors=cursors, ready_work=(), building_chunks=())
            current = selected[key]
            if own_splits:
                if not own_splits <= set(policy.source_split_ids):
                    raise DataflowError('FENCED', 'Source capture left its original domain splits')
                cursors = {value.split_id: value for value in current.source_cursors}
                if own_splits & set(cursors):
                    raise DataflowError('FENCED', 'Source capture repeats another unit\'s fixed split')
                cursors.update((value.split_id, value) for value in observed.source_cursors
                               if value.split_id in own_splits)
                current = replace(current, source_cursors=tuple(cursors[split]
                    for split in policy.source_split_ids if split in cursors),
                    ready_work=(*current.ready_work, *(value for value in observed.ready_work
                        if value.chunk.start_cursor.split_id in own_splits)))
            selected[key] = current
            # Ready ranges accepted by 03 remain source material demand even
            # before their consumer is dispatched. Only this source's actual
            # saved roots can make them reliable in chunk_projection.
            needed = set(specs) | set(current.completed) | set(current.retained_deliveries)
            previous = self._last_image
            if previous is not None:
                needed.update(previous.cut.handoff_completions)
            for work_id, value in provided.items():
                if work_id not in needed:
                    continue
                if work_id in evidence and evidence[work_id] != value:
                    raise DataflowError('FENCED', 'Later capture changed an already fixed handoff')
                evidence[work_id] = value
            for values in (current.completed, current.retained_deliveries):
                if any(evidence.get(work_id) != value for work_id, value in values.items()):
                    raise DataflowError('FENCED', 'Delivery boundary lacks its exact original handoff')
        return replace(pending.initial_request,
            participants=tuple(participant(specs[key]) for key in sorted(specs)),
            work_specs=specs, work_assignments=assignments,
            chunk_frontiers=selected, handoff_completions=evidence)

    def register_capture(self, cut_id, *, logical_unit, works, assignments, completed,
                         material_only=False, gap_binding=None, chunk_frontiers=None,
                         handoff_completions=None):
        """Fix one actual work set before sending its immutable local capture request.

        Logical units are original (stage_id, partition_id) pairs. Work specs and
        original owner triples come from 03; completed members use authenticated
        WorkCompletion values or their existing durable references. No idle worker
        or later assignment is inferred from the candidate's logical scope.
        """
        from dataclasses import asdict, replace
        import json
        from demiflow.execution.contracts.dataflow import WorkCompletion
        from demiflow.execution.contracts.dataflow_codec import compute_participant_id, encode_wire, wire_digest
        from demiflow.execution.contracts.local_boundary import (
            checkpoint_capture_key, checkpoint_logical_unit_id)
        with self._lock:
            self._check_open()
            pending = self._pending.get(cut_id)
            if pending is None or pending.aborted or pending.storage_key is None:
                raise DataflowError('FENCED', 'Capture has no original registered candidate')
            if pending.chunk_projection is not None or pending.preparation_uncertain:
                raise DataflowError('FENCED', 'Capture cannot change an already projected candidate')
            if self._final_inherited_units(pending):
                raise DataflowError('FENCED', 'Already confirmed final scope cannot acquire a new capture')
            if type(logical_unit) is not tuple or len(logical_unit) != 2:
                raise DataflowError('INVALID_CONTRACT', 'Capture requires its original stage and partition')
            stage, partition = logical_unit
            coordinates = dict(plan_revision=self._physical.plan_revision, stage_id=stage, partition_id=partition)
            unit_id = checkpoint_logical_unit_id(**coordinates)
            if unit_id not in pending.logical_units:
                raise DataflowError('FENCED', 'Capture lies outside the fixed logical cut scope')
            if (type(material_only) is not bool or not works or set(works) - set(completed) != set(assignments)
                    or not set(completed) <= set(works)
                    or any((work.stage_id, work.partition_id) != logical_unit for work in works.values())):
                raise DataflowError('INVALID_CONTRACT', 'Capture assignments must contain exactly the active original works')
            if material_only:
                if completed or chunk_frontiers is not None or handoff_completions is not None:
                    raise DataflowError('INVALID_CONTRACT', 'Material-only capture cannot acquire business completion or frontier authority')
                return self._register_material_capture(pending, logical_unit, works, assignments, gap_binding)
            # Completed work has no current assignment. Its immutable original
            # evidence supplies the owner; a reused physical worker cannot do so.
            owners, completions = dict(assignments), {}
            for work_id, evidence in completed.items():
                value = self._decode_completion_ref(evidence) if type(evidence) is ArtifactRef else evidence
                if type(value) is not WorkCompletion or value.work_id != work_id:
                    raise DataflowError('FENCED', 'Completed capture lacks its original work identity')
                completions[work_id] = value
                owners[work_id] = (value.allocation_id, value.boot_id, value.assignment_epoch)
            from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA
            global_context = pending.initial_request.schema == CUT_SCHEMA
            if not global_context and (chunk_frontiers is not None or handoff_completions is not None):
                raise DataflowError('INVALID_CONTRACT', 'Only chunk business capture carries frontier context')
            capture_key = checkpoint_capture_key(pending.storage_key, **coordinates)
            if global_context:
                from demiflow.execution.contracts.chunk_checkpoint import participant
                observed = replace(pending.initial_request,
                    participants=tuple(participant(works[key]) for key in sorted(works)),
                    work_specs=works, work_assignments=owners,
                    chunk_frontiers=chunk_frontiers, handoff_completions=handoff_completions)
                observed_digest = wire_digest(observed, 'CutRequest', self._physical.bounds)
                planned = pending.capture_plans.get(capture_key)
                if planned is not None:
                    if planned[0] != observed_digest:
                        raise DataflowError('FENCED', 'Capture retry changed its original admission facts')
                    request = planned[1]
                else:
                    if set(pending.capture_plans) - set(pending.captures):
                        raise DataflowError('CAPACITY_PENDING', 'Previous native capture registration remains unconfirmed')
                    request = self._chunk_capture_request(pending, logical_unit=logical_unit,
                        works=works, owners=owners, completed=completed,
                        frontiers=chunk_frontiers, handoffs=handoff_completions)
            else:
                request = CutRequest(cut_id=cut_id, sequence=pending.request.sequence,
                    plan_revision=self._physical.plan_revision, route_epoch=self._route_epoch,
                    participants=(compute_participant_id(stage, partition),), final=pending.initial_request.final,
                    schema='demiflow.dataflow_cut_request.v4', work_specs=works, work_assignments=owners,
                    chunk_frontiers={}, handoff_completions={})
            self._validate_work_membership(request)
            active, finished = [], []
            context, bounds = self._action.context, self._physical.bounds
            for work_id, work in sorted(works.items()):
                allocation, boot, epoch = request.work_assignments[work_id]
                if work_id in completed:
                    evidence, value = completed[work_id], completions[work_id]
                    self._validate_completion_owner(request, value)
                    if type(evidence) is ArtifactRef:
                        proof = {'kind': 'artifact', 'ref': asdict(evidence)}
                    else:
                        proof = {'kind': 'inline', 'digest': wire_digest(value, 'WorkCompletion', bounds),
                                 'value': json.loads(encode_wire(value, type_name='WorkCompletion', bounds=bounds))}
                    finished.append(dict(work_id=work_id, completion=proof))
                else:
                    scope = None
                    if work.chunk is not None and self._physical.chunk_policies[work.chunk.domain_id].handoff_mode == 'durable_incremental':
                        from demiflow.execution.contracts.dataflow_codec import compute_chunk_allocation_scope_id
                        scope = compute_chunk_allocation_scope_id(context.ref.run_id, self._action.action_id,
                            work.chunk.domain_id, work.chunk.split_ordinal, work.chunk.chunk_ordinal)
                    active.append(dict(work_id=work_id, work_digest=wire_digest(work, 'PartitionWork', bounds),
                        allocation_id=allocation, boot_id=boot, assignment_epoch=epoch, allocation_scope_id=scope))
            if gap_binding is not None:
                raise DataflowError('INVALID_CONTRACT', 'Business capture cannot acquire material-only gap authority')
            capture_id = checkpoint_capture_key(pending.storage_key, **coordinates)
            digest = wire_digest(request, 'CutRequest', bounds)
            binding = dict(schema='demiflow.checkpoint_capture.v1', cut_key=pending.storage_key,
                cut_id=cut_id, unit_id=unit_id, plan_revision=self._physical.plan_revision,
                role='business', request_digest=digest,
                works=active, completed=finished, gap=gap_binding)
            if global_context:
                # Preserve the exact request if native persistence succeeds but
                # its reply is lost. This cache grants no capture authority.
                from demiflow.execution.contracts.control_memory import owned_control_memory
                owned_control_memory((pending.initial_request, pending.request,
                    pending.capture_plans, tuple(value.request for value in pending.captures.values()),
                    observed, request, binding), maximum=bounds.max_resident_bytes, unique=True)
                pending.capture_plans.setdefault(capture_id, (observed_digest, request))
            # Persist under the original fence before returning anything sendable.
            context.journal.register_checkpoint_capture(self._fence, cut_key=pending.storage_key,
                capture_key=capture_id, binding=binding, bounds=bounds)
            registration = CaptureRegistration(capture_id, binding['role'], request,
                logical_unit, frozenset(works))
            # Registration may have succeeded before adopting a reliable
            # completion failed. A retry must finish that same adoption, not
            # return early with a permanently missing saver-end receipt.
            original = pending.captures.get(capture_id)
            if original is not None and original != registration:
                raise DataflowError('FENCED', 'Capture registration changed its original immutable request')
            registration = pending.captures.setdefault(capture_id, registration)
            if global_context:
                if original is None:
                    pending.request = request
                from .chunk_completion import is_source_completion
                reliable = tuple(self.contribute_completion(cut_id, ref)
                    for key, ref in sorted(completed.items()) if type(ref) is ArtifactRef
                    and not is_source_completion(completions[key]))
                if reliable:
                    self._record_saved_capture(pending, registration, reliable)
            if not global_context:
                requests = [capture.request for capture in pending.captures.values() if capture.role == 'business']
                # Downstream registration must not erase the frozen upstream
                # work that may finish before its own capture is registered.
                # Only the registered unit replaces its initial work/owner;
                # commit still requires every original unit's real capture.
                units = {capture.logical_unit for capture in pending.captures.values()
                         if capture.role == 'business'}
                remaining = {key: work for key, work in pending.initial_request.work_specs.items()
                             if (work.stage_id, work.partition_id) not in units}
                specs = {**remaining, **{key: work for part in requests for key, work in part.work_specs.items()}}
                owners = {key: pending.initial_request.work_assignments[key] for key in remaining}
                owners.update({key: owner for part in requests for key, owner in part.work_assignments.items()})
                pending.request = replace(pending.initial_request,
                    participants=tuple(compute_participant_id(work.stage_id, work.partition_id)
                                       for work in specs.values()),
                    work_specs=specs, work_assignments=owners)
                if not active and all(type(value) is ArtifactRef for value in completed.values()):
                    # These immutable completions predate registration: this
                    # purpose never launches a capture or saver. Retire it with
                    # its real completion contributions, never synthetic saved
                    # events from an idle or already reused physical Worker.
                    self._record_saved_capture(pending, registration, tuple(
                        self.contribute_completion(cut_id, completed[work_id]) for work_id in sorted(completed)))
            return registration

    def _register_material_capture(self, pending, logical_unit, works, assignments, gap_binding):
        """Register the actual later receiver without changing the business cut.

        The immutable original native binding is the complete sendable purpose
        context. It contains no synthetic CutRequest or business membership.
        start_range selects exact original block ranges; it is not an exclusion
        set and cannot imply future blocks that have not yet been observed.
        """
        from demiflow.execution.contracts.dataflow_codec import wire_digest
        from demiflow.execution.contracts.local_boundary import (
            checkpoint_gap_capture_key, checkpoint_logical_unit_id, decode_checkpoint_capture_binding)
        if len(works) != 1 or type(gap_binding) is not dict:
            raise DataflowError('INVALID_CONTRACT', 'Material-only capture requires one original receiver and gap')
        context, bounds = self._action.context, self._physical.bounds
        from demiflow.execution.contracts.control_memory import owned_control_memory
        owned_control_memory((pending.request, tuple((value.request, value.native_binding)
            for value in pending.captures.values()), works, assignments, gap_binding),
            maximum=bounds.max_resident_bytes, unique=True)
        document(gap_binding, maximum=bounds.max_control_bytes)
        stage, partition = logical_unit
        if (gap_binding.get('target_partition') != partition or not any(
                (edge.edge_id, edge.route_epoch) == (gap_binding.get('edge_id'), gap_binding.get('route_epoch'))
                and any(s.stage_id == stage and partition in s.partitions for s in self._physical.stages)
                and gap_binding.get('producer_partition') in edge.producer_partitions
                and partition in edge.consumer_partitions for edge in self._physical.exchanges)):
            raise DataflowError('FENCED', 'Material-only capture differs from its original receiver and sealed edge')
        fixed = [event for capture in pending.captures.values()
                 if capture.role == 'business' and capture.logical_unit == logical_unit
                 for key in capture.work_ids if (event := pending.captured_events.get(key)) is not None
                 and event.payload['boundary_digest'] == gap_binding.get('downstream_boundary')]
        if len(fixed) != 1 or fixed[0].work_id in pending.local_boundaries:
            raise DataflowError('FENCED', 'Gap capture requires its original unfinished frozen downstream boundary')
        self._validate_works(works.values(), plan_revision=self._physical.plan_revision, allow_chunks=True)
        work, = works.values()
        if set(works) != {work.work_id}:
            raise DataflowError('FENCED', 'Gap receiver changed its original work map identity')
        allocation, boot, epoch = assignments[work.work_id]
        coordinates = dict(plan_revision=self._physical.plan_revision, stage_id=stage, partition_id=partition)
        capture_id = checkpoint_gap_capture_key(pending.storage_key, **coordinates,
            **{key: gap_binding[key] for key in ('edge_id', 'producer_partition', 'target_partition',
                                               'route_epoch', 'downstream_boundary')},
            work_id=work.work_id, allocation_id=allocation, boot_id=boot, assignment_epoch=epoch,
            start_range=gap_binding['start_range'])
        origin = dict(run_id=context.ref.run_id, attempt=context.attempt, fence=self._fence,
            action_id=self._action.action_id, work_id=work.work_id,
            allocation_id=allocation, boot_id=boot, assignment_epoch=epoch)
        scope = None
        if work.chunk is not None and self._physical.chunk_policies[work.chunk.domain_id].handoff_mode == 'durable_incremental':
            from demiflow.execution.contracts.dataflow_codec import compute_chunk_allocation_scope_id
            scope = compute_chunk_allocation_scope_id(context.ref.run_id, self._action.action_id,
                work.chunk.domain_id, work.chunk.split_ordinal, work.chunk.chunk_ordinal)
        binding = dict(schema='demiflow.checkpoint_capture.v2', cut_key=pending.storage_key,
            cut_id=pending.request.cut_id, unit_id=checkpoint_logical_unit_id(**coordinates),
            plan_revision=self._physical.plan_revision, role='material_only',
            request_digest=identity(['checkpoint-gap-bind-request-v1', origin, gap_binding]),
            works=[dict(work_id=work.work_id, work_digest=wire_digest(work, 'PartitionWork', bounds),
                allocation_id=allocation, boot_id=boot, assignment_epoch=epoch, allocation_scope_id=scope)],
            completed=[], gap=gap_binding)
        frozen = decode_checkpoint_capture_binding(binding, bounds=bounds)
        selected = frozen['gap']['start_range']
        if selected['through_route'] or not selected['blocks']:
            raise DataflowError('FENCED', 'Gap selection requires explicit original block ranges')
        registration = CaptureRegistration(capture_id, 'material_only', None, logical_unit,
                                           frozenset(works), frozen)
        old = pending.captures.get(capture_id)
        if old is not None and old != registration:
            raise DataflowError('FENCED', 'Gap capture retry changed its original immutable binding')
        if old is None:
            self._check_gap_selection(pending, frozen['gap'])
        owned_control_memory((pending.request, tuple((value.request, value.native_binding)
            for value in pending.captures.values()), frozen),
                             maximum=bounds.max_resident_bytes, unique=True)
        context.journal.register_checkpoint_capture(self._fence, cut_key=pending.storage_key,
            capture_key=capture_id, binding=binding, bounds=bounds)
        # A lost native reply leaves no local permission. Retrying the same
        # registration reauthenticates the original immutable native record.
        return pending.captures.setdefault(capture_id, registration)

    def _gap_business_capture(self, pending, binding):
        matches = [event for event in pending.captured_events.values()
            if event.payload['boundary_digest'] == binding['downstream_boundary']
            and pending.request.work_specs[event.work_id].partition_id == binding['target_partition']]
        if len(matches) != 1:
            raise DataflowError('FENCED', 'Gap lacks one original frozen business receiver')
        event = matches[0]
        if 'input_boundary' not in event.payload:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Gap requires the original frozen input projection')
        return event

    def parked_output_frontiers(self, cut_id):
        """Return only inactive producers inherited from the original ACK."""
        from .parked_inputs import output_frontiers
        with self._lock:
            self._check_open()
            pending = self._pending.get(cut_id)
            if pending is None or pending.aborted:
                raise DataflowError('FENCED', 'Parked frontier lacks its original pending cut')
            return output_frontiers(self, pending)

    def unstarted_output_frontiers(self, cut_id):
        """Return initial zero outputs proven by this cut's sealed residency.

        The projection grants no worker, source ACK, EOF or completion. An
        active or previously visited producer must supply its real boundary.
        """
        from .parked_inputs import unstarted_output_frontiers
        with self._lock:
            self._check_open()
            pending = self._pending.get(cut_id)
            if pending is None or pending.aborted:
                raise DataflowError('FENCED', 'Initial frontier lacks its original pending cut')
            return unstarted_output_frontiers(self, pending)

    def required_gap_coverage(self, cut_id, *, work_id, stream):
        """Return this fixed business boundary's complete missing input range.

        03 passes this original coverage to 11.gap_coverage. The query grants
        neither a material saver nor an adoption ACK; all original producers
        must be fixed before it can establish a complete required range.
        """
        from demiflow.execution.contracts.local_boundary import checkpoint_stream_id
        with self._lock:
            self._check_open()
            pending = self._pending.get(cut_id)
            event = pending.captured_events.get(work_id) if pending is not None else None
            if pending is None or pending.aborted or event is None:
                raise DataflowError('FENCED', 'Gap requirement lacks its original business capture')
            checkpoint_stream_id(stream)
            return self._gap_required_coverage(pending, event, stream)

    def _gap_required_coverage(self, pending, event, stream):
        from demiflow.execution.contracts.local_boundary import checkpoint_stream_id
        from demiflow.execution.contracts.control_memory import owned_control_memory
        from demiflow.execution.contracts.record_codec import admit_workspace
        from demiflow.execution.exchange.gap_capture import select_gap_coverage
        from .recovery_members import Workspace
        workspace = Workspace(self, self._physical.bounds,
            time.monotonic() + self._physical.bounds.timeout_ms / 1000, pending.request, event, stream)
        key = checkpoint_stream_id(stream)
        fixed = next((item for item in event.payload['input_boundary']['streams']
                      if checkpoint_stream_id(item['stream']) == key), None)
        if fixed is None:
            raise DataflowError('FENCED', 'Gap stream is absent from the frozen input boundary')
        outputs, witnessed = [], set()
        completed = {c.work_id: c for c in (*pending.inherited, *pending.contributions.values())
                     if c.completion_ref is not None}
        for work_id, work in pending.request.work_specs.items():
            if work.partition_id != stream['producer_partition']:
                continue
            captured = pending.captured_events.get(work_id)
            local = pending.local_boundaries.get(work_id)
            workspace.remaining(outputs, witnessed, completed)
            if captured is not None:
                outputs.extend(captured.payload['output_frontier']['outputs'])
            elif local is not None:
                outputs.extend(local['outputs'])
            elif work_id in completed:
                contribution = completed[work_id]
                completion = self._read_boundary_completion(contribution,
                    bounds=workspace.remaining(outputs, witnessed, completed))
                _, local, _ = self._completed_local_boundary(contribution, completion,
                    self._boundary_graph(retained=(outputs, completed, completion)),
                    bounds=workspace.remaining(outputs, witnessed, completed, completion))
                outputs.extend(local['outputs'])
            else:
                raise DataflowError('CAPACITY_PENDING', 'Gap requirement waits for every original producer boundary')
            witnessed.add(work_id)
        for contribution in completed.values():
            if contribution.work_id in witnessed:
                continue
            workspace.remaining(outputs, witnessed, completed)
            completion = self._read_boundary_completion(contribution,
                bounds=workspace.remaining(outputs, witnessed, completed))
            if completion.partition_id == stream['producer_partition']:
                _, local, _ = self._completed_local_boundary(contribution, completion,
                    self._boundary_graph(retained=(outputs, completed, completion)),
                    bounds=workspace.remaining(outputs, witnessed, completed, completion))
                outputs.extend(local['outputs'])
                witnessed.add(contribution.work_id)
        for work_id, original in self.parked_output_frontiers(pending.request.cut_id).items():
            if work_id not in witnessed and original['work'].partition_id == stream['producer_partition']:
                outputs.extend(original['output_frontier']['outputs'])
                witnessed.add(work_id)
        if not witnessed:
            from .parked_inputs import unstarted_partitions
            if (stream['producer_partition'] not in unstarted_partitions(self, pending)
                    or not any(spec.edge_id == stream['edge_id'] and spec.mode == 'durable_incremental'
                        and stream['producer_partition'] in spec.producer_partitions
                        and stream['target_partition'] in spec.consumer_partitions
                        and spec.route_epoch == stream['route_epoch'] for spec in self._physical.exchanges)):
                raise DataflowError('CAPACITY_PENDING', 'Gap selection waits for the original producer frontier')
            if any(fixed[role]['through_route'] or fixed[role]['blocks'] for role in ('processed', 'pending')):
                raise DataflowError('FENCED', 'Never-started producer cannot have received input progress')
        available = workspace.remaining(outputs, witnessed, completed)
        admit_workspace(4 * owned_control_memory(outputs, maximum=available.max_resident_bytes), available)
        required = dict(kind='edge', through_route=0, blocks=[thaw_json(item['block'])
            for output in outputs for item in output['blocks'] if item['stream'] == fixed['stream']])
        return select_gap_coverage(required, required=required,
            processed=fixed['processed'], pending=fixed['pending'],
            bounds=workspace.remaining(outputs, witnessed, completed, required))

    def _check_gap_selection(self, pending, binding, *, capture_id=None):
        from demiflow.execution.contracts.local_boundary import (
            checkpoint_stream_id, checkpoint_coverages_intersect)
        from demiflow.execution.exchange.gap_capture import select_gap_coverage
        event = self._gap_business_capture(pending, binding)
        stream = dict(kind='edge', **{key: binding[key] for key in
            ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')})
        key = checkpoint_stream_id(stream)
        if (event.work_id, key) in pending.gap_saver_sets:
            raise DataflowError('FENCED', 'A closed saver set cannot admit another fragment')
        required = self._gap_required_coverage(pending, event, stream)
        empty = dict(kind='edge', through_route=0, blocks=[])
        selected = select_gap_coverage(binding['start_range'], required=required,
            processed=empty, pending=empty, bounds=self._physical.bounds)
        if selected != binding['start_range']:
            raise DataflowError('FENCED', 'Gap selection exceeds needed rows or repeats frozen inputs')
        for prior in pending.captures.values():
            if prior.role != 'material_only' or prior.capture_id == capture_id:
                continue
            gap = prior.native_binding['gap']
            prior_stream = dict(kind='edge', **{name: gap[name] for name in
                ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')})
            if (gap['downstream_boundary'] == binding['downstream_boundary'] and prior_stream == stream
                    and checkpoint_coverages_intersect(gap['start_range'], selected, bounds=self._physical.bounds)):
                raise DataflowError('FENCED', 'Material savers cannot repeat one original gap range')
        return event

    def contribute_gap_saved(self, event):
        """Authenticate and hold one actual saved fragment before returning adoption.

        The returned command targets the original business handle. This method
        never changes its contribution and does not acknowledge adoption.
        """
        from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_gap_saved
        from demiflow.execution.contracts.checkpoint_gap_control import checkpoint_gap_adopt
        from demiflow.execution.contracts.control_memory import owned_control_memory
        from demiflow.execution.exchange.gap_capture import verify_saved_gap
        from dataclasses import replace
        with self._lock:
            self._check_open()
            bounds, context = self._physical.bounds, self._action.context
            facts = decode_checkpoint_gap_saved(event, bounds=bounds)
            self._validate_gap_scope(event)
            pending = self._pending.get(facts['cut_id'])
            capture = pending.captures.get(facts['capture_id']) if pending is not None else None
            if (pending is None or pending.aborted or capture is None or capture.role != 'material_only'
                    or (event.run_id, event.attempt, event.fence, event.plan_revision)
                    != (context.ref.run_id, context.attempt, self._fence, self._physical.plan_revision)):
                raise DataflowError('FENCED', 'Gap save differs from its original registered capture')
            binding = capture.native_binding
            owner, = binding['works']
            if ((event.work_id, event.allocation_id, event.boot_id, event.assignment_epoch)
                    != tuple(owner[key] for key in ('work_id', 'allocation_id', 'boot_id', 'assignment_epoch'))
                    or context.journal.source_binding(capture.capture_id) != thaw_json(binding)
                    or facts['boundary_digest'] != binding['gap']['downstream_boundary']):
                raise DataflowError('FENCED', 'Gap saver lacks its immutable native owner binding')
            previous = pending.gap_saved.get(capture.capture_id)
            if previous is not None:
                if previous[0].payload != event.payload:
                    raise DataflowError('FENCED', 'Gap save retry changed its original bytes or identity')
                return thaw_json(previous[1])
            if pending.preparation_uncertain or pending.chunk_projection is not None:
                raise DataflowError('FENCED', 'Gap arrived after candidate finalization')
            receiver = self._check_gap_selection(pending, binding['gap'], capture_id=capture.capture_id)
            held = owned_control_memory((self._physical, self._last_image, self._pending_control_values(), event, binding),
                maximum=bounds.max_resident_bytes, unique=True)
            if held >= bounds.max_resident_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Gap proof has no remaining workspace')
            roots = verify_saved_gap(facts['gap'], gap_binding=binding['gap'], physical=self._physical,
                store=self._store, bounds=replace(bounds, max_resident_bytes=bounds.max_resident_bytes - held))
            command = checkpoint_gap_adopt(cut_id=pending.request.cut_id,
                capture_id=receiver.payload['capture_id'], work_id=receiver.work_id,
                assignment_epoch=receiver.assignment_epoch, boundary_digest=receiver.payload['boundary_digest'],
                material_capture_id=capture.capture_id, binding_digest=identity(thaw_json(binding)),
                gap=thaw_json(facts['gap']), bounds=bounds)
            document([*(thaw_json(value[1]) for value in pending.gap_saved.values()), command],
                     maximum=bounds.max_control_bytes)
            owned_control_memory((self._physical, self._last_image, pending.request,
                pending.captured_events, pending.local_boundaries, pending.gap_saved,
                pending.gap_adopted, pending.gap_saver_sets, event, binding, roots, command),
                maximum=bounds.max_resident_bytes, unique=True)
            for ref in roots:
                self._retain_pending_root(pending, ref)
            from demiflow.execution.contracts.checkpoint_gap_control import decode_checkpoint_gap_adopt
            pending.gap_saved[capture.capture_id] = (event, decode_checkpoint_gap_adopt(command, bounds=bounds))
            return command

    def observe_gap_adopted(self, event):
        """Record the real original business handle's fragment adoption ACK."""
        from demiflow.execution.contracts.checkpoint_gap_control import decode_checkpoint_gap_adopted
        with self._lock:
            self._check_open()
            pending, _ = self._capture_event(event)
            saved = pending.gap_saved.get(event.payload.get('material_capture_id'))
            if saved is None:
                raise DataflowError('FENCED', 'Fragment adoption precedes authenticated saving')
            value = decode_checkpoint_gap_adopted(event, command=saved[1], bounds=self._physical.bounds)
            key = value['material_capture_id']
            previous = pending.gap_adopted.get(key)
            if previous is not None:
                if previous.payload != event.payload:
                    raise DataflowError('FENCED', 'Fragment adoption changed its original event')
                return value
            document([*(thaw_json(v.payload) for v in pending.gap_adopted.values()), thaw_json(event.payload)],
                     maximum=self._physical.bounds.max_control_bytes)
            pending.gap_adopted[key] = event
            return value

    def seal_gap_savers(self, cut_id, *, work_id, saver_sets):
        """Validate exact registered/saved/adopted membership before forwarding closure.

        03 forwards these unchanged sets with the original frontier control.
        Empty sets are explicit; no omission implies that a stream has closed.
        """
        from demiflow.execution.contracts.checkpoint_gap_control import decode_checkpoint_saver_set
        from demiflow.execution.contracts.local_boundary import checkpoint_stream_id
        with self._lock:
            self._check_open()
            pending = self._pending.get(cut_id)
            event = pending.captured_events.get(work_id) if pending is not None else None
            if pending is None or pending.aborted or event is None or 'input_boundary' not in event.payload:
                raise DataflowError('FENCED', 'Saver closure lacks its original frozen receiver')
            if type(saver_sets) not in (tuple, list) or len(saver_sets) > self._physical.bounds.max_edges:
                raise DataflowError('BUDGET_EXCEEDED', 'Saver closure exceeds its original edge bound')
            document(saver_sets, maximum=self._physical.bounds.max_control_bytes)
            fixed = {checkpoint_stream_id(item['stream']): item for item in event.payload['input_boundary']['streams']}
            staged = {}
            for raw in saver_sets:
                value = decode_checkpoint_saver_set(raw, bounds=self._physical.bounds)
                stream = checkpoint_stream_id(value['stream'])
                if (stream not in fixed or stream in staged
                        or value['boundary_digest'] != event.payload['boundary_digest']):
                    raise DataflowError('FENCED', 'Saver closure differs from the original stream and boundary')
                expected = []
                for capture in pending.captures.values():
                    if capture.role != 'material_only':
                        continue
                    binding = capture.native_binding['gap']
                    if binding['downstream_boundary'] != value['boundary_digest']:
                        continue
                    original = dict(kind='edge', **{key: binding[key] for key in
                        ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')})
                    if checkpoint_stream_id(original) != stream:
                        continue
                    saved = pending.gap_saved.get(capture.capture_id)
                    if saved is None or capture.capture_id not in pending.gap_adopted:
                        raise DataflowError('CAPACITY_PENDING', 'A registered gap saver has not saved and been adopted')
                    expected.append(dict(capture_id=capture.capture_id,
                        binding_digest=saved[1]['binding_digest'], gap_digest=saved[1]['gap_digest']))
                if thaw_json(value['members']) != sorted(expected, key=lambda x: x['capture_id']):
                    raise DataflowError('FENCED', 'Saver closure omits or changes an original registered saver')
                required = self._gap_required_coverage(pending, event, value['stream'])
                from .gap_coverage import require_adopted_coverage
                require_adopted_coverage(required,
                    tuple(pending.gap_saved[item['capture_id']][1]['gap']['coverage'] for item in expected),
                    bounds=self._physical.bounds)
                previous = pending.gap_saver_sets.get((work_id, stream))
                if previous is not None and previous != value:
                    raise DataflowError('FENCED', 'Original saver set cannot be reopened')
                staged[stream] = value
            document([*(thaw_json(v) for v in pending.gap_saver_sets.values()),
                      *(thaw_json(v) for v in staged.values())], maximum=self._physical.bounds.max_control_bytes)
            pending.gap_saver_sets.update({(work_id, key): value for key, value in staged.items()})
            return tuple(staged[key] for key in sorted(staged))

    def _validate_gap_boundary(self, pending, captured, boundary):
        """Prove the unique saved boundary still contains the frozen safe point."""
        from demiflow.execution.contracts.local_boundary import (
            checkpoint_stream_id, decode_checkpoint_coverage, merge_checkpoint_ranges,
            checkpoint_block_matches, checkpoint_ranges_contain)
        fixed = captured.payload.get('input_boundary')
        if fixed is None:
            return  # Historical captures cannot register a dynamic material saver.
        bounds = self._physical.bounds
        def coverage(stream, field):
            values = [item['coverage'] for item in boundary[field] if item['stream'] == stream]
            blocks, through = {}, 0
            for value in values:
                if value['kind'] != 'edge':
                    raise DataflowError('FENCED', 'Frozen edge input changed coordinate space')
                through = max(through, value['through_route'])
                for block in value['blocks']:
                    previous = blocks.get(block['delivery_id'])
                    if previous is not None and not checkpoint_block_matches(previous, block):
                        raise DataflowError('FENCED', 'Frozen input changed its original block')
                    blocks[block['delivery_id']] = dict(thaw_json(block), rows=merge_checkpoint_ranges(
                        [*(previous['rows'] if previous is not None else ()), *block['rows']]))
            return decode_checkpoint_coverage(dict(kind='edge', through_route=through,
                blocks=sorted(blocks.values(), key=lambda v: v['first_route_sequence'])), bounds=bounds)
        seen = {checkpoint_stream_id(item['stream']) for item in fixed['streams']}
        actual = {checkpoint_stream_id(item['stream']) for name in ('inputs', 'pending_inputs')
                  for item in boundary[name] if item['coverage']['kind'] == 'edge'}
        if not actual <= seen:
            raise DataflowError('FENCED', 'Saved boundary adds an unfrozen input stream')
        for item in fixed['streams']:
            stream = checkpoint_stream_id(item['stream'])
            if ((captured.work_id, stream) not in pending.gap_saver_sets
                    or coverage(item['stream'], 'inputs') != item['processed']
                    or coverage(item['stream'], 'pending_inputs') != item['pending']):
                raise DataflowError('FENCED', 'Saved boundary changed frozen inputs or lacks explicit saver closure')
        for _, command in pending.gap_saved.values():
            if command['work_id'] != captured.work_id:
                continue
            matches = [gap for gap in boundary['gaps'] if gap['stream'] == command['gap']['stream']
                       and gap['downstream_boundary'] == command['boundary_digest']]
            if len(matches) != 1:
                raise DataflowError('FENCED', 'Saved boundary omits its adopted original fragment')
            gap, selected = matches[0], command['gap']
            blocks = {b['delivery_id']: b for b in gap['coverage']['blocks']}
            for block in selected['coverage']['blocks']:
                original = blocks.get(block['delivery_id'])
                if (original is None or not checkpoint_block_matches(original, block)
                        or not checkpoint_ranges_contain(original['rows'], block['rows'])):
                    raise DataflowError('FENCED', 'Saved boundary changed its adopted fragment range')
            for material in selected['recovery']['materials']:
                start = material['block_row_start']
                end = start + material['frame_end'] - material['frame_start']
                ranges = [[m['block_row_start'], m['block_row_start'] + m['frame_end'] - m['frame_start']]
                    for m in gap['recovery']['materials'] if m['kind'] == 'block'
                    and (m['delivery_id'], m['block_id'], m['data_ref'], m['frame_start'] - m['block_row_start'])
                        == (material['delivery_id'], material['block_id'], material['data_ref'], material['frame_start'] - start)]
                if not checkpoint_ranges_contain(ranges, [[start, end]]):
                    raise DataflowError('FENCED', 'Saved boundary substituted adopted fragment bytes')

    def _registered_memory_completion(self, capture_id, completion):
        from demiflow.execution.contracts.dataflow import WorkCompletion
        from demiflow.execution.contracts.dataflow_codec import wire_digest
        self._check_open()
        pending = next((value for value in self._pending.values() if capture_id in value.captures), None)
        capture = pending.captures[capture_id] if pending is not None else None
        from .chunk_completion import is_source_completion, verify_source_completion
        source = is_source_completion(completion)
        policy = (self._physical.chunk_policies.get(completion.chunk.domain_id)
                  if type(completion) is WorkCompletion and completion.chunk is not None else None)
        if (pending is None or pending.aborted or capture.role != 'business'
                or type(completion) is not WorkCompletion
                or completion.work_id not in capture.work_ids
                or not source and (completion.chunk is None or policy is None
                    or policy.handoff_mode != 'memory_incremental'
                    or completion.sources or completion.operator_states or completion.buffers or completion.effects)):
            raise DataflowError('FENCED', 'Driver save requires an original registered memory completion')
        self._validate_completion_owner(capture.request, completion)
        if source:
            verify_source_completion(self, completion, capture.request.work_specs[completion.work_id])
        binding = self._action.context.journal.source_binding(capture_id)
        proof = next((member['completion'] for member in binding['completed']
                      if member['work_id'] == completion.work_id), None) if binding is not None else None
        outcome = pending.completed_captures.get(completion.work_id)
        if outcome is not None:
            event, original, _ = outcome
            if (original != completion or event.payload['capture_id'] != capture_id
                    or proof is not None or not self._active_completion_binding(binding, capture, completion)):
                raise DataflowError('FENCED', 'Driver save changed its original active-to-completed outcome')
            if source:
                from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_completed
                source_ref = decode_checkpoint_completed(event, bounds=self._physical.bounds)
        elif source:
            if proof is None or proof['kind'] != 'artifact':
                raise DataflowError('FENCED', 'Source driver save lacks its original completion material')
            source_ref = ArtifactRef(**proof['ref'])
            if (capture.request.handoff_completions.get(completion.work_id) != source_ref
                    or self._decode_completion_ref(source_ref) != completion):
                raise DataflowError('FENCED', 'Source driver save changed its registered completion')
        elif (capture.request.handoff_completions.get(completion.work_id) != completion
                or proof is None or proof['kind'] != 'inline'
                or proof['digest'] != wire_digest(completion, 'WorkCompletion', self._physical.bounds)):
            raise DataflowError('FENCED', 'Driver save has no original inline completion registration')
        return pending, capture, source_ref if source else None

    def _active_completion_binding(self, binding, capture, completion):
        from demiflow.execution.contracts.dataflow_codec import wire_digest
        work = capture.request.work_specs[completion.work_id]
        original = dict(work_id=completion.work_id,
            work_digest=wire_digest(work, 'PartitionWork', self._physical.bounds),
            allocation_id=completion.allocation_id, boot_id=completion.boot_id,
            assignment_epoch=completion.assignment_epoch, allocation_scope_id=None)
        return (binding is not None and original in binding['works']
                and binding['request_digest'] == wire_digest(capture.request, 'CutRequest', self._physical.bounds))

    def bind_completed_capture(self, event, *, completion):
        """Join the actual natural-completion notice with its original result.

        09 emits this notice only when completion wins before a capture handle
        exists. 03 supplies the corresponding original work_finished result.
        The native ACTIVE registration stays immutable; only the same driver's
        saver receives a read-only context containing this authenticated result.
        """
        from dataclasses import replace
        from demiflow.execution.contracts.dataflow import WorkCompletion
        from demiflow.execution.contracts.dataflow_codec import wire_digest
        from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_completed
        from demiflow.execution.contracts.control_memory import owned_control_memory
        with self._lock:
            self._check_open()
            digest = decode_checkpoint_completed(event, bounds=self._physical.bounds)
            pending, capture = self._capture_event(event)
            from .chunk_completion import is_source_completion, verify_source_completion
            source = is_source_completion(completion)
            if (type(completion) is not WorkCompletion or completion.work_id != event.work_id
                    or source and (type(digest) is not ArtifactRef or self._decode_completion_ref(digest) != completion)
                    or not source and (type(digest) is not str or completion.chunk is None
                        or digest != wire_digest(completion, 'WorkCompletion', self._physical.bounds))):
                raise DataflowError('FENCED', 'Capture completion notice differs from its original inline result')
            policy = self._physical.chunk_policies.get(completion.chunk.domain_id) if completion.chunk else None
            if not source and (policy is None or policy.handoff_mode != 'memory_incremental'
                    or completion.sources or completion.operator_states or completion.buffers or completion.effects):
                raise DataflowError('FENCED', 'Capture completion notice lacks an original independent memory work')
            self._validate_completion_owner(capture.request, completion)
            if source:
                verify_source_completion(self, completion, capture.request.work_specs[completion.work_id])
            binding = self._action.context.journal.source_binding(capture.capture_id)
            if not self._active_completion_binding(binding, capture, completion):
                raise DataflowError('FENCED', 'Natural completion lacks its original ACTIVE capture binding')
            prior = pending.completed_captures.get(completion.work_id)
            if prior is not None:
                if prior[:2] != (event, completion):
                    raise DataflowError('FENCED', 'Capture completion changed its original outcome')
                return prior[2]
            if (pending.preparation_uncertain or pending.chunk_projection is not None
                    or completion.work_id in pending.captured_events
                    or completion.participant_id in pending.contributions):
                raise DataflowError('FENCED', 'Natural completion cannot replace an already fixed capture')
            handoffs = dict(capture.request.handoff_completions)
            evidence = digest if source else completion
            if completion.work_id in handoffs and handoffs[completion.work_id] != evidence:
                raise DataflowError('FENCED', 'Natural completion changed an existing handoff')
            handoffs[completion.work_id] = evidence
            request = replace(capture.request, handoff_completions=handoffs)
            aggregate = dict(pending.request.handoff_completions)
            if completion.work_id in aggregate and aggregate[completion.work_id] != evidence:
                raise DataflowError('FENCED', 'Natural completion changed the candidate handoff')
            aggregate[completion.work_id] = evidence
            current = replace(pending.request, handoff_completions=aggregate)
            owned_control_memory((pending.completed_captures, event, completion, request, current),
                                 maximum=self._physical.bounds.max_resident_bytes, unique=True)
            pending.completed_captures[completion.work_id] = (event, completion, request)
            pending.request = current
            return request

    def completed_capture_store(self, capture_id, *, completion):
        """Borrow this exact registered completion's original driver cut view.

        03 keeps its original completion and single saver alive through actual
        I/O exit. The coordinator owns the borrowed view's close/retirement.
        """
        with self._lock:
            pending, _, _ = self._registered_memory_completion(capture_id, completion)
            if pending.preparation_uncertain or pending.chunk_projection is not None:
                raise DataflowError('FENCED', 'Completed material cannot start after candidate finalization')
            if pending.publication_store is None:
                pending.publication_store = self._store.for_checkpoint(pending.storage_key)
            return pending.publication_store

    def contribute_completed_boundary(self, capture_id, completion, *, boundary_ref):
        """Adopt an original driver save only after 03 observed real saver exit.

        The original inline completion remains unchanged. Its reliable output
        projection is created later by the existing candidate finalizer.
        """
        from demiflow.execution.contracts.chunk_checkpoint import CONTRIBUTION_SCHEMA
        from demiflow.execution.exchange.local_capture import read_saved_boundary
        with self._lock:
            pending, capture, source_ref = self._registered_memory_completion(capture_id, completion)
            prior = pending.contributions.get(completion.participant_id)
            if prior is not None:
                if (pending.driver_completed.get(completion.work_id) != completion
                        or prior.local_boundary_ref != boundary_ref):
                    raise DataflowError('FENCED', 'Completed driver save changed its adopted boundary')
                return prior
            if pending.preparation_uncertain or pending.chunk_projection is not None:
                raise DataflowError('FENCED', 'Completed material arrived after candidate finalization')
            value = CutContribution(schema=CONTRIBUTION_SCHEMA, cut_id=pending.request.cut_id,
                participant_id=completion.participant_id, boot_id=completion.boot_id,
                sources=completion.sources if source_ref is not None else (),
                operator_states={}, channels={}, buffers=(), effects=(), sinks=completion.sinks,
                final=pending.request.final, work_id=completion.work_id,
                allocation_id=completion.allocation_id, assignment_epoch=completion.assignment_epoch,
                local_boundary_ref=boundary_ref, chunk=completion.chunk, completion_ref=source_ref)
            self._validate_contribution_bounds(value)
            local, digest = read_saved_boundary(value, work=capture.request.work_specs[completion.work_id],
                graph=self._boundary_graph(), physical=self._physical, store=self._store,
                bounds=self._physical.bounds, completion=completion)
            document({**{key: thaw_json(item) for key, item in pending.local_boundaries.items()},
                      completion.work_id: thaw_json(local)}, self._physical.bounds.max_state_bytes)
            old = pending.local_boundaries.get(completion.work_id)
            if old is not None and (old != local or pending.boundary_digests[completion.work_id] != digest):
                raise DataflowError('FENCED', 'Completed driver save changed its original local facts')
            pending.local_boundaries[completion.work_id] = local
            pending.boundary_digests[completion.work_id] = digest
            if source_ref is not None:
                pending.completion_contributions[completion.participant_id] = value
            self._contribute(value)
            pending.driver_completed[completion.work_id] = completion
            self._record_saved_capture(pending, capture, (value,))
            return value

    def _close_storage(self, pending):
        if pending.storage_key is not None:
            self._action.context.journal.close_checkpoint_storage(self._fence,
                cut_key=pending.storage_key, bounds=self._physical.bounds)
            if pending.publication_store is not None:
                pending.publication_store.close()

    def _retire_storage(self, pending):
        return (pending.storage_key is None or self._action.context.journal.retire_checkpoint_storage(
            self._fence, cut_key=pending.storage_key, bounds=self._physical.bounds,
            contributions=pending.saved_captures,
            **({'gap_receipts': {key: value[0] for key, value in pending.gap_saved.items()}}
               if any(c.role == 'material_only' for c in pending.captures.values()) else {})))

    def _validate_gap_scope(self, event):
        from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
        context = self._action.context
        if (event.scope_id, event.controller_epoch) != (
                runtime_scope_id(self._physical.plan_id, context.attempt), context.attempt):
            raise DataflowError('FENCED', 'Gap control differs from its original runtime scope')

    def _capture_event(self, event):
        from demiflow.execution.contracts.dataflow import WorkerEvent
        if type(event) is not WorkerEvent or event.payload is None:
            raise DataflowError('INVALID_CONTRACT', 'Capture requires an original Worker event')
        if event.kind == 'checkpoint_gap_adopted' or event.schema == 'demiflow.dataflow_event.v8':
            self._validate_gap_scope(event)
        pending = self._pending.get(event.payload.get('cut_id'))
        capture = pending.captures.get(event.payload.get('capture_id')) if pending is not None else None
        context = self._action.context
        if (pending is None or pending.aborted or capture is None or capture.role != 'business'
                or (event.run_id, event.attempt, event.fence, event.plan_revision)
                != (context.ref.run_id, context.attempt, self._fence, self._physical.plan_revision)
                or event.work_id not in capture.work_ids
                or capture.request.work_assignments.get(event.work_id)
                != (event.allocation_id, event.boot_id, event.assignment_epoch)):
            raise DataflowError('FENCED', 'Capture event differs from its registered original owner')
        return pending, capture

    def observe_captured(self, event):
        """Keep the authenticated fixed frontier; this does not confirm saving."""
        from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_captured
        with self._lock:
            self._check_open()
            facts = decode_checkpoint_captured(event, bounds=self._physical.bounds)
            pending, capture = self._capture_event(event)
            if (facts.get('source_window_usage')
                    and not capture.request.work_specs[event.work_id].source_split_ids):
                raise DataflowError('FENCED', 'Source stop-use fact belongs to a work with no source splits')
            if (event.work_id in pending.completed_captures or
                    any(value.work_id == event.work_id for value in pending.completion_contributions.values())):
                raise DataflowError('FENCED', 'Local capture cannot follow an adopted natural completion')
            previous = pending.captured_events.get(event.work_id)
            if previous is not None:
                if previous != event:
                    raise DataflowError('FENCED', 'Original capture changed its fixed event')
                return facts
            document({**{key: thaw_json(value.payload) for key, value in pending.captured_events.items()},
                      event.work_id: thaw_json(event.payload)}, self._physical.bounds.max_control_bytes)
            projection = facts.get('input_boundary')
            if projection is not None:
                from demiflow.execution.exchange.streams import exchange_stream_targets
                work = capture.request.work_specs[event.work_id]
                for item in projection['streams']:
                    stream = item['stream']
                    edge = next((value for value in self._physical.exchanges
                                 if value.edge_id == stream['edge_id']), None)
                    if (edge is None or edge.mode == 'finite_sealed'
                            or stream['route_epoch'] != edge.route_epoch
                            or stream['target_partition'] != work.partition_id
                            or stream['producer_partition'] not in edge.producer_partitions
                            or work.partition_id not in exchange_stream_targets(edge, stream['producer_partition'])):
                        raise DataflowError('FENCED', 'Frozen input projection differs from its original sealed stream')
            pending.captured_events[event.work_id] = event
            return facts

    def _boundary_graph(self, *, retained=()):
        """Query the original 06 seal, never a currently edited business graph."""
        from dataclasses import replace
        from demiflow.execution.seal.sealed_plans import load_execution_plan
        from demiflow.execution.contracts.control_memory import owned_control_memory
        bounds = self._physical.bounds
        held = owned_control_memory((self._physical, self._last_image, self._pending_control_values(), retained),
            maximum=bounds.max_resident_bytes, unique=True)
        if held >= bounds.max_resident_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Boundary plan proof has no remaining control workspace')
        remaining = replace(bounds, max_resident_bytes=bounds.max_resident_bytes-held)
        deadline = time.monotonic() + bounds.timeout_ms / 1000
        wall_deadline = getattr(self._action.context, 'deadline', None)
        if wall_deadline is not None:
            deadline = min(deadline, time.monotonic() + max(0, wall_deadline-time.time()))
        sealed = load_execution_plan(self._action.context.directory, self._action.action_id,
            bounds=remaining, deadline=deadline, purpose='confirmed_results')
        if sealed['physical'] != self._physical:
            raise DataflowError('FENCED', 'Boundary proof differs from the original sealed physical plan')
        return sealed['graph']

    def contribute_completed_capture(self, event):
        """Accept actual natural completion that won the original capture race."""
        from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_completed
        with self._lock:
            self._check_open()
            ref = decode_checkpoint_completed(event, bounds=self._physical.bounds)
            if type(ref) is not ArtifactRef:
                raise DataflowError('FENCED', 'Inline completion requires its original driver saver binding')
            pending, capture = self._capture_event(event)
            if event.work_id in pending.captured_events:
                raise DataflowError('FENCED', 'Natural completion cannot replace an already fixed local capture')
            self._read_completion(capture.request, ref)
            value = self.contribute_completion(pending.request.cut_id, ref)
            # Original retirement needs proof that this purpose has no live
            # writer. A real completion outcome provides that proof without
            # manufacturing a saver event or mutating the immutable binding.
            self._record_saved_capture(pending, capture, (value,))
            return value

    def contribute_saved(self, capture_id, contribution, *, event=None):
        """Accept only 03's authenticated post-saver-exit contribution path.

        The caller must have observed the new 09 control-pump event emitted after
        the actual persistence call and temporary I/O exiting. The resident
        reusable saver thread remains physically charged. A generic contribution, cancelled future or frozen
        snapshot is not sufficient. Material and original owner checks remain
        in the existing contribute implementation.
        """
        with self._lock:
            self._check_open()
            if type(contribution) is not CutContribution:
                raise DataflowError('INVALID_CONTRACT', 'Saved capture requires its original contribution')
            pending = self._pending.get(contribution.cut_id)
            capture = pending.captures.get(capture_id) if pending is not None else None
            if capture is None or capture.role != 'business' or contribution.work_id not in capture.work_ids:
                raise DataflowError('FENCED', 'Saved contribution has no original business capture')
            if contribution.work_id in pending.completed_captures:
                raise DataflowError('FENCED', 'Worker save cannot replace the original driver completion saver')
            self._validate_contribution_owner(capture.request, contribution)
            if contribution.local_boundary_ref is not None:
                from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_saved
                from demiflow.execution.exchange.local_capture import read_saved_boundary
                if event is None or decode_checkpoint_saved(event, bounds=self._physical.bounds) != contribution:
                    raise DataflowError('FENCED', 'Local contribution requires its actual saved event')
                original, registered = self._capture_event(event)
                captured = pending.captured_events.get(contribution.work_id)
                if (original is not pending or registered != capture or captured is None
                        or event.payload['capture_id'] != capture_id):
                    raise DataflowError('FENCED', 'Saved contribution lacks its original captured frontier')
                boundary, digest = read_saved_boundary(contribution,
                    work=capture.request.work_specs[contribution.work_id], graph=self._boundary_graph(),
                    physical=self._physical, store=self._store, bounds=self._physical.bounds,
                    completion=capture.request.handoff_completions.get(contribution.work_id))
                self._validate_whole_input_boundary(capture.request.work_specs[contribution.work_id], boundary)
                self._validate_gap_boundary(pending, captured, boundary)
                if digest != captured.payload['boundary_digest'] or digest != event.payload['boundary_digest']:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Saved state bytes differ from the fixed capture digest')
                from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_captured
                fixed = decode_checkpoint_captured(captured, bounds=self._physical.bounds)
                if 'source_window_usage' in fixed:
                    context = self._action.context
                    usage = self._material_source_window_usage(capture.request.work_specs[contribution.work_id],
                        contribution, (context.ref.run_id, context.attempt, self._fence))
                    if usage != fixed['source_window_usage']:
                        raise DataflowError('FENCED', 'Saved source usage changed its original stopped grant facts')
                document({**{key: thaw_json(value) for key, value in pending.local_boundaries.items()},
                          contribution.work_id: thaw_json(boundary)}, self._physical.bounds.max_state_bytes)
                previous = pending.boundary_digests.get(contribution.work_id)
                if previous is not None and (previous != digest or pending.local_boundaries[contribution.work_id] != boundary):
                    raise DataflowError('FENCED', 'Saved boundary changed within one capture')
                pending.local_boundaries[contribution.work_id] = boundary
                pending.boundary_digests[contribution.work_id] = digest
            self._contribute(contribution)
            self._record_saved_capture(pending, capture, (contribution,))

    def _record_saved_capture(self, pending, capture, contributions):
        """Accumulate authenticated saver exits without losing earlier members on retry."""
        saved = {item.work_id: item for item in pending.saved_captures.get(capture.capture_id, ())}
        for contribution in contributions:
            key = contribution.work_id
            if key not in capture.work_ids:
                raise DataflowError('FENCED', 'Original saver exceeded its registered unit membership')
            if key in saved and saved[key] != contribution:
                raise DataflowError('FENCED', 'Original saver member changed its completed contribution')
            saved[key] = contribution
        pending.saved_captures[capture.capture_id] = tuple(saved[key] for key in sorted(saved))

    def _prove_local_candidate(self, pending):
        from demiflow.execution.exchange.boundary_proof import prove_local_boundaries
        from demiflow.execution.outputs.checkpoint_evidence import terminal_boundary_evidence, completed_terminal_evidence
        graph, terminals, completed = self._boundary_graph(), {}, {}
        contributions = (*pending.inherited, *pending.contributions.values())
        inherited = {}
        from .recovery_members import origins, Workspace
        from demiflow.execution.exchange.local_capture import read_saved_boundary
        for value in pending.inherited:
            if value.completion_ref is not None:
                continue
            workspace = Workspace(self, self._physical.bounds,
                time.monotonic() + self._physical.bounds.timeout_ms / 1000, pending.request, inherited)
            image = self._last_image
            if image is None or value not in image.contributions:
                raise DataflowError('FENCED', 'Inherited candidate changed its original ACK contribution')
            work = image.cut.work_specs.get(value.work_id)
            if work is None:
                original, _ = origins(self, image, (value,), workspace=workspace)[value.work_id]
                work = original['work']
                if original['contribution'] != value:
                    raise DataflowError('FENCED', 'Inherited candidate changed its original ACK contribution')
            boundary, digest = read_saved_boundary(value, work=work, graph=graph,
                physical=self._physical, store=self._store, bounds=workspace.remaining())
            inherited[value.work_id] = dict(work=work, contribution=value, boundary=boundary, digest=digest)
        for value in contributions:
            if value.completion_ref is not None:
                completion = self._read_boundary_completion(value)
                completed[value.work_id] = completion
                if value.schema == 'demiflow.dataflow_cut_contribution.v7':
                    work, boundary, _ = self._completed_local_boundary(value, completion, graph)
                    terminals.update(terminal_boundary_evidence(boundary, value, work=work,
                        graph=graph, store=self._store, bounds=self._physical.bounds))
                else:
                    terminals.update(completed_terminal_evidence(completion, graph=graph,
                        physical=self._physical, store=self._store, bounds=self._physical.bounds))
                continue
            if value.work_id in inherited:
                original = inherited[value.work_id]
                terminals.update(terminal_boundary_evidence(original['boundary'], value,
                    work=original['work'], graph=graph, store=self._store, bounds=self._physical.bounds))
                continue
            if value.local_boundary_ref is None or value.work_id not in pending.local_boundaries:
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Mixed candidate lacks an original local boundary or natural completion')
            terminals.update(terminal_boundary_evidence(pending.local_boundaries[value.work_id], value,
                work=pending.request.work_specs[value.work_id], graph=graph, store=self._store, bounds=self._physical.bounds))
        # Completed work proves its full original boundary through the original
        # WorkCompletion. It must not also impersonate a live captured event.
        active_boundaries = {**{key: value for key, value in pending.local_boundaries.items() if key not in completed},
                             **{key: value['boundary'] for key, value in inherited.items()}}
        return prove_local_boundaries(active_boundaries, cut=pending.request, physical=self._physical,
            graph=graph, store=self._store, bounds=self._physical.bounds,
            delivery_evidence=pending.captured_events, terminal_evidence=terminals, completed_evidence=completed,
            prior_proof=self._last_boundary_proof,
            active_contributions={value.work_id: value for value in contributions if value.completion_ref is None},
            inherited_evidence=inherited)

    def _read_boundary_completion(self, contribution, *, bounds=None):
        """Read material already authenticated by contribute_completion or the prior ACK."""
        from demiflow.execution.contracts.dataflow_codec import decode_wire
        from demiflow.execution.storage.reading import read_sealed_chunks
        from .chunk_completion import matches_completion_lane
        bounds = self._physical.bounds if bounds is None else bounds
        ref = contribution.completion_ref
        value = decode_wire(b''.join(read_sealed_chunks(self._store, ref, media_type=ref.media_type,
            max_bytes=bounds.max_control_bytes)), type_name='WorkCompletion', bounds=bounds)
        context = self._action.context
        if ((value.run_id, value.action_id, value.plan_id, value.plan_revision)
                != (context.ref.run_id, self._action.action_id, self._physical.plan_id, self._physical.plan_revision)
                or value.attempt > context.attempt
                or (value.work_id, value.participant_id, value.allocation_id, value.boot_id, value.assignment_epoch)
                != (contribution.work_id, contribution.participant_id, contribution.allocation_id,
                    contribution.boot_id, contribution.assignment_epoch)
                or (value.sources, value.operator_states, value.buffers, value.effects, value.sinks)
                != (contribution.sources, contribution.operator_states, contribution.buffers,
                    contribution.effects, contribution.sinks)
                or not matches_completion_lane(value, contribution)):
            raise DataflowError('CORRUPT_ARTIFACT', 'Completed boundary differs from its original authenticated contribution')
        from .satisfaction import validate as validate_satisfaction
        validate_satisfaction(self, value)
        return value

    def _completed_local_boundary(self, contribution, completion, graph, *, bounds=None):
        from demiflow.execution.contracts.dataflow import PartitionWork
        from demiflow.execution.exchange.local_capture import read_saved_boundary
        bounds = self._physical.bounds if bounds is None else bounds
        # This read-only logical identity comes from authenticated completion;
        # inherited work must never acquire a current runnable assignment.
        work = PartitionWork('demiflow.partition_work.v1', completion.work_id,
            completion.stage_id, completion.partition_id,
            tuple(cursor.split_id for cursor in completion.sources), ())
        boundary, digest = read_saved_boundary(contribution, work=work, graph=graph,
            physical=self._physical, store=self._store, bounds=bounds,
            completion=completion)
        from .satisfaction import validate_boundary
        validate_boundary(self, completion, boundary)
        return work, boundary, digest

    def _verify_confirmed_boundaries(self, image):
        from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA
        if image.schema == IMAGE_SCHEMA:
            from .chunk_projection import verify_confirmed_image
            return verify_confirmed_image(self, image)
        from demiflow.execution.exchange.boundary_proof import prove_confirmed_local_boundaries
        from demiflow.execution.outputs.checkpoint_evidence import terminal_boundary_evidence, completed_terminal_evidence
        from demiflow.execution.exchange.local_capture import read_saved_boundary
        if not any(c.local_boundary_ref is not None for c in image.contributions):
            return
        graph, boundaries, digests, terminals = self._boundary_graph(), {}, {}, {}
        inherited = {}
        for value in image.contributions:
            if value.completion_ref is not None:
                completion = self._read_boundary_completion(value)
                if value.schema == 'demiflow.dataflow_cut_contribution.v7':
                    work, boundary, digest = self._completed_local_boundary(value, completion, graph)
                    boundaries[value.work_id], digests[value.work_id] = boundary, digest
                    terminals.update(terminal_boundary_evidence(boundary, value, work=work,
                        graph=graph, store=self._store, bounds=self._physical.bounds))
                else:
                    terminals.update(completed_terminal_evidence(completion, graph=graph,
                        physical=self._physical, store=self._store, bounds=self._physical.bounds))
                continue
            work = image.cut.work_specs.get(value.work_id)
            if work is None and value.cut_id != image.cut.cut_id:
                from .recovery_members import origins, Workspace
                workspace = Workspace(self, self._physical.bounds,
                    time.monotonic() + self._physical.bounds.timeout_ms / 1000, image, boundaries, digests, terminals)
                original, _ = origins(self, image, (value,), workspace=workspace)[value.work_id]
                work = original['work']
                if value != original['contribution']:
                    raise DataflowError('FENCED', 'Parked saved boundary differs from its original ACK')
            if value.local_boundary_ref is None or work is None:
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Mixed recovery boundaries require their exact original delivery proof')
            boundary, digest = read_saved_boundary(value, work=work, graph=graph,
                physical=self._physical, store=self._store, bounds=self._physical.bounds)
            self._validate_whole_input_boundary(work, boundary)
            boundaries[value.work_id], digests[value.work_id] = boundary, digest
            if value.work_id not in image.cut.work_specs:
                inherited[value.work_id] = dict(work=work, contribution=value, digest=digest)
            terminals.update(terminal_boundary_evidence(boundary, value, work=work, graph=graph,
                store=self._store, bounds=self._physical.bounds))
        return prove_confirmed_local_boundaries(boundaries, image=image, physical=self._physical,
            graph=graph, store=self._store, bounds=self._physical.bounds,
            boundary_digests=digests, terminal_evidence=terminals, inherited_evidence=inherited)

    def _inherit_whole_participants(self, request, residency):
        from demiflow.execution.checkpoint.residency import (
            FINITE_SCHEMA, FINITE_WAVE_SCHEMA, SCHEMAS, member_partitions, participant_ids,
            finite_pending_participants)

        prior = self._last_image
        previous, completed_work = (), {}
        if prior is not None and prior.schema in (RECOVERY_IMAGE_SCHEMA, 'demiflow.dataflow_recovery_image.v7'):
            previous, completed_work = prior.contributions, prior.completed_work
        confirmed = {c.participant_id for c in previous if c.work_id in completed_work}
        active = set(request.participants)
        all_participants = set(self._participants)
        if active & confirmed:
            raise DataflowError('INVALID_CONTRACT', 'Previously confirmed work cannot join a new active cut')
        if type(residency) is dict and residency.get('schema') == 'demiflow.durable_residency.v3':
            from .residency import validate_work_residency
            validate_work_residency(self._physical, request, residency, confirmed_image=self._last_image)
            if not active and (not request.final or confirmed != all_participants):
                raise DataflowError('FENCED', 'Empty work residency lacks actual confirmed completion')
            return tuple(c for c in previous if c.participant_id not in active)
        if not active and (not request.final or residency is not None or confirmed != all_participants):
            raise DataflowError('INVALID_CONTRACT', 'Empty final cut requires all work previously confirmed')
        if residency is None:
            if active != all_participants - confirmed:
                raise DataflowError('INVALID_CONTRACT', 'Whole cut omitted work without prior ACKed completion')
            return tuple(c for c in previous if c.participant_id in confirmed)
        if type(residency) is not dict or residency.get('schema') not in (FINITE_SCHEMA, FINITE_WAVE_SCHEMA, *SCHEMAS):
            raise DataflowError('INVALID_CONTRACT', 'Whole cut has invalid phase residency')
        try:
            phase = set(participant_ids(self._physical, member_partitions(self._physical, residency, 'active')))
        except (AttributeError, KeyError, TypeError) as exc:
            raise DataflowError('INVALID_CONTRACT', 'Whole cut has invalid phase membership') from exc
        if residency['schema'] == FINITE_WAVE_SCHEMA:
            unstarted = finite_pending_participants(self._physical, residency, error_code='INVALID_CONTRACT')
            previous_ids = {c.participant_id for c in previous}
            if (unstarted & (active | previous_ids) or not previous_ids - confirmed <= active
                    or active != phase - confirmed - unstarted):
                raise DataflowError('INVALID_CONTRACT',
                    'Finite wave omitted unfinished work or changed its explicit pending membership')
        elif active != phase - confirmed:
            raise DataflowError('INVALID_CONTRACT', 'Whole cut omitted active phase work without prior ACKed completion')
        return tuple(c for c in previous if c.participant_id not in active)

    def _validate_work_membership(self, request):
        from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA
        self._validate_works(request.work_specs.values(), plan_revision=request.plan_revision,
                             allow_chunks=request.schema == CUT_SCHEMA)

    def _validate_works(self, works, *, plan_revision, allow_chunks):
        from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
        works = tuple(works)
        stages = {stage.stage_id: stage for stage in self._physical.stages}
        splits = {}
        for split in self._physical.splits:
            splits.setdefault(split.source_id, []).append(split)
        for work in works:
            if work.chunk is not None:
                from demiflow.execution.contracts.chunk_work import validate_chunk_work
                if not allow_chunks:
                    raise DataflowError('FENCED', 'Chunk membership requires its explicit cut version')
                validate_chunk_work(work, action_id=self._action.action_id, plan_revision=plan_revision,
                    stages=self._physical.stages, splits=self._physical.splits,
                    policies=self._physical.chunk_policies, bounds=self._physical.bounds)
                continue
            stage = stages.get(work.stage_id)
            if (stage is None or work.partition_id not in stage.partitions
                    or work.work_id != compute_whole_work_id(self._action.action_id,
                        plan_revision, work.stage_id, work.partition_id)):
                raise DataflowError('FENCED', 'Cut work differs from its sealed whole partition')
            expected = {split.split_id for occurrence in stage.occurrences
                for index, split in enumerate(splits.get(occurrence, ()))
                if stage.partitions[index % len(stage.partitions)] == work.partition_id}
            if set(work.source_split_ids) != expected:
                raise DataflowError('FENCED', 'Cut work sources differ from its sealed split assignment')
            self._whole_input_facts(work, retained=works)

    def validate_whole_work_inputs(self, work, *, image=None):
        """Validate fixed whole inputs before 03 asks for a current work epoch.

        This returns the unchanged original work, not dispatch authority. A
        restored work must come from this coordinator's exact verified image;
        its original LocalBoundary remains the only remaining-input cursor.
        """
        from demiflow.execution.contracts.dataflow import PartitionWork
        with self._lock:
            self._check_open()
            if type(work) is not PartitionWork or work.chunk is not None:
                raise DataflowError('INVALID_CONTRACT', 'Whole input admission requires the original whole work')
            if image is not None:
                members = self.recovery_members(image, bounds=self._physical.bounds,
                    deadline=time.monotonic() + self._physical.bounds.timeout_ms / 1000)
                if not any(member['work'] == work for member in members):
                    raise DataflowError('FENCED', 'Whole restore input differs from its authenticated remaining work')
            elif self._last_image is not None and (work.work_id in self._last_image.cut.work_specs
                    or work.work_id in self._last_image.completed_work):
                raise DataflowError('FENCED', 'Previously captured whole work requires its original restore image')
            self._validate_works((work,), plan_revision=self._physical.plan_revision, allow_chunks=False)
            return work

    def _pending_control_values(self):
        # 16 measures only closed DTOs/containers. Project our own small shells
        # explicitly; never traverse stores, locks or futures.
        result = []
        for p in self._pending.values():
            captures = tuple((c.capture_id, c.role, c.request, c.logical_unit,
                              c.work_ids, c.native_binding) for c in p.captures.values())
            holds = tuple((h.ref, h.owner, h.allocation_scope_id, h.receipt) for h in p.owned_refs.values())
            projection = p.chunk_projection
            projected = (None if projection is None else (projection.request, projection.contributions,
                projection.completions, projection.boundaries, projection.original_request,
                projection.original_contributions, projection.consumed_domains))
            result.append((p.request, p.initial_request, p.inherited, p.contributions,
                captures, p.capture_plans, p.saved_captures, p.captured_events,
                p.local_boundaries, p.boundary_digests, p.driver_completed, p.completed_captures,
                p.completion_contributions, p.gap_saved, p.gap_adopted, p.gap_saver_sets,
                p.pending_receipts, p.logical_units, p.digests, p.boots, holds, p.uncertain_refs,
                p.drained_outputs, p.memory_retirements, p.residency, projected))
        return tuple(result)

    def _whole_input_facts(self, work, *, retained=()):
        """Read original input carriers inside the same live control window."""
        from dataclasses import replace
        from demiflow.execution.contracts.control_memory import owned_control_memory
        from demiflow.execution.exchange.dataflow_channels import validate_whole_input_refs
        bounds = self._physical.bounds
        held = owned_control_memory((self._physical, self._last_image, work, retained,
            self._pending_control_values()), maximum=bounds.max_resident_bytes, unique=True)
        if held >= bounds.max_resident_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Whole input proof has no remaining workspace')
        return validate_whole_input_refs(work, physical=self._physical, store=self._store,
            bounds=replace(bounds, max_resident_bytes=bounds.max_resident_bytes - held))

    def _validate_whole_input_boundary(self, work, boundary):
        """Keep the fixed carrier and its original consumed/remaining coordinates.

        The reference is never replaced with an empty input or a newly assembled
        body. 11's boundary proof authenticates the cursor and gaps; 09 restores
        that same cursor before it can consume any remaining rows.
        """
        from demiflow.execution.contracts.local_boundary import checkpoint_block_matches
        if work.chunk is not None or not work.input_refs:
            return
        if boundary['work_id'] != work.work_id:
            raise DataflowError('FENCED', 'Whole input cursor belongs to another logical work')
        facts = self._whole_input_facts(work, retained=boundary)
        finite, deliveries = {}, {}
        for spec, _, complete, members in facts:
            if complete:
                for member in members:
                    finite[spec.edge_id, member.partition_id] = member
            else:
                for payload in members:
                    deliveries[payload['delivery_id']] = payload
        for item in (*boundary['inputs'], *boundary['pending_inputs'], *boundary['gaps']):
            stream, coverage = item['stream'], item['coverage']
            if stream['kind'] != 'edge':
                continue
            if coverage['kind'] == 'finite':
                member = finite.get((stream['edge_id'], stream['producer_partition']))
                if (member is None or stream['target_partition'] != work.partition_id
                        or stream['route_epoch'] != member.generation
                        or ArtifactRef(**coverage['manifest_ref']) != member.manifest_ref
                        or any(end > member.last_sequence + 1 for _, end in coverage['ranges'])):
                    raise DataflowError('FENCED', 'Whole finite cursor changed its frozen input scope or range')
            elif coverage['kind'] == 'edge':
                for block in coverage['blocks']:
                    original = deliveries.get(block['delivery_id'])
                    if original is None:
                        continue  # Live streaming inputs remain in the original boundary proof.
                    expected = dict(delivery_id=original['delivery_id'],
                        block_id=original['block']['block_id'], row_count=original['block']['row_count'],
                        first_route_sequence=original['first_route_sequence'],
                        last_route_sequence=original['last_route_sequence'], rows=block['rows'])
                    if (any(stream[name] != original[name] for name in
                            ('edge_id', 'producer_partition', 'target_partition', 'route_epoch'))
                            or not checkpoint_block_matches(block, expected)):
                        raise DataflowError('FENCED', 'Whole parked cursor changed its original delivery')

    # -- D003 -------------------------------------------------------------
    def contribute(self, contribution: CutContribution) -> None:
        from demiflow.execution.contracts.dataflow import DrainedDomainOutput
        if type(contribution) is DrainedDomainOutput:
            from .drained import contribute
            with self._lock:
                self._check_open()
                contribute(self, contribution)
            return
        if isinstance(contribution, CutContribution) and contribution.local_boundary_ref is not None:
            raise DataflowError('FENCED', 'Local boundary requires the authenticated saved capture path')
        self._contribute(contribution)

    def _contribute(self, contribution: CutContribution) -> None:
        with self._lock:
            self._check_open()
            if not isinstance(contribution, CutContribution):
                raise DataflowError("INVALID_CONTRACT", "contribute requires a CutContribution")
            pending = self._pending.get(contribution.cut_id)
            if pending is None or pending.aborted:
                raise DataflowError("INVALID_CONTRACT", "Contribution for an unknown or aborted cut")
            if contribution.participant_id not in pending.request.participants:
                raise DataflowError("INVALID_CONTRACT", "Contribution from a non-participant")
            if contribution.final != pending.request.final:
                raise DataflowError('INVALID_CONTRACT', 'Contribution finality differs from its cut')
            if contribution.local_boundary_ref is not None and contribution.work_id not in pending.local_boundaries:
                raise DataflowError('FENCED', 'Local boundary requires the authenticated saved capture path')
            if pending.request.work_specs is not None:
                self._validate_contribution_owner(pending.request, contribution)
                if (contribution.completion_ref is not None
                        and pending.completion_contributions.get(contribution.participant_id) != contribution):
                    raise DataflowError('INVALID_CONTRACT', 'Completion requires contribute_completion validation')
            if type(contribution.boot_id) is not str or not contribution.boot_id:
                raise DataflowError("FENCED", "Contribution must carry the current boot identity")
            prior_boot = pending.boots.get(contribution.participant_id)
            if prior_boot is not None and prior_boot != contribution.boot_id:
                raise DataflowError("FENCED",
                                    "Participant contributed from a different boot in one cut")
            self._validate_contribution_bounds(contribution)
            digest = _contribution_digest(contribution, bounds=self._physical.bounds)
            prior_digest = pending.digests.get(contribution.participant_id)
            if prior_digest is not None:
                if prior_digest == digest:
                    return  # same cut, same content: idempotent
                raise DataflowError("INVALID_CONTRACT",
                                    "Conflicting contribution content for one participant")
            if pending.request.work_specs is not None:
                self._retain_contribution(pending, contribution)
            pending.contributions[contribution.participant_id] = contribution
            pending.digests[contribution.participant_id] = digest
            pending.boots[contribution.participant_id] = contribution.boot_id

    def _validate_contribution_owner(self, request, contribution):
        from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA, CONTRIBUTION_SCHEMA, participant
        work = request.work_specs.get(contribution.work_id)
        owner = request.work_assignments.get(contribution.work_id)
        if (contribution.schema not in ((CONTRIBUTION_SCHEMA,) if request.schema == CUT_SCHEMA else
                ('demiflow.dataflow_cut_contribution.v4', 'demiflow.dataflow_cut_contribution.v5',
                 'demiflow.dataflow_cut_contribution.v7'))
                or work is None or owner != (contribution.allocation_id,
                    contribution.boot_id, contribution.assignment_epoch)
                or contribution.participant_id != participant(work) or contribution.chunk != work.chunk):
            raise DataflowError('FENCED', 'Contribution differs from frozen work ownership')
        if {cursor.split_id for cursor in contribution.sources} != set(work.source_split_ids):
            raise DataflowError('FENCED', 'Contribution sources differ from its assigned work')

    def _read_completion(self, request, ref):
        return self._validate_completion_owner(request, self._decode_completion_ref(ref))

    def _decode_completion_ref(self, ref):
        from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
        from demiflow.execution.contracts.dataflow_codec import decode_wire
        _validate_ref(ref, what='work completion')
        if ref.media_type != WORK_COMPLETION_MEDIA:
            raise DataflowError('CORRUPT_ARTIFACT', 'Completion reference has an unexpected media type')
        bounds = self._physical.bounds
        if ref.size_bytes > bounds.max_control_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Work completion exceeds the control envelope')
        return decode_wire(b''.join(self._store.read(ref, max_bytes=bounds.max_control_bytes)),
                           type_name='WorkCompletion', bounds=bounds)

    def _validate_completion_owner(self, request, value):
        context = self._action.context
        work = request.work_specs.get(value.work_id) if request.work_specs is not None else None
        if (work is None or value.run_id != context.ref.run_id
                or value.action_id != self._action.action_id or value.attempt != context.attempt
                or value.fence != self._fence or value.plan_id != self._physical.plan_id
                or value.plan_revision != request.plan_revision
                or (value.stage_id, value.partition_id, value.chunk) != (work.stage_id, work.partition_id, work.chunk)
                or request.work_assignments.get(value.work_id)
                    != (value.allocation_id, value.boot_id, value.assignment_epoch)
                or {cursor.split_id for cursor in value.sources} != set(work.source_split_ids)):
            raise DataflowError('FENCED', 'Completion differs from its frozen work and original run authority')
        from .satisfaction import validate as validate_satisfaction
        validate_satisfaction(self, value, require=True)
        from .satisfaction import all_facts
        for fact in all_facts(value):
            if fact['kind'] == 'downstream_satisfied':
                from .downstream_satisfaction import validate as validate_downstream
                validate_downstream(self, value, fact, self._boundary_graph(retained=value), cut=request)
        from .satisfaction import satisfied_source_splits
        directed_stops = satisfied_source_splits(value)
        deferred_terminal = (request.schema == 'demiflow.dataflow_cut_request.v5'
            and value.schema in ('demiflow.work_completion.v3', 'demiflow.work_completion.v4', 'demiflow.work_completion.v5')
            and value.completion_reason == 'terminal_satisfied' and value.terminal_stop_digest is not None)
        if request.final and not deferred_terminal and any(
                not cursor.end_of_input and cursor.split_id not in self._operator_complete
                and cursor.split_id not in directed_stops for cursor in value.sources):
            raise DataflowError('INVALID_CONTRACT', 'Final work completion lacks source or downstream completion proof')
        if (value.schema in ('demiflow.work_completion.v3', 'demiflow.work_completion.v4', 'demiflow.work_completion.v5') and value.source_window_usage
                and not work.source_split_ids):
            raise DataflowError('FENCED', 'Source usage belongs to a completed work with no source splits')
        # A non-final terminal_satisfied prefix is admitted only by the trusted
        # driver after checking its actual terminal demand; it never proves EOF.
        return value

    def contribute_completion(self, cut_id: str, completion_ref: ArtifactRef) -> CutContribution:
        """Bind already held natural completion to this cut without rewriting it.

        The driver authenticates completion and any early-stop authority before
        this call. An earlier legal snapshot wins; otherwise verified channel
        frontiers get new cut wrappers and the original closure is fully held.
        This records evidence, without publishing output or releasing a worker.
        """
        from demiflow.execution.exchange.dataflow_channels import bind_completion_channels
        from demiflow.execution.contracts.checkpoint import artifact_json
        with self._lock:
            self._check_open()
            pending = self._pending.get(cut_id)
            if pending is None or pending.aborted or pending.request.work_specs is None:
                raise DataflowError('INVALID_CONTRACT', 'Completion requires a live cut with explicit work ownership')
            value = self._read_completion(pending.request, completion_ref)
            prior = pending.contributions.get(value.participant_id)
            if prior is not None:
                if prior.completion_ref is not None and prior.completion_ref != completion_ref:
                    raise DataflowError('FENCED', 'Completion changed its already adopted original evidence')
                return prior
            from .chunk_completion import is_source_completion
            if is_source_completion(value):
                raise DataflowError('CAPACITY_PENDING', 'Source completion requires its original registered driver save')
            if value.chunk is not None:
                from .chunk_completion import contribute
                return contribute(self, pending, value, completion_ref)
            contribution = pending.completion_contributions.get(value.participant_id)
            if contribution is not None and contribution.completion_ref != completion_ref:
                raise DataflowError('INVALID_CONTRACT', 'Whole work completion changed while its cut was adopting it')
            if contribution is None:
                complete_boundary = value.schema in ('demiflow.work_completion.v2', 'demiflow.work_completion.v3', 'demiflow.work_completion.v4', 'demiflow.work_completion.v5')
                local_ref = None
                if complete_boundary:
                    from demiflow.execution.exchange.local_capture import bind_completed_boundary
                    if pending.storage_key is not None and pending.publication_store is None:
                        pending.publication_store = self._store.for_checkpoint(pending.storage_key)
                    # Ordinary synchronous whole cuts already write through
                    # the original driver store and its run admission. A local
                    # capture candidate instead spends only its registered P.
                    completion_store = pending.publication_store or self._store
                    local_ref, local, digest = bind_completed_boundary(value, cut=pending.request,
                        work=pending.request.work_specs[value.work_id], graph=self._boundary_graph(),
                        physical=self._physical, store=completion_store, bounds=self._physical.bounds)
                    document({**{key: thaw_json(item) for key, item in pending.local_boundaries.items()},
                              value.work_id: thaw_json(local)}, self._physical.bounds.max_state_bytes)
                    old = pending.local_boundaries.get(value.work_id)
                    if old is not None and (old != local or pending.boundary_digests[value.work_id] != digest):
                        raise DataflowError('FENCED', 'Completed boundary changed its original saved facts')
                    pending.local_boundaries[value.work_id], pending.boundary_digests[value.work_id] = local, digest
                channels = bind_completion_channels(value, cut=pending.request, physical=self._physical,
                    store=completion_store if complete_boundary else self._store, bounds=self._physical.bounds)
                contribution = CutContribution(cut_id=cut_id, participant_id=value.participant_id,
                    boot_id=value.boot_id, sources=value.sources, operator_states=value.operator_states,
                    channels={key: artifact_json(ref) for key, ref in channels.items()},
                    buffers=value.buffers, effects=value.effects, sinks=value.sinks,
                    final=pending.request.final, schema=('demiflow.dataflow_cut_contribution.v7'
                        if complete_boundary else 'demiflow.dataflow_cut_contribution.v4'),
                    work_id=value.work_id, allocation_id=value.allocation_id,
                    assignment_epoch=value.assignment_epoch, chunk=value.chunk, completion_ref=completion_ref,
                    local_boundary_ref=local_ref)
                pending.completion_contributions[value.participant_id] = contribution
            self._contribute(contribution)
            return contribution

    def _contribution_roots(self, contribution):
        roots = set(contribution.operator_states.values()) | set(contribution.buffers)
        roots.update(contribution.effects)
        roots.update(contribution.sinks.values())
        roots.update(_artifact_from_json(dict(value)) for value in contribution.channels.values())
        if contribution.completion_ref is not None:
            roots.add(contribution.completion_ref)
        if contribution.local_boundary_ref is not None:
            roots.add(contribution.local_boundary_ref)
        for cursor in contribution.sources:
            roots.update(cursor.pending_refs)
            if cursor.lease_ref is not None:
                roots.add(cursor.lease_ref)
        return roots

    def _retain_contribution(self, pending, contribution):
        roots = self._contribution_roots(contribution)
        if len(roots | pending.owned_refs.keys() | pending.uncertain_refs) > _MAX_CONTRIBUTION_REFS:
            raise DataflowError('BUDGET_EXCEEDED', 'Cut material roots exceed their original metadata bound')
        for ref in roots:
            self._retain_pending_root(pending, ref)

    def _retain_pending_root(self, pending, ref, *, store=None):
        if ref in pending.owned_refs:
            return
        if len(pending.owned_refs.keys() | pending.uncertain_refs | {ref}) > _MAX_CONTRIBUTION_REFS:
            raise DataflowError('BUDGET_EXCEEDED', 'Cut material roots exceed their original metadata bound')
        # Keep uncertain acquisitions for reconciliation, including final roots
        # first produced by sink.prepare. They are not completed custody receipts.
        pending.uncertain_refs.add(ref)
        reply = (self._store if store is None else store).retain_closure(ref, owner=pending.request.cut_id)
        if reply.present is not True or reply.charged_bytes != 0:
            raise DataflowError('UNKNOWN_EFFECT', 'Cut has not fully adopted its original material closure')
        # The original receipt wire has no scope field. Only this exact complete
        # journal owner/root lookup may supply it; absence is never run-wide None.
        scope = self._commit.journal.closure_scope(ref, owner=pending.request.cut_id)
        pending.owned_refs[ref] = _RetainedRoot(ref, pending.request.cut_id, scope, reply)
        pending.uncertain_refs.remove(ref)

    def _associate_pending_material(self, pending, commit_id):
        from dataclasses import asdict
        if pending.uncertain_refs:
            raise DataflowError('UNKNOWN_EFFECT', 'Pending commit still has unconfirmed material custody')
        # Freeze this candidate's complete root set before handing it to the
        # same native intent. No caller-supplied leaf list can replace 15's proof.
        for hold in tuple(pending.owned_refs.values()):
            operation = identity(['pending-cut-hold-v1', self._action.action_id, hold.owner,
                                  commit_id, hold.allocation_scope_id, asdict(hold.ref)])
            reply = self._commit.journal.retain_artifact_closure(self._fence, hold.ref,
                owner=hold.owner, operation_id=operation, allocation_scope_id=hold.allocation_scope_id,
                bounds=self._physical.bounds, pending_commit_id=commit_id)
            if reply.operation_id != operation or reply.present is not True or reply.charged_bytes != 0:
                raise DataflowError('UNKNOWN_EFFECT', 'Original pending commit material handoff is not complete')
            pending.pending_receipts[hold.ref] = reply

    def _validate_contribution_bounds(self, contribution: CutContribution) -> None:
        refs = 0
        if contribution.completion_ref is not None:
            _validate_ref(contribution.completion_ref, what='completion'); refs += 1
        if contribution.local_boundary_ref is not None:
            _validate_ref(contribution.local_boundary_ref, what='local boundary'); refs += 1
        for ref in contribution.operator_states.values():
            _validate_ref(ref, what="operator state"); refs += 1
        for ref in contribution.buffers:
            _validate_ref(ref, what="buffer"); refs += 1
        for ref in contribution.effects:
            _validate_ref(ref, what="effect"); refs += 1
        for ref in contribution.sinks.values():
            _validate_ref(ref, what="prepared sink"); refs += 1
        for value in contribution.channels.values():
            _validate_ref(_artifact_from_json(dict(value)), what='channel'); refs += 1
        for cursor in contribution.sources:
            if cursor.lease_ref is not None:
                _validate_ref(cursor.lease_ref, what="source lease"); refs += 1
            for ref in cursor.pending_refs:
                _validate_ref(ref, what="pending source"); refs += 1
        if refs > _MAX_CONTRIBUTION_REFS:
            raise DataflowError("BUDGET_EXCEEDED", "Contribution reference count exceeds budget")
        if len(contribution.sinks) > MAX_SINKS:
            raise DataflowError("BUDGET_EXCEEDED", "Contribution sink count exceeds budget")
        # Channel snapshots must be bounded JSON, never live handles.
        document({k: dict(v) for k, v in contribution.channels.items()},
                 self._physical.bounds.max_state_bytes)
        from demiflow.execution.contracts.dataflow_codec import encode_wire
        # Include framing and JSON escaping in the exact control ceiling before
        # computing the digest or acquiring any material owner.
        encode_wire(contribution, type_name='CutContribution', bounds=self._physical.bounds)

    # -- D004 -------------------------------------------------------------
    def _require_capture_scope(self, pending):
        if pending.storage_key is None:
            return
        registered = {capture.logical_unit for capture in pending.captures.values()
                      if capture.role == 'business'}
        completed = set()
        for participant, value in pending.completion_contributions.items():
            work = pending.request.work_specs.get(value.work_id)
            if (pending.contributions.get(participant) is value
                    and value.schema == 'demiflow.dataflow_cut_contribution.v7'
                    and value.local_boundary_ref is not None and value.completion_ref is not None
                    and value.work_id in pending.local_boundaries
                    and value.work_id in pending.boundary_digests
                    and work is not None and work.chunk is None):
                # Synchronous natural whole completion has already saved its
                # full boundary through the original candidate. It owns no
                # live Worker capture and needs no invented registration.
                completed.add((work.stage_id, work.partition_id))
        required = {(unit['stage_id'], unit['partition_id']) for unit in pending.logical_units.values()}
        inherited = self._final_inherited_units(pending)
        if pending.initial_request.schema == 'demiflow.dataflow_cut_request.v5' and pending.inherited:
            from .chunk_sources import validate
            inherited = {(pending.request.work_specs[key].stage_id,
                          pending.request.work_specs[key].partition_id) for key in validate(self, pending)}
        if registered | completed | (set(inherited) & required) != required:
            raise DataflowError('INVALID_CONTRACT', 'Cut logical scope lacks registered captures')

    def _verify_model_bindings(self, bindings, contributions, *, work_specs=None):
        """A cut authenticates the value identity of each participating model consumer."""
        if not self._physical.jobs:
            if bindings is not None:
                raise DataflowError('CORRUPT_ARTIFACT', 'Row-only cut has unexpected model bindings')
            return
        from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_whole_work_id
        from demiflow.execution.contracts.recovery_contract import identity
        consumers = {e.consumer for e in self._physical.value_edges if e.input_port == 'model'}
        stages = {stage.stage_id: stage for stage in self._physical.stages}
        if work_specs is None:
            if any(c.work_id is not None or c.chunk is not None for c in contributions):
                raise DataflowError('CORRUPT_ARTIFACT', 'Model consumer has no original work membership')
            observed = {c.participant_id for c in contributions}
            participating = {s.stage_id for s in stages.values()
                             if any(compute_participant_id(s.stage_id, p) in observed for p in s.partitions)}
        else:
            # Chunk participants include the chunk identity; matching a whole
            # stage/partition participant would silently omit their model use.
            whole = {compute_whole_work_id(self._action.action_id, self._physical.plan_revision,
                        s.stage_id, p): s.stage_id for s in stages.values() for p in s.partitions}
            participating = set()
            for value in contributions:
                work = work_specs.get(value.work_id)
                stage_id = work.stage_id if work is not None else (
                    whole.get(value.work_id) if value.chunk is None else None)
                if stage_id not in stages:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Model consumer lacks its sealed work stage')
                participating.add(stage_id)
        required = {occurrence for stage_id in participating & consumers
                    for occurrence in stages[stage_id].occurrences}
        if type(bindings) is not dict or required != set(bindings):
            raise DataflowError('CORRUPT_ARTIFACT', 'Cut model membership differs from its contributing stages')
        for occurrence, digest in bindings.items():
            expected = self._action.context.journal.source_binding(
                identity(['prediction', self._action.action_id, occurrence]))
            if (type(digest) is not str or len(digest) != 64 or set(digest) - set('0123456789abcdef')
                    or expected != {'model_digest': digest}):
                raise DataflowError('CORRUPT_ARTIFACT', 'Cut model digest differs from original action binding')

    def commit(self, cut_id: str, *, sinks, model_bindings=None, preflight_receipts=None) -> RecoveryImage:
        from demiflow.execution.outputs.combine import combine_prepared_sinks
        from .drained import confirmed_work
        with self._lock:
            self._check_open()
            pending = self._pending.get(cut_id)
            if pending is None or pending.aborted:
                raise DataflowError("INVALID_CONTRACT", "commit of an unknown or aborted cut")
            if pending.preparation_uncertain:
                raise DataflowError('UNKNOWN_EFFECT',
                    'Original candidate preparation has no confirmed exit; recovery is required')
            self._require_capture_scope(pending)
            request = pending.request
            inherited_members = {c.participant_id for c in pending.inherited}
            missing = [p for p in request.participants if p not in pending.contributions and p not in inherited_members]
            if missing:
                raise DataflowError("INVALID_CONTRACT",
                                    "cut is incomplete; missing participants: " + ",".join(sorted(missing)))
            fresh = tuple(pending.contributions[p] for p in request.participants if p not in inherited_members)
            contributions = pending.inherited + fresh
            current_work = request.work_specs is not None
            from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA
            chunk_cut = request.schema == CUT_SCHEMA
            projection = None
            if chunk_cut:
                from .chunk_projection import project_candidate, make_image, verify_ranges, boundary_proof_for
                if pending.publication_store is None:
                    pending.publication_store = self._store.for_checkpoint(pending.storage_key)
                if pending.chunk_projection is None:
                    pending.chunk_projection = project_candidate(self, pending, store=pending.publication_store)
                projection = pending.chunk_projection
                request, contributions = projection.request, projection.contributions
                boundary_proof = boundary_proof_for(projection, physical=self._physical,
                    action_id=self._action.action_id, digests=pending.boundary_digests)
            else:
                if current_work:
                    self._validate_whole_candidate(pending, fresh)
                boundary_proof = (self._prove_local_candidate(pending)
                    if any(c.local_boundary_ref is not None for c in contributions) else None)
            drained_members, terminal_splits = {}, set()
            if chunk_cut:
                from .drained import validate_outputs, satisfied_domains
                drained_members = validate_outputs(self, request, projection.completions,
                    pending.drained_outputs, store=pending.publication_store)
                if request.final:
                    for domain in satisfied_domains(self, request, pending.drained_outputs):
                        terminal_splits.update(self._physical.chunk_policies[domain].source_split_ids)
            # State images are external artifacts, but moving them out of the
            # carrier must not multiply the original whole-cut state ceiling.
            # Packed images and shared-owner aliases count their physical bytes
            # once; inherited phase contributions remain part of this image.
            refs = {ref for c in contributions for ref in c.operator_states.values()}
            if sum(ref.size_bytes for ref in refs) > self._physical.bounds.max_state_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Aggregate checkpoint state exceeds max_state_bytes')
            if request.final and not chunk_cut and {c.participant_id for c in contributions} != set(self._participants):
                raise DataflowError("INVALID_CONTRACT", "final cut lacks actual contributions from every stage")
            if request.final:
                for contribution in contributions:
                    from .satisfaction import satisfied_source_splits
                    directed_stops = (satisfied_source_splits(self._read_boundary_completion(contribution))
                                      if contribution.completion_ref is not None else ())
                    for cursor in contribution.sources:
                        if (not cursor.end_of_input and cursor.split_id not in self._operator_complete
                                and cursor.split_id not in terminal_splits and cursor.split_id not in directed_stops
                                and cursor.split_id in {s.split_id for s in self._physical.splits}):
                            raise DataflowError("INVALID_CONTRACT",
                                                "final cut committed without full source EOI")
            self._verify_model_bindings(model_bindings, contributions, work_specs=request.work_specs)
            source_vector = self._merge_source_vector(contributions)
            if chunk_cut:
                from .memory_retirement import compact as compact_memory
                projection = compact_memory(self, pending, projection)
                request, contributions = projection.request, projection.contributions
                image = make_image(projection, commit_id='0' * 64, source_vector=source_vector,
                    confirmed={}, model_bindings=model_bindings, bounds=self._physical.bounds,
                    drained_outputs=pending.drained_outputs)
                verify_ranges(image, boundaries=projection.boundaries, completions=projection.completions,
                    physical=self._physical, store=self._store, bounds=self._physical.bounds)
                from .chunk_consumed import compact
                projection, digests = compact(self, pending, projection)
                request, contributions = projection.request, projection.contributions
                boundary_proof = boundary_proof_for(projection, physical=self._physical,
                    action_id=self._action.action_id, digests=digests)
            else:
                image = RecoveryImage(commit_id="0" * 64, cut=request, contributions=contributions,
                                      confirmed_sinks={}, source_vector=source_vector)
            position = source_vector_position(image, action_id=self._action.action_id)
            if current_work:
                # Only the existing state participant ID is predeclared.
                states = {_CUT_STATE_KEY: {'schema': _WHOLE_CUT_STATE_SCHEMA}}
            else:
                carrier = {"schema": _CUT_STATE_SCHEMA,
                    SOURCE_VECTOR_KEY: [_cursor_json(c) for c in source_vector],
                    "cut": _cut_json(request, bounds=self._physical.bounds),
                    "contributions": [_contribution_json(c, bounds=self._physical.bounds) for c in contributions],
                }
                if self._physical.jobs:
                    carrier["model_bindings"] = model_bindings
                if pending.residency is not None:
                    carrier["residency"] = pending.residency
                states = {_CUT_STATE_KEY: carrier}
            outputs = {}
            publication_store, checkpoint = self._store, None
            if pending.storage_key is not None:
                if pending.publication_store is None:
                    pending.publication_store = self._store.for_checkpoint(pending.storage_key)
                publication_store = pending.publication_store
                checkpoint = publication_store.checkpoint_context()
                sinks = {key: sink.with_checkpoint_store(publication_store) for key, sink in sinks.items()}
            use_cumulative = (current_work or self._physical.jobs or pending.residency is not None and
                pending.residency.get('schema') in ('demiflow.durable_residency.v1', 'demiflow.durable_residency.v2', 'demiflow.durable_residency.v3'))
            # The existing whole-partition combiner operates on cumulative
            # manifests. A retired worker still owns its original part.
            sink_contributions = contributions if use_cumulative else fresh
            publication_work = self._publication_work(request, sink_contributions)
            graph = self._boundary_graph()
            declared = {node.occurrence_id: node.kernel.configuration.get('sink_id', node.kernel.kind)
                        for node in graph.nodes if node.kind == 'terminal'}
            stage_sinks = {stage.stage_id: {declared[occ] for occ in stage.occurrences if occ in declared}
                           for stage in self._physical.stages}
            for contribution in sink_contributions:
                work = publication_work[contribution.work_id]
                if set(contribution.sinks) != stage_sinks[work.stage_id]:
                    raise DataflowError('FENCED', 'Output contribution omits or adds a sealed terminal, including empty output')
            for sink_id, sink in sinks.items():
                covered = drained_members.get(sink_id, frozenset())
                members = tuple(c for c in sink_contributions
                    if sink_id in stage_sinks[publication_work[c.work_id].stage_id] and c.work_id not in covered)
                expected_work = {key: work for key, work in publication_work.items()
                                 if sink_id in stage_sinks[work.stage_id] and key not in covered}
                refs = tuple(c.sinks[sink_id] for c in members)
                prefix = None if self._last_image is None else self._last_image.confirmed_sinks.get(sink_id)
                drained = tuple(output for output in pending.drained_outputs if output.sink_id == sink_id)
                if not expected_work and prefix is None and not drained:
                    # Earlier residency phases have real recovery state but no
                    # terminal work yet. They cannot invent an empty output.
                    continue
                manifest = combine_prepared_sinks(refs, sink_id=sink_id, store=publication_store,
                    bounds=self._physical.bounds, expected_work=expected_work, confirmed_prefix=prefix,
                    drained_outputs=drained,
                    confirmed_work_outputs=confirmed_work(self, expected_work, sink_id) if chunk_cut else None)
                outputs[sink_id] = (sink, {**manifest, "final": request.final})
            prepared_sinks = {key: value[0] for key, value in outputs.items()}
            finalize_states = None
            if current_work:
                from demiflow.execution.contracts.dataflow_codec import encode_wire
                import json

                def finalize_states(context, prepared):
                    # This original handoff is reached only after every actual
                    # sink.prepare has returned. Before it, pending/no prepared
                    # journal state cannot prove that preparation cleaned up.
                    pending.preparation_uncertain = False
                    confirmed = self._confirmed_sinks(thaw_json(prepared), prepared_sinks)
                    image = (make_image(projection, commit_id=context.commit_id, source_vector=source_vector,
                        confirmed=confirmed, model_bindings=model_bindings, bounds=self._physical.bounds,
                        drained_outputs=pending.drained_outputs)
                        if chunk_cut else self._project_whole_image(context.commit_id, request, contributions,
                            source_vector, confirmed, model_bindings, pending.residency, store=publication_store))
                    from .downstream_satisfaction import image_material
                    from dataclasses import replace
                    r4_roots = image_material(self, image, require_roots=False)
                    if r4_roots:
                        image = replace(image, material_roots=tuple(set(image.material_roots) | set(r4_roots)))
                    self._validate_whole_residency(image, pending.residency, recovering=False)
                    self._verify_whole_material(image)
                    # Already completed members own no live Worker capture
                    # handle. Only an authenticated captured event requires a
                    # Worker receipt; driver save completion is a separate fact.
                    if boundary_proof is not None and pending.captured_events:
                        if preflight_receipts is None:
                            raise DataflowError('INVALID_CONTRACT',
                                'Live capture publication requires original full receipt preflight')
                    if preflight_receipts is not None:
                        preflight_receipts(image, boundary_proof)
                    # Final sink descriptors and inherited roots join the same
                    # original candidate hold before the prepared handoff.
                    for ref in image.material_roots:
                        self._retain_pending_root(pending, ref)
                    previous = self._last_image
                    inherited_evidence = (set(previous.material_roots) | set(previous.evidence_refs)
                                          if previous is not None else set())
                    for ref in image.evidence_refs:
                        if ref not in inherited_evidence:
                            self._retain_pending_root(pending, ref)
                    self._associate_pending_material(pending, context.commit_id)
                    frame = json.loads(encode_wire(image, type_name='RecoveryImage', bounds=self._physical.bounds))
                    return {_CUT_STATE_KEY: {
                        'schema': _WHOLE_CUT_STATE_SCHEMA, 'run_id': self._action.context.ref.run_id,
                        'action_id': self._action.action_id,
                        'attempt': self._action.context.attempt, 'fence': self._fence,
                        'plan_id': self._physical.plan_id, 'image': frame,
                        'residency': pending.residency,
                    }}

            try:
                if current_work:
                    pending.preparation_uncertain = True
                fact = self._commit.commit(request.sequence, outputs=outputs,
                                           position=position, states=states, finalize_states=finalize_states,
                                           acknowledge=None, checkpoint=checkpoint)
                pending.preparation_uncertain = False
            except UnresolvedCommit as exc:
                from demiflow.execution.contracts.dataflow_errors import DataflowUnresolvedCommit
                if isinstance(exc, DataflowUnresolvedCommit):
                    raise
                raise DataflowUnresolvedCommit(str(exc)) from exc
            except ExecutionBudgetExceeded:
                raise
            except RecoveryContractError as exc:
                raise DataflowError("INVALID_CONTRACT", str(exc)) from exc
            if current_work:
                image, _ = self._read_whole_image(fact, self._read_carrier(fact), sinks)
                if image.cut != request or image.contributions != contributions:
                    raise DataflowError('CORRUPT_ARTIFACT', 'ACKed recovery image differs from the original candidate')
            else:
                confirmed = self._confirmed_sinks(fact['prepared']['sinks'], prepared_sinks)
                image = RecoveryImage(commit_id=fact["commit_id"], cut=request,
                                      contributions=contributions, confirmed_sinks=confirmed,
                                      source_vector=source_vector, model_bindings=model_bindings)
            # Queue settlement is the native finalize fact; only verify it, never re-ACK.
            ack_source_claims(image, action=self._action)
            if current_work:
                expected = self._last_image.commit_id if self._last_image is not None else None
                # A concurrent generation is a conflict, never a new expected
                # value inferred from the latest journal pointer.
                self._adopt_recovery_generation(image, expected)
            self._record_eoi(contributions)
            self._close_storage(pending)
            self._release_pending_material(pending)
            if self._retire_storage(pending):
                del self._pending[cut_id]
            self._last_acked_sequence = request.sequence
            self.residency = pending.residency
            self._last_image = image
            context = self._action.context
            self._last_image_origin = ((context.ref.run_id, context.attempt, self._fence)
                                       if current_work else None)
            self._recovered_residency_digest = None
            self._last_boundary_proof = boundary_proof
            return image

    def _publication_work(self, request, contributions):
        """Project authenticated work membership for 12; never infer new work.

        Earlier phases may no longer occur in the immediately prior active
        cut. An unchanged ACKed whole-work contribution still proves its
        sealed stage/partition identity, even while that phase is parked.
        These identity projections never recreate executable input assignments.
        """
        from demiflow.execution.contracts.dataflow import PartitionWork
        if request.plan_revision != self._physical.plan_revision:
            raise DataflowError('FENCED', 'Publication work differs from the original sealed plan revision')
        result = {}
        for value in contributions:
            work = (request.work_specs or {}).get(value.work_id)
            if work is None and self._last_image is not None:
                work = (self._last_image.cut.work_specs or {}).get(value.work_id)
            if work is None:
                if value.completion_ref is None:
                    from .recovery_members import origins, Workspace
                    prior = self._last_image
                    if prior is None or value not in prior.contributions:
                        raise DataflowError('INCOMPATIBLE_HISTORY', 'Output has no authenticated original work')
                    workspace = Workspace(self, self._physical.bounds,
                        time.monotonic() + self._physical.bounds.timeout_ms / 1000,
                        request, contributions, result)
                    original, _ = origins(self, prior, (value,), workspace=workspace)[value.work_id]
                    work = original['work']
                else:
                    completed = self._read_boundary_completion(value)
                    if completed.chunk is not None:
                        raise DataflowError('FENCED', 'Chunk output lacks its original frozen work projection')
                    work = PartitionWork('demiflow.partition_work.v1', completed.work_id,
                        completed.stage_id, completed.partition_id,
                        tuple(cursor.split_id for cursor in completed.sources), ())
            if work.work_id != value.work_id or (work.chunk is None) != (value.chunk is None):
                raise DataflowError('FENCED', 'Output contribution differs from its original work')
            if work.work_id in result and result[work.work_id] != work:
                raise DataflowError('FENCED', 'Output repeats a conflicting original work')
            result[work.work_id] = work
        return self._sort_publication_work(result)

    def _sort_publication_work(self, result):
        stages = {stage.stage_id: index for index, stage in enumerate(self._physical.stages)}
        partitions = {(stage.stage_id, partition): index for stage in self._physical.stages
                      for index, partition in enumerate(stage.partitions)}
        occurrences = {occ: index for index, occ in enumerate(
            occ for stage in self._physical.stages for occ in stage.occurrences)}
        domains = {key: min(occurrences[occ] for occ in policy.occurrences)
                   for key, policy in self._physical.chunk_policies.items()}
        def ordinal(pair):
            work = pair[1]
            if (work.stage_id, work.partition_id) not in partitions:
                raise DataflowError('FENCED', 'Output work is outside the sealed partition order')
            stage = self._physical.stages[stages[work.stage_id]]
            if work.chunk is None:
                return (occurrences[stage.occurrences[0]], -1, -1,
                        stages[work.stage_id], partitions[work.stage_id, work.partition_id])
            policy = self._physical.chunk_policies.get(work.chunk.domain_id)
            if (policy is None or work.chunk.split_ordinal >= len(policy.source_split_ids)
                    or policy.source_split_ids[work.chunk.split_ordinal] != work.chunk.start_cursor.split_id):
                raise DataflowError('FENCED', 'Output chunk is outside the sealed source split order')
            return (domains[work.chunk.domain_id], work.chunk.split_ordinal, work.chunk.chunk_ordinal,
                    stages[work.stage_id], partitions[work.stage_id, work.partition_id])
        return dict(sorted(result.items(), key=ordinal))

    def _adopt_recovery_generation(self, image, expected_previous):
        try:
            return self._commit.journal.advance_recovery_generation(self._fence,
                self._action.action_id, expected_previous, image.commit_id)
        except (RecoveryContractError, DataflowError, OSError, ValueError) as exc:
            from demiflow.execution.contracts.dataflow_errors import DataflowUnresolvedCommit
            raise DataflowUnresolvedCommit(
                'Checkpoint is ACKed; recovery generation awaits reconciliation with its original material held') from exc

    @staticmethod
    def _prepared_sinks(fact, sinks):
        """Select only original phase participants; missing or foreign IDs fail."""
        expected = fact['intent']['sinks']
        if (type(expected) is not list or len(expected) != len(set(expected))
                or not set(expected) <= set(sinks)
                or set(fact['prepared']['sinks']) != set(expected)
                or not set(fact['receipts']) <= set(expected)):
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint sink membership differs from its original intent')
        return {key: sinks[key] for key in expected}

    @staticmethod
    def _confirmed_sinks(prepared, sinks):
        from demiflow.execution.outputs.object_sink import row_preparation
        if set(prepared) != set(sinks):
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint sink membership differs from the original prepare')
        refs = {}
        for sink_id, sink in sinks.items():
            value = row_preparation(sink, prepared[sink_id])
            if type(value) is dict and 'ref' in value:
                refs[sink_id] = _artifact_from_json(value['ref'])
        return refs

    def _validate_whole_candidate(self, pending, fresh):
        prior = self._last_image
        fresh_completed = {item.work_id: item.completion_ref for item in fresh if item.completion_ref is not None}
        if any(pending.completion_contributions.get(c.participant_id) != c
               for c in fresh if c.completion_ref is not None):
            raise DataflowError('INVALID_CONTRACT', 'Cut contains an unauthenticated whole completion')
        inherited = {c.participant_id: c for c in pending.inherited}
        if inherited:
            if prior is None or prior.schema not in (RECOVERY_IMAGE_SCHEMA, 'demiflow.dataflow_recovery_image.v7'):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Inherited work lacks a prior whole recovery image')
            original = {c.participant_id: c for c in prior.contributions}
            if any(original.get(key) != value for key, value in inherited.items()):
                raise DataflowError('CORRUPT_ARTIFACT', 'Inherited work differs from the preceding ACK')
        completed = {c.work_id: c.completion_ref for c in pending.inherited if c.completion_ref is not None}
        completed.update(fresh_completed)
        if prior is not None and any(completed.get(work_id) != ref for work_id, ref in prior.completed_work.items()):
            raise DataflowError('INVALID_CONTRACT', 'Current cut cannot rerun or omit previously completed work')
        if pending.request.final and len(completed) != len(self._participants):
            raise DataflowError('INVALID_CONTRACT', 'Final whole cut lacks completion evidence for every work')

    def _project_whole_image(self, commit_id, cut, contributions, vector, confirmed, model_bindings, residency, *, store=None):
        from demiflow.execution.checkpoint.residency import residency_material_roots
        completed = {c.work_id: c.completion_ref for c in contributions if c.completion_ref is not None}
        resume = tuple(sorted(c.work_id for c in contributions
                              if c.cut_id == cut.cut_id and c.completion_ref is None))
        required = recovery_material_lower_bound(cut, contributions, vector, confirmed)
        required.update(residency_material_roots(residency))
        from .recovery_members import inherited_roots
        parked = tuple(c for c in contributions if c.cut_id != cut.cut_id and c.completion_ref is None)
        if parked:
            required.update(inherited_roots(self, parked,
                store=self._store if store is None else store, bounds=self._physical.bounds,
                deadline=time.monotonic() + self._physical.bounds.timeout_ms / 1000))
        # Without a committed retirement/consumption proof, the original whole
        # completion and every typed child remain material.
        required.update(completed.values())
        schema = RECOVERY_IMAGE_SCHEMA
        if any(value.schema == 'demiflow.dataflow_cut_contribution.v7' for value in contributions):
            if any(value.schema not in ('demiflow.dataflow_cut_contribution.v5',
                                         'demiflow.dataflow_cut_contribution.v7') for value in contributions):
                raise DataflowError('INCOMPATIBLE_HISTORY',
                    'Original completion lacks its full saved boundary; start a new run')
            schema = 'demiflow.dataflow_recovery_image.v7'
        image = RecoveryImage(commit_id, cut, contributions, confirmed, vector, model_bindings,
            schema=schema, completed_work=completed, resume_work_ids=resume,
            material_roots=tuple(required), evidence_refs=(), chunk_frontiers={}, drained_outputs=())
        from .recovery_members import require_source_frontiers
        require_source_frontiers(self, image, ((cut.work_specs[c.work_id], c)
            for c in contributions if c.completion_ref is None and c.cut_id == cut.cut_id))
        return image

    def _read_carrier(self, fact):
        try:
            return self._artifacts.read(fact['prepared']['state'][_CUT_STATE_KEY])
        except (KeyError, RecoveryContractError, OSError, ValueError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'Cannot read the original ACKed cut carrier') from exc

    def _read_whole_image(self, fact, carrier, sinks):
        from demiflow.execution.contracts.dataflow_codec import decode_wire_document
        expected = {'schema', 'run_id', 'action_id', 'attempt', 'fence', 'plan_id', 'image', 'residency'}
        if type(carrier) is dict and carrier.get('schema') == 'demiflow.dataflow_cut.v5':
            expected.add('native_queue')
            if carrier.get('native_queue') is not None:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Retired queue state cannot resume; start a new run')
        context = self._action.context
        if (type(carrier) is not dict or set(carrier) != expected or carrier['schema'] not in _READABLE_WHOLE_CUT_SCHEMAS
                or carrier['run_id'] != context.ref.run_id
                or carrier['action_id'] != self._action.action_id or carrier['plan_id'] != self._physical.plan_id
                or type(carrier['attempt']) is not int or not 1 <= carrier['attempt'] <= context.attempt
                or type(carrier['fence']) is not str or not carrier['fence']
                or set(fact['prepared']['state']) != {_CUT_STATE_KEY}
                or fact['status'] != 'acked' or fact['action_id'] != self._action.action_id):
            raise DataflowError('CORRUPT_ARTIFACT', 'Recovery image differs from its original ACK carrier')
        try:
            from .control_workspace import decode_document
            image = decode_document(self, carrier['image'], type_name='RecoveryImage', retained=(carrier,fact))
        except DataflowError as exc:
            if exc.code == 'BUDGET_EXCEEDED':
                raise
            raise DataflowError('CORRUPT_ARTIFACT', 'ACKed carrier contains an invalid recovery image') from exc
        cut = image.cut
        from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA, CUT_SCHEMA
        if (image.schema not in (RECOVERY_IMAGE_SCHEMA, 'demiflow.dataflow_recovery_image.v7', IMAGE_SCHEMA)
                or (image.schema == IMAGE_SCHEMA) != (cut.schema == CUT_SCHEMA)
                or image.commit_id != fact['commit_id']
                or cut.sequence != fact['sequence'] or cut.plan_revision != self._physical.plan_revision
                or cut.route_epoch != self._route_epoch
                or cut.cut_id != _whole_cut_id(carrier['run_id'], carrier['action_id'],
                    carrier['attempt'], carrier['fence'], cut.plan_revision, cut.route_epoch, cut.sequence)
                or image.confirmed_sinks != self._confirmed_sinks(
                    fact['prepared']['sinks'], self._prepared_sinks(fact, sinks))):
            raise DataflowError('CORRUPT_ARTIFACT', 'Recovery image identity or publication differs from its ACK')
        self._validate_work_membership(cut)
        return image, carrier['residency']

    def _verify_whole_material(self, image):
        from .chunk_completion import matches_completion_lane
        from demiflow.execution.contracts.dataflow_codec import decode_wire, recovery_image_roots
        from demiflow.execution.storage.gc import validate_material_closure
        bounds = self._physical.bounds
        material, _ = recovery_image_roots(image, bounds=bounds)
        validate_material_closure(self._action.context, bounds, material)
        remaining = bounds.max_control_bytes
        work_by_id = {c.work_id: c for c in image.contributions}
        from .recovery_members import origins, Workspace, require_source_frontiers
        workspace = Workspace(self, bounds, time.monotonic() + bounds.timeout_ms / 1000, image)
        parked = origins(self, image, image.contributions, workspace=workspace)
        works = (*image.cut.work_specs.values(), *(value['work'] for value, _ in parked.values()))
        require_source_frontiers(self, image, ((work, work_by_id[work.work_id]) for work in works
            if work.work_id in work_by_id and work_by_id[work.work_id].completion_ref is None))
        for work in works:
            if work.chunk is None and work.input_refs:
                self._whole_input_facts(work, retained=image)
                contribution = work_by_id.get(work.work_id)
                if contribution is None or contribution.local_boundary_ref is None:
                    raise DataflowError('INCOMPATIBLE_HISTORY',
                        'Whole reliable inputs require their original saved remaining-input boundary')
        stages = {stage.stage_id: stage for stage in self._physical.stages}
        context = self._action.context
        # Even material-mode completion is checked against the origin fixed in
        # this carrier. Prior attempt/fence are authenticated by that origin.
        for work_id, ref in image.completed_work.items():
            if ref.size_bytes > remaining:
                raise DataflowError('BUDGET_EXCEEDED', 'Completion evidence exceeds the control envelope')
            try:
                value = decode_wire(b''.join(self._store.read(ref, max_bytes=remaining)),
                                    type_name='WorkCompletion', bounds=bounds)
            except (OSError, ValueError, DataflowError) as exc:
                raise DataflowError('CORRUPT_ARTIFACT', 'Cannot verify original whole-work completion bytes') from exc
            remaining -= ref.size_bytes
            c = work_by_id[work_id]
            stage = stages.get(value.stage_id)
            if (value.run_id != context.ref.run_id or value.action_id != self._action.action_id
                    or value.attempt > context.attempt
                    or value.plan_id != self._physical.plan_id or value.plan_revision != image.cut.plan_revision
                    or stage is None or value.partition_id not in stage.partitions or value.work_id != work_id
                    or (value.participant_id, value.allocation_id, value.boot_id, value.assignment_epoch)
                    != (c.participant_id, c.allocation_id, c.boot_id, c.assignment_epoch)
                    or (value.sources, value.operator_states, value.buffers, value.effects, value.sinks)
                    != (c.sources, c.operator_states, c.buffers, c.effects, c.sinks)
                    or not matches_completion_lane(value, c)):
                raise DataflowError('CORRUPT_ARTIFACT', 'Whole completion differs from its ACKed work origin')
        from .downstream_satisfaction import image_material
        image_material(self, image, require_roots=True)

    def _validate_whole_residency(self, image, residency, *, recovering):
        from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA
        if image.schema == IMAGE_SCHEMA:
            if (residency is not None and residency.get('schema') != 'demiflow.durable_residency.v3'
                    or set(image.chunk_frontiers) != set(self._physical.chunk_policies)):
                raise DataflowError('FENCED', 'Chunk image differs from its sealed domain membership')
            if image.cut.final:
                from .drained import satisfied_domains
                satisfied = satisfied_domains(self, image.cut, image.drained_outputs)
                from .downstream_satisfaction import satisfied_domains as directed_domains
                if set(image.chunk_frontiers) - satisfied:
                    satisfied = satisfied | directed_domains(self, image)
                splits = {split for domain in satisfied
                          for split in self._physical.chunk_policies[domain].source_split_ids}
                if (any(not value.finished and domain not in satisfied
                        for domain, value in image.chunk_frontiers.items())
                        or any(not cursor.end_of_input and cursor.split_id not in self._operator_complete
                               and cursor.split_id not in splits for cursor in image.source_vector)):
                    raise DataflowError('FENCED', 'Final chunk image lacks its real domain completion')
            if residency is not None:
                from .residency import validate_durable_residency
                validate_durable_residency(self._physical, image.cut, image.contributions, residency,
                    current_commit=image.commit_id, store=self._store, image=image,
                    prior=self.residency if not recovering else None, recovering=recovering)
            return
        from demiflow.execution.checkpoint.residency import (
            SCHEMAS, residency_material_roots, validate_durable_residency, validate_recovered_residency,
        )
        if residency is None:
            if {c.participant_id for c in image.contributions} != set(self._participants):
                raise DataflowError('CORRUPT_ARTIFACT', 'Whole cut lacks its sealed participant coverage')
        else:
            if not set(residency_material_roots(residency)) <= set(image.material_roots):
                raise DataflowError('CORRUPT_ARTIFACT', 'Whole recovery lacks its residency material')
            if residency.get('schema') in SCHEMAS:
                validate_durable_residency(self._physical, image.cut, image.contributions, residency,
                    current_commit=image.commit_id, store=self._store, image=image,
                    prior=self.residency if not recovering else None, recovering=recovering)
            else:
                validate_recovered_residency(self._physical, image.cut, image.contributions, residency,
                    current_commit=image.commit_id, image=image)
        if image.cut.final and len(image.completed_work) != len(self._participants):
            raise DataflowError('CORRUPT_ARTIFACT', 'Final recovery image lacks natural completion coverage')


    # -- D005 -------------------------------------------------------------
    def recover(self, *, sinks, initial_replay=None) -> RecoveryImage | None:
        with self._lock:
            self._check_open()
            journal = self._action.context.journal
            from contextlib import closing
            has_facts = has_v3 = False
            pending_only = True
            # The native v3 cut proof is the committed state carrier, not the
            # program seal: an unsealed v3 cut still reconciles through the journal.
            with closing(journal.iter_execution_commits(self._action.action_id)) as facts:
                for current in facts:
                    has_facts = True
                    has_v3 |= _CUT_STATE_KEY in ((current.get('prepared') or {}).get('state') or {})
                    pending_only &= current['status'] == 'pending' and _CUT_STATE_KEY in current['intent']['states']
            current = None
            sealed = journal.source_binding(self._action.action_id + "-dataflow-sealed")
            if not has_v3:
                if sealed is not None:
                    pending_only &= has_facts
                    native = journal.source_binding(self._action.action_id + '-native-model-journal')
                    if pending_only or (not has_facts and native == {
                            'schema': 'demiflow.native_model_journal.v1',
                            'action_id': self._action.action_id}):
                        # No row publication was permitted. Recompute the initial
                        # cut from sealed source positions, reusing confirmed
                        # native responses; unknown requests are checked first.
                        if not has_facts:
                            self._cleanup_exited_storage()
                        return None
                    if not has_facts and initial_replay is not None and initial_replay():
                        # D14: the original sealed sources/program restart at zero;
                        # 03 composes the domain's original journal proofs after
                        # its write barriers; none manufactures a parent row cut.
                        self._cleanup_exited_storage()
                        return None
                    # A v3 action with no journal proof: files alone are not authority.
                    raise DataflowError("INCOMPATIBLE_HISTORY",
                                        "No committed cut with journal proof; cannot recover from files alone")
                return self._recover_historical(sinks)
            try:
                fact = None
                with closing(self._commit.iter_recover(sinks, acknowledge=None, skip_acked=True,
                        select_sinks=self._prepared_sinks)) as facts:
                    for current in facts:
                        if (current['status'] == 'acked'
                                and _CUT_STATE_KEY in ((current.get('prepared') or {}).get('state') or {})):
                            fact = current
            except UnresolvedCommit as exc:
                from demiflow.execution.contracts.dataflow_errors import DataflowUnresolvedCommit
                if isinstance(exc, DataflowUnresolvedCommit):
                    raise
                raise DataflowUnresolvedCommit(str(exc)) from exc
            except ExecutionBudgetExceeded:
                raise
            except RecoveryContractError as exc:
                from demiflow.execution.contracts.dataflow_errors import DataflowRecoveryError
                raise DataflowRecoveryError("UNKNOWN_EFFECT", str(exc)) from exc
            current = None
            if fact is None:
                # Files without a journal proof are never a recovery authority.
                raise DataflowError("INCOMPATIBLE_HISTORY",
                                    "No committed cut with journal proof; cannot recover from files alone")
            carrier = self._read_carrier(fact)
            if type(carrier) is not dict:
                raise DataflowError('CORRUPT_ARTIFACT', 'Committed cut carrier is not an object')
            if carrier.get('schema') in _READABLE_WHOLE_CUT_SCHEMAS:
                image, residency = self._read_whole_image(fact, carrier, sinks)
                self._verify_whole_material(image)
                boundary_proof = self._verify_confirmed_boundaries(image)
                self._validate_whole_residency(image, residency, recovering=True)
                self._verify_model_bindings(thaw_json(image.model_bindings), image.contributions,
                                            work_specs=image.cut.work_specs)
                if self._merge_source_vector(image.contributions) != image.source_vector:
                    raise DataflowError('SOURCE_CHANGED', 'Recovered source vector disagrees with contributions')
                self._inspect_acked_sinks(fact, sinks)
                ack_source_claims(image, action=self._action)
                generation = journal.recovery_generation(self._action.action_id)
                self._adopt_recovery_generation(image, generation['confirmed_commit_id'] if generation else None)
                self._retire_recovered_candidate_holds(image, carrier)
                self._reconcile_closed_candidate(image, carrier)
                return self._accept_recovered_image(image, residency, boundary_proof=boundary_proof,
                    origin=(carrier['run_id'], carrier['attempt'], carrier['fence']))
            if carrier.get("schema") != _CUT_STATE_SCHEMA:
                raise DataflowError("INCOMPATIBLE_HISTORY", "Unsupported cut state schema")
            if carrier.get('native_queue') is not None:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Retired queue state cannot resume; start a new run')
            cut = _cut_from_json(carrier["cut"])
            if cut.work_specs is not None:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Logical work checkpoint has no authenticated recovery roles')
            contributions = tuple(_contribution_from_json(c) for c in carrier["contributions"])
            vector = tuple(_cursor_from_json(c) for c in carrier[SOURCE_VECTOR_KEY])
            residency = carrier.get("residency")
            model_bindings = carrier.get("model_bindings")
            self._verify_model_bindings(model_bindings, contributions)
            if residency is None:
                if set(c.participant_id for c in contributions) != set(self._participants):
                    raise DataflowError("CORRUPT_ARTIFACT", "Recovered cut participant set differs")
            elif residency.get('schema') in ('demiflow.durable_residency.v1', 'demiflow.durable_residency.v2', 'demiflow.durable_residency.v3'):
                from demiflow.execution.checkpoint.residency import validate_durable_residency as validate_recovered
                with closing(journal.iter_execution_commits(self._action.action_id,
                        through_sequence=fact['sequence'])) as originals:
                    validate_recovered(self._physical, cut, contributions, residency,
                        facts=(item for item in originals if item['status'] == 'acked'),
                        artifacts=self._artifacts, current_commit=fact["commit_id"], store=self._store)
            else:
                from demiflow.execution.checkpoint.residency import validate_recovered_residency
                with closing(journal.iter_execution_commits(self._action.action_id,
                        through_sequence=fact['sequence'])) as originals:
                    validate_recovered_residency(self._physical, cut, contributions, residency,
                        facts=(item for item in originals if item['status'] == 'acked'),
                        artifacts=self._artifacts, current_commit=fact["commit_id"])
            merged = self._merge_source_vector(contributions)
            if merged != vector:
                raise DataflowError("SOURCE_CHANGED", "Recovered source vector disagrees with contributions")
            confirmed = self._confirmed_sinks(fact['prepared']['sinks'], self._prepared_sinks(fact, sinks))
            image = RecoveryImage(commit_id=fact["commit_id"], cut=cut,
                                  contributions=contributions, confirmed_sinks=confirmed,
                                  source_vector=vector, model_bindings=model_bindings)
            self._inspect_acked_sinks(fact, sinks)
            return self._accept_recovered_image(image, residency)

    def _inspect_acked_sinks(self, fact, sinks):
        try:
            self._commit.inspect_completed(fact, self._prepared_sinks(fact, sinks), inspect_state=False)
        except UnresolvedCommit as exc:
            from demiflow.execution.contracts.dataflow_errors import DataflowUnresolvedCommit
            if isinstance(exc, DataflowUnresolvedCommit):
                raise
            raise DataflowUnresolvedCommit(str(exc)) from exc
        except (OSError, RecoveryContractError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'ACKed checkpoint sink no longer matches its receipt') from exc

    def _retire_recovered_candidate_holds(self, image, carrier):
        """Release only temporary owners named by the original, now verified ACK."""
        from demiflow.execution.hosts.run_state import RunResourceState

        context = self._action.context
        cut = image.cut
        if carrier['attempt'] >= context.attempt or not cut.work_assignments:
            return
        resources = RunResourceState(context.journal)
        # The verified ACK preserves the original work/boot assignment even
        # after normal worker-binding cleanup. This immutable birth is checked
        # against the separate physical exit receipt, never substituted for it.
        if not all(resources.confirmed_work_exit(run_id=carrier['run_id'], fence=carrier['fence'],
                allocation_id=allocation, boot_id=boot, registered_boot=boot)
                for allocation, boot, _ in set(cut.work_assignments.values())):
            return
        for ref in (*image.material_roots, *image.evidence_refs):
            self._release_recovered_hold(ref, cut.cut_id)
        for contribution in image.contributions:
            if contribution.cut_id != cut.cut_id:
                continue
            for ref in self._contribution_roots(contribution):
                self._release_recovered_hold(ref, cut.cut_id)
            ref = contribution.completion_ref
            if ref is not None:
                owner = identity(['driver-work-completion-v1', carrier['run_id'], carrier['action_id'],
                                  contribution.allocation_id, contribution.boot_id,
                                  contribution.work_id, contribution.assignment_epoch])
                self._release_recovered_hold(ref, owner)

    def _cleanup_exited_storage(self, *, closed_cut_ids=()):
        """Reconcile real staging before asking 15 for cleanup-only retirement."""
        import time
        from demiflow.execution.storage.staging import recover_staging
        context = self._action.context
        deadline = time.monotonic() + min(context.limits['checkpoint_timeout_s'],
            max(0, context.deadline - time.time()),
            max(0, context.limits['timeout_s'] - (time.monotonic() - context.started)))
        recover_staging(self._action, bounds=self._physical.bounds,
            deadline=deadline)
        context.journal.cleanup_exited_worker_closures(context.fence, self._action.action_id,
            bounds=self._physical.bounds, deadline=deadline)
        result = context.journal.cleanup_checkpoint_storage(context.fence, self._action.action_id,
            physical_digest=self._physical.plan_id, closed_cut_ids=closed_cut_ids)
        if not closed_cut_ids and result['blocked']:
            raise DataflowError('CAPACITY_PENDING', result['blocked'][0][1])
        return result

    def _reconcile_closed_candidate(self, image, carrier):
        """Transfer a closed same-attempt candidate only after the original ACK.

        The predecessor is the actual retained owner, not reconstructed cut IDs
        or a durable closed marker. 15 independently checks physical Worker exit,
        staging and closure settlement before retiring that exact purpose.
        """
        previous = self._previous_owner
        if previous is None:
            self._cleanup_exited_storage()
            return
        with previous._lock:
            pending = previous._pending.get(image.cut.cut_id)
            context = self._action.context
            if (pending is None or len(previous._pending) != 1
                    or not previous._closed or previous._closed_service is None
                    or previous._closed_service is not previous._driver_service
                    or not previous._closed_service.physically_stopped()
                    or (carrier['run_id'], carrier['action_id'], carrier['attempt'], carrier['fence'])
                       != (context.ref.run_id, self._action.action_id, context.attempt, self._fence)
                    or pending.request.sequence != image.cut.sequence):
                raise DataflowError('CAPACITY_PENDING', 'Original closed candidate lacks its exact physical handoff')
            previous._release_pending_material(pending)
            result = self._cleanup_exited_storage(closed_cut_ids=(pending.request.cut_id,))
            # Native retirement may have succeeded before its reply was lost.
            # The guarded cleanup above plus absence of this exact original
            # purpose makes the retry idempotent; no new closed-cut registry.
            retired = (pending.request.cut_id in result['retired'] or pending.storage_key is None
                or context.journal.source_binding(pending.storage_key) is None)
            if not retired or result['blocked']:
                reason = result['blocked'][0][1] if result['blocked'] else 'Original closed candidate has not retired'
                raise DataflowError('CAPACITY_PENDING', reason)
            del previous._pending[pending.request.cut_id]
            self._previous_owner = None

    def _release_recovered_hold(self, ref, owner):
        if self._action.context.journal.recoverable_driver_closure(ref, owner=owner):
            reply = self._store.release_closure(ref, owner=owner)
            if reply.present is not None or reply.charged_bytes != 0:
                raise DataflowError('UNKNOWN_EFFECT', 'Original recovered cut hold cleanup is not confirmed')

    def _accept_recovered_image(self, image, residency, *, boundary_proof=None, origin=None):
        from demiflow.execution.checkpoint.residency import SCHEMAS
        residency_digest = (self._residency_digest(residency) if origin is not None
            and type(residency) is dict and residency.get('schema') in SCHEMAS else None)
        ack_source_claims(image, action=self._action)
        self.residency = residency
        if residency is not None:
            self._operator_complete.update(residency.get('satisfied_source_splits', ()))
        self._record_eoi(image.contributions)
        self._sequence = max(self._sequence, image.cut.sequence)
        self._last_acked_sequence = image.cut.sequence
        self._last_image = image
        # Derived only from the already verified original ACK carrier. A
        # recovery attempt cannot relabel an old source grant as its own.
        self._last_image_origin = origin
        self._recovered_residency_digest = residency_digest
        self._last_boundary_proof = boundary_proof
        return image

    def _recover_historical(self, sinks) -> RecoveryImage:
        from demiflow.execution.journal.dataflow_history import load_execution_version
        from demiflow.execution.checkpoint.history import translate_native_checkpoint, validate_resume_compatibility
        directory = self._action.context.directory
        binding = load_execution_version(directory, self._action.action_id,
                                         max_bytes=self._physical.bounds.max_state_bytes)
        report = validate_resume_compatibility(binding,
                                               store=self._store)
        if not report.supported:
            raise DataflowError("INCOMPATIBLE_HISTORY",
                                "Historical run is not recoverable: " + ";".join(report.reasons))
        return translate_native_checkpoint(binding, store=self._store, bounds=self._physical.bounds)

    # -- D006 -------------------------------------------------------------
    def abort(self, cut_id: str, *, reason: str) -> None:
        with self._lock:
            self._check_open()
            if type(reason) is not str or not reason:
                raise DataflowError("INVALID_CONTRACT", "abort requires a reason")
            pending = self._pending.get(cut_id)
            if pending is None:
                # A stale cut from another attempt is not owned here; it must not
                # disturb the current attempt's work.
                raise DataflowError("INVALID_CONTRACT", "abort of a cut not owned by this attempt")
            self._close_storage(pending)
            if not self._can_abandon_candidate(pending):
                raise DataflowError('UNKNOWN_EFFECT', 'Prepared cut material still belongs to the original commit')
            pending.aborted = True
            self._release_pending_material(pending)
            if self._retire_storage(pending):
                del self._pending[cut_id]

    def _can_abandon_candidate(self, pending):
        if pending.preparation_uncertain:
            return False
        action = self._action
        sequence = pending.request.sequence
        commit_id = identity([action.context.ref.run_id, action.action_id, sequence])
        fact = self._commit.journal.execution_commit(commit_id)
        associated = self._commit.journal.has_checkpoint_material_handoff(commit_id)
        return (not associated and (fact is None or
                ((fact['action_id'], fact['sequence'], fact['status']) == (action.action_id, sequence, 'pending')
                 and fact['prepared'] is None and not fact['receipts'])))

    def _release_pending_material(self, pending):
        # Called only after the native ACK owns the committed state carrier, or
        # when abandoning this candidate. Other producer/prepared/unknown roots
        # remain in the original journal; a direct unpin cannot stand in here.
        errors = []
        if pending.request.work_specs is None:
            # Legacy buffers retain their original per-cut owner. A failed
            # cleanup must remain retryable through both abort and close.
            for ref in {ref for c in pending.contributions.values() for ref in c.buffers}:
                try:
                    self._store.release(ref, owner=pending.request.cut_id)
                except Exception as error:
                    errors.append(error)
        for ref in tuple(pending.owned_refs.keys() | pending.uncertain_refs):
            try:
                reply = self._store.release_closure(ref, owner=pending.request.cut_id)
                if reply.present is not None or reply.charged_bytes != 0:
                    raise DataflowError('UNKNOWN_EFFECT', 'Cut material cleanup is not confirmed')
                pending.owned_refs.pop(ref, None)
                pending.uncertain_refs.discard(ref)
                pending.pending_receipts.pop(ref, None)
            except Exception as error:
                # Each root owns an independent release obligation. A failed
                # reply keeps this root retryable without stranding the rest.
                errors.append(error)
        if errors:
            raise ExceptionGroup('Checkpoint material cleanup remains owned', errors)

    def close(self, *, driver_service=None) -> bool:
        """Close purposes and preserve prepared custody until original ACK recovery.

        03 passes the same service bound at construction, after its publication,
        saver and Worker shutdown gates. A logical close without that object
        never supplies same-attempt physical handoff evidence.
        """
        with self._lock:
            if driver_service is not None:
                if driver_service is not self._driver_service:
                    raise DataflowError('FENCED', 'Checkpoint close changed its original driver service')
                if not driver_service.physically_stopped():
                    raise DataflowError('CAPACITY_PENDING', 'Original driver service has not physically stopped')
                self._closed_service = driver_service
            errors = []
            exited = []
            for cut_id, pending in tuple(self._pending.items()):
                try:
                    self._close_storage(pending)
                    if self._can_abandon_candidate(pending):
                        self._release_pending_material(pending)
                        if self._retire_storage(pending):
                            del self._pending[cut_id]
                        else:
                            exited.append(cut_id)
                except Exception as error:
                    errors.append(error)
            if exited and self._closed_service is not None:
                try:
                    result = self._cleanup_exited_storage(closed_cut_ids=tuple(exited))
                    for cut_id in result['retired']:
                        self._pending.pop(cut_id, None)
                except Exception as error:
                    errors.append(error)
            self._closed = True
            with _OWNERS_LOCK:
                if (_OWNERS.get(self._owner_key) is self and not self._pending
                        and self._previous_owner is None):
                    del _OWNERS[self._owner_key]
            if errors:
                raise ExceptionGroup('Checkpoint closure cleanup remains owned', errors)
            return not self._pending and self._previous_owner is None


# -- D007 -----------------------------------------------------------------
def source_vector_position(image: RecoveryImage, *, action_id: str) -> SourcePosition:
    """Project the fixed virtual v3 source position for the native coordinator.

    The scalar ordinal is the cut sequence, not a business row number. The real
    cursors are ``image.source_vector`` and are cross-checked here; recovery must
    read that vector and never skip all sources by this scalar.
    """
    if not isinstance(image, RecoveryImage):
        raise DataflowError("INVALID_CONTRACT", "source_vector_position requires a RecoveryImage")
    identifier(action_id)
    if image.cut.sequence < 1:
        raise DataflowError("INVALID_CONTRACT", "Recovery image has no committed cut sequence")
    seen = set()
    for cursor in image.source_vector:
        if cursor.split_id in seen:
            raise DataflowError("SOURCE_CHANGED", "Duplicate split in recovery source vector")
        seen.add(cursor.split_id)
    source_id = identity(["dataflow-vector", action_id])
    return SourcePosition(source_id=source_id, next_ordinal=image.cut.sequence)


def ack_source_claims(image: RecoveryImage, *, action: RunAction) -> None:
    """Verify the native finalize fact is acked; never issue a second ACK (C16).

    The atomic queue settlement belongs to the native C16 service. This only
    reconciles the image against the single native commit fact and advances the
    confirmed frontier read-only, so a lost response retried here is idempotent.
    """
    if not isinstance(image, RecoveryImage):
        raise DataflowError("INVALID_CONTRACT", "ack_source_claims requires a RecoveryImage")
    journal = action.context.journal
    fact = journal.execution_commit(image.commit_id)
    if fact is None or fact["action_id"] != action.action_id:
        raise DataflowError("INVALID_CONTRACT", "Recovery image is not a commit of this action")
    if fact["status"] != "acked":
        raise DataflowError("UNKNOWN_EFFECT", "Native finalize fact is not acked; cannot advance frontier")
    for sink_id in image.confirmed_sinks:
        if sink_id not in fact["receipts"]:
            raise DataflowError("UNKNOWN_EFFECT", "Confirmed sink has no native receipt; not ACKed")
    position = source_vector_position(image, action_id=action.action_id)
    if fact["intent"]["position"] != position.to_dict():
        raise DataflowError("SOURCE_CHANGED", "Confirmed source frontier differs from the committed position")
