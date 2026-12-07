"""Run-owned execution capacity, separate from request and physical resources.

The driver submits already authenticated work under the original authority's
lock. This module only takes its own short lock; it never calls the journal or
executes user code. Physical holder identity survives logical work changes.
"""

from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass, field
from threading import RLock
from types import MappingProxyType

from demiflow.execution.contracts.dataflow import Bounds, DataflowGraph, PartitionWork, PhysicalDataflow
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.execution_shares import (
    ExecutionDemand, ExecutionGrant, ExecutionLimits, ExecutionShareReclaim,
    ExecutionShareRequest, ExecutionShareReturn, ShareWait, WorkerBinding,
    encode_execution_share_payload, encode_execution_share_reply, execution_cohort_id,
)
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document, identifier, identity


def _invalid(message):
    return DataflowError('INVALID_CONTRACT', 'Execution shares: ' + message)


def _ident(value):
    try:
        return identifier(value)
    except RecoveryContractError:
        raise _invalid('invalid bounded identity') from None


def _positive(value):
    if type(value) is not int or not 0 < value < 2**63:
        raise _invalid('expected a positive finite integer')
    return value


def _fenced(message):
    return DataflowError('FENCED', 'Execution shares: ' + message)


@dataclass
class _Holder:
    binding: WorkerBinding
    active: bool = True
    exited: bool = False
    released: bool = False
    sequence: int = 0
    digest: str | None = None
    reply: object = None
    demand: dict = field(default_factory=dict)


@dataclass
class _Held:
    grant: ExecutionGrant
    binding: WorkerBinding
    occurrence_id: str
    remaining: int
    cohort: tuple[str, str] | None = None
    reclaim: bool = False
    notice_pending: bool = False


@dataclass
class _Waiter:
    binding: WorkerBinding
    occurrence_id: str
    command: ExecutionShareRequest
    notice_pending: bool = False


@dataclass
class _SourceHeld:
    rows: int
    bytes: int
    usage: tuple[int, int] | None = None


@dataclass
class _SourceWork:
    active: bool = True
    sequence: int = 0
    request: tuple[int, int] | None = None
    reply: object = None
    acknowledged: int = 0
    grants: dict = field(default_factory=dict)
    reading_finished: bool = False


class ExecutionShareState:
    """One run-attempt authority for execution caps and unconfirmed source reads.

    The run owner supplies its actual identity and already admitted attempt.
    ``node_groups`` is the run's frozen group table, not request quotas. The
    optional ``source_window`` contains the original row/byte limits and only
    actually admitted headroom; it creates no physical resource reservation.
    On a resumed attempt, new source leases remain closed until the run owner
    confirms disposition of every prior action's source obligations. Original
    metadata registration and confirmed-output reads require no source lease.
    No live holder, grant or clock is persisted. Construction admits no work.
    """

    def __init__(self, *, run_id, fence, quota_epoch, node_groups, bounds, source_window=None,
                 source_window_recovery_pending=None):
        self.run_id, self.fence = _ident(run_id), _ident(fence)
        self.quota_epoch = _positive(quota_epoch)
        if type(bounds) is not Bounds or not isinstance(node_groups, Mapping):
            raise _invalid('expected original bounds and a node group mapping')
        if len(node_groups) > bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Execution group table exceeds the node bound')
        groups = {_ident(key): _positive(cap) for key, cap in node_groups.items()}
        self._bounds = bounds
        self._check_bytes(groups)
        self.node_groups = MappingProxyType(groups)
        self._source_window = None
        if source_window_recovery_pending is not None and type(source_window_recovery_pending) is not bool:
            raise _invalid('source recovery state must be an explicit boolean or unknown')
        if source_window is None and source_window_recovery_pending is True:
            raise _invalid('source recovery requires the original source window')
        if source_window is not None:
            if (not isinstance(source_window, Mapping)
                    or set(source_window) != {'rows', 'bytes', 'byte_mode', 'headroom_bytes'}
                    or source_window['byte_mode'] not in ('hard', 'target')):
                raise _invalid('source window requires the original complete run limits')
            rows, size = _positive(source_window['rows']), _positive(source_window['bytes'])
            extra = source_window['headroom_bytes']
            if (type(extra) is not int or not 0 <= extra < 2**63
                    or source_window['byte_mode'] == 'hard' and extra != 0):
                raise _invalid('hard source window cannot add headroom')
            self._source_window = MappingProxyType({'rows': rows, 'bytes': _positive(size + extra)})
        self._source_window_recovery_pending = self._source_window is not None and (
            self.quota_epoch > 1 if source_window_recovery_pending is None else source_window_recovery_pending)
        self._source_works = {}
        self._source_waiters = OrderedDict()
        self._declarations = {}
        self._actions = {}
        self._holders = {}
        self._admitted = {}
        self._grants = {}
        self._waiters = OrderedDict()
        self._stopped_actions = set()
        self._next_grant = 1
        self._cohorts = {}
        self._stage_cohorts = {}
        self._occurrence_cohorts = {}
        self._reserved = set()
        self._retiring = False
        self._lock = RLock()

    def _check_bytes(self, value):
        try:
            document(value, maximum=self._bounds.max_control_bytes)
        except RecoveryContractError:
            raise DataflowError('BUDGET_EXCEEDED', 'Execution state exceeds the control byte bound') from None

    def register_action(self, action_id, graph, physical):
        """Register sealed declarations once, preserving cross-action identity.

        This only registers immutable facts. It neither reserves a progress
        cohort nor grants execution slots. Reusing a declaration with different
        limits, or replacing one action's sealed graph, fails atomically.
        """
        _ident(action_id)
        if (type(graph) is not DataflowGraph or type(physical) is not PhysicalDataflow
                or graph.action_id != action_id or graph.dag_id != physical.dag_id):
            raise _invalid('action requires its original graph and physical plan')
        declarations, occurrences = {}, {}
        for node in graph.nodes:
            config = node.kernel.configuration
            node_cap, group = config.get('node_concurrency'), config.get('concurrency_group')
            declaration = config.get('control_declaration_id')
            if node_cap is None and group is None:
                if declaration is not None:
                    raise _invalid('control declaration has no shared execution limit')
                continue
            _ident(declaration)
            limits = ExecutionLimits(config.get('concurrency'), node_cap, group)
            if group is not None and group not in self.node_groups:
                raise _invalid('declaration references an unknown node group')
            prior = declarations.setdefault(declaration, limits)
            if prior != limits:
                raise _invalid('one declaration has conflicting execution limits')
            occurrences[node.occurrence_id] = declaration
        if not declarations and self._source_window is None:
            raise _invalid('action has no shared execution declarations')
        cohorts, stage_cohorts, occurrence_cohorts = {}, {}, {}
        stages = {stage.stage_id: stage for stage in physical.stages}
        for members in physical.residency.simultaneous_groups:
            cohort = execution_cohort_id(members)
            node_min = physical.residency.execution_progress.get(cohort, {})
            group_min = physical.residency.execution_group_progress.get(cohort, {})
            contained = set()
            for stage_id in members:
                if stage_id not in stages or stage_id in stage_cohorts:
                    raise _invalid('progress cohort must own original distinct stages')
                stage_cohorts[stage_id] = cohort
                for occurrence in stages[stage_id].occurrences:
                    occurrence_cohorts[occurrence] = cohort
                    if occurrence in occurrences:
                        contained.add(occurrences[occurrence])
            if not set(node_min) <= contained:
                raise _invalid('progress references a declaration outside its original cohort')
            groups_in_proof = {declarations[key].group for key in node_min
                               if declarations[key].group is not None}
            if set(group_min) != groups_in_proof:
                raise _invalid('group progress must independently cover its constrained nodes')
            for declaration, minimum in node_min.items():
                limits = declarations[declaration]
                if limits.node is not None and minimum > limits.node:
                    raise DataflowError('RESOURCE_INFEASIBLE', 'Execution node cannot reserve its minimum progress')
            for group, minimum in group_min.items():
                if minimum > self.node_groups[group]:
                    raise DataflowError('RESOURCE_INFEASIBLE', 'Execution group cannot reserve its minimum progress')
                if minimum > sum(value for key, value in node_min.items() if declarations[key].group == group):
                    raise _invalid('group minimum exceeds all its original node minima')
            cohorts[cohort] = (node_min, group_min)
        if ((set(physical.residency.execution_progress) | set(physical.residency.execution_group_progress))
                - cohorts.keys()):
            raise _invalid('progress does not identify an original simultaneous cohort')
        with self._lock:
            if self._retiring:
                raise _fenced('run execution shares are retiring')
            registered = self._actions.get(action_id)
            if registered is not None:
                if registered[:2] != (graph, physical):
                    raise _invalid('action changed its sealed execution declaration')
                return
            if len(self._actions) >= self._bounds.max_nodes:
                raise DataflowError('BUDGET_EXCEEDED', 'Execution action table exceeds the node bound')
            merged = dict(self._declarations)
            for declaration, limits in declarations.items():
                if declaration in merged and merged[declaration] != limits:
                    raise _invalid('canonical execution declaration changed across actions')
                merged[declaration] = limits
            if len(merged) > self._bounds.max_nodes:
                raise DataflowError('BUDGET_EXCEEDED', 'Execution declarations exceed the node bound')
            self._check_bytes({key: {'replica': item.replica, 'node': item.node, 'group': item.group}
                               for key, item in merged.items()})
            self._check_bytes(occurrences)
            self._declarations = merged
            self._actions[action_id] = (graph, physical, MappingProxyType(occurrences))
            self._cohorts.update({(action_id, key): value for key, value in cohorts.items()})
            self._stage_cohorts.update({(action_id, key): value for key, value in stage_cohorts.items()})
            self._occurrence_cohorts.update({(action_id, key): value for key, value in occurrence_cohorts.items()})

    def _binding(self, binding):
        if (type(binding) is not WorkerBinding
                or (binding.run_id, binding.attempt, binding.fence)
                != (self.run_id, self.quota_epoch, self.fence)
                or binding.action_id not in self._actions):
            raise _fenced('binding is outside the registered run attempt')
        key = (binding.allocation_id, binding.boot_id)
        if self._admitted.get(key) != binding.action_id:
            raise _fenced('physical holder has not been admitted or has already exited')
        holder = self._holders.get(key)
        if holder is not None and (holder.exited or holder.binding.action_id != binding.action_id):
            raise _fenced('binding names an exited or different action holder')
        return key, holder

    def admit_holder(self, action_id, allocation_id, boot_id):
        """Register 07's original 08-verified physical birth before work assignment.

        This is not work authorization. Only the scheduler calls it after its
        original running/boot checks; 15 still authenticates every submitted
        logical work. Unknown control messages cannot create physical holders.
        """
        key = (_ident(allocation_id), _ident(boot_id))
        with self._lock:
            self._check_holder_admission(action_id, key)
            self._admitted[key] = action_id

    def _check_holder_admission(self, action_id, key):
        if self._retiring or action_id not in self._actions or action_id in self._stopped_actions:
            raise _fenced('physical holder has no active registered action')
        original = self._admitted.get(key)
        if original is not None and original != action_id:
            raise _fenced('physical holder belongs to another action')
        if original is None and len(self._admitted) >= self._bounds.max_partitions:
            raise DataflowError('BUDGET_EXCEEDED', 'Execution holder table exceeds the partition bound')

    def _admit_work(self, action_id, allocation_id, boot_id, cohort_ids, *, work=None, assignment_epoch=None):
        """Commit scheduler birth and full progress reservation after all checks."""
        key = (_ident(allocation_id), _ident(boot_id))
        with self._lock:
            self._check_holder_admission(action_id, key)
            source_bindings = ()
            if self._source_window is not None:
                if type(work) is not PartitionWork:
                    raise _invalid('source admission requires the scheduler original work')
                _positive(assignment_epoch)
                graph, physical, _ = self._actions[action_id]
                stage = next((item for item in physical.stages if item.stage_id == work.stage_id), None)
                if stage is None or work.partition_id not in stage.partitions:
                    raise _fenced('source work is outside the original physical stage')
                if set(stage.occurrences).intersection(graph.sources):
                    if work.chunk is not None:
                        raise _fenced('compute chunk cannot own an original source stage')
                    prefix = (action_id, *key, work.work_id, assignment_epoch)
                    if physical.operator_checkpoint is None:
                        source_bindings = (prefix,)
                    else:
                        # The original scheduler registers exact source/split
                        # owners. A worker cannot invent an extra grant domain
                        # by supplying a well-shaped unit ID later.
                        splits = {split.split_id: split for split in physical.splits}
                        sources = set(stage.occurrences).intersection(graph.sources)
                        if (not work.source_split_ids or len(set(work.source_split_ids)) != len(work.source_split_ids)
                                or any(split not in splits or splits[split].source_id not in sources
                                       for split in work.source_split_ids)):
                            raise _fenced('operator source work changed its original split inventory')
                        source_bindings = tuple((*prefix, splits[split].source_id, split)
                                                for split in work.source_split_ids)
                    if any(binding in self._source_works for binding in source_bindings):
                        raise _fenced('source work was already assigned')
                    # Inactive, fully ACKed predecessors need no per-work history.
                    retained = {binding: value for binding, value in self._source_works.items()
                                if value.active or value.grants or binding[1:3] != key}
                    if len(retained) + len(source_bindings) > self._bounds.max_pending_events:
                        raise DataflowError('BUDGET_EXCEEDED', 'Source work table exceeds the pending bound')
                    if any(binding[1:3] == key and value.active for binding, value in retained.items()):
                        raise _fenced('source assignment would replace active original work')
                    retained.update((binding, _SourceWork()) for binding in source_bindings)
                    self._check_source_bytes(retained)
            if not self.reserve_progress(action_id, cohort_ids):
                raise DataflowError('CAPACITY_PENDING', 'Original execution progress capacity is in use',
                                    retryable=True)
            self._admitted[key] = action_id
            if source_bindings:
                self._source_works = retained

    @property
    def source_window_capacity(self):
        """Original run row/byte capacity, including admitted headroom only once.

        This immutable limit is not a remaining-balance observation or a grant.
        Only ``lease_source_window`` can authorize additional source reading.
        """
        return self._source_window

    def confirm_source_window_recovery(self):
        """Record 01's completed run-wide disposition through original owners.

        Only the original run owner calls this after 13/15 establish that all
        prior source actions' material was adopted by verified recovery or
        legally discarded. Actual physical exit or one selected action's ACK
        alone is insufficient. This state records that completed proof; it
        performs no journal I/O, validates no substitute caller boolean, and
        never refunds a current grant. Confirmation is idempotent while active.
        """
        with self._lock:
            if self._retiring or self._source_window is None:
                raise _fenced('source recovery requires its active original run window')
            self._source_window_recovery_pending = False

    def _source_key(self, binding):
        if type(binding) is not tuple or len(binding) not in (5, 7):
            raise _invalid('source binding needs action/allocation/boot/work/epoch and any original source/split')
        for part in binding[:4]:
            _ident(part)
        _positive(binding[4])
        if (len(binding[3]) != 64 or any(c not in '0123456789abcdef' for c in binding[3])
                or binding[0] not in self._actions or self._source_window is None):
            raise _fenced('source binding is outside the original registered action')
        independent = self._actions[binding[0]][1].operator_checkpoint is not None
        if independent != (len(binding) == 7):
            raise _fenced('source binding changed its sealed checkpoint protocol')
        for part in binding[5:]:
            _ident(part)
            if len(part) != 64 or any(c not in '0123456789abcdef' for c in part):
                raise _invalid('operator source binding needs original source and split digests')
        return binding

    def _check_source_bytes(self, works, *, addition=None):
        entries = []
        for binding, work in (*works.items(), *((addition,) if addition is not None else ())):
            entries.append([list(binding), work.active, work.reading_finished, work.sequence, work.request, work.acknowledged,
                            [[key, held.rows, held.bytes, held.usage] for key, held in work.grants.items()],
                            None if work.reply is None else
                            [work.reply.grant_id, work.reply.rows, work.reply.bytes], list(binding)])
        self._check_bytes(entries)

    def source_window_state(self, source_binding):
        """Observe the current original grant and stopped-use boundary.

        This bounded observation grants nothing. 03 uses it to retry the same
        send or request the next sequence after a source's capture; only lease
        grants reading and only authenticated confirmation returns capacity.
        """
        with self._lock:
            binding = self._source_key(source_binding)
            work = self._source_works.get(binding)
            if (work is None or not work.active or self._retiring
                    or binding[0] in self._stopped_actions
                    or self._admitted.get(binding[1:3]) != binding[0]):
                raise _fenced('source observation is outside its current original work')
            held = work.grants.get(work.sequence)
            return MappingProxyType(dict(sequence=work.sequence, grant=work.reply,
                stopped=work.reply is not None and (held is None or held.usage is not None),
                acknowledged=work.acknowledged, reading_finished=work.reading_finished))

    def complete_source_reading(self, source_binding):
        """Stop new grants at one captured EOF without confirming its progress.

        13 supplies the authenticated local final boundary. All outstanding
        grants must already have stopped-use facts; they remain charged until
        confirmation. This does not complete or release the containing work.
        """
        with self._lock:
            binding = self._source_key(source_binding)
            work = self._source_works.get(binding)
            if work is None or any(held.usage is None for held in work.grants.values()):
                raise _fenced('source EOF cannot abandon an unsealed original grant')
            work.reading_finished = True
            self._source_waiters.pop(binding, None)

    def seal_source_unit(self, source_binding, uses, *, reading_finished=False):
        """Atomically stop exact unit grants and optionally close source reading.

        The same original lock prevents next-generation leasing between EOF
        coverage and closing admission. Saving/confirmation remain separate;
        this operation refunds no consumed or unused reservation.
        """
        from ..contracts.execution_shares import freeze_source_window_usage
        uses = freeze_source_window_usage(uses)
        if len(uses) > 2 or type(reading_finished) is not bool:
            raise _invalid('source unit must have a bounded original grant window')
        with self._lock:
            binding = self._source_key(source_binding)
            if len(binding) != 7:
                raise _fenced('independent source closure requires its original unit binding')
            work = self._source_works.get(binding)
            if work is None or work.reading_finished and not reading_finished:
                raise _fenced('source capture lost its original work or changed its final boundary')
            for usage in uses:
                self.seal_source_window(binding, grant_id=usage.grant.grant_id, grant=usage.grant,
                    consumed_rows=usage.consumed_rows, consumed_bytes=usage.consumed_bytes)
            if reading_finished:
                self.complete_source_reading(binding)

    def lease_source_window(self, source_binding, *, operation_id, desired_rows, desired_bytes):
        """Subdivide this run's capacity for assigned work or an original unit.

        The binding is registered by the original scheduler, not authenticated
        by its shape. Retrying an uncertain delivery returns the same immutable
        grant. An older sealed grant remains charged while a next generation
        reads. The byte portion is indivisible: a smaller remainder must not
        turn a legal next record into a spurious hard-window overflow. Rows may
        be subdivided. ``ShareWait`` authorizes no reading or extra bytes.
        """
        from demiflow.execution.contracts.execution_shares import SourceWindowGrant
        operation = _positive(operation_id)
        desired = (_positive(desired_rows), _positive(desired_bytes))
        with self._lock:
            binding = self._source_key(source_binding)
            work = self._source_works.get(binding)
            if (work is None or not work.active or self._retiring
                    or binding[0] in self._stopped_actions
                    or self._admitted.get(binding[1:3]) != binding[0]):
                raise _fenced('source work is not the current scheduler assignment')
            if self._source_window_recovery_pending:
                raise DataflowError('CAPACITY_PENDING',
                    'Original run source recovery has unresolved prior action obligations', retryable=True)
            if work.reading_finished:
                return ShareWait('capacity')
            if operation <= work.acknowledged:
                raise _fenced('source operation was already confirmed')
            if operation == work.sequence:
                if desired != work.request:
                    raise _invalid('source operation changed its payload')
                if work.reply is not None:
                    return work.reply
            elif operation != work.sequence + 1 or work.sequence and work.reply is None:
                raise _fenced('source operation is not the next original sequence')
            if any(held.usage is None for held in work.grants.values()):
                raise DataflowError('CAPACITY_PENDING', 'Previous source grant still permits reading', retryable=True)
            used_rows = sum(held.rows for item in self._source_works.values() for held in item.grants.values())
            used_bytes = sum(held.bytes for item in self._source_works.values() for held in item.grants.values())
            rows = min(desired[0], self._source_window['rows'] - used_rows)
            size = min(desired[1], self._source_window['bytes'])
            # One original boundary may be unACKed while its next generation
            # reads (or naturally finishes). A third must await the old ACK;
            # do not turn repeated captures into an unbounded usage history.
            available = (len(work.grants) < 2 and rows > 0
                         and size <= self._source_window['bytes'] - used_bytes)
            first = next(iter(self._source_waiters), binding)
            reply = SourceWindowGrant(str(operation), rows, size) if available and first == binding else None
            grants = dict(work.grants)
            if reply is not None:
                if sum(len(item.grants) for item in self._source_works.values()) >= self._bounds.max_pending_events:
                    raise DataflowError('BUDGET_EXCEEDED', 'Source grants exceed the pending event bound')
                grants[operation] = _SourceHeld(rows, size)
            proposed = _SourceWork(work.active, operation, desired, reply, work.acknowledged, grants,
                                   work.reading_finished)
            self._check_source_bytes({key: item for key, item in self._source_works.items() if key != binding},
                                     addition=(binding, proposed))
            self._source_works[binding] = proposed
            if reply is None:
                self._source_waiters[binding] = None
                return ShareWait('capacity')
            self._source_waiters.pop(binding, None)
            return reply

    def seal_source_window(self, source_binding, *, grant_id, consumed_rows, consumed_bytes, grant=None):
        """Freeze exact per-grant use after the worker has stopped using it.

        Natural completion does not need an invented cut identity. Capture and
        completion carry this same closure to the original checkpoint owner.
        Neither consumed capacity nor unused reservation is refunded here.
        """
        operation = self._source_sequence(grant_id)
        if grant is not None:
            from ..contracts.execution_shares import SourceWindowGrant
            if type(grant) is not SourceWindowGrant or grant.grant_id != grant_id:
                raise _invalid('source closure requires its exact original typed grant')
        for amount in (consumed_rows, consumed_bytes):
            if type(amount) is not int or not 0 <= amount < 2**63:
                raise _invalid('source consumption must be a nonnegative finite integer')
        with self._lock:
            binding = self._source_key(source_binding)
            work = self._source_works.get(binding)
            if work is None:
                raise _fenced('source closure has no original work')
            if operation <= work.acknowledged:
                return  # A duplicate closed prefix cannot debit or refund again.
            held = work.grants.get(operation)
            if held is None:
                raise _fenced('source closure has no original grant')
            if grant is not None and (grant.rows, grant.bytes) != (held.rows, held.bytes):
                raise _fenced('source closure changed its original grant limits')
            usage = (consumed_rows, consumed_bytes)
            if consumed_rows > held.rows or consumed_bytes > held.bytes:
                raise _invalid('source usage exceeds its original grant')
            if held.usage is not None and held.usage != usage:
                raise _invalid('source grant changed its frozen use')
            grants = dict(work.grants)
            grants[operation] = _SourceHeld(held.rows, held.bytes, usage)
            proposed = _SourceWork(work.active, work.sequence, work.request, work.reply,
                                   work.acknowledged, grants, work.reading_finished)
            self._check_source_bytes({key: item for key, item in self._source_works.items() if key != binding},
                                     addition=(binding, proposed))
            self._source_works[binding] = proposed

    def acknowledge_source_window(self, source_binding, *, grant_id, commit_id):
        """Return a closed grant covered by 13's authenticated confirmation.

        The driver must supply coverage verified from the original frontier or
        completion material or confirmed source unit, including natural EOF. The commit ID
        is an identity, not proof by itself. Logical work release and physical
        exit never call this method. Repeated already retired coverage has no
        effect; there is no unbounded history of old cut receipts.
        """
        operation = self._source_sequence(grant_id)
        _ident(commit_id)
        with self._lock:
            binding = self._source_key(source_binding)
            work = self._source_works.get(binding)
            if work is None:
                # Fully ACKed inactive work may have been compacted. No live
                # authority is created and no capacity is returned by replay.
                return
            if operation <= work.acknowledged:
                return
            held = work.grants.get(operation)
            if held is None:
                raise _fenced('source ACK has no original grant')
            if held.usage is None:
                raise _fenced('source ACK cannot cover a still-readable grant')
            if operation != min(work.grants):
                raise _fenced('source ACK skipped an unconfirmed original grant')
            del work.grants[operation]
            work.acknowledged = operation
            if not work.active and not work.grants and binding[1:3] not in self._admitted:
                del self._source_works[binding]

    def abandon_source_windows(self, action_id):
        """Forget this stopped action's source debt after its original cleanup.

        Only 03's original close path calls this after actual worker and driver
        I/O exit, publication drain, 13 candidate cleanup, completion and source
        custody release, and successful store close, with no cleanup error.
        Those material facts belong to their original owners; physical exit or
        work release alone never calls this port. Local guards also reject a
        still-admitted boot or active source work. Repeated cleanup is harmless.
        """
        _ident(action_id)
        with self._lock:
            if action_id not in self._actions or action_id not in self._stopped_actions:
                raise _fenced('source abandonment requires its stopped original action')
            if (action_id in self._admitted.values()
                    or any(holder.binding.action_id == action_id for holder in self._holders.values())
                    or any(binding[0] == action_id and work.active
                           for binding, work in self._source_works.items())):
                raise DataflowError('CAPACITY_PENDING', 'Source abandonment still has original live owners',
                                    retryable=True)
            for binding in tuple(self._source_works):
                if binding[0] == action_id:
                    del self._source_works[binding]
                    self._source_waiters.pop(binding, None)

    @staticmethod
    def _source_sequence(value):
        if (type(value) is not str or not value.isascii() or not value.isdigit()
                or len(value) > 19 or value.startswith('0')):
            raise _invalid('source grant identity must be a canonical sequence')
        return _positive(int(value))

    def _current_holder(self, binding):
        key, holder = self._binding(binding)
        if binding.action_id in self._stopped_actions:
            raise _fenced('action is stopping new execution')
        if holder is None:
            if len(self._holders) >= self._bounds.max_partitions:
                raise DataflowError('BUDGET_EXCEEDED', 'Execution holder table exceeds the partition bound')
            holder = _Holder(binding)
            self._holders[key] = holder
        elif holder.binding != binding:
            if holder.active or binding.assignment_epoch <= holder.binding.assignment_epoch:
                raise _fenced('binding is not the next authenticated logical work')
            holder.binding = binding
            holder.active = True
            holder.released = False
            holder.demand.clear()
        elif not holder.active:
            raise _fenced('logical work has already released its execution authority')
        return key, holder

    def _declaration(self, binding, occurrence_id, declaration_id):
        registered = self._actions[binding.action_id][2]
        if (occurrence_id not in binding.occurrences
                or registered.get(occurrence_id) != declaration_id):
            raise _fenced('occurrence does not own this canonical declaration')
        return self._declarations[declaration_id]

    def dispatch_authenticated(self, binding, occurrence_id, command):
        """Apply one already authenticated control operation without blocking.

        The physical holder owns one monotonic operation stream across work.
        Each successful request returns a new grant containing only its added
        slots. Only a return of already disabled idle slots decreases capacity;
        demand, cancellation and elapsed time never refund a live grant.
        """
        if type(command) not in (ExecutionShareRequest, ExecutionShareReturn, ExecutionDemand):
            raise _invalid('unsupported execution command')
        payload = encode_execution_share_payload(command, bounds=self._bounds)
        with self._lock:
            key, holder = self._binding(binding)
            if command.quota_epoch != self.quota_epoch:
                raise _fenced('command has a stale quota epoch')
            if type(command) is ExecutionShareReturn:
                if occurrence_id is not None or holder is None:
                    raise _fenced('return has no original physical execution holder')
                if binding.assignment_epoch > holder.binding.assignment_epoch:
                    # A trusted new work may return a retained physical grant
                    # before it needs a new grant. It still cannot replace a
                    # live prior logical owner.
                    key, holder = self._current_holder(binding)
            else:
                self._declaration(binding, occurrence_id, command.declaration_id)
                key, holder = self._current_holder(binding)
            if type(command) is ExecutionDemand:
                self._update_demand(key, holder, binding, occurrence_id, command)
                return None
            sequence = int(command.operation_id)
            digest = identity([binding.work_id, binding.assignment_epoch, occurrence_id, payload])
            if sequence < holder.sequence:
                raise _fenced('obsolete physical control sequence')
            if sequence == holder.sequence:
                if holder.digest != digest:
                    raise _invalid('physical control sequence changed its payload or work')
                return holder.reply
            if type(command) is ExecutionShareRequest:
                reply = self._lease(key, holder, binding, occurrence_id, command)
            else:
                self._return(key, binding, command)
                reply = None
            holder.sequence, holder.digest, holder.reply = sequence, digest, reply
            return reply

    def _held_slots(self, declaration_id, holder_key=None):
        return sum(item.remaining for item in self._grants.values()
                   if item.grant.declaration_id == declaration_id
                   and (holder_key is None or item.grant.holder == holder_key))

    def _usage_and_gaps(self, reserved=None):
        nodes, groups, held_by_cohort = {}, {}, {}
        for held in self._grants.values():
            declaration, amount = held.grant.declaration_id, held.remaining
            nodes[declaration] = nodes.get(declaration, 0) + amount
            group = self._declarations[declaration].group
            if group is not None:
                groups[group] = groups.get(group, 0) + amount
            key = (held.cohort, declaration)
            held_by_cohort[key] = held_by_cohort.get(key, 0) + amount
        node_gaps, group_gaps, own_nodes, own_groups = {}, {}, {}, {}
        for cohort in self._reserved if reserved is None else reserved:
            minimums, shared = self._cohorts[cohort]
            covered = {}
            for declaration, minimum in minimums.items():
                slots = min(minimum, held_by_cohort.get((cohort, declaration), 0))
                missing = minimum - slots
                node_gaps[declaration] = node_gaps.get(declaration, 0) + missing
                own_nodes[(cohort, declaration)] = missing
                group = self._declarations[declaration].group
                if group is not None:
                    covered[group] = covered.get(group, 0) + slots
            for group, minimum in shared.items():
                missing = max(0, minimum - covered.get(group, 0))
                group_gaps[group] = group_gaps.get(group, 0) + missing
                own_groups[(cohort, group)] = missing
        return nodes, groups, node_gaps, group_gaps, own_nodes, own_groups

    def _available(self, declaration_id, cohort=None):
        limits = self._declarations[declaration_id]
        nodes, groups, node_gaps, group_gaps, own_nodes, own_groups = self._usage_and_gaps()
        available = limits.replica
        if limits.node is not None:
            available = min(available, limits.node - nodes.get(declaration_id, 0)
                            - node_gaps.get(declaration_id, 0) + own_nodes.get((cohort, declaration_id), 0))
        if limits.group is not None:
            credit = min(own_nodes.get((cohort, declaration_id), 0),
                         own_groups.get((cohort, limits.group), 0))
            available = min(available, self.node_groups[limits.group] - groups.get(limits.group, 0)
                            - group_gaps.get(limits.group, 0) + credit)
        return max(0, available)

    def _cohort(self, action_id, occurrence_id):
        cohort = self._occurrence_cohorts.get((action_id, occurrence_id))
        return None if cohort is None else (action_id, cohort)

    def _progress_admitted(self, cohort):
        return cohort is None or not any(self._cohorts[cohort]) or cohort in self._reserved

    def check_action(self, action_id, physical, *, run_id, quota_epoch, fence):
        """Check that a scheduler borrows this run's already registered plan."""
        with self._lock:
            if (run_id, quota_epoch, fence) != (self.run_id, self.quota_epoch, self.fence):
                raise _fenced('scheduler has a different original run owner')
            action = self._actions.get(action_id)
            if action is None or action[1] != physical:
                raise _fenced('scheduler did not receive its registered physical plan')

    def stage_cohorts(self, action_id, stage_ids):
        """Return original compiler cohort IDs for these sealed stage members."""
        with self._lock:
            action = self._actions.get(action_id)
            if action is None:
                raise _fenced('unknown execution action')
            known = {stage.stage_id for stage in action[1].stages}
            if any(stage not in known for stage in stage_ids):
                raise _invalid('progress queried for an unsealed stage')
            return tuple(dict.fromkeys(self._stage_cohorts[(action_id, stage)] for stage in stage_ids
                                       if (action_id, stage) in self._stage_cohorts))

    def _selected_cohorts(self, action_id, cohort_ids):
        if action_id not in self._actions:
            raise _fenced('unknown execution action')
        if type(cohort_ids) not in (tuple, list) or len(cohort_ids) > self._bounds.max_nodes:
            raise _invalid('progress selection must be a bounded list')
        selected = {(action_id, _ident(cohort)) for cohort in cohort_ids}
        if len(selected) != len(cohort_ids) or not selected <= self._cohorts.keys():
            raise _invalid('progress selection changed the original cohorts')
        return {key for key in selected if any(self._cohorts[key])}

    def _can_reserve(self, selected):
        nodes, groups, node_gaps, group_gaps, _, _ = self._usage_and_gaps(self._reserved | selected)
        return (all(limits.node is None or nodes.get(declaration, 0) + node_gaps.get(declaration, 0) <= limits.node
                    for declaration, limits in self._declarations.items())
                and all(groups.get(group, 0) + group_gaps.get(group, 0) <= limit
                        for group, limit in self.node_groups.items()))

    def can_reserve_progress(self, action_id, cohort_ids):
        """Inspect whole-cohort feasibility without changing slots or reservations."""
        with self._lock:
            selected = self._selected_cohorts(action_id, cohort_ids)
            return action_id not in self._stopped_actions and self._can_reserve(selected)

    def reserve_progress(self, action_id, cohort_ids):
        """Atomically reserve every selected node/group minimum, or return False.

        Group minima are independent simultaneous-frontier facts. Summing node
        maxima across alternative consumers would incorrectly overreserve a
        group. Existing grants count once; reservations protect only the gap.
        """
        with self._lock:
            selected = self._selected_cohorts(action_id, cohort_ids)
            if action_id in self._stopped_actions:
                raise _fenced('action is stopping new progress reservations')
            if not self._can_reserve(selected):
                for held in self._grants.values():
                    if held.cohort not in selected:
                        self._queue_reclaim(held)
                return False
            self._reserved.update(selected)
            self._wake_waiters()
            return True

    def _holder_in_cohorts(self, holder, selected):
        return any(self._cohort(holder.binding.action_id, occurrence) in selected
                   for occurrence in holder.binding.occurrences)

    def release_progress(self, action_id, cohort_ids):
        """Drop confirmed finished cohorts, never ones with unreturned work.

        Physical grants still count until idle return or exact boot exit. An
        action stop alone does not prove its callbacks have actually ended.
        """
        with self._lock:
            selected = self._selected_cohorts(action_id, cohort_ids)
            if any(not holder.released and not holder.exited and self._holder_in_cohorts(holder, selected)
                   for holder in self._holders.values()):
                raise DataflowError('CAPACITY_PENDING', 'Execution cohort still owns unreturned work', retryable=True)
            self._reserved.difference_update(selected)
            self._wake_waiters()

    def complete_work(self, holder_key, *, work_id, assignment_epoch):
        """Forget demand after 03 accepted the original work release receipt."""
        with self._lock:
            for binding, source in self._source_works.items():
                if binding[1:3] != holder_key or binding[4] > assignment_epoch:
                    continue
                if binding[4] == assignment_epoch:
                    if binding[3] != work_id:
                        raise _fenced('source release changed its original work')
                    source.active = False
                    self._source_waiters.pop(binding, None)
            holder = self._holders.get(holder_key)
            if holder is None:
                return
            binding = holder.binding
            if assignment_epoch < binding.assignment_epoch:
                return
            if (work_id, assignment_epoch) != (binding.work_id, binding.assignment_epoch):
                raise _fenced('logical release changed its original execution work')
            self.release_work(binding)

    def release_finished_progress(self, action_id):
        """Compress only this action's reservations with no unreturned work."""
        with self._lock:
            selected = {key for key in self._reserved if key[0] == action_id}
            active = {key for key in selected if any(
                not holder.released and not holder.exited and self._holder_in_cohorts(holder, {key})
                for holder in self._holders.values())}
            self._reserved.difference_update(selected - active)
            self._wake_waiters()

    def _lease(self, key, holder, binding, occurrence_id, command):
        limits = self._declarations[command.declaration_id]
        owned = self._held_slots(command.declaration_id, key)
        if command.desired > limits.replica - owned:
            raise _invalid('additional demand exceeds the physical replica limit')
        waiter_key = (key, command.declaration_id)
        demand = holder.demand.get(command.declaration_id)
        cohort = self._cohort(binding.action_id, occurrence_id)
        admitted = self._progress_admitted(cohort)
        slots = self._available(command.declaration_id, cohort) if admitted else 0
        if demand is not None and demand.reason in ('input_wait', 'output_blocked'):
            slots = 0
        if slots and not self._may_allocate(key, binding, occurrence_id, command):
            slots = 0
        if not slots:
            if waiter_key not in self._waiters and len(self._waiters) >= self._bounds.max_pending_events:
                raise DataflowError('BUDGET_EXCEEDED', 'Execution waiters exceed the control window')
            self._waiters[waiter_key] = _Waiter(binding, occurrence_id, command)
            self._ask_competitors_to_return(key, command.declaration_id)
            return ShareWait('capacity' if admitted else 'progress_reservation')
        if len(self._grants) >= self._bounds.max_pending_events or self._next_grant >= 2**63:
            raise DataflowError('BUDGET_EXCEEDED', 'Execution grants exceed the control window')
        grant = ExecutionGrant(str(self._next_grant), self.quota_epoch, key,
                               command.declaration_id, min(command.desired, slots))
        encode_execution_share_reply(grant, bounds=self._bounds)
        self._next_grant += 1
        self._grants[grant.grant_id] = _Held(grant, binding, occurrence_id, grant.slots, cohort)
        self._waiters.pop(waiter_key, None)
        return grant

    def _runnable_waiter(self, waiter):
        key = (waiter.binding.allocation_id, waiter.binding.boot_id)
        holder = self._holders[key]
        demand = holder.demand.get(waiter.command.declaration_id)
        cohort = self._cohort(waiter.binding.action_id, waiter.occurrence_id)
        return (holder.active and holder.binding == waiter.binding
                and (demand is None or demand.reason in ('ready', 'share_wait'))
                and self._progress_admitted(cohort)
                and self._available(waiter.command.declaration_id, cohort) > 0)

    def _unblocks_producer(self, waiter):
        graph, physical, _ = self._actions[waiter.binding.action_id]
        stages = {occurrence: stage.stage_id for stage in physical.stages for occurrence in stage.occurrences}
        memory = {exchange.edge_id for exchange in physical.exchanges if exchange.mode == 'memory_incremental'}
        producers = {edge.producer for edge in graph.edges if edge.consumer == waiter.occurrence_id
                     and (edge.edge_id in memory or stages.get(edge.producer) == stages.get(edge.consumer))}
        for holder in self._holders.values():
            if not holder.active or holder.binding.action_id != waiter.binding.action_id:
                continue
            for occurrence in producers.intersection(holder.binding.occurrences):
                declaration = self._actions[waiter.binding.action_id][2].get(occurrence)
                demand = holder.demand.get(declaration)
                if demand is not None and demand.reason == 'output_blocked':
                    return True
        return False

    def _may_allocate(self, key, binding, occurrence_id, command):
        """Preserve the bounded wait order, preferring a ready blocked consumer."""
        wanted = (key, command.declaration_id)
        candidate = _Waiter(binding, occurrence_id, command)
        ordered = [(item_key, candidate if item_key == wanted else waiter)
                   for item_key, waiter in self._waiters.items()]
        if wanted not in self._waiters:
            ordered.append((wanted, candidate))
        ordered.sort(key=lambda item: not self._unblocks_producer(item[1]))
        limits = self._declarations[command.declaration_id]
        for item_key, waiter in ordered:
            if item_key == wanted:
                return True
            other = self._declarations[waiter.command.declaration_id]
            if (other.group == limits.group and limits.group is not None
                    or waiter.command.declaration_id == command.declaration_id):
                if self._runnable_waiter(waiter):
                    return False
        return True

    def _return(self, key, binding, command):
        held = self._grants.get(command.grant_id)
        if held is None or held.grant.holder != key:
            raise _fenced('return does not own the original execution grant')
        if (binding.work_id, binding.assignment_epoch) != (held.binding.work_id, held.binding.assignment_epoch):
            raise _fenced('return differs from the grant original work binding')
        if command.idle_slots > held.remaining:
            raise _invalid('idle return exceeds the original remaining grant')
        held.remaining -= command.idle_slots
        if not held.remaining:
            del self._grants[command.grant_id]
        self._wake_waiters()

    def _queue_reclaim(self, held):
        if not held.reclaim:
            held.reclaim = True
            held.notice_pending = True

    def _ask_competitors_to_return(self, holder_key, declaration_id):
        limits = self._declarations[declaration_id]
        for held in self._grants.values():
            if held.grant.holder == holder_key and held.grant.declaration_id == declaration_id:
                continue
            other = self._declarations[held.grant.declaration_id]
            if (held.grant.declaration_id == declaration_id
                    or limits.group is not None and limits.group == other.group):
                self._queue_reclaim(held)

    def _update_demand(self, key, holder, binding, occurrence_id, command):
        limits = self._declarations[command.declaration_id]
        if command.desired > limits.replica:
            raise _invalid('total demand exceeds the physical replica limit')
        previous = holder.demand.get(command.declaration_id)
        if previous is not None:
            if command.revision < previous.revision:
                return
            if command.revision == previous.revision:
                if command != previous:
                    raise _invalid('execution demand revision changed its payload')
                return
        if len(holder.demand) >= self._bounds.max_nodes and command.declaration_id not in holder.demand:
            raise DataflowError('BUDGET_EXCEEDED', 'Execution demand exceeds the declaration bound')
        holder.demand[command.declaration_id] = command
        if command.reason in ('input_wait', 'output_blocked'):
            # Keep an uncontended original grant reusable between local
            # callbacks. Returning it at every transient empty input/output
            # boundary forces a driver round trip for the very next row.
            # An existing competitor still gets this idle capacity; a future
            # competing request uses _ask_competitors_to_return immediately.
            # Neither a demand nor a reclaim notice refunds active slots.
            competing = any(waiter_key != (key, command.declaration_id)
                and (waiter.command.declaration_id == command.declaration_id
                    or limits.group is not None
                    and self._declarations[waiter.command.declaration_id].group == limits.group)
                for waiter_key, waiter in self._waiters.items())
            if competing:
                for held in self._grants.values():
                    if held.grant.holder == key and held.grant.declaration_id == command.declaration_id:
                        self._queue_reclaim(held)
        else:
            self._wake_waiters()

    def _wake_waiters(self):
        for waiter in self._waiters.values():
            if self._runnable_waiter(waiter):
                waiter.notice_pending = True

    def take_notices(self, *, action_id, max_notices):
        """Take bounded reclaim/wakeup notices for this original action only.

        Taking a notice never retires capacity. The original driver transports
        it, and an authenticated idle return or confirmed boot exit completes
        reclamation. Notice state is coalesced in the bounded live tables.
        """
        _positive(max_notices)
        if max_notices > self._bounds.max_pending_events:
            raise _invalid('notice poll exceeds the control window')
        from demiflow.execution.contracts.execution_shares import ExecutionShareWakeup

        with self._lock:
            result = []
            for held in self._grants.values():
                if not held.notice_pending or held.binding.action_id != action_id:
                    continue
                result.append((held.binding, held.occurrence_id,
                               ExecutionShareReclaim(self.quota_epoch, held.grant.grant_id)))
                held.notice_pending = False
                if len(result) == max_notices:
                    return tuple(result)
            for waiter in self._waiters.values():
                if not waiter.notice_pending or waiter.binding.action_id != action_id:
                    continue
                result.append((waiter.binding, waiter.occurrence_id,
                               ExecutionShareWakeup(self.quota_epoch, waiter.command.operation_id)))
                waiter.notice_pending = False
                if len(result) == max_notices:
                    break
            return tuple(result)

    def release_work(self, binding):
        """Remove only the released work's demand, retaining physical grants."""
        with self._lock:
            key, holder = self._binding(binding)
            if holder is None or binding.assignment_epoch < holder.binding.assignment_epoch:
                return
            if holder.binding != binding:
                raise _fenced('release differs from the current execution work')
            holder.active = False
            holder.released = True
            holder.demand.clear()
            for waiter_key in tuple(self._waiters):
                if waiter_key[0] == key:
                    del self._waiters[waiter_key]
            if self._waiters:
                for held in self._grants.values():
                    if held.grant.holder == key:
                        self._queue_reclaim(held)

    def confirm_holder_exit(self, holder):
        """Retire grants only after the original owner confirms this exact boot.

        The driver/scheduler calls this with 08's confirmed physical-exit proof.
        A cancellation, deadline, disconnected channel or logical release is
        not such a proof and must not call this method.
        """
        if type(holder) is not tuple or len(holder) != 2:
            raise _invalid('exit needs an original allocation/boot pair')
        for part in holder:
            _ident(part)
        with self._lock:
            registered = self._holders.get(holder)
            # Physical exit stops new reads; unACKed source grants remain charged.
            for binding, source in tuple(self._source_works.items()):
                if binding[1:3] == holder:
                    source.active = False
                    self._source_waiters.pop(binding, None)
                    if not source.grants:
                        del self._source_works[binding]
            self._admitted.pop(holder, None)
            if registered is None or registered.exited:
                return
            registered.exited = True
            registered.active = False
            registered.released = True
            registered.demand.clear()
            for grant_id, held in tuple(self._grants.items()):
                if held.grant.holder == holder:
                    del self._grants[grant_id]
            for key in tuple(self._waiters):
                if key[0] == holder:
                    del self._waiters[key]
            # The original scheduler admission is gone, so even a previously
            # authenticated queued command cannot resurrect this birth. No
            # per-dead-boot history remains in the live control window.
            del self._holders[holder]
            self._wake_waiters()

    def stop_action(self, action_id):
        """Stop new grants for one action without refunding its live holders."""
        with self._lock:
            if action_id not in self._actions:
                raise _fenced('unknown execution action')
            self._stopped_actions.add(action_id)
            for binding in tuple(self._source_waiters):
                if binding[0] == action_id:
                    del self._source_waiters[binding]
            for key, holder in tuple(self._holders.items()):
                if holder.binding.action_id != action_id:
                    continue
                if holder.exited:
                    del self._holders[key]
                else:
                    holder.active = False
                    holder.demand.clear()
            for key, waiter in tuple(self._waiters.items()):
                if waiter.binding.action_id == action_id:
                    del self._waiters[key]
            for held in self._grants.values():
                if held.binding.action_id == action_id:
                    self._queue_reclaim(held)

    @property
    def live_holder_count(self) -> int:
        """Count admitted boots; zero alone does not prove physical scope exit."""
        with self._lock:
            return len(self._admitted)

    def retire(self) -> None:
        """Finish this run state after its owner proves all real scopes exited.

        Stop new admission, retaining live holders and grants on CAPACITY_PENDING.
        Original idle returns and confirmed boot exits remain usable for cleanup.
        An empty local table never substitutes for the caller's physical proofs.
        """
        with self._lock:
            self._retiring = True
            for action_id in tuple(self._actions):
                self.stop_action(action_id)
            if (self._admitted or self._holders or self._grants or self._waiters
                    or any(work.grants for work in self._source_works.values())):
                raise DataflowError('CAPACITY_PENDING', 'Execution shares still have original live holders',
                                    retryable=True)
            self._reserved.clear()
            self._source_works.clear()
            self._source_waiters.clear()
            self._declarations.clear()
            self._actions.clear()
            self._cohorts.clear()
            self._stage_cohorts.clear()
            self._occurrence_cohorts.clear()
            self._stopped_actions.clear()


def lease_execution_shares(state, *, binding, declaration_id, desired, operation_id):
    """Request additional execution slots for an authenticated declared node."""
    occurrence = next((item for item in binding.occurrences
                       if state._actions[binding.action_id][2].get(item) == declaration_id), None)
    return state.dispatch_authenticated(binding, occurrence,
        ExecutionShareRequest(declaration_id, desired, operation_id, state.quota_epoch))


def return_execution_shares(state, *, binding, grant_id, idle_slots, operation_id):
    """Return already disabled idle slots on the original physical control stream."""
    return state.dispatch_authenticated(binding, None,
        ExecutionShareReturn(grant_id, idle_slots, operation_id, state.quota_epoch))


def update_execution_demand(state, *, binding, declaration_id, revision, reason, desired):
    """Update the current work's latest total demand without admitting a call."""
    occurrence = next((item for item in binding.occurrences
                       if state._actions[binding.action_id][2].get(item) == declaration_id), None)
    return state.dispatch_authenticated(binding, occurrence,
        ExecutionDemand(state.quota_epoch, declaration_id, revision, reason, desired))
