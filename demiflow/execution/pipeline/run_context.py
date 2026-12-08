"""Execution-owned context for the existing Dataset drivers.

No scheduler lives here. Drivers bind one context, lower their ordinary plans,
and use RunJournal for every durable execution decision.
"""

from demiflow.execution.contracts.dataflow import PAYLOAD_FIELDS
from contextlib import contextmanager, ExitStack
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, fields, replace
from pathlib import Path
from typing import Any, Literal, Mapping, Sequence
from types import MappingProxyType
import fcntl
import os
import tempfile
import threading
import time
import uuid
import weakref

from demiflow.execution.contracts.recovery_contract import RunRef, RecoveryContractError, identity
from demiflow.planning.dataflow_policy import execution_limits, declared_limit_keys
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.execution_config import ExecutionConfig

_CURRENT = ContextVar("demiflow_run_context", default=None)
_ACTION = ContextVar("demiflow_run_action", default=None)
_PERSISTING_EFFECT = ContextVar("demiflow_persisting_admitted_effect", default=None)
_REQUEST_SENDER_ORIGIN = 'request-share-sender-origin'
_EXECUTION_CONTROL_ORIGIN = 'execution-control-origin'
_ITERATION_OWNER = ContextVar('demiflow_iteration_owner', default=None)

# Only unresolved local recovery borrows live here, keyed by the original run.
# The runtime lease still serializes every retry and the journal remains the
# sole durable authority. Keeping this bounded owner reference prevents GC of
# an unknown Ray future, its FD leases and its original control account.
_RECOVERY_ACCOUNTS = {}
_RECOVERY_ACCOUNTS_LOCK = threading.RLock()
_MAX_RECOVERY_ACCOUNTS = 1024


class _RecoveryAccount:
    def __init__(self, journal, bounds, budget, files):
        self.journal, self.bounds, self.budget, self.files = journal, bounds, budget, files

    def control_memory(self, size):
        return self.budget.acquire(('recovery', uuid.uuid4().hex), size)

    def pending(self):
        return any(value for lane, value in self.budget.usage().items() if lane != 'optional')


def _recover_original_resources(journal, configuration, fence, *, preserve_jobs, deadline, run=None):
    """Borrow one cleanup-only account after claim; retain unknown owners.

    A later explicit recovery retries the same journal/provider/future under
    its newly authenticated fence and deadline. This registry does not poll,
    restart work, refund a hold or grant resources. Successful recovery lends
    this same budget to the run for its later sealed business rebind.
    """
    from demiflow.execution.scheduler.driver_control import control_base_capacity, prepare_control_budget
    from demiflow.execution.storage.objects import run_file_slots
    from demiflow.execution.hosts.execution_recovery import recover_execution_resources
    from demiflow.resources.capacity import inherited_envelope
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.planning.dataflow_policy import resolve_runtime_policy

    bounds = run._run_control_bounds if run is not None else resolve_runtime_policy(
        {}, configuration['limits'], provider='local')[1]
    envelope = run.resource_envelope if run is not None else inherited_envelope()
    if envelope is not None:
        reserved = envelope['control_reserved']
        bounds = replace(bounds, max_resident_bytes=min(bounds.max_resident_bytes, envelope['memory_bytes']),
            max_control_bytes=min(bounds.max_control_bytes,
                reserved['memory_bytes'] if reserved is not None else envelope['memory_bytes']))
    capacity = control_base_capacity(bounds, operation_bytes=0)
    key = (os.getpid(), str(journal.directory.resolve()), configuration['run_id'])
    with _RECOVERY_ACCOUNTS_LOCK:
        account = _RECOVERY_ACCOUNTS.get(key)
        if account is None:
            if len(_RECOVERY_ACCOUNTS) >= _MAX_RECOVERY_ACCOUNTS:
                raise DataflowError('CAPACITY_PENDING', 'Original unresolved recovery owners fill the bounded registry')
            budget = prepare_control_budget(None, capacity_bytes=capacity, raw_window_bytes=0,
                operation_bytes=0, completion_peak_bytes=0, control_retained_bytes=0)
            account = _RecoveryAccount(journal, bounds, budget, run_file_slots(journal.directory, bounds=bounds))
            _RECOVERY_ACCOUNTS[key] = account
        elif account.bounds != bounds or account.budget.capacity_bytes != capacity:
            raise DataflowError('CAPACITY_PENDING', 'Unretired recovery borrows require their original run envelope')
    try:
        if run is not None:
            with run._lifecycle_lock:
                if run._driver_control_budget not in (None, account.budget):
                    raise RecoveryContractError('Recovery cannot replace the original run control account')
                run._driver_control_budget = account.budget
                run._recovery_account = account
        maximum = account.budget.available()
        if maximum <= 0:
            raise DataflowError('CAPACITY_PENDING', 'Original recovery control lane has no available bytes')
        original = account.journal
        # This is a dedicated, inactive maintenance journal, never the live
        # business service. Reuse it so 08 keeps its original probe owner.
        original.attempt = journal.attempt
        original._maintenance_deadline = deadline
        def recover():
            recover_execution_resources(original, configuration, fence, preserve_jobs=preserve_jobs,
                deadline=deadline, file_slots=account.files.file_slots,
                control_memory=account.control_memory, max_bytes=maximum)
        if original is journal:
            recover()
        else:
            with original.connection_scope():
                recover()
        if account.pending():
            raise DataflowError('CAPACITY_PENDING', 'Original recovery consumers have not actually retired')
    finally:
        with _RECOVERY_ACCOUNTS_LOCK:
            if not account.pending() and _RECOVERY_ACCOUNTS.get(key) is account:
                del _RECOVERY_ACCOUNTS[key]


def current_run():
    return _CURRENT.get()


def current_action():
    return _ACTION.get()


def _open_runtime_lease(directory):
    descriptor = os.open(directory / '.runtime.lock',
                         os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


def _maintenance_snapshot(journal, expected_attempt, expected_revision, confirm_stopped,
                          *, terminal=False, action_id=None):
    """Check the caller's stop proof against the one original read snapshot."""
    from demiflow.errors import ExecutionConflict
    from demiflow.execution.journal.run_reader import read_maintenance_snapshot
    journal._check_maintenance_deadline()
    state, configuration, binding, declaration = read_maintenance_snapshot(journal,
        expected_attempt, expected_revision, terminal=terminal, action_id=action_id)
    snapshot = {name: state.get(name) for name in (
        'attempt', 'revision', 'status', 'execution_stopped', 'reason')}
    if (type(snapshot['status']) is not str
            or snapshot['execution_stopped'] is not None and type(snapshot['execution_stopped']) is not bool
            or snapshot['reason'] is not None and type(snapshot['reason']) is not str):
        raise ExecutionConflict('Invalid stopped execution proof fields')
    for name in ('unit_identity', 'supervisor', 'worker'):
        value = state.get(name)
        if value is None:
            snapshot[name] = None
            continue
        fields = {'device': int, 'inode': int} if name == 'unit_identity' else {'pid': int, 'start': str, 'boot': str}
        if type(value) is not dict or any(type(value.get(key)) is not kind for key, kind in fields.items()):
            raise ExecutionConflict('Invalid stopped execution process identity')
        snapshot[name] = {key: value[key] for key in fields}
    if confirm_stopped(snapshot) is not True:
        raise ExecutionConflict('Execution stop is not proven')
    journal._check_maintenance_deadline()
    return state, configuration, binding, declaration


@contextmanager
def _stopped_maintenance(journal, expected_attempt, expected_revision, deadline):
    import math
    if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0:
        raise ValueError('Invalid maintenance deadline')
    if expected_attempt is not None and (type(expected_attempt) is not int or not 1 <= expected_attempt <= 32):
        raise ValueError('Invalid maintenance attempt')
    if expected_revision is not None and (type(expected_revision) is not int or expected_revision < 0):
        raise ValueError('Invalid maintenance revision')
    # Validate the original read policy before even creating a lock file.
    from demiflow.execution.journal.run_reader import read_run
    maintenance = RunJournal(journal.directory, attempt=journal.attempt, _maintenance_deadline=deadline)
    maintenance._check_maintenance_deadline()
    with read_run(journal.directory, deadline=deadline):
        pass
    try:
        descriptor = _open_runtime_lease(maintenance.directory)
    except BlockingIOError as exc:
        from demiflow.errors import ExecutionConflict
        raise ExecutionConflict('Stopped execution runtime lease is busy') from exc
    try:
        with maintenance.connection_scope():
            yield maintenance
    finally:
        os.close(descriptor)


@contextmanager
def _maintenance_owner(journal, configuration, *, recover_resources=False, preserve_jobs=False):
    """Claim can fail after committing its owner: protect the claim itself."""
    fence = uuid.uuid4().hex
    failure = None
    try:
        deadline = _recovery_deadline(configuration, deadline=journal._maintenance_deadline)
        _claim_and_recover(journal, configuration, fence, recover_resources=recover_resources,
                           preserve_jobs=preserve_jobs, deadline=deadline)
        yield fence
    except BaseException as exc:
        failure = exc
        raise
    finally:
        # Physical scopes alone cannot prove material reconciliation. A failed
        # recovery, admitted effect or orphan cleanup retains the same durable
        # owner even without physical scopes; later maintenance must retry it.
        release = failure is None
        if release:
            try:
                journal._check_maintenance_deadline()
                # Never release another owner's fence, including a partial claim.
                from demiflow.execution.journal.run_reader import read_maintenance_owner
                own = read_maintenance_owner(journal, fence)
                if own:
                    journal.release_execution(fence)
            except BaseException as cleanup:
                if failure is None:
                    raise
                failure.add_note('Maintenance owner release also failed: ' + str(cleanup))


def _recovery_deadline(configuration, *, deadline):
    """One original cleanup budget, shared by claim, physical proof and GC."""
    return min(time.monotonic() + configuration['limits']['cancel_grace_s'], deadline)


def _claim_and_recover(journal, configuration, fence, *, recover_resources, preserve_jobs, deadline,
                       after_claim=None, recovery_run=None):
    """The original runtime lease owner alone sequences recovery participants."""
    from demiflow.errors import ExecutionConflict
    if time.monotonic() >= deadline:
        raise ExecutionConflict('Original execution recovery deadline expired')
    attempt = journal.claim_execution(configuration, fence, handoff_cleanup=recover_resources)
    if after_claim is not None:
        if time.monotonic() >= deadline:
            raise ExecutionConflict('Original execution recovery deadline expired')
        after_claim(attempt)
    if recover_resources:
        _recover_original_resources(journal, configuration, fence,
            preserve_jobs=preserve_jobs, deadline=deadline, run=recovery_run)
    # Preserve the original publication exclusion and recursive-lease rule.
    # No artifact reconciliation can precede physical owner verification.
    from demiflow.execution.storage.lease import exclusive_here
    if not exclusive_here(journal.directory / '.dataflow-store') and journal.pending_dataflow_gc(mode='run_exclusive'):
        from demiflow.execution.storage.gc import recover_published_gc
        result = recover_published_gc(journal, fence, deadline=deadline)
        if result.get('blocked'):
            raise ExecutionConflict('Published artifact reconciliation is still owned or unknown: ' + result['blocked'])
    if time.monotonic() >= deadline:
        raise ExecutionConflict('Original execution recovery deadline expired')
    return attempt


@contextmanager
def stopped_publication_context(journal, *, expected_attempt, expected_revision, deadline, confirm_stopped):
    """Bind native commit operations to the original stopped owner's lease and fence.

    This context can settle admitted effects. It does not enter the active
    Dataset context, start an attempt or grant action/worker admission.
    """
    with _stopped_maintenance(journal, expected_attempt, expected_revision, deadline) as native:
        state, config, _, _ = _maintenance_snapshot(native, expected_attempt, expected_revision,
                                                    confirm_stopped, terminal=True)
        if config is None:
            raise RecoveryContractError("Stopped publication requires an original run identity")
        with _maintenance_owner(native, config) as fence:
            run = RunContext(native.directory, journal=native)
            run.ref = RunRef(str(native.directory), config['run_id'])
            run.fence, run.attempt, run.limits = fence, state['attempt'], config['limits']
            run.started = time.monotonic()
            run.deadline = time.time() + max(0, deadline-run.started)
            run.active = True
            run.stopped_publication = True
            try:
                with run.persist_admitted_effect():
                    yield run
            finally:
                run.active = False


def clean_stopped_execution(journal, *, expected_attempt, confirm_stopped, deadline,
                            expected_revision=None, preserve_jobs=False):
    """Clean a proven stopped native execution without changing host lifecycle."""
    with _stopped_maintenance(journal, expected_attempt, expected_revision, deadline) as maintenance:
        state, configuration, _, _ = _maintenance_snapshot(maintenance, expected_attempt,
            expected_revision, confirm_stopped)
        if configuration is not None:
            with _maintenance_owner(maintenance, configuration, recover_resources=True, preserve_jobs=preserve_jobs) as fence:
                maintenance.clean_orphans(fence)
        return dict(attempt=expected_attempt, revision=state['revision'], native_work=configuration is not None)


def admit_absent_create(journal, *, action_id, expected_attempt, expected_revision,
                        expected_uri, confirm_stopped, deadline):
    """Record current absence against the selected attempt's original write identity."""
    from demiflow.execution.contracts.recovery_contract import identifier
    from demiflow.errors import LanceResourceNotFound, ExecutionConflict
    from demiflow.execution.outputs.lance_sink import spec_from_identity
    from demiflow.lance.reconcile import reconcile_lance_create
    from demiflow.lance.storage import inspect_lance
    identifier(action_id)
    if type(expected_uri) is not str or not expected_uri or len(expected_uri.encode()) > 4096:
        raise ValueError('Invalid expected create URI')
    if expected_revision is None:
        raise ValueError('Create admission requires a revision')
    with _stopped_maintenance(journal, expected_attempt, expected_revision, deadline) as maintenance:
        state, configuration, binding, declaration = _maintenance_snapshot(maintenance, expected_attempt,
            expected_revision, confirm_stopped, terminal=True, action_id=action_id)
        result = dict(attempt=expected_attempt, revision=state['revision'], admitted=False)
        if binding is None or binding['uri'] != expected_uri:
            return result
        spec = spec_from_identity(declaration['sink'])
        maintenance._check_maintenance_deadline()
        try:
            receipt = reconcile_lance_create(spec.uri, request_hash=binding['request_hash'],
                                             operation_id=binding['operation_id'])
        except LanceResourceNotFound:
            receipt = None
        maintenance._check_maintenance_deadline()
        if receipt is not None:
            return result
        try:
            inspect_lance(spec.uri, None, spec.storage_options)
        except LanceResourceNotFound:
            pass
        else:
            maintenance._check_maintenance_deadline()
            return result
        maintenance._check_maintenance_deadline()
        _, current_configuration, current_binding, _ = _maintenance_snapshot(maintenance, expected_attempt,
            expected_revision, confirm_stopped, terminal=True, action_id=action_id)
        if current_configuration != configuration or current_binding != binding:
            raise ExecutionConflict('Create admission identity changed during storage verification')
        with _maintenance_owner(maintenance, configuration) as fence:
            maintenance.bind_source(fence, action_id + '-create-target-absent', binding)
        result['admitted'] = True
        return result


def _validate_runtime_protocol(configuration):
    """Only the persisted state protocol, never its producer's source version."""
    if (type(configuration) is not dict or type(configuration.get('format')) is not int
            or configuration['format'] != 1):
        raise RecoveryContractError('Unsupported or missing runtime identity format')
    if configuration.get('stream_protocol') != 'aligned-barrier-v2':
        raise RecoveryContractError('Unsupported or missing runtime stream protocol')
    if 'execution' in configuration:
        value = configuration['execution']
        if type(value) is not dict or value.get('schema') != 'demiflow.execution-config.v1':
            raise RecoveryContractError('Unsupported stored execution configuration')


class RunContext:
    """Platform control scope. Pipeline/operator arguments never carry this."""

    def __init__(self, directory, *, entry_identity=None, limits=None, resume=False,
                 journal=None, check_stop=None, training=None, explicit_limits=None,
                 execution: ExecutionConfig | None = None):
        from demiflow.execution.executors.plan_capture import current_capture
        if current_capture() is not None:
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('UNSUPPORTED_CAPABILITY',
                               'plan capture cannot start or resume an explicit run; use the construction entry')
        raw = Path(directory).absolute()
        if any(p.is_symlink() for p in (raw, *raw.parents)):
            raise RecoveryContractError("Run directory contains a symlink")
        self.directory = raw
        self.entry_identity = entry_identity
        self.requested_limits = limits
        if execution is not None and type(execution) is not ExecutionConfig:
            raise TypeError('execution must be an ExecutionConfig')
        worker_host_ref = None if execution is None else execution.worker_host_ref
        self.requested_execution = execution
        self.execution = None
        self.execution_binding = None
        self._worker_host = None
        self._worker_host_scope = None
        self._entry_host_cleanup_confirmed = False
        self.resource_envelope = None
        self._native_resources_inherited = False
        self._request_shares = None
        self.default_executor = None
        self._owns_executor = False
        self._sdk_executor_scope = None
        self._executor_borrows = {}
        self._token = None
        self.explicit_limits = declared_limit_keys(limits, explicit_limits)
        self.unconfirmed_window = 'hard'
        self.resuming = resume
        self._resume_expected_state = None
        self.training_project_root = None
        self.training = training
        if worker_host_ref is not None:
            from demiflow.execution.contracts.recovery_contract import identifier
            identifier(worker_host_ref)
        self.worker_host_ref = worker_host_ref
        self.external_control = journal is not None
        self.journal = journal or RunJournal(raw)
        self.check_stop_callback = check_stop
        self.fence = uuid.uuid4().hex
        self.position = 0
        self.active = False
        self._lease = None
        self._journal_connections = ExitStack()
        self._object_resource_lock = threading.RLock()
        self._lifecycle_lock = self._object_resource_lock
        self._closing = False
        self._cleanup_owners = set()
        self._cleanup_sealed = False
        self._control_declarations = {}
        self._execution_shares = None
        self._run_control_bounds = None
        self._source_window_limits = None
        self._source_recovery_snapshot = None
        self._source_window_recovery_pending = True
        self._execution_control_ready = False
        self._execution_control_admitted = False
        self._execution_control_retired = False
        self.started = None
        self._draining = False
        self._quarantined_workers = []
        self._quarantined_checks = {}
        self._diagnostic_owner = None
        self._driver_control_budget = None
        self._recovery_account = None
        self._material_gc_pending = None
        self._material_gc_result = None
        self._artifact_verifier = None

    @property
    def limits(self):
        from demiflow.execution.pipeline.run_context import active_limits
        return active_limits(self, self._limits)

    @limits.setter
    def limits(self, value):
        self._limits = value

    @property
    def native_resources_inherited(self):
        """Whether attach verified this exact native slice of a sealed host budget."""
        return self._native_resources_inherited

    @property
    def worker_host(self):
        """Lend this run's original admitted host, never a reconstructed copy."""
        with self._lifecycle_lock:
            self.assert_execution_control_ready()
            if self._closing or self._worker_host is None:
                raise RecoveryContractError('Run has no active admitted Worker host')
            return self._worker_host

    def report(self, *, attempt: int | None = None,
               action_ids: Sequence[str] | None = None,
               detail: Literal['identity', 'summary', 'full'] = 'summary') -> Mapping[str, Any]:
        """Read the original run facts without executing or recovering work.

        ``attempt`` selects recorded history; ``action_ids`` filters actions
        before reading their documents. ``detail`` selects identity, summary,
        or full historical documents plus optional sampled diagnostics.
        Native budgets are cumulative run facts, never estimated token/cost
        totals. Missing facts remain unavailable. All reliable fields share
        one read-only snapshot; diagnostics have a separate bounded time range.
        """
        import sqlite3
        from demiflow.execution.journal.run_reader import RunReadError, read_run
        from demiflow.execution.journal.run_telemetry import series

        if (action_ids is not None and (not isinstance(action_ids, Sequence)
                or isinstance(action_ids, (str, bytes)) or len(action_ids) > 10000)):
            raise RunReadError('Invalid report action selection', code='invalid_request')
        selected_ids = None if action_ids is None else tuple(action_ids)
        try:
            with read_run(self.directory, deadline=time.monotonic() + 1.) as reader:
                value = reader.execution_view(detail=detail, action_ids=selected_ids, attempt=attempt)
                selected = value['state'].get('attempt', 1)
                facts = reader.native_report_facts(selected_attempt=selected,
                    current_attempt=value['current_attempt'], detail=detail, action_ids=selected_ids)
                ref = getattr(self, 'ref', None)
                if ref is not None and (facts['identity'] or {}).get('run_id') not in (None, ref.run_id):
                    raise RunReadError('Report run identity differs from its RunRef')
                value['native_facts'] = facts
        except (sqlite3.Error, ValueError, TypeError, KeyError, UnicodeError) as exc:
            if isinstance(exc, RunReadError):
                raise
            raise RunReadError('Original run facts could not be read') from exc

        config = self.execution or self.requested_execution
        disabled = not config or not config.diagnostics
        diagnostics = dict(availability='disabled' if disabled else 'unavailable',
                           points=None, time_range=None, truncated=False)
        if detail == 'full' and (not disabled or selected != value['current_attempt']):
            sampled = series((config and config.diagnostics_root) or self.directory,
                             attempt=selected, resolution='raw', points=600)
            if sampled['availability'] == 'available':
                points = [point for point in sampled['points'] if point.get('kind') == 'engine_sample'
                          and (selected_ids is None or point['action_id'] in selected_ids)]
                diagnostics.update(availability='partial' if points else 'unavailable', points=points,
                    time_range=([points[0]['time'], points[-1]['time']] if points else None),
                    truncated=sampled.get('truncated', False), retention=sampled.get('retention'))
        value['diagnostics'] = diagnostics
        return value

    @staticmethod
    def validate_recovery_identity(configuration):
        """Validate native durable protocol before external lifecycle changes."""
        _validate_runtime_protocol(configuration)

    @classmethod
    def start(cls, directory=None, *, entry_identity=None, limits=None, training=None,
              execution=None):
        """Declare a new run with optional frozen execution settings.

        Identity, the runtime lease and effective limits are established when
        entering the returned context; construction starts no business work.
        Omitted execution settings are frozen as ExecutionConfig() at that
        binding and shared by the original host and action consumers.
        """
        directory = directory or Path(tempfile.gettempdir()) / "demiflow-runs" / uuid.uuid4().hex
        return cls(directory, entry_identity=entry_identity, limits=limits, training=training,
                   execution=execution)

    @classmethod
    def resume(cls, reference, *, entry_identity=None, limits=None, training=None,
               execution=None, _expected_state=None):
        """Continue an original RunRef under its saved identity and total limits.

        The returned context checks physical cleanup on entry. Actions still
        validate their original code, state and confirmed results separately.
        Missing historical execution settings remain absent; resume does not
        add today's defaults to the original configuration or sealed plans.
        """
        if not isinstance(reference, RunRef):
            raise TypeError("Resume requires the original platform RunRef")
        if _expected_state is not None and (
                type(_expected_state) is not tuple or len(_expected_state) != 3
                or type(_expected_state[0]) is not int or not 1 <= _expected_state[0] < 32
                or type(_expected_state[1]) is not int or not 0 <= _expected_state[1] < 2**63
                or _expected_state[2] != 'failed'):
            raise ValueError('Automatic continuation requires its exact failed attempt')
        # Unified history admission before any business start: the run must carry a
        # unified recovery contract with an understood durable protocol. The
        # original RunRef is preserved; per-action code/source/state/sink/cursor
        # compatibility is enforced by the recovery path (load_execution_version /
        # validate_resume_compatibility), never by rewriting source or fabricating a
        # replacement successful run.
        journal = RunJournal(reference.directory)
        binding = journal.recovery_identity()
        if binding is None:
            raise RecoveryContractError("Run has no unified recovery contract; cannot resume history")
        _validate_runtime_protocol(binding)
        if binding.get("run_id") != reference.run_id:
            raise RecoveryContractError("RunRef identity does not match its directory")
        context = cls(reference.directory, entry_identity=entry_identity, limits=limits, resume=True,
                      training=training, execution=execution)
        context.expected_run_id = reference.run_id
        context._resume_expected_state = _expected_state
        return context

    @staticmethod
    def cancel(reference):
        """Request cancellation through the existing lifecycle control record."""
        if type(reference) is not RunRef:
            raise TypeError('Cancellation requires the original platform RunRef')
        journal = RunJournal(reference.directory)
        binding = journal.recovery_identity()
        if binding is None or binding['run_id'] != reference.run_id:
            raise RecoveryContractError('Cancellation RunRef identity differs')
        return journal.transition({'running', 'starting'}, 'stopping')

    @classmethod
    def attach(cls, journal, *, entry_identity=None, limits=None, explicit_limits=None, check_stop=None,
               training_project_root=None, execution=None):
        """Adopt a supervisor's existing run/attempt; do not invent another run."""
        if not journal.path.is_file():
            raise RecoveryContractError('Attach requires an admitted host run')
        state = journal.execution_status()
        if state is None or type(state.get('attempt')) is not int or not 1 <= state['attempt'] <= 32:
            raise RecoveryContractError('Attach requires an admitted host attempt')
        resuming = state['attempt'] > 1
        binding = journal.recovery_identity() if resuming else None
        if resuming and binding is None:
            raise RecoveryContractError('Attached recovery requires its original run identity')
        if binding is not None and limits is not None and explicit_limits is None:
            # Older manifests recorded provenance only in the original run identity.
            explicit_limits = binding.get('limits_explicit', ())
        context = cls(journal.directory, journal=journal, entry_identity=entry_identity, limits=limits,
                      explicit_limits=explicit_limits, check_stop=check_stop, resume=resuming, execution=execution)
        context.training_project_root = training_project_root
        if execution is not None and execution.native_resources is not None:
            # This host adapter recognizes the original managed manifest only.
            # The caller's ExecutionConfig cannot self-declare inherited limits;
            # the complete immutable host limits must match first. Keep Forge's
            # existing native-limit projection as the sole producer of its slice.
            from demiflow.execution.journal.run_reader import read_run
            with read_run(journal.directory, deadline=time.monotonic() + 1.) as reader:
                admitted = reader.execution_view(detail='identity', attempt=state['attempt'])['manifest']
            if (admitted.get('runtime_contract') == 'demiflow_forge_runtime_v1'
                    and admitted.get('limits') == limits):
                from demiflow.execution.pipeline.execution_config import host_native_limits
                context._native_resources_inherited = dict(execution.native_resources) == host_native_limits(limits)
        if resuming:
            context.expected_run_id = binding['run_id'] if binding is not None else None
        return context

    def _bind_execution_configuration(self, configuration, *, existing):
        requested = self.requested_execution
        stored = configuration.get('execution')
        if requested is None and not existing:
            # Freeze once at birth, before host/declaration admission. Every
            # consumer receives this object; missing historical seals stay absent.
            requested = ExecutionConfig()
        if requested is not None and requested.worker_host_ref is None and self.worker_host_ref is not None:
            requested = replace(requested, worker_host_ref=self.worker_host_ref)
        if existing and stored is None:
            if (requested is not None and requested.durable_value()
                    != ExecutionConfig(worker_host_ref=self.worker_host_ref).durable_value()):
                raise RecoveryContractError('Execution configuration changed on resume')
            # A caller spelling out today's default is not historical proof.
            # Confirmed-result readers keep the original absent configuration.
            return None
        from demiflow.planning.dataflow_policy import resolve_runtime_policy
        _, bounds = resolve_runtime_policy({}, configuration['limits'], provider='local')
        if existing:
            original = ExecutionConfig.from_durable_value(stored, bounds=bounds)
            if original.worker_host_ref != self.worker_host_ref:
                raise RecoveryContractError('Stored execution configuration has a mismatched Worker deployment')
            if requested is not None and requested.durable_value() != original.durable_value():
                raise RecoveryContractError('Execution configuration changed on resume')
            self.execution = original if requested is None else replace(original,
                diagnostics=requested.diagnostics, diagnostics_root=requested.diagnostics_root,
                diagnostic_buffer_bytes=requested.diagnostic_buffer_bytes,
                exchange_shared_min_bytes=requested.exchange_shared_min_bytes)
        else:
            self.execution = requested
            configuration['execution'] = requested.durable_value()
        self.execution.validate_run_ceiling(configuration['limits'], bounds)
        return bounds

    def _bind_worker_host(self):
        from demiflow.execution.hosts.pipeline_deployment import admitted_worker_host
        from demiflow.execution.pipeline.local_kernel import current_dataset_executor

        selected = current_dataset_executor()
        hint = None
        if self.worker_host_ref is None and selected is not None:
            # This names the original adapter's intent only. The host owner
            # must prove the actual local/connected-Ray carrier independently.
            hint = {'local': 'local', 'ray': 'ray_core'}.get(selected.NAME)
            if hint is None:
                raise RecoveryContractError('Dataset executor has no supported Worker host intent')
        with self._lifecycle_lock:
            if self._worker_host is not None:
                raise RecoveryContractError('Run Worker host was already admitted')
            # This owner must not live in the unconditional journal stack:
            # unknown physical/GC results retain its original connection.
            scope = admitted_worker_host(
                execution_binding=self.execution_binding, deployment_ref=self.worker_host_ref,
                provider_hint=hint)
            self._worker_host_scope = scope
            self._worker_host = scope.__enter__()
            if (self.execution is not None and self.execution.worker_mode == 'thread'
                    and self._worker_host.provider != 'local'):
                from demiflow.execution.contracts.dataflow_errors import DataflowError
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Thread mode requires a local Worker deployment')

    def _exit_worker_host_scope(self, *, confirmed, error=None):
        scope = self._worker_host_scope
        if scope is None:
            return
        if confirmed:
            scope.__exit__(None, None, None)
            self._worker_host_scope = None
        else:
            # 08's explicit context has no destructor cleanup. Keep the exact
            # original owner even after closing this run's entry/journal FDs.
            pending = error or RecoveryContractError('Original host owners or material GC remain unconfirmed')
            scope.__exit__(type(pending), pending, pending.__traceback__)

    def _bind_execution_executor(self):
        execution = self.execution
        from demiflow.execution.pipeline.local_kernel import current_dataset_executor, dataset_executor_scope
        selected = current_dataset_executor()
        if selected is not None:
            self._borrow_execution_executor(selected)
            self.default_executor = selected
            return
        if execution is None:
            return
        from demiflow.execution.executors.local import LocalDatasetExecutor
        from demiflow.planning.policy import parse_platform_planning_policy
        planning = parse_platform_planning_policy(execution.planning)
        if self._worker_host.provider == 'ray_core':
            from demiflow.execution.executors.ray import RayDatasetExecutor
            self.default_executor = RayDatasetExecutor(
                workers=execution.workers or min(4, planning.max_parallelism),
                resource_root=execution.resource_root, planning_policy=planning)
        else:
            self.default_executor = LocalDatasetExecutor(
                workers=execution.workers or min(4, planning.max_parallelism), block_size=execution.block_size,
                resource_root=execution.resource_root, diagnostics_root=execution.diagnostics_root,
                planning_policy=planning)
        self._owns_executor = True
        self._journal_connections.callback(self._close_owned_executor)
        self.default_executor.bind_declaration_scope(self.ref, execution_binding=self.execution_binding)
        scope = dataset_executor_scope(self.default_executor)
        scope.__enter__()
        self._sdk_executor_scope = scope

    def _close_owned_executor(self):
        if self._owns_executor:
            self._owns_executor = False
            self.default_executor.close()

    def _borrow_execution_executor(self, executor):
        """Keep each borrowed port bound until this run's real owners finish."""
        with self._lifecycle_lock:
            if not self.active or self._closing:
                raise RecoveryContractError('Closed run cannot borrow an executor')
            if executor in self._executor_borrows:
                if executor.execution_binding != self.execution_binding:
                    raise RecoveryContractError('Borrowed executor binding changed')
                return
            if len(self._executor_borrows) >= self._run_control_bounds.max_nodes:
                raise RecoveryContractError('Run executor borrows exceed its bounded metadata')
            borrow = executor.borrow_declaration_scope(self.ref,
                execution_binding=self.execution_binding, execution=self.execution)
            borrow.__enter__()
            self._executor_borrows[executor] = borrow
            self._journal_connections.callback(self._return_borrowed_executor, executor)

    def _return_borrowed_executor(self, executor):
        borrow = self._executor_borrows.pop(executor, None)
        if borrow is not None:
            borrow.__exit__(None, None, None)

    def _restore_current(self):
        if self._token is not None:
            token, self._token = self._token, None
            _CURRENT.reset(token)

    def _unbind_execution_executor(self):
        # ContextVar tokens belong to this Driver thread. The object itself
        # can remain in the original asynchronous drain stack until safe close.
        if self._sdk_executor_scope is not None:
            scope, self._sdk_executor_scope = self._sdk_executor_scope, None
            scope.__exit__(None, None, None)

    def _bind_request_share_authority(self, bounds):
        self.execution_binding = (self.ref.run_id, self.attempt, self.fence,
                                  identity(self.execution.durable_value() if self.execution else None))
        self._request_sender_admitted = self.journal.source_binding(_REQUEST_SENDER_ORIGIN) is not None

    def get_request_shares(self, *, bounds):
        """Lazily lend the one run authority after original resource recovery."""
        from demiflow.execution.contracts.dataflow import Bounds
        if type(bounds) is not Bounds:
            raise TypeError('Request shares require the original action Bounds')
        with self._lifecycle_lock:
            self.assert_execution_control_ready()
            if self._closing:
                raise RecoveryContractError('Closing run cannot lend request state')
            if self.execution is None or not self.execution.has_request_quotas:
                return None
            if self._request_shares is None:
                from demiflow.execution.journal.request_shares import RequestShareState
                prior = self.attempt - 1 if self.attempt > 1 else None
                state = RequestShareState(run_id=self.ref.run_id, quota_epoch=self.attempt, fence=self.fence,
                    policies=self.execution.request_policies, resources=self.execution.request_resources,
                    bounds=self._run_control_bounds, prior_quota_epoch=prior)
                # Absence proves no previous attempt used the original sender
                # port; otherwise only its durable actual exit opens recovery.
                if prior is not None and (not self._request_sender_admitted or self.journal.request_senders_exited(
                        run_id=self.ref.run_id, prior_attempt=prior, bounds=self._run_control_bounds)):
                    state.confirm_prior_sender_exit(prior_quota_epoch=prior)
                self._request_shares = state
            return self._request_shares

    def record_request_sender_admission(self, binding, *, provider_uid=None):
        """Pin the original grant authority before the first trusted sender can use it."""
        if self.execution is None or not self.execution.has_request_quotas:
            return
        with self._object_resource_lock:
            self.journal.record_request_sender(self.fence, binding, provider_uid=provider_uid,
                                               bounds=self._run_control_bounds)
            self._request_sender_admitted = True

    def bind_driver_control_budget(self, *, capacity_bytes, raw_window_bytes, operation_bytes=0,
                                   completion_peak_bytes=0, control_retained_bytes=0):
        """Bind the one run control account after recovery, under its owner lock.

        07 partitions/rebinds the original budget; this port owns its lifecycle.
        Completion and retained-control peaks come from the original sealed
        layout and are passed unchanged to that same account's partitioner.
        Failed rebinds preserve the same account and every outstanding hold.
        Capacity includes operation bytes and must fit both the original run
        configuration and its inherited parent control/resident ceilings.
        Closing forbids new bindings, but holders may still release their bytes.
        """
        from demiflow.execution.scheduler.driver_control import control_base_capacity, prepare_control_budget
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        with self._lifecycle_lock:
            self.assert_execution_control_ready()
            if type(capacity_bytes) is not int or not 0 < capacity_bytes < 2**63:
                raise ValueError('Original control capacity must be finite positive int63 bytes')
            bounds = self._run_control_bounds
            if self.execution is not None and self.execution.memory_bytes is not None:
                bounds = replace(bounds, max_resident_bytes=min(
                    bounds.max_resident_bytes, self.execution.memory_bytes))
            envelope = self.resource_envelope
            if envelope is not None:
                bounds = replace(bounds, max_resident_bytes=min(
                    bounds.max_resident_bytes, envelope['memory_bytes']))
            maximum = control_base_capacity(bounds, operation_bytes=operation_bytes)
            if envelope is not None and envelope['control_reserved'] is not None:
                # The parent's control grant covers C + operation, not C alone.
                maximum = min(maximum, envelope['control_reserved']['memory_bytes'])
            if capacity_bytes > maximum:
                raise DataflowError('RESOURCE_INFEASIBLE',
                    'Control and operation capacity exceeds the original run or inherited ceiling')
            budget = prepare_control_budget(self._driver_control_budget,
                capacity_bytes=capacity_bytes, raw_window_bytes=raw_window_bytes,
                operation_bytes=operation_bytes, completion_peak_bytes=completion_peak_bytes,
                control_retained_bytes=control_retained_bytes)
            if self._driver_control_budget is not None and budget is not self._driver_control_budget:
                raise RecoveryContractError('Control rebind replaced its original run account')
            self._driver_control_budget = budget
            return budget

    def register_cleanup_blocker(self, action, *, owner, retry, check_complete):
        """Retain an original action's cleanup until its checker proves completion.

        ``retry()`` continues only the same owner's cleanup; ``check_complete()``
        returns None after actual completion, otherwise raises. The exact owner
        and callbacks are pinned, bounded with iterator obligations, and remain
        callable during run drain. This creates no action or business retry.
        """
        if owner is None or not callable(retry) or not callable(check_complete):
            raise TypeError('Cleanup requires its original owner, retry and completion checker')
        with self._lifecycle_lock:
            self._check_cleanup_action(action)
            for item in self._cleanup_owners:
                if isinstance(item, _ActionCleanupBlocker) and item.owner is owner:
                    if item.action is not action or item.retry != retry or item.check_complete != check_complete:
                        raise RecoveryContractError('Original cleanup ownership cannot change')
                    return
            if len(self._cleanup_owners) >= 1024:
                raise RecoveryContractError('Run cleanup registration exceeds its bounded metadata')
            self._cleanup_owners.add(_ActionCleanupBlocker(self, action, owner, retry, check_complete))

    def _check_cleanup_action(self, action):
        if (not self.active or self._cleanup_sealed or type(action) is not RunAction or action.context is not self
                or action._compilation_binding is None
                or action._compilation_binding != self.execution_binding):
            raise RecoveryContractError('Cleanup requires the originally admitted action/run')

    def release_cleanup_blocker(self, action, *, owner):
        """Release only that action's original responsibility after its checker.

        A failed or non-None check retains the exact entry; another action's
        completion cannot clear it. No caller boolean stands in for proof.
        """
        with self._lifecycle_lock:
            self._check_cleanup_action(action)
            item = next((item for item in self._cleanup_owners
                if isinstance(item, _ActionCleanupBlocker) and item.owner is owner), None)
            if item is None or item.action is not action:
                raise RecoveryContractError('No matching original cleanup responsibility')
        with item.lock:
            if item.check_complete() is not None:
                raise RecoveryContractError('Cleanup checker must confirm completion or raise')
            with self._lifecycle_lock:
                self._check_cleanup_action(action)
                self._cleanup_owners.discard(item)

    def request_material_gc(self, bounds):
        """Retain one tightest original GC budget until collection succeeds.

        This records cleanup work, including during drain; it authorizes no
        deletion. The original physical/resource and cleanup gates still apply.
        """
        from demiflow.execution.contracts.dataflow import Bounds
        if type(bounds) is not Bounds:
            raise TypeError('Material GC requires the original Bounds')
        with self._lifecycle_lock:
            if not self.active:
                raise RecoveryContractError('Closed run cannot accept material cleanup')
            previous = self._material_gc_pending
            self._material_gc_pending = bounds if previous is None else replace(previous,
                **{field.name: min(getattr(previous, field.name), getattr(bounds, field.name))
                   for field in fields(bounds)})

    def artifact_proof_verifier(self):
        """Return this run's bounded verify-only file proof cache.

        Confirmed results remain verifiable after run exit. The 14-owned
        verifier holds no file/body and grants no read or deletion authority.
        """
        with self._lifecycle_lock:
            if self._artifact_verifier is None:
                from demiflow.execution.storage.artifact_proof import ArtifactProofs
                self._artifact_verifier = _ArtifactVerifier(ArtifactProofs(capacity=256))
            return self._artifact_verifier

    def _finish_material_gc(self):
        from demiflow.execution.storage.gc import finish_run_gc
        with self._lifecycle_lock:
            bounds = self._material_gc_pending
        if bounds is None:
            return
        now = time.monotonic()
        remaining = min(self.deadline - time.time(), self.limits['timeout_s'] - (now - self.started))
        allowance = min(5, bounds.timeout_ms / 1000)
        if remaining < allowance + 1:
            self._material_gc_result = {'removed': 0, 'bytes': 0,
                'blocked': 'Insufficient remaining time for optional material GC', 'deferred': True}
            return
        try:
            result = finish_run_gc(self.journal, self.fence, bounds=bounds, deadline=now + allowance)
        except BaseException as error:
            self._material_gc_result = {'removed': 0, 'bytes': 0, 'blocked': str(error)}
            raise
        with self._lifecycle_lock:
            self._material_gc_result = result
            if not result.get('blocked') and self._material_gc_pending is bounds:
                self._material_gc_pending = None

    @property
    def control_declarations(self):
        """A detached read-only snapshot of this run's construction-token IDs."""
        from types import MappingProxyType
        with self._object_resource_lock:
            return MappingProxyType(dict(self._control_declarations))

    def commit_control_bindings(self, delta, *, bounds):
        """Atomically retain a compiler increment, or ask 03 to lower again.

        Only current in-memory construction tokens are stored here. A conflict
        commits no member; neither tokens nor this map enter the run journal.
        """
        from demiflow.execution.contracts.dataflow import Bounds
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.execution_shares import freeze_control_bindings
        from demiflow.execution.contracts.recovery_contract import document
        if type(bounds) is not Bounds:
            raise DataflowError('INVALID_CONTRACT', 'Execution bindings require original Bounds')
        delta = freeze_control_bindings(delta)
        if len(delta) > bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Action execution bindings exceed its node bound')
        try:
            document(dict(delta), maximum=bounds.max_control_bytes)
        except RecoveryContractError:
            raise DataflowError('BUDGET_EXCEEDED', 'Action execution bindings exceed its control byte bound') from None
        with self._object_resource_lock:
            self.assert_execution_control_ready()
            merged = dict(self._control_declarations)
            reverse = {declaration: token for token, declaration in merged.items()}
            for token, declaration in delta.items():
                if (token in merged and merged[token] != declaration
                        or declaration in reverse and reverse[declaration] != token):
                    return False
                merged[token], reverse[declaration] = declaration, token
            if len(merged) > self._run_control_bounds.max_nodes:
                raise DataflowError('BUDGET_EXCEEDED', 'Run execution bindings exceed the original node bound')
            try:
                document(merged, maximum=self._run_control_bounds.max_control_bytes)
            except RecoveryContractError:
                raise DataflowError('BUDGET_EXCEEDED', 'Run execution bindings exceed the control byte bound') from None
            self._control_declarations = merged
            return True

    def assert_execution_control_ready(self):
        """Require this entry's original synchronous resource recovery proof.

        Neither a new attempt number nor absence of an admission marker proves
        old holders absent. Only successful claim_execution(recover_resources)
        and binding validation open this gate; 08 performs all physical checks.
        """
        with self._object_resource_lock:
            if not self.active or not self._execution_control_ready:
                raise RecoveryContractError('Execution control requires an active run with recovered original resources')
            self.check_stop()

    def record_execution_control_admission(self):
        """Pin the fixed protocol origin before the first controlled work dispatch."""
        with self._object_resource_lock:
            self.assert_execution_control_ready()
            if not self._execution_control_admitted:
                self.journal.bind_source(self.fence, _EXECUTION_CONTROL_ORIGIN, {
                    'schema': 'demiflow.execution-control-origin.v1', 'run_id': self.ref.run_id,
                })
                self._execution_control_admitted = True

    def get_execution_shares(self, *, bounds):
        """Borrow 07's state bounded by the original run, never a first action.

        The caller keeps validating its own graph/messages against ``bounds``;
        different action budgets do not change the run authority's total table.
        """
        from demiflow.execution.scheduler.execution_shares import ExecutionShareState
        from demiflow.execution.contracts.dataflow import Bounds
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        with self._object_resource_lock:
            self.assert_execution_control_ready()
            if type(bounds) is not Bounds:
                raise DataflowError('INVALID_CONTRACT', 'Execution authority requires original action Bounds')
            if self._execution_shares is None:
                groups = {} if self.execution is None else self.execution.node_groups
                state = ExecutionShareState(run_id=self.ref.run_id, fence=self.fence,
                    quota_epoch=self.attempt, node_groups=groups, bounds=self._run_control_bounds,
                    source_window=self._source_window_limits,
                    source_window_recovery_pending=self._source_window_recovery_pending)
                self._execution_shares = state
            return self._execution_shares

    def confirm_source_window_recovery(self) -> None:
        """Open source leasing only after original run-wide recovery facts pass.

        The action driver calls this before leasing source credit, after checking
        a selected recovery image when one exists. The entry's original bounded
        snapshot and run bounds select 13's factual checks; callers cannot supply
        a replacement proof. Confirmed result reads need no lease.
        """
        with self._lifecycle_lock:
            self.assert_execution_control_ready()
            if not self._source_window_recovery_pending:
                return
            snapshot = self._source_recovery_snapshot
            if snapshot is None:
                raise RecoveryContractError('Source recovery lacks the original entry inventory')
            state = self.get_execution_shares(bounds=self._run_control_bounds)
        # Material authentication belongs to 13. Do not hold the lifecycle lock
        # across its original journal/material reads or replace them with an
        # empty inventory, a physical exit, or a caller-supplied boolean.
        from demiflow.execution.checkpoint.history import assert_run_source_recovery
        assert_run_source_recovery(self, snapshot=snapshot,
                                   bounds=self._run_control_bounds)
        with self._lifecycle_lock:
            self.assert_execution_control_ready()
            if state is not self._execution_shares:
                raise RecoveryContractError('Source recovery lost the original run authority')
            state.confirm_source_window_recovery()
            self._source_window_recovery_pending = False

    def __enter__(self):
        if self._execution_control_retired or self.active:
            raise RecoveryContractError('A closed or already-entered RunContext cannot be reused')
        if current_run() is not None:
            raise RecoveryContractError("A driver cannot nest independent run contexts")
        self.directory.mkdir(parents=True, exist_ok=True)
        self._lease = _open_runtime_lease(self.directory)
        try:
            old = self.journal.recovery_identity()
            if self.resuming and old is None:
                raise RecoveryContractError("Run has no unified recovery contract")
            if not self.resuming and not self.external_control and self.journal.path.exists():
                raise RecoveryContractError("Run already exists; resume its RunRef explicitly")
            if old is not None:
                _validate_runtime_protocol(old)
                if self.entry_identity is not None and old["entry_identity"] != self.entry_identity:
                    raise RecoveryContractError("Run entry identity changed")
                if self.requested_limits is not None and execution_limits(self.requested_limits) != old["limits"]:
                    raise RecoveryContractError("Run limits changed on resume")
                if self.requested_limits is not None and sorted(self.explicit_limits) != old.get('limits_explicit', []):
                    raise RecoveryContractError('Run limits semantics changed on resume')
                if self.worker_host_ref is not None and self.worker_host_ref != old.get('worker_host_ref'):
                    raise RecoveryContractError("Worker deployment changed on resume")
                self.worker_host_ref = old.get('worker_host_ref')
                configuration = old
            else:
                from demiflow.execution.seal.program_identity import platform_identity
                revision = platform_identity()  # Birth provenance only; never a resume gate.
                configuration = dict(format=1, stream_protocol="aligned-barrier-v2", run_id=uuid.uuid4().hex,
                    entry_identity=self.entry_identity, limits=execution_limits(self.requested_limits),
                    platform_revision=revision, started_at=time.time(),
                    limits_explicit=sorted(self.explicit_limits),
                    # Its default unconfirmed source window is a target (see the
                    # driver's source shares); a run recorded without this
                    # keeps the hard window it was created with.
                    unconfirmed_window='target')
                if self.worker_host_ref is not None:
                    configuration['worker_host_ref'] = self.worker_host_ref
                    configuration['native_host_admission'] = 'journal-origin-v1'
            if self.worker_host_ref is not None:
                from demiflow.execution.hosts.pipeline_deployment import resolve_run_worker
                # Refuse unknown named deployments before initializing a run.
                # This pure lookup grants no connection or resource ownership.
                resolve_run_worker(self.worker_host_ref)
                self._native_host_admission = configuration.get('native_host_admission')
            self.ref = RunRef(str(self.directory), configuration["run_id"])
            if self.resuming and self.ref.run_id != self.expected_run_id:
                raise RecoveryContractError("RunRef identity does not match its directory")
            self.limits = configuration["limits"]
            self.explicit_limits = frozenset(configuration.get("limits_explicit", ()))
            self.unconfirmed_window = configuration.get('unconfirmed_window', 'hard')
            from types import MappingProxyType
            self._source_window_limits = MappingProxyType({
                'rows': configuration['limits']['checkpoint_unconfirmed_rows'],
                'bytes': configuration['limits']['checkpoint_unconfirmed_bytes'],
                'byte_mode': ('target' if self.unconfirmed_window == 'target'
                              and 'checkpoint_unconfirmed_bytes' not in self.explicit_limits else 'hard'),
                # No additional run-wide source allowance has been proven by
                # the original physical admission. Per-worker row sizes and
                # RSS grants cannot enlarge this shared unconfirmed window.
                'headroom_bytes': 0,
            })
            bounds = self._bind_execution_configuration(configuration, existing=old is not None)
            if bounds is None:
                from demiflow.planning.dataflow_policy import resolve_runtime_policy
                _, bounds = resolve_runtime_policy({}, configuration['limits'], provider='local')
            self._run_control_bounds = bounds
            self.deadline = configuration["started_at"] + self.limits["timeout_s"]
            # This is the parent's actual frozen grant, not another grant or
            # a reconstruction from the run's requested resource ceilings.
            from demiflow.resources.capacity import inherited_envelope
            self.resource_envelope = inherited_envelope()
            if not self.external_control:
                if not self.resuming:
                    self.journal.initialize(configuration, attempts=True)
                    self.journal.transition({None}, "prepared")
                else:
                    state = self.journal.execution_status()
                    if (self._resume_expected_state is not None
                            and (state['attempt'], state['revision'], state['status']) != self._resume_expected_state):
                        raise RecoveryContractError('Original failed attempt changed before automatic continuation')
                    if state["status"] in {"running", "starting", "stopping", "prepared"}:
                        self.journal.transition({state["status"]}, "interrupted")
                        state = self.journal.execution_status()
                    if state["status"] == "succeeded":
                        raise RecoveryContractError("A completed run cannot create another attempt")
                    self.journal.begin_attempt(expected_attempt=state["attempt"],
                                               expected_revision=state["revision"])
                self.journal.transition({"prepared"}, "running")
            recovery_deadline = _recovery_deadline(configuration,
                deadline=time.monotonic() + self.deadline - time.time())
            recovery = RunJournal(self.directory, attempt=self.journal.attempt,
                                  _maintenance_deadline=recovery_deadline)
            def admit_original_host(attempt):
                self.attempt = attempt
                self.execution_binding = (self.ref.run_id, attempt, self.fence,
                    identity(self.execution.durable_value() if self.execution else None))
                # Ray recovery must inspect the original connected cluster.
                # This admits only that carrier; the action gate remains shut
                # until its original resources and artifacts are reconciled.
                self._bind_worker_host()
            with recovery.connection_scope():
                self.attempt = _claim_and_recover(recovery, configuration, self.fence,
                    recover_resources=True, preserve_jobs=True, deadline=recovery_deadline,
                    after_claim=admit_original_host, recovery_run=self)
            self._entry_host_cleanup_confirmed = True
            self.journal = RunJournal(self.directory, attempt=self.attempt)
            self._journal_connections.enter_context(self.journal.connection_scope())
            # Original material rows can lack an action or birth-attempt link.
            # Let their existing owner capture bounded identities before any
            # current action/prepare can create indistinguishable rows. This
            # snapshot is not proof of cleanup and never opens the lease gate.
            from demiflow.execution.checkpoint.history import capture_run_source_recovery
            self._source_recovery_snapshot = capture_run_source_recovery(
                self, bounds=self._run_control_bounds)
            self.journal.clean_orphans(self.fence)
            self._bind_request_share_authority(bounds)
            origin = self.journal.source_binding(_EXECUTION_CONTROL_ORIGIN)
            if origin is not None and origin != {
                    'schema': 'demiflow.execution-control-origin.v1', 'run_id': self.ref.run_id}:
                raise RecoveryContractError('Execution control admission binding differs from the original run')
            self._execution_control_admitted = origin is not None
            self.active = True
            self.started = time.monotonic()
            self._token = _CURRENT.set(self)
            self._bind_execution_executor()
            # The explicit 08 recovery above retired original row-worker
            # scopes; preserved training jobs remain separate original owners.
            self._execution_control_ready = True
            iterator = _ITERATION_OWNER.get()
            if iterator is not None:
                iterator._register_run(self, owns_run=True)
            return self
        except BaseException as failure:
            self._execution_control_ready = False
            self._execution_control_retired = True
            for cleanup in (self._unbind_execution_executor, self._restore_current,
                            lambda: self._exit_worker_host_scope(
                                confirmed=self._entry_host_cleanup_confirmed, error=failure),
                            self._journal_connections.close,
                            self._close_runtime_lease):
                try:
                    cleanup()
                except BaseException as cleanup_error:
                    if cleanup_error is not failure:
                        failure.add_note('Run entry cleanup also failed: ' + str(cleanup_error))
            self.active = False
            raise

    def _close_runtime_lease(self):
        if self._lease is not None:
            os.close(self._lease)
            self._lease = None

    def __exit__(self, exc_type, exc, tb):
        with self._lifecycle_lock:
            if not self.active or self._closing:
                raise RecoveryContractError('Only an entered RunContext can exit once')
            self._closing = True
            iterators = tuple(self._cleanup_owners)
            self._execution_control_ready = False
            self._execution_control_retired = True
        failure = exc

        def remember(label, error):
            nonlocal failure
            if failure is None:
                failure = error
            elif error is not failure:
                failure.add_note(label + ': ' + str(error))

        def cleanup(label, callback):
            try:
                callback()
            except BaseException as error:
                remember(label, error)
                return False
            return True

        if self._request_shares is not None:
            cleanup('Request admission closure also failed', self._request_shares.begin_close)
        for iterator in iterators:
            if not isinstance(iterator, _ContextIterator) or not iterator._operating:
                cleanup('Run owned cleanup also failed', iterator.close)
        cleanup('Dataset executor unbinding also failed', self._unbind_execution_executor)
        cleanup('Run context restoration also failed', self._restore_current)

        def finish_owned_resources():
            """Apply the same completion gates after synchronous or deferred exit."""
            with self._lifecycle_lock:
                if self._cleanup_owners:
                    raise RecoveryContractError('Original cleanup responsibilities are still held')
                self._cleanup_sealed = True
            def check_owned_exit():
                from demiflow.execution.hosts.run_state import RunResourceState
                with self._lifecycle_lock:
                    if self._cleanup_owners:
                        raise RecoveryContractError('Original action or iterator cleanup remains unconfirmed')
                if RunResourceState(self.journal).unfinished_scopes(self.ref.run_id):
                    raise RecoveryContractError('Original physical resource scopes remain unconfirmed')

            def check_complete():
                if self.journal.incomplete_execution():
                    raise RecoveryContractError('Run has unconfirmed actions, outputs, state or source ACKs')

            def check_final_state():
                # Unknown or deferred optional collection does not replace
                # either mandatory gate, including in an asynchronous drain.
                cleanup('Run stop check also failed', self.check_stop)
                cleanup('Run completion check also failed', check_complete)

            try:
                owners_exited = True
                with self._lifecycle_lock:
                    checks = tuple(self._quarantined_checks.values())
                for check_owner_result in checks:
                    if not cleanup('Original action cleanup result also failed', check_owner_result):
                        owners_exited = False
                finish_hosts = getattr(self, '_finish_worker_hosts', None)
                if finish_hosts is not None and not cleanup('Native Worker host closure also failed', finish_hosts):
                    owners_exited = False
                # A terminated cleanup thread may have failed. Its termination
                # alone never proves that resources or material owners exited.
                if not cleanup('Run owner verification also failed', check_owned_exit):
                    owners_exited = False
                if not owners_exited:
                    return  # Original recovery retains the durable owner/scope facts.
                if not cleanup('Dataset executor closure also failed', self._close_owned_executor):
                    return
                if self._execution_shares is not None and not cleanup(
                        'Execution share retirement also failed', self._execution_shares.retire):
                    return  # Unreturned holders are not refunded by run shutdown.
                if self._request_shares is not None:
                    def close_request_shares():
                        if self._request_shares.close() is not True:
                            raise RecoveryContractError('Original request senders or recovery gate remain unconfirmed')
                    if not cleanup('Request share retirement also failed', close_request_shares):
                        return
                gc_finished = cleanup('Run GC also failed', self._finish_material_gc)
                if not gc_finished:
                    check_final_state()
                    return
                result = self._material_gc_result
                if result and result.get('blocked'):
                    try:
                        deferred = (result.get('deferred') is True
                                    and not self.journal.pending_dataflow_gc())
                    except BaseException as error:
                        remember('Run GC deferral verification also failed', error)
                        check_final_state()
                        return
                    if not deferred:
                        check_final_state()
                        remember('Run GC remains pending', RecoveryContractError(
                            'Run GC remains pending: ' + str(result['blocked'])))
                        return
                if not cleanup('Run orphan cleanup also failed',
                               lambda: self.journal.clean_orphans(self.fence)):
                    check_final_state()
                    return
                check_final_state()
                if not cleanup('Run host connection closure also failed',
                        lambda: self._exit_worker_host_scope(confirmed=True)):
                    return
                if not self.external_control:
                    cleanup('Run final confirmation also failed', lambda: self.journal.finish_execution(
                        self.fence, 'succeeded' if failure is None else 'failed'))
                else:
                    cleanup('Run final confirmation also failed', lambda: self.journal.release_execution(self.fence))
            finally:
                self.active = False
                if self._worker_host_scope is not None:
                    cleanup('Run host connection retention also failed',
                            lambda: self._exit_worker_host_scope(confirmed=False, error=failure))
                cleanup('Run journal closure also failed', self._journal_connections.close)
                cleanup('Run lease closure also failed', self._close_runtime_lease)

        with self._lifecycle_lock:
            workers = [worker for worker in self._quarantined_workers if worker.is_alive()]
            pending_owners = tuple(self._cleanup_owners)
            pending_cleanup = bool(pending_owners)
            if not workers and not pending_cleanup:
                self._cleanup_sealed = True
        if workers or pending_cleanup:
            # Keep the original journal and lease with actual live cleanup.
            # Entry locks are distinct from persistent physical allocations.
            self._draining = bool(workers or any(not isinstance(item, _ContextIterator)
                or not item._operating for item in pending_owners))
            # Reentrant exit from an implicit iterator's own close must hand
            # back to that close before the same object can be retried.
            if workers or any(not isinstance(item, _ContextIterator) or not item._operating
                              for item in pending_owners):
                pending_error = RecoveryContractError('Native writer or iterator is isolated while draining; run lease is retained')
                remember('Run has live owned cleanup', pending_error)

            def drain_owned_resources():
                join_failed = set()
                try:
                    pending = workers
                    reported = set()
                    while True:
                        with self._lifecycle_lock:
                            owners = tuple(self._cleanup_owners)
                        for owner in owners:
                            try:
                                owner.close()
                            except BaseException as error:
                                if owner not in reported:
                                    remember('Run deferred cleanup also failed', error)
                                    reported.add(owner)
                        for worker in pending:
                            try:
                                worker.join(0.05)
                            except BaseException as error:
                                if worker not in join_failed:
                                    remember('Run drain also failed', error)
                                    join_failed.add(worker)
                                # A failed wait does not stop its real owner.
                                # Keep this finalizer following it, with bounded
                                # error notes and without a busy retry loop.
                                if worker.is_alive():
                                    threading.Event().wait(0.05)
                        with self._lifecycle_lock:
                            pending = [worker for worker in self._quarantined_workers if worker.is_alive()]
                            reported.intersection_update(self._cleanup_owners)
                            if not pending and not self._cleanup_owners:
                                self._cleanup_sealed = True
                                break
                        threading.Event().wait(0.05)
                    finish_owned_resources()
                finally:
                    self._drain_failure = failure

            with self._lifecycle_lock:
                existing_drain = getattr(self, '_drain_finalizer', None)
                if existing_drain is not None and existing_drain.is_alive():
                    # An implicit iterator's first failed close already started
                    # this same follower. Return through its original scopes;
                    # the iterator's successful close resumes finalization.
                    self._drain_resume = drain_owned_resources
                    if exc is None and failure is not None:
                        raise failure
                    return False
                self._drain_finalizer = threading.Thread(target=drain_owned_resources,
                    name='demiflow-owned-writer-drain', daemon=True)
            try:
                self._drain_finalizer.start()
            except BaseException as error:
                remember('Run drain thread could not start', error)
                # If a new follower cannot be started, this exiting controller
                # remains the real follower until the registered owners stop.
                # Never leave their lease with an unstarted finalizer.
                with self._lifecycle_lock:
                    reentrant_cleanup = any(isinstance(owner, _ContextIterator) and owner._operating
                                            for owner in self._cleanup_owners)
                if reentrant_cleanup:
                    # This same call stack must return before retrying its
                    # original iterator. Its successful close resumes drain.
                    self._drain_resume = drain_owned_resources
                else:
                    drain_owned_resources()
            if exc is None and failure is not None:
                raise failure
            return False
        finish_owned_resources()
        if exc is None and failure is not None:
            raise failure
        return False

    def _follow_implicit_cleanup(self, iterator):
        """Activate this run's original follower before a lazy scope can exit.

        A failed delivery must retain its checked/action scopes, so __exit__
        has not necessarily run yet. The same bounded registry and finalizer
        continue its original close; no read, action or resource is recreated.
        When those scopes really exit, __exit__ hands its final gates back to
        this follower instead of starting a second one.
        """
        with self._lifecycle_lock:
            if (not self.active or self._closing or iterator not in self._cleanup_owners
                    or not iterator._owns_run):
                return
            existing = getattr(self, '_drain_finalizer', None)
            if existing is not None and existing.is_alive():
                return
            self._draining = True
            self._execution_control_ready = False
            def follow_original_close():
                while True:
                    try:
                        iterator.close()
                        return
                    except BaseException as error:
                        # Keep only one failure, not an unbounded retry log.
                        if getattr(self, '_drain_failure', None) is None:
                            self._drain_failure = error
                    threading.Event().wait(0.05)
            self._drain_finalizer = threading.Thread(target=follow_original_close,
                name='demiflow-owned-writer-drain', daemon=True)
            self._drain_finalizer.start()

    def quarantine_worker(self, worker, *, check_complete=None):
        if not isinstance(worker, threading.Thread) or check_complete is not None and not callable(check_complete):
            raise TypeError('Quarantine requires the original cleanup thread and an optional result checker')
        with self._lifecycle_lock:
            if not self.active:
                raise RecoveryContractError('Closed run cannot adopt another cleanup owner')
            if worker not in self._quarantined_workers:
                self._quarantined_workers.append(worker)
            if check_complete is not None:
                existing = self._quarantined_checks.get(worker)
                if existing is not None and existing != check_complete:
                    raise RecoveryContractError('Original cleanup result checker changed')
                self._quarantined_checks[worker] = check_complete

    def check_stop(self):
        if not self.active:
            raise RecoveryContractError("Execution context is closed")
        if time.time() > self.deadline or time.monotonic() - self.started > self.limits["timeout_s"]:
            raise RecoveryContractError("Execution time budget exhausted")
        if _PERSISTING_EFFECT.get() is self:
            return  # Only local durability of an already received native effect.
        if self._draining:
            raise RecoveryContractError('Execution is draining an isolated native writer')
        if self.check_stop_callback is not None:
            self.check_stop_callback()
        state = self.journal.execution_status()
        if state["status"] in {"stopping", "cancelled"}:
            raise RecoveryContractError("Execution cancellation requested")

    def _create_target_was_absent(self, action_id, declaration):
        """Read an original create admission; never infer current target absence."""
        from demiflow.execution.contracts.recovery_contract import identifier
        from demiflow.execution.journal.run_reader import read_run
        from demiflow.execution.outputs.lance_sink import create_target_absent_binding
        identifier(action_id)
        binding = self.journal.source_binding(action_id + '-create-target-absent')
        if binding is None:
            return False
        with read_run(self.directory, deadline=time.monotonic() + 1.) as reader:
            summary = reader.execution_view(detail='summary', action_ids=[action_id], attempt=self.attempt)
        intent = summary['actions'].get(action_id, {}).get('intent')
        if intent is None and self.attempt > 1:
            prior = self.journal.action_history([action_id], before_attempt=self.attempt, kinds=['intent'])
            intent = prior[-1]['value'] if prior else None
        expected = create_target_absent_binding(self.ref.run_id, action_id, declaration, intent)
        return expected is not None and expected == binding

    @contextmanager
    def persist_admitted_effect(self):
        """Finish received bytes during cooperative stop, under the same fence.

        Used for local result storage and reconciling admitted model jobs.
        It cannot dispatch a request or publish a row. Resource/time admission,
        journal fencing and the enclosing driver's drain deadline still apply.
        """
        token = _PERSISTING_EFFECT.set(self)
        try:
            yield
        finally:
            _PERSISTING_EFFECT.reset(token)

    @contextmanager
    def action(self, declaration, *, action_id=None):
        with self._lifecycle_lock:
            if self._closing:
                raise RecoveryContractError("Execution context is closed to new actions")
            self.check_stop()
            if getattr(self, 'stopped_publication', False):
                raise RecoveryContractError("Stopped publication cannot start a Dataset action")
            if current_action() is not None:
                raise RecoveryContractError("Nested Dataset actions need an explicit completed data boundary")
            from demiflow.execution.contracts.pipeline import NATIVE_CONSUMPTION_KINDS
            if declaration.get('kind') not in NATIVE_CONSUMPTION_KINDS:
                raise RecoveryContractError('Retired Dataset action is read-only; start a new native run')
            self.position += 1
            action_id = action_id or "action-" + str(self.position)
            old = self.journal.execution_action(action_id)
            if old is not None:
                kind = old['declaration']['kind']
                arguments = old['declaration'].get('arguments', {})
                if kind not in NATIVE_CONSUMPTION_KINDS or (
                        kind == 'take_all' and ('max_rows' not in arguments or 'max_bytes' not in arguments)):
                    raise RecoveryContractError('Retired Dataset consumption is available only as an original confirmed result')
            restriction = self.journal.source_binding(action_id + '-state-recovery-restriction')
            if old is not None and old.get('result') is None and restriction is not None:
                raise RecoveryContractError('Cannot resume attempt-only actor state; '
                                            'snapshot_state/restore_state is required')
            if self.journal.source_binding('queue-budget-authority') is not None:
                raise RecoveryContractError('Retired queue task authority cannot execute a new action')
            action = RunAction(self, action_id, declaration)
            self.journal.bind_execution_action(self.fence, action_id, action.declaration)
            action._open_compilation_context()
            action.replaying = old is not None
        token = _ACTION.set(action)
        try:
            yield action
        finally:
            action._compilation_open = False
            _ACTION.reset(token)

    def allocate_artifact(self, path, *, commit_id=None, size=0, atomic=True):
        self.journal.allocate_artifact(self.fence,
            self.journal.artifact_name(path), commit_id=commit_id, size=size, atomic=atomic)

    def reserve_artifact_bytes(self, path, size, *, atomic=False):
        self.journal.resize_artifact(self.fence, self.journal.artifact_name(path), size, atomic=atomic)

    def release_temporaries(self, paths):
        names = []
        for path in paths:
            name = self.journal.artifact_name(path)
            names.extend((name, name + '.staging'))
        self.journal.release_temporaries(self.fence, names)

    @contextmanager
    def temporary_artifacts(self):
        """A producer-owned bounded allocation group; remove files before exit."""
        paths = []
        def allocate(path):
            if len(paths) >= 64:
                raise RecoveryContractError('Temporary producer allocation count exceeds budget')
            self.allocate_artifact(path, atomic=False)
            paths.append(path)
        try:
            yield allocate
        finally:
            self.release_temporaries(paths)

    def object_namespace(self, logical_root):
        """Platform-owned physical namespace under a stable logical destination."""
        from demiflow.execution.storage.object_resources import bind_namespace
        with self._object_resource_lock:
            return bind_namespace(self, logical_root)

    def reserve(self, name, amount=1, *, reservation_id=None, ceiling=None):
        self.check_stop()
        ceiling = self.limits["max_requests"] if ceiling is None else ceiling
        return self.journal.reserve_budget(self.fence, name,
            reservation_id or uuid.uuid4().hex, amount, ceiling)

    def reserve_output(self, component, amount, *, reservation_id=None, admitted=False):
        """Record real encoded object bytes separately from row bytes.

        Both consume the same output_bytes ceiling; retries reuse only the
        identical artifact reservation, never a saved model request/result.
        """
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        self.check_stop()
        if component not in {'row_bytes', 'object_bytes'}:
            raise RecoveryContractError('Unknown native output component')
        limit = self.limits['max_output_bytes']
        charges={component:(amount,limit),'output_bytes':(amount,limit)}
        if not admitted:
            charges['output_admission_bytes']=(amount,limit)
        return self.journal.reserve_budgets(self.fence,reservation_id or uuid.uuid4().hex,charges)


class _ArtifactVerifier:
    """Expose the original verifier without its mutable cache or accounting."""
    __slots__ = ('__proofs',)

    def __init__(self, proofs):
        self.__proofs = proofs

    def verify(self, path, size, sha256, *, bounds=None, retained=0, deadline=None):
        """Verify the exact file version and digest using the original 14 owner."""
        return self.__proofs.verify(path, size, sha256, bounds=bounds, retained=retained, deadline=deadline)


@dataclass(frozen=True)
class ActionCompilationContext:
    """Original action's passive report bindings and scoped managed capability.

    ``report_bindings`` answers source/operation/action identity lookups only.
    ``admit_compiled`` is absent for ordinary actions; a managed capability
    validates the original action and run on every call, including after a
    thread/context switch. It cannot admit work after its scope has closed.
    """
    report_bindings: object | None = None
    report_digest: str | None = None
    managed: bool = False
    admit_compiled: Any = None


@dataclass(frozen=True)
class _ActionReportBindings:
    action_id: str
    sources: Mapping
    operations: Mapping

    def source(self, source):
        return self.sources.get(id(source))

    def operation(self, operation):
        return self.operations.get(id(operation))

    def action(self, action_id):
        return (self.action_id, self.action_id, 0) if action_id == self.action_id else None


class RunAction:
    """One original admitted action, its immutable declaration and scoped capabilities."""
    def __init__(self, context, action_id, declaration):
        import hashlib
        from demiflow.execution.contracts.recovery_contract import document
        self.context, self.action_id = context, action_id
        self._declaration = document(declaration)
        self.semantic_id = hashlib.sha256(self._declaration).hexdigest()
        self.replaying = False
        self._compilation_open = False
        self._compilation_binding = None
        self._compilation_owner = None
        self._compilation = ActionCompilationContext()

    def _open_compilation_context(self):
        from demiflow.execution.pipeline.checked import current, _ExecutionObservations
        from demiflow.execution.pipeline.managed_native import NativeExecution
        owner = current()
        if owner is not None:
            if not isinstance(owner, _ExecutionObservations) or owner.active != self.action_id:
                raise RecoveryContractError('Compilation binding belongs to another action')
            bound = self.context._run_control_bounds
            if len(owner.source_bindings) + len(owner.operation_bindings) > bound.max_nodes:
                raise RecoveryContractError('Action report bindings exceed the original node bound')
            def snapshot(values):
                return MappingProxyType({key: tuple(value) for key, value in values.items()})
            bindings = _ActionReportBindings(self.action_id,
                snapshot(owner.source_bindings), snapshot(owner.operation_bindings))
            managed = isinstance(owner, NativeExecution)
            self._compilation_owner = owner
            self._compilation = ActionCompilationContext(bindings, owner.report_digest, managed,
                self._admit_compiled if managed else None)
        self._compilation_binding = self.context.execution_binding
        self._compilation_open = True

    def _check_compilation_context(self):
        run = self.context
        if (not self._compilation_open or not run.active or run._closing or run._draining
                or self._compilation_binding != run.execution_binding
                or self._compilation_owner is not None and self._compilation_owner.active != self.action_id):
            raise RecoveryContractError('Compilation is outside its original action/run scope')

    def compilation_context(self):
        """Return the frozen context captured at this action's original admission.

        An ordinary action returns explicit empty bindings/capability; this
        method never consults the caller's ambient checked context.
        """
        with self.context._lifecycle_lock:
            self._check_compilation_context()
            return self._compilation

    def _admit_compiled(self, request, compiled, *, bounds):
        with self.context._lifecycle_lock:
            self._check_compilation_context()
            if request.action is not self:
                raise RecoveryContractError('Compiled request belongs to another action')
            return self._compilation_owner.admit_compiled(request, compiled, bounds=bounds)

    @property
    def declaration(self):
        # Preserve the immutable admitted bytes. Original JSON consumers receive
        # an independent bounded value, never a reference into the action identity.
        import json
        return json.loads(self._declaration)

    @property
    def record(self):
        return self.context.journal.execution_action(self.action_id)

    def complete(self, result):
        self.context.journal.complete_execution_action(self.context.fence, self.action_id, result)


@contextmanager
def execution_scope():
    """All ordinary actions acquire the same context; a launcher may bind it."""
    from demiflow.execution.executors.plan_capture import current_capture
    capture = current_capture()
    if capture is not None:
        yield capture.context
        return
    context = current_run()
    from demiflow.execution.pipeline.local_kernel import current_dataset_executor
    selected = current_dataset_executor()
    if context is not None:
        context.check_stop()
        if selected is not None:
            context._borrow_execution_executor(selected)
        yield context
    else:
        execution = selected.execution_config if selected is not None else None
        with RunContext.start(execution=execution) as context:
            yield context


class _ActionCleanupBlocker:
    def __init__(self, run, action, owner, retry, check_complete):
        self.run, self.action, self.owner = run, action, owner
        self.retry, self.check_complete = retry, check_complete
        self.lock = threading.RLock()

    def close(self):
        with self.lock:
            with self.run._lifecycle_lock:
                if self not in self.run._cleanup_owners:
                    return
            self.retry()
            with self.run._lifecycle_lock:
                if self not in self.run._cleanup_owners:
                    return  # The same owner's close already proved/released it.
            self.run.release_cleanup_blocker(self.action, owner=self.owner)


class _ContextIterator:
    """Keep one pull iterator's context across native callback threads."""

    def __init__(self, rows):
        self._context = copy_context()
        self._lock = threading.RLock()
        self._closed = False
        self._cleanup_complete = False
        self._operating = False
        self._rows = None
        self._run = None
        self._owns_run = False
        try:
            self._rows = iter(rows)
            run = current_run()
            if isinstance(run, RunContext):
                self._register_run(run)
        except BaseException as failure:
            try:
                self.close()
            except BaseException as cleanup_error:
                failure.add_note('Iterator initialization cleanup also failed: ' + str(cleanup_error))
            raise

    def _register_run(self, run, *, owns_run=False):
        with run._lifecycle_lock:
            if self._run is not None:
                if self._run() is not run:
                    raise RecoveryContractError('Iterator cannot change its original run')
                return
            if not run.active or run._closing:
                raise RecoveryContractError('Execution context is closed to new iterators')
            if len(run._cleanup_owners) >= 1024:
                raise RecoveryContractError('Run iterator registration exceeds its bounded metadata')
            self._run = weakref.ref(run)
            self._owns_run = owns_run
            run._cleanup_owners.add(self)

    def _in_context(self, operation):
        def invoke():
            token = _ITERATION_OWNER.set(self)
            try:
                return operation()
            finally:
                _ITERATION_OWNER.reset(token)
        self._operating = True
        try:
            return self._context.run(invoke)
        finally:
            self._operating = False

    def __iter__(self):
        return self

    def __next__(self):
        with self._lock:
            if self._closed:
                raise StopIteration
            try:
                run = self._run() if self._run is not None else None
                if run is not None:
                    with run._lifecycle_lock:
                        if not run.active or run._closing:
                            raise RecoveryContractError('Execution context is closed to iteration')
                return self._in_context(lambda: next(self._rows))
            except StopIteration:
                self.close()
                raise
            except BaseException as failure:
                try:
                    self.close()
                except BaseException as cleanup_error:
                    if cleanup_error is not failure:
                        failure.add_note('Iterator closure also failed: ' + str(cleanup_error))
                raise

    def close(self):
        with self._lock:
            if self._cleanup_complete:
                return
            self._closed = True
            close = getattr(self._rows, 'close', None)
            if close is not None:
                try:
                    self._in_context(close)
                except BaseException as error:
                    run = self._run() if self._run is not None else None
                    if run is not None and self._owns_run:
                        try:
                            run._follow_implicit_cleanup(self)
                        except BaseException as follower_error:
                            if follower_error is not error:
                                error.add_note('Original implicit cleanup follower failed: ' + str(follower_error))
                    raise
            # A failure retains the exact rows/context and run registration.
            # A normal return is the original provider's completion/handoff
            # contract, never a guess based on a terminated generator/thread.
            self._cleanup_complete = True
            self._rows = self._context = None
            run = self._run() if self._run is not None else None
            self._run = None
            if run is not None:
                with run._lifecycle_lock:
                    run._cleanup_owners.discard(self)
                    resume = getattr(run, '_drain_resume', None)
                    if resume is not None:
                        run._drain_resume = None
                if resume is not None:
                    resume()

    def __del__(self):
        try:
            self.close()
        except BaseException:
            pass  # Explicit close owns errors; GC cannot replace that path.


def bind_iteration(rows):
    """Bind existing execution/observation context; creates no run or scheduler."""
    return _ContextIterator(rows)


_ACTIVE = ContextVar('demiflow_payload_limits', default=None)

def active_limits(run, base):
    active = _ACTIVE.get()
    return active[1] if active is not None and active[0] is run else base

@contextmanager
def payload_scope(run, plan, *, owner_limits=None, arguments=None, source=None, physical_dataflow=False):
    limits = dict(run.limits)
    if owner_limits is not None:
        for name in PAYLOAD_FIELDS:
            if name in owner_limits:
                limits[name] = min(limits[name], owner_limits[name])
    # Payload admission of a Dataset plan is the sealed physical plan's worker
    # and edge grants. The former folded single-stream estimate is retired;
    # ``plan``/``arguments``/``source``/``physical_dataflow`` select nothing here.
    token = _ACTIVE.set((run, limits))
    try:
        yield limits
    finally:
        _ACTIVE.reset(token)


@contextmanager
def source_run_scope(view):
    current_token = _CURRENT.set(view)
    action_token = _ACTION.set(None)
    try:
        yield view
    finally:
        _ACTION.reset(action_token)
        _CURRENT.reset(current_token)

@contextmanager
def run_scope(view):
    """Temporarily bind an existing run view; grants remain the caller's job."""
    token = _CURRENT.set(view)
    try:
        yield view
    finally:
        _CURRENT.reset(token)

@contextmanager
def action_scope(action):
    """Bind an already admitted action without making another ledger entry."""
    token = _ACTION.set(action)
    try:
        yield action
    finally:
        _ACTION.reset(token)

@contextmanager
def persisting_effect_scope(run):
    """Bind the existing received-effect scope without authorizing dispatch."""
    token = _PERSISTING_EFFECT.set(run)
    try:
        yield
    finally:
        _PERSISTING_EFFECT.reset(token)

def is_persisting_effect(run):
    return _PERSISTING_EFFECT.get() is run
