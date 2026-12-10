"""Worker model adapters over the original narrow request-control port.

Default calls reserve quota without persisting request or response bodies.
Explicit private/offline delivery retains its original record protocol. Neither
path opens a worker database or owns a second quota/commit authority.
"""
from __future__ import annotations
from demiflow.execution.contracts.dataflow_codec import private_embedding_rpc_id as _private_embedding_rpc_id

import inspect
import asyncio
from demiflow.execution.worker.row_scope import current_row_scope
from demiflow.execution.contracts.errors import _CapacityPending
from demiflow.operator_llm.stream_recovery import native_delivery_trace, native_response
import json
import math
from contextvars import ContextVar
from dataclasses import replace
from typing import Mapping

from demiflow.execution.contracts.dataflow import (
    ArtifactRef,
    Bounds,
    NativeActionView,
    NativeJournalCommand,
    NativeRunView,
    RuntimeServices,
    WorkerJournalPort,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identity
from demiflow.operator_llm.journal import RequestRecord, canonical, request_key
from demiflow.operator_llm.stream_recovery import CALL_RESERVATION


_MAX_RECORD_BYTES = 16 * 1024**2


def _rpc_operation_id(action_id, node_id, key, operation, *, reservation_id=None):
    # One original budget reservation identifies one admitted attempt. An RPC
    # retransmission keeps it; a new HTTP retry cannot alias an earlier charge.
    # Non-budget record operations keep their original stable request identity.
    fields = ['native-journal-rpc', action_id, node_id, key, operation]
    if operation in {'reserve', 'reserve_http_retry'}:
        if reservation_id is None:
            raise DataflowError('INVALID_CONTRACT', 'Native budget command requires its original reservation identity')
        fields.append(reservation_id)
    elif reservation_id is not None:
        raise DataflowError('INVALID_CONTRACT', 'Non-budget journal operation cannot carry a reservation identity')
    return identity(fields)


from demiflow.execution.contracts.dataflow import PromptJournalPort


class RemotePromptJournal(PromptJournalPort):
    """Narrow journal surface consumed by the original Prompt/Embedding clients.

    Holds the worker port and sealed read-only constraints (max_record_bytes,
    timeout_s, read_only, limit) plus the action/node binding. It owns no database
    and no SQLite path; ``close`` releases this worker's waiters only and never
    closes the driver journal. The method surface is a fixed whitelist — there is
    no ``__getattr__`` forwarding to arbitrary driver methods.
    """

    records_enabled = False
    optional_records = None

    def __init__(self, *, port: WorkerJournalPort, action: NativeActionView, bounds: Bounds) -> None:
        if not isinstance(action, NativeActionView):
            raise DataflowError('INVALID_CONTRACT', 'RemotePromptJournal requires a NativeActionView')
        if not isinstance(bounds, Bounds):
            raise DataflowError('INVALID_CONTRACT', 'RemotePromptJournal requires Bounds')
        ceiling = action.context.limits['max_requests']
        if type(ceiling) is not int or ceiling < 0:
            raise DataflowError('INVALID_CONTRACT', 'Native journal requires a finite nonnegative request ceiling')
        if type(bounds.max_control_bytes) is not int or bounds.max_control_bytes <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Native journal requires a positive control byte budget')
        self._port = port
        self._action = action
        self._node_id = None
        self._store = None
        self.read_only = False
        self.limit = ceiling
        self.max_record_bytes = min(_MAX_RECORD_BYTES, bounds.max_control_bytes)
        # JSON documents become strings inside the original control envelope.
        # Bound their escaping and envelope before any optional clone/encoding.
        self._optional_wire_bytes = max(0, (bounds.max_control_bytes - 8192) // 8)
        timeout_s = bounds.timeout_ms / 1000.0
        if not math.isfinite(timeout_s) or timeout_s <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Native journal requires a positive finite RPC deadline')
        self.timeout_s = timeout_s
        self._closed = False
        self._waiters = set()

    # -- binding (set by the M recovery binder; not a constructor field) -------
    def _bind(self, node_id, store):
        self._node_id = node_id
        self._store = store

    def configure_records(self, options, *, create_task):
        from demiflow.operator_llm.response_records import response_record_policy, OptionalResponseRecords
        policy = response_record_policy(options)
        if policy is not None:
            self.records_enabled = True
            io_workers = 4 if any(name in (options or {}) for name in ('cli', 'codex_exec', 'codex_agent')) else (options or {}).get('io_workers', 2)
            self.optional_records = OptionalResponseRecords(policy, create_task=create_task, io_workers=io_workers,
                wire_record_bytes=self._optional_wire_bytes)

    def _save_optional(self, operation, request, record):
        return self._rpc(self._optional_command(operation, request, record=record))

    def _optional_command(self, operation, request, *, record=None, references=False):
        if operation not in {'lookup', 'response', 'failed'}:
            raise DataflowError('INVALID_CONTRACT', 'Unknown optional record operation')
        key = request_key(request)
        arguments = ({'with_references': references} if operation == 'lookup'
                     else {'failed': operation == 'failed'})
        return NativeJournalCommand(
            operation_id=_rpc_operation_id(self._action.action_id, self._node_id, key,
                                            'optional_document_' + operation),
            operation='optional_document', action_id=self._action.action_id,
            node_id=self._node_id, request_key=key, request_ref=None, value_ref=None,
            reservation=None, options={'schema': 'demiflow.optional_document.v1',
                'method': 'read' if operation == 'lookup' else 'store',
                'input_document': canonical(request),
                'value_document': None if record is None else canonical(record),
                'arguments': arguments})

    def _check_open(self):
        if self.optional_records is not None:
            self.optional_records.check()
        if self._closed:
            raise DataflowError('CANCELLED', 'Remote prompt journal is closed')
        if self._node_id is None or self._store is None:
            raise DataflowError('INVALID_CONTRACT', 'Remote prompt journal is not bound to a node')

    # -- bounded artifact staging ---------------------------------------------
    def _stage(self, value) -> ArtifactRef:
        encoded = canonical(value).encode('utf-8')
        if len(encoded) > self.max_record_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Native journal record exceeds the admitted byte budget')
        return self._store.put(iter([encoded]), max_bytes=self.max_record_bytes,
                               media_type='application/json')

    def _read(self, ref: ArtifactRef):
        data = b''.join(self._store.read(ref, max_bytes=self.max_record_bytes))
        if len(data) > self.max_record_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Native journal artifact exceeds the admitted byte budget')
        return json.loads(data)

    def _command(self, operation, request, *, value_ref=None, reservation=None, options=None):
        key = request['request_key'] if operation == 'bind_membership' else request_key(request)
        return NativeJournalCommand(
            operation_id=_rpc_operation_id(self._action.action_id, self._node_id, key, operation,
                reservation_id=reservation[0] if reservation is not None else None),
            operation=operation,
            action_id=self._action.action_id,
            node_id=self._node_id,
            request_key=key,
            request_ref=None if reservation is not None else self._stage(request),
            value_ref=value_ref,
            reservation=reservation,
            options=options or {})

    def _rpc(self, command):
        self._check_open()
        self._action.context.check_stop()
        waiter = object()
        self._waiters.add(waiter)
        try:
            reply = self._port.native_request(command)
        except BaseException as error:
            from .failures import restore_operator_failure
            restored = restore_operator_failure(error)
            if restored is error:
                raise
            raise restored from None
        finally:
            self._waiters.discard(waiter)
        if reply.operation_id != command.operation_id:
            raise DataflowError('INTERNAL_PROTOCOL', 'Native journal reply operation_id mismatch')
        if reply.value_ref is not None:
            if reply.value is not None:
                raise DataflowError('INTERNAL_PROTOCOL', 'Native journal reply carries both value and value_ref')
            return self._read(reply.value_ref)
        from demiflow.execution.contracts.dataflow import thaw_json
        return thaw_json(reply.value)

    # -- the nine narrow methods ----------------------------------------------
    def lookup(self, request: Mapping) -> Mapping | None:
        if not self.records_enabled or (self.optional_records is not None
                and not self.optional_records.policy['reuse']):
            return None
        return self._lookup(request)

    def lookup_with_references(self, request: Mapping):
        if not self.records_enabled or (self.optional_records is not None
                and not self.optional_records.policy['reuse']):
            return None, None
        value = self._lookup(request, references=True)
        if value is None:
            return None, None
        return value['response'], value['references']

    def _lookup(self, request, *, references=False):
        from demiflow.operator_llm.response_records import (
            _record_shape, ordinary_record_failure, lookup_buffer_bytes)
        owner = self.optional_records
        if owner is not None:
            self._check_open()
            if not owner.reserve_lookup():
                return None
        try:
            if owner is not None:
                try:
                    size, _ = _record_shape(request, lookup_buffer_bytes(owner.policy))
                    if size > min(owner.policy['max_record_bytes'], self._optional_wire_bytes):
                        return None
                except OverflowError:
                    return None
                return self._rpc(self._optional_command('lookup', request, references=references))
            return self._rpc(self._command('lookup', request,
                options={'with_references': True} if references else None))
        except BaseException as error:
            if owner is not None and ordinary_record_failure(error):
                return None
            raise
        finally:
            if owner is not None:
                owner.release_lookup()

    def reserve(self, request: Mapping) -> bool:
        reservation = CALL_RESERVATION.get()
        if reservation is None:
            raise DataflowError('INVALID_CONTRACT', 'Native reserve requires a CALL_RESERVATION budget')
        # reservation == (reservation_id, charges). The original transaction
        # binds quota and neutral request identity, with no body or result log.
        return self._reserve_budget(self._command('reserve', request, reservation=reservation))

    def reserve_http_retry(self, request: Mapping, **kwargs) -> bool:
        allowed = {'expected_attempt', 'expected_status', 'max_attempts'}
        if set(kwargs) != allowed:
            raise DataflowError('INVALID_CONTRACT', 'Unsupported HTTP retry reservation fields')
        expected_attempt = kwargs['expected_attempt']
        expected_status = kwargs['expected_status']
        max_attempts = kwargs['max_attempts']
        if (type(expected_attempt) is not int or expected_attempt < 1
                or type(max_attempts) is not int or not 2 <= max_attempts <= 6
                or type(expected_status) is not int or not 400 <= expected_status <= 599):
            raise DataflowError('INVALID_CONTRACT', 'Invalid bounded HTTP retry reservation')
        reservation = CALL_RESERVATION.get()
        if reservation is None:
            raise DataflowError('INVALID_CONTRACT', 'Native HTTP retry requires a CALL_RESERVATION budget')
        options = {'expected_attempt': expected_attempt, 'expected_status': expected_status,
                   'max_attempts': max_attempts}
        return self._reserve_budget(self._command('reserve_http_retry', request,
                                            reservation=reservation, options=options))

    def _reserve_budget(self, command):
        from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
        try:
            return bool(self._rpc(command))
        except ExecutionBudgetExceeded as error:
            if error.budget != 'requests' and not error.budget.startswith('requests-'):
                raise
            from demiflow.operator_llm.errors import PromptBudgetExceededError
            raise PromptBudgetExceededError('Operator LLM request budget exhausted') from error

    def response(self, request: Mapping, record: Mapping) -> Mapping | None:
        if self.optional_records is not None:
            raise DataflowError('INVALID_CONTRACT', 'Optional records require the original asynchronous record_response offer')
        if not self.records_enabled:
            return None
        # Bounded result is staged to an artifact first, then the original
        # response is committed; the driver returns the original references.
        value_ref = self._stage(record)
        return self._rpc(self._command('response', request, value_ref=value_ref))

    def failed(self, request: Mapping, error: BaseException, elapsed: float | None = None) -> None:
        if self.optional_records is not None:
            raise DataflowError('INVALID_CONTRACT', 'Optional records require the original asynchronous record_failure offer')
        if not self.records_enabled:
            return
        if elapsed is not None and (type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed < 0):
            raise DataflowError('INVALID_CONTRACT', 'Native failure elapsed must be finite and non-negative')
        # Only the existing error contract travels (type/detail/elapsed/call);
        # never an arbitrary pickle. Definite-unsent evidence stays in call.
        payload = {'type': type(error).__name__, 'detail': str(error),
                   **({'elapsed_s': elapsed} if elapsed is not None else {}),
                   **({'call': error.call} if getattr(error, 'call', None) else {})}
        value_ref = self._stage(payload)
        self._rpc(self._command('failed', request, value_ref=value_ref))

    def references(self, request: Mapping) -> Mapping:
        if not self.records_enabled or self.optional_records is not None:
            return {}
        return self._rpc(self._command('references', request))

    def media_references(self, record: Mapping, *, register: bool = False) -> Mapping:
        if type(register) is not bool:
            raise DataflowError('INVALID_CONTRACT', 'media_references register must be a bool')
        names = self._rpc(self._command('media_references', record, options={'register': register}))
        return tuple(names)

    def offline_lookup(self, record):
        return self._rpc(self._command('offline_lookup', record))

    def close(self) -> None:
        # Release this worker's waiters only. The driver keeps its sole native
        # journal; another node's confirming request is unaffected.
        self._closed = True
        self._waiters.clear()


class RemotePrivateEmbeddingJournal(RemotePromptJournal):
    """Explicit delivery cache; the driver owns the original private database."""
    records_enabled = True

    def __init__(self, *, services, action, node_id, declaration):
        super().__init__(port=services.journal, action=action, bounds=services.bounds)
        self._bind(node_id, services.store)
        self.read_only = declaration.get('read_only', False)
        self.timeout_s = min(self.timeout_s, declaration.get('timeout_s', 30))

    def _command(self, operation, request, *, value_ref=None, reservation=None, options=None):
        scope = _PRIVATE_EMBEDDING_SCOPE.get()
        if scope is None or reservation is not None:
            raise DataflowError('INVALID_CONTRACT', 'Private embedding lost its original batch/request scope')
        occurrence, part = scope
        # This original protocol binds admission to a batch/part, while the
        # run-native protocol binds a CALL_RESERVATION. Neither may manufacture
        # the other's permission merely to derive its RPC id.
        from types import SimpleNamespace
        fields = dict(operation=operation, action_id=self._action.action_id,
            node_id=self._node_id, request_key=request_key(request),
            options={**(options or {}), 'row_scope': occurrence, 'request_part': part})
        return NativeJournalCommand(operation_id=_private_embedding_rpc_id(SimpleNamespace(**fields)),
            request_ref=self._stage(request), value_ref=value_ref, reservation=None, **fields)

    def reserve(self, request):
        # The driver derives ceilings and the stable action/node/key admission.
        # No caller-supplied path, charge or native request reservation crosses.
        return bool(self._rpc(self._command('reserve', request)))

    def reserve_http_retry(self, request, **kwargs):
        # The same batch/part identity as reserve, never CALL_RESERVATION.
        expected = {'expected_attempt', 'expected_status', 'max_attempts'}
        if (set(kwargs) != expected or type(kwargs['expected_attempt']) is not int
                or type(kwargs['max_attempts']) is not int
                or not 1 <= kwargs['expected_attempt'] < kwargs['max_attempts'] <= 6
                or type(kwargs['expected_status']) is not int
                or not 400 <= kwargs['expected_status'] <= 599):
            raise DataflowError('INVALID_CONTRACT', 'Invalid bounded private embedding retry')
        return self._reserve_budget(self._command('reserve_http_retry', request, options=kwargs))


_PRIVATE_EMBEDDING_SCOPE = ContextVar('private_embedding_original_request_scope', default=None)





class _BorrowedJournal:
    """Clients drain their I/O pools; only the run closes the shared writer."""
    def __init__(self, journal):
        self.journal = journal

    @property
    def optional_records(self):
        return self.journal.optional_records

    def _save_optional(self, operation, request, record):
        return self.journal._save_optional(operation, request, record)

    @property
    def records_enabled(self):
        return self.journal.records_enabled

    @property
    def read_only(self):
        return self.journal.read_only

    @property
    def limit(self):
        return self.journal.limit

    @property
    def timeout_s(self):
        return self.journal.timeout_s

    @property
    def max_record_bytes(self):
        return self.journal.max_record_bytes

    def lookup(self, request):
        return self.journal.lookup(request)

    def lookup_with_references(self, request):
        return self.journal.lookup_with_references(request)

    def reserve(self, request):
        return self.journal.reserve(request)

    def reserve_http_retry(self, request, **kwargs):
        return self.journal.reserve_http_retry(request, **kwargs)

    def response(self, request, record):
        return self.journal.response(request, record)

    def failed(self, request, error, elapsed=None):
        return self.journal.failed(request, error, elapsed)

    def references(self, request):
        return self.journal.references(request)

    def media_references(self, record, *, register=False):
        return self.journal.media_references(record, register=register)

    def close(self):
        pass


def _predicate_owners(predicate):
    if predicate is None:
        return ()
    if (inspect.isfunction(predicate) or inspect.isbuiltin(predicate)) and not callable(
            inspect.getattr_static(predicate, 'snapshot_state', None)):
        return ()
    return (predicate,)


class _PromptRecoveryMethods:
    def delivery_trace(self, trace):
        """Keep native call_output bound to its original provider execution.

        The journal key includes this action/node/row occurrence. A lookup is
        replay of that original call, not a new business result. Attempt-local
        cache hits are observed BEFORE this projection by PromptActor; they
        must not change a downstream row or its native commit digest.

        Private journals and offline inputs never install this binding, and
        retain their existing delivery semantics. Only trace-owned flags are
        projected; response bodies and arbitrary user metadata are untouched.
        """
        if not getattr(self, '_native_delivery_bound', False):
            return trace
        return native_delivery_trace(trace)

    def bind_client(self, client):
        # Explicit request journals remain the authoritative caller-selected
        # cache. They already persist model responses before returning them.
        if getattr(client, 'journal', None) is not None:
            return
        if not hasattr(client, 'record'):
            raise RecoveryContractError('Native asynchronous recovery needs a journal-capable transport')
        client.journal = _BorrowedJournal(self.journal)
        self.actor._runtime.coordinator._native_group_journal = True
        from demiflow.operator_llm.http_options import response_record_bytes
        bound = 128 * 1024 if client.model.provider else response_record_bytes(client.options)
        record = client.record
        from demiflow.operator_llm.client import _PreparedCall
        def scoped(request):
            if isinstance(request, _PreparedCall):
                return request.source
            from demiflow.execution.worker.row_scope import current_row_scope
            scope = current_row_scope()
            if scope is None:
                raise RecoveryContractError('Native model request lost its source occurrence')
            return RequestRecord({**record(request), 'native_response_bytes': bound, 'native_occurrence': identity([
                self.action.action_id, self.node_id, scope.occurrence])})
        client.record = scoped
        def admit(execute):
            async def admitted(request):
                while True:
                    self.action.context.check_stop()
                    try:
                        return await execute(request)
                    except _CapacityPending:
                        # No intent/HTTP was started; retain the same original
                        # reservation while real response writers free space.
                        await asyncio.sleep(.01)
            return admitted
        client.execute = admit(client.execute)
        if hasattr(client, 'execute_retry'):
            client.execute_retry = admit(client.execute_retry)
        decode = client.decode
        def saved(request, value, reused=False, refs=None):
            from demiflow.operator_llm.response_records import optional_records
            if reused and not (client.model.provider and optional_records(client.journal)):
                self.journal.media_references(value, register=True)
            response = decode(request, value, reused, refs)
            return native_response(response, provider=client.model.provider)
        client.decode = saved
        self._native_delivery_bound = True


class _EmbeddingRecoveryMethods:
    def bind_actor(self):
        # A private SQLite journal is a second budget authority; refuse it
        # explicitly instead of silently dual-writing. The run owns the writer.
        if self.actor._journal is not None:
            raise RecoveryContractError('Native embedding recovery cannot coexist with a private SQLite journal')
        bound = self.actor.options['max_response_bytes'] + 64 * 1024
        self.action.context.check_stop()
        from demiflow.execution.contracts.record_codec import admit_workspace
        # These are the current work's already measured business bytes. The
        # optional record buffer was admitted separately; its smaller limit
        # cannot veto a response that fits the original business window.
        admit_workspace(self.actor.concurrency * bound, self._work_bounds)
        self._response_bound = bound
        self.actor._journal = _BorrowedJournal(self.journal)

    def scope_request(self, request, *, part=0):
        scope = current_row_scope()
        if scope is None:
            raise RecoveryContractError('Native embedding request lost its source occurrence')
        occurrence = scope.occurrence if part == 0 else identity([scope.occurrence, 'part', part])
        return RequestRecord({**request, 'native_response_bytes': self._response_bound,
            'native_occurrence': identity([self.action.action_id, self.node_id, occurrence])})

    async def drain(self, *, timeout_s):
        if type(timeout_s) not in (int, float) or not math.isfinite(timeout_s) or timeout_s <= 0:
            raise ValueError('Native embedding drain timeout must be positive and finite')
        current = asyncio.current_task()
        tasks = [task for task in self.inflight.values() if task is not current]
        if not tasks:
            return
        _, pending = await asyncio.wait(tasks, timeout=timeout_s)
        if pending:
            # Leave still-running tasks, the client and the journal untouched;
            # the original failure/isolation path owns the hard deadline.
            raise TimeoutError('Native embedding drain timed out with in-flight requests')
        await asyncio.gather(*tasks, return_exceptions=True)
        for key, task in list(self.inflight.items()):
            if task.done():
                self.inflight.pop(key, None)


class RemotePromptRecovery(_PromptRecoveryMethods):
    """Prompt recovery backed by the driver native journal, not a local SQLite.

    Reuses the original ``bind_client`` record/execute/decode wrapping. The
    constructor binds only the original remote request capability.
    """

    def __init__(self, actor, action: NativeActionView, node_id: str, *, services: RuntimeServices) -> None:
        self.actor, self.action, self.node_id = actor, action, node_id
        journal = RemotePromptJournal(port=services.journal, action=action, bounds=services.bounds)
        journal._bind(node_id, services.store)
        journal.configure_records(actor._runtime.options,
            create_task=lambda coroutine: actor._runtime._create_service_task(coroutine))
        self.journal = journal
        # native_image_effects is fixed when the view is constructed (M024); the
        # frozen view is read-only here, never mutated.
        predicate = getattr(actor, 'when', None)
        self.semantic_owners = _predicate_owners(predicate)
        self.row_local = not self.semantic_owners
        self.copy_inputs = predicate is not None

    def bind_client(self, client):
        from demiflow.operator_llm.offline import RemoteOfflinePromptClient
        if isinstance(client, RemoteOfflinePromptClient):
            if client.journal is not self.journal:
                raise RecoveryContractError('Offline input port differs from the bound node')
            return  # External input lookup has no provider send/reservation.
        journal = getattr(client, 'journal', None)
        if journal is self.journal:
            # M025 pre-injected this remote journal so the constructor's
            # http_error_retry guard passed. Clear it briefly so the original
            # wrapping re-binds a borrowed wrapper and installs record/execute/
            # decode scopes; a different private journal stays authoritative.
            client.journal = None
        super().bind_client(client)


class RemoteEmbeddingRecovery(_EmbeddingRecoveryMethods):
    """Embedding recovery backed by the driver native journal.

    Reuses the original scope_request/bind_actor/drain. Embedding has no Prompt
    coordinator and never borrows bind_client. Membership is rewritten to the
    driver native_request.bind_membership operation.
    """

    def __init__(self, actor, action: NativeActionView, node_id: str, *, services: RuntimeServices) -> None:
        self.actor, self.action, self.node_id = actor, action, node_id
        if actor.options.get('sqlite_journal') is not None:
            raise RecoveryContractError('Native embedding recovery cannot coexist with a private SQLite journal')
        journal = RemotePromptJournal(port=services.journal, action=action, bounds=services.bounds)
        journal._bind(node_id, services.store)
        journal.configure_records(actor.options,
            create_task=lambda coroutine: actor._create_service_task(coroutine))
        self.journal = journal
        self._work_bounds = services.bounds
        self.semantic_owners = ()
        self.row_local = True
        self.copy_inputs = False
        self.inflight = {}
        self._response_bound = None

    def verify_request_membership(self, request) -> None:
        # Reuse the original embedding-request-membership key and request_key;
        # the driver applies the original journal.bind_source. A known batch
        # occurrence can never silently acquire different input membership.
        key = identity(['embedding-request-membership', request['native_occurrence']])
        membership = {'native_occurrence': request['native_occurrence'], 'request_key': request.request_key}
        command = self.journal._command('bind_membership', membership,
                                        options={'membership_key': key, 'request_key': request.request_key})
        self.journal._rpc(command)


class RemoteCodexRecovery(RemotePromptRecovery):
    """Bind the original Codex session protocol to the same request journal."""

    def bind_codex_client(self, client):
        if client.journal is not None:
            raise RecoveryContractError('Native Codex recovery cannot use a private journal')
        client.journal = _BorrowedJournal(self.journal)
        prepare = client.prepare

        def scoped(request):
            from demiflow.execution.worker.row_scope import current_row_scope
            scope = current_row_scope()
            if scope is None:
                raise RecoveryContractError('Codex session lost its source occurrence')
            result = prepare(request)
            client.source = RequestRecord({**client.source,
                'native_response_bytes': self.journal.max_record_bytes,
                'native_occurrence': identity([self.action.action_id, self.node_id, scope.occurrence])})
            return result

        client.prepare = scoped


def make_native_action_view(services: RuntimeServices, *, node_id: str) -> NativeActionView:
    """Read-only action_id/limits/fence/check_stop plus the bounded budget port.

    Does not impersonate a full RunContext/RunAction: the worker has no
    run.directory, journal.path or publication_guard. Unknown capabilities are
    rejected by the port, never forwarded.
    """
    assignment = services.assignment
    action_id = assignment.action_id
    facts = services.journal.read_action(action_id)
    limits = facts['limits']
    context = NativeRunView(limits=limits, fence=assignment.fence, check_stop=services.check_stop)
    return NativeActionView(action_id=action_id, context=context, object_sinks={}, native_image_effects=True)


def bind_prompt_adapter(actor, *, services: RuntimeServices, node_id: str) -> None:
    action = make_native_action_view(services, node_id=node_id)
    recovery = RemotePromptRecovery(actor, action, node_id, services=services)
    actor._runtime.native_recovery = recovery
    coordinator = actor._runtime.coordinator
    coordinator.bind_execution(action.context, node_id)
    # The group-journal flag precedes the first reserve so CALL_RESERVATION is
    # staged (and carried across BlockingIOPool) rather than double-charged.
    coordinator._native_group_journal = True


def _resident_prompt_owners(actor):
    from demiflow.operator_llm.runtime import PromptActor, AsyncOperatorLLMRuntime
    from .dataflow_managed_http import validate_idle_worker_service
    if (type(actor) is not PromptActor or type(actor._runtime) is not AsyncOperatorLLMRuntime
            or getattr(actor, '_resident_prompt_declared', False) is not True
            or actor.when is not None or actor.environment is not None):
        raise DataflowError('FENCED', 'Prompt differs from its proved resident declaration')
    runtime = actor._runtime
    owners = tuple(runtime._service_owners.values())
    if (len(owners) > 1 or runtime._service_owners and set(runtime._service_owners) != {actor._prompt.model}
            or runtime._service_owner is not None and not any(runtime._service_owner is owner for owner in owners)
            or owners and runtime._service is None):
        raise DataflowError('FENCED', 'Resident Prompt has a different service owner')
    for owner in owners:
        validate_idle_worker_service(owner)
    return owners


async def detach_prompt_work(actor, *, deadline):
    from time import monotonic

    runtime = actor._runtime
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'No time to detach Prompt work')
    # The client closes its real transport and drains its blocking I/O pools
    # before its recovery closures and borrowed journal may be dropped.
    _resident_prompt_owners(actor)
    recovery = runtime.native_recovery
    if type(recovery) is not RemotePromptRecovery or not recovery.row_local:
        raise DataflowError('FENCED', 'Resident Prompt lacks its original row-local recovery binding')
    from demiflow.operator_llm.response_records import drain_records
    async with asyncio.timeout(remaining):
        for model, client in tuple(runtime._clients.items()):
            await client.aclose()
            del runtime._clients[model]
        failure = await drain_records(recovery.journal)
        if failure is not None:
            raise failure
        _resident_prompt_owners(actor)
        # Only actual HTTP client exit permits returning its original shares.
        if runtime._request_sender is not None:
            await runtime._request_sender.close()
        recovery.journal.close()
    runtime._request_sender = None
    runtime.request_gate = None
    runtime._batch_binding = None
    runtime._diagnostics = None
    runtime.coordinator.release_execution()
    runtime.native_recovery = None
    runtime.artifact_store = None


async def rebind_prompt_work(actor, *, spec, services, node_id):
    from demiflow.operator_llm.runtime import InProcessOperatorLLMCoordinator

    runtime = actor._runtime
    owners = _resident_prompt_owners(actor)
    if (runtime.native_recovery is not None or runtime._clients or runtime._request_sender is not None
            or runtime._batch_binding is not None or runtime.request_gate is not None):
        raise DataflowError('FENCED', 'Resident Prompt still has a previous work binding')
    from .dataflow_prompt_service import bind_prompt_service
    from .dataflow_managed_http import rebind_idle_worker_service
    bind_prompt_service(actor, spec, services=services, node_id=node_id)
    for owner in owners:
        rebind_idle_worker_service(owner, runtime._service)
    # The original action/node
    # budget and all request facts still belong to the same journal authority.
    runtime.coordinator = InProcessOperatorLLMCoordinator(runtime.coordinator.max_requests)
    bind_prompt_adapter(actor, services=services, node_id=node_id)
    from .request_diagnostics import bind_model_diagnostics
    bind_model_diagnostics(actor, services=services, node_id=node_id)
    from .model_request_sender import bind_model_request_sender
    bind_model_request_sender(actor, spec, services=services, node_id=node_id)
    sender = runtime._request_sender
    if sender is not None:
        await sender.start()
        runtime.request_gate = sender.adaptive_gate()


def bind_embedding_adapter(actor, *, services: RuntimeServices, node_id: str) -> None:
    action = make_native_action_view(services, node_id=node_id)
    recovery = RemoteEmbeddingRecovery(actor, action, node_id, services=services)
    actor._native_recovery = recovery
    # The original astart binds actor._journal via recovery.bind_actor(); the
    # per-batch budget flows through native_request_budget -> journal.reserve in
    # one savepoint. Embedding has no Prompt coordinator.


async def detach_embedding_work(actor, *, deadline):
    """Drain the old work while retaining only healthy instance resources."""
    from time import monotonic
    from demiflow.embeddings.runtime import EmbeddingActor
    from demiflow.embeddings.flow_contract import actor_declaration
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.operator_llm.response_records import drain_records
    from .dataflow_managed_http import validate_idle_worker_service

    if (type(actor) is not EmbeddingActor or not actor._started
            or type(actor._native_recovery) is not RemoteEmbeddingRecovery
            or actor._journal_binding is not None
            or getattr(actor, '_resident_declaration', None) != document(actor_declaration(actor))):
        raise DataflowError('FENCED', 'Embedding differs from its proved resident declaration')
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'No time to detach Embedding work')
    recovery = actor._native_recovery
    # Failure leaves the original journal, authorization and owner reachable;
    # the instance must not enter the healthy resident pool in that case.
    async with asyncio.timeout(remaining):
        await recovery.drain(timeout_s=remaining)
        for pool in (actor._prepare_pool, actor._response_pool, actor._pool):
            await pool.drain()
        failure = await drain_records(actor._journal)
        if failure is not None:
            raise failure
        validate_idle_worker_service(actor._owner)
        if actor._client is None or actor._client.is_closed:
            raise DataflowError('FENCED', 'Resident Embedding HTTP owner is not healthy')
        if actor._request_sender is not None:
            await actor._request_sender.detach_idle()
        recovery.journal.close()
    actor._request_sender = actor._native_recovery = actor._journal = actor._diagnostics = None
    actor.request_gate = None
    actor._locks.clear()
    actor._calls = 0
    if actor._document_reader is not None:
        actor._document_reader.clear()


async def rebind_embedding_work(actor, *, spec, services, node_id):
    """Install a new work on the same loop without restarting the native owner."""
    from demiflow.embeddings.runtime import EmbeddingActor
    from demiflow.services.request_limits import RequestGate
    from .dataflow_managed_http import bind_worker_service, rebind_idle_worker_service
    from .model_request_sender import bind_model_request_sender
    from .request_diagnostics import bind_model_diagnostics

    if (type(actor) is not EmbeddingActor or not actor._started
            or any(value is not None for value in (actor._native_recovery, actor._journal,
                actor._request_sender, actor.request_gate, actor._journal_binding))
            or actor._client is None or actor._client.is_closed):
        raise DataflowError('FENCED', 'Resident Embedding still has a previous work binding')
    bind_worker_service(actor, spec, services=services, node_id=node_id)
    rebind_idle_worker_service(actor._owner, actor.service)
    bind_embedding_adapter(actor, services=services, node_id=node_id)
    actor._native_recovery.bind_actor()
    bind_model_diagnostics(actor, services=services, node_id=node_id)
    actor.request_gate = RequestGate(actor.concurrency)
    bind_model_request_sender(actor, spec, services=services, node_id=node_id)
    if actor._request_sender is not None:
        await actor._request_sender.start()
        actor.request_gate = actor._request_sender.adaptive_gate() or actor.request_gate


def bind_agent_adapter(actor, *, services: RuntimeServices, node_id: str) -> None:
    action = make_native_action_view(services, node_id=node_id)
    environment = getattr(actor, 'environment', None)
    runtime_kind = getattr(environment, 'runtime', 'demiflow') if environment is not None else 'demiflow'
    coordinator = actor._runtime.coordinator
    if runtime_kind == 'codex':
        # Reserve session budget and intent atomically, with both run and node
        # ceilings. An incomplete session remains unknown and cannot restart.
        recovery = RemoteCodexRecovery(actor, action, node_id, services=services)
        recovery.row_local = False
        coordinator.bind_execution(action.context, node_id)
        coordinator._native_group_journal = True
        actor._runtime.native_recovery = recovery
        return
    # demiflow runtime: model subcalls reuse the native journal and the same run
    # quota via the original dynamic tool executor; no per-row Dataset/toolloop.
    recovery = RemotePromptRecovery(actor, action, node_id, services=services)
    recovery.row_local = False  # the agent environment is not purely row-local
    actor._runtime.native_recovery = recovery
    coordinator.bind_execution(action.context, node_id)
    coordinator._native_group_journal = True


def bind_media_adapter(actor, *, services: RuntimeServices, node_id: str) -> None:
    options = actor._runtime.options or {}
    if services.store is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Image output requires a reachable artifact store')
    if not options.get('object_store'):
        raise DataflowError('INVALID_CONTRACT', 'Image output requires a declared native object participant')
    action = make_native_action_view(services, node_id=node_id)
    recovery = RemotePromptRecovery(actor, action, node_id, services=services)
    actor._runtime.native_recovery = recovery
    # The worker holds only the reachable store handle; the driver native object
    # participant owns registration/retention. Original ObjectRef/effect identity
    # is unchanged.
    from demiflow.execution.operator_bindings.dataflow_images import RemoteImageStore
    actor._runtime.artifact_store = RemoteImageStore(recovery.journal, services.store, options)
    coordinator = actor._runtime.coordinator
    coordinator.bind_execution(action.context, node_id)
    coordinator._native_group_journal = True
    from demiflow.execution.contracts.dataflow_codec import image_request_budget
    coordinator._artifact_request_budget = image_request_budget(action.action_id)
