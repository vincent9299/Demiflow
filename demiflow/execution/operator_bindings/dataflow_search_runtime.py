"""Bounded worker-local search tasks and the original resource-budget port."""
import asyncio
from functools import partial
import time
from contextvars import ContextVar
import threading

from demiflow.services.blocking_io import BlockingIOPool
from demiflow.execution.contracts.dataflow import (
    NativeJournalCommand, resource_budget_operation_id, resource_budget_scope,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.worker.row_scope import current_row_scope, set_row_scope


_CURRENT_EXCHANGE = ContextVar('demiflow_search_row_exchange', default=None)


async def _drain_result(result):
    """A cancelled waiter still owns its input until its actual search exits."""
    cancelled = None
    while not result.done():
        try:
            await asyncio.shield(result)
        except asyncio.CancelledError as exc:
            cancelled = exc
    value = result.result()
    if cancelled is not None:
        raise cancelled
    return value


class _HTTPAttempt:
    """Control messages for one real HTTP exchange, without a storage grant."""

    def __init__(self, effects, record):
        self.effects, self.record = effects, record
        self.scope = resource_budget_scope(effects.action, effects.occurrence, record,
                                           effects.projection['declaration_digest'])
        self.sequence = 0
        self.selected = None
        self.route_grant = None

    def phase(self, step, **options):
        effects = self.effects
        sequence = self.sequence + 1
        command = NativeJournalCommand(
            resource_budget_operation_id(effects.action, effects.occurrence, self.scope, step, sequence),
            'resource_budget', effects.action, effects.occurrence, self.scope, None, None, None,
            {'step': step, 'scope_id': self.scope, 'sequence': sequence, **options})
        reply = effects.send(command)
        if reply.operation_id != command.operation_id:
            raise DataflowError('UNKNOWN_EFFECT', 'Search received another resource-budget operation')
        self.sequence = sequence
        return reply.value

    def admit(self):
        self.effects.check_stop()
        self.phase('open', record_id=self.record,
                   declaration_digest=self.effects.projection['declaration_digest'])
        started = self.phase('start', expected_attempt=1)
        if started['storage_bytes'] != 0 or 'stage_id' in started:
            raise DataflowError('FENCED', 'Search HTTP received an unexpected storage grant')
        self.phase('extend', attempt=1, expected_grant=0,
                   bytes=self.effects.projection['max_transfer_bytes'], requests=1)


class SearchEffects:
    """The bound operator uses narrow services; it never creates a run or commit."""

    def __init__(self, services, occurrence, projection, *, request_policy_ref=None, create_task=None):
        self.create_task = create_task
        self.action, self.occurrence = services.assignment.action_id, occurrence
        self.send, self.check_stop = services.journal.native_request, services.check_stop
        self.projection = dict(projection)
        self.control_bytes = services.bounds.max_control_bytes
        self.max_row_bytes = min(1024**2, services.bounds.max_row_bytes)
        self.io = BlockingIOPool(1, name='demiflow-search-budget')
        self.journal = services.journal
        self.services = services
        self.protocol_limit = services.bounds.max_batch_bytes
        self._protocol_holds = {}
        self._protocol_lock = threading.RLock()
        self.request_bindings, self.request_control = services.request_bindings, services.request_control
        self.run_id = services.assignment.run_id
        self.request_policy_ref, self.route = request_policy_ref, None

    def process_control(self):
        return self.services.processes.operator(self.occurrence)

    def _admit_protocol(self, owner, size):
        from demiflow.execution.contracts.record_codec import admit_workspace
        from demiflow.execution.contracts.dataflow import stage_resident_bytes
        if owner not in self._protocol_holds and len(self._protocol_holds) >= 2 * self.services.bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Search IPC membership exceeds the original bound')
        admit_workspace(size + sum(self._protocol_holds.values()), self.services.bounds,
            resident_bytes=stage_resident_bytes(self.services.assignment))

    def admit_protocol_write(self, owner, message):
        from demiflow.execution.contracts.record_codec import json_copy_workspace
        size = json_copy_workspace(message)
        with self._protocol_lock:
            self._admit_protocol((owner, 'write'), size)
            self._protocol_holds[owner, 'write'] = size

    def release_protocol_write(self, owner):
        with self._protocol_lock:
            self._protocol_holds.pop((owner, 'write'), None)

    def admit_protocol_read(self, owner, raw):
        from demiflow.execution.contracts.record_codec import raw_workspace
        # 08 retains raw bytes. Our decoded/copied trees share the original
        # business window with all other children, including queued notices.
        size = max(0, raw_workspace(raw, typed=False) - len(raw))
        with self._protocol_lock:
            self._admit_protocol((owner, 'read'), size)
            self._protocol_holds[owner, 'read'] = size

    def retain_protocol_notices(self, owner, size):
        with self._protocol_lock:
            if size:
                previous = self._protocol_holds.get((owner, 'notices'), 0)
                if size > previous:
                    self._admit_protocol((owner, 'notices'), size - previous)
                self._protocol_holds[owner, 'notices'] = size
            else:
                self._protocol_holds.pop((owner, 'notices'), None)

    def release_protocol(self, owner):
        with self._protocol_lock:
            self._protocol_holds.pop((owner, 'read'), None)
            self.release_protocol_write(owner)

    async def start(self):
        if self.request_policy_ref is None:
            return
        from demiflow.services.sender_requests import SenderRequestAccess
        from .http_request_route import HttpRequestRoute
        reference = self.request_policy_ref
        def check_active():
            self.check_stop()
            self.journal.check_request_share_work(self.occurrence, reference)
        check_active()
        from demiflow.execution.contracts.request_quota_keys import RequestQuotaKeys
        keys = RequestQuotaKeys(self.run_id, self.request_bindings)
        control = self.request_control
        access = SenderRequestAccess(check_active, partial(self.journal.request_quota_shares, self.occurrence),
                                     self.journal.return_quota_shares, lambda command: self.journal.cancel_quota_wait(command))
        self.route = HttpRequestRoute(control, access, reference, keys=keys)

    def child_policy(self):
        if self.route is None:
            return None
        return {'credential_headers': list(self.route.credential_headers)}

    def cache_identity(self):
        if self.route is None:
            return None
        return [self.route.policy_ref, self.route.credentials, self.route.proxies,
                {name: self.route.resources[name].origins for name in self.route.accounts},
                {name: self.route.resources[name].endpoint for name in self.route.replicas}]

    def secret_values(self):
        if self.route is None:
            return ()
        return tuple(value for _, value in self.route.credentials.values()) + tuple(
            value for value in self.route.proxies.values() if value is not None)

    async def open_http(self, request):
        exchange = _CURRENT_EXCHANGE.get()
        if exchange is None or exchange['effects'] is not self:
            raise DataflowError('FENCED', 'Search HTTP lacks its bound input invocation')
        exchange['ordinal'] += 1
        record = identity(['search-http-v1', exchange['scope'].occurrence, exchange['ordinal']])
        attempt = _HTTPAttempt(self, record)
        deadline = time.monotonic() + self.projection['total_timeout_s']
        if self.route is not None:
            self.route.access.check_active()
            attempt.selected, attempt.route_grant = self.route.for_request(request)
        # Necessary cumulative accounting can await the original authority;
        # complete it before consuming a nonrefundable local start interval.
        async with asyncio.timeout_at(deadline):
            await self.io.run(attempt.admit)
        return attempt

    async def finish_http(self, attempt, receipt):
        used = receipt.get('bytes')
        if type(used) is not int or not 0 <= used <= self.projection['max_transfer_bytes']:
            self.unknown_http(attempt)
            raise DataflowError('UNKNOWN_EFFECT', 'Search HTTP has no bounded actual byte receipt')
        await self.io.run(attempt.phase, 'finish', attempt=1, used_bytes=used)

    def unknown_http(self, attempt):
        # Physical termination proves exit, not how many bytes the HTTP used.
        # Keep the original grant charged instead of inventing zero usage.
        exchange = _CURRENT_EXCHANGE.get()
        if exchange is not None:
            exchange['unknown'] = True
    async def apply(self, actor, row):
        actor.validate_row(row)
        scope = current_row_scope()
        if scope is None:
            raise DataflowError('FENCED', 'Search lacks an authenticated input invocation')
        self.check_stop()
        exchange = {'effects': self, 'scope': scope, 'ordinal': 0, 'unknown': False}
        token = _CURRENT_EXCHANGE.set(exchange)
        try:
            result = await actor.search_row(row, self.max_row_bytes)
            if exchange['unknown']:
                raise DataflowError('UNKNOWN_EFFECT', 'Search HTTP ended without confirmed actual usage')
            document(result, self.max_row_bytes)
            return result
        finally:
            _CURRENT_EXCHANGE.reset(token)

    async def close(self):
        await self.io.aclose()


def _row_failure(error):
    """Detach the still-live service frame, including from chained errors."""
    from types import TracebackType
    pending, seen = [error], set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        frames, node = [], current.__traceback__
        while node is not None:
            if node.tb_frame.f_code is not SearchRuntime._serve.__code__:
                frames.append(node)
            node = node.tb_next
        rebuilt = None
        for node in reversed(frames):
            rebuilt = TracebackType(rebuilt, node.tb_frame, node.tb_lasti, node.tb_lineno)
        current.__traceback__ = rebuilt
        pending.extend(value for value in (current.__cause__, current.__context__)
                       if value is not None)
    return error


class SearchRuntime:
    """One bounded queue and actual service task under the original kernel owner."""

    def __init__(self, actor, effects, *, maximum, create_task):
        self.actor, self.effects = actor, effects
        self.queue = asyncio.Queue(maxsize=maximum)
        self.create_task = create_task
        self.task = None
        self.closing = False
        self.started = False

    async def start(self):
        self.task = self.create_task(self._serve())

    async def call(self, row):
        if self.closing or self.task is None or self.task.done():
            raise DataflowError('FENCED', 'Search runtime is not accepting work')
        scope = current_row_scope()
        if scope is None:
            raise DataflowError('FENCED', 'Search lacks an authenticated input invocation')
        result = asyncio.get_running_loop().create_future()
        await self.queue.put((scope, row, result))
        return await _drain_result(result)

    async def _serve(self):
        try:
            while True:
                item = await self.queue.get()
                if item is None:
                    return
                scope, row, result = item
                with set_row_scope(scope):
                    try:
                        if not self.started:
                            self.actor.bind_search_effects(self.effects)
                            await self.actor.astart()
                            self.started = True
                        value = await self.effects.apply(self.actor, row)
                    except asyncio.CancelledError as exc:
                        result.set_exception(_row_failure(exc))
                        raise
                    except BaseException as exc:
                        # The original failure publisher clears completed traceback
                        # frames. This service is still alive: never hand its frame
                        # to another task as part of the row's failure ownership.
                        result.set_exception(_row_failure(exc))
                    else:
                        result.set_result(value)
        finally:
            self.closing = True
            while not self.queue.empty():
                item = self.queue.get_nowait()
                if item is not None:
                    item[2].set_exception(DataflowError('CANCELLED', 'Search runtime has exited'))
            # WebSession's original lease is task-local: start and close must
            # execute in this same real service task, after every row has exited.
            if self.started or self.actor.started:
                await self.actor.aclose()
            else:
                await self.effects.close()

    async def close(self):
        if self.task is None:
            return
        if not self.closing and not self.task.done():
            self.closing = True
            await self.queue.put(None)
        await _drain_result(self.task)
