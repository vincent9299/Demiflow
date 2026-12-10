"""Current-work HTTP resource; quotas and accounting retain their original owners."""
import asyncio
import math
from uuid import uuid4
from contextlib import asynccontextmanager
from urllib.parse import urlsplit, urlunsplit

import httpx

from demiflow.collect.connection_manager import ConnectionManager, ConnectionPolicy
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.request_shares import request_origin
from demiflow.services.request_limits import RequestGate
from .model_request_sender import ModelRequestSender


class _BoundedResponse(httpx.AsyncByteStream):
    def __init__(self, stream, maximum, check_active):
        self.stream, self.maximum, self.check_active = stream, maximum, check_active
        self.used = 0

    async def __aiter__(self):
        async for chunk in self.stream:
            self.check_active()
            if len(chunk) > self.maximum - self.used:
                raise DataflowError('BUDGET_EXCEEDED', 'HTTP response exceeds the current work byte bound')
            self.used += len(chunk)
            yield chunk

    async def aclose(self):
        await self.stream.aclose()


class RequestClientRuntime:
    def __init__(self, services, occurrence, reference, *, resource_index, concurrency):
        if (services.work is None or services.assignment_epoch is None
                or type(concurrency) is not int or not 1 <= concurrency <= 4096):
            raise DataflowError('INVALID_CONTRACT', 'Request resource requires bounded current-work concurrency')
        self.services, self.occurrence = services, occurrence
        self.resource_index, self.concurrency = resource_index, concurrency
        self.sender = ModelRequestSender(services, occurrence, reference, concurrency, select_resources=True)
        self.manager = self.gate = self.create_task = None
        self.closed, self.detached, self.sequence = False, False, 0
        from demiflow.execution.journal.dataflow_operator_observations import CallbackObservations
        diagnostics = getattr(services, 'diagnostics', None)
        self.observations = (None if diagnostics is None else CallbackObservations(
            diagnostics=diagnostics, occurrence=occurrence, assignment_epoch=services.assignment_epoch))
        assignment = services.assignment
        self.operation_scope = identity([assignment.run_id, assignment.action_id, assignment.attempt,
            assignment.lease.allocation_id, assignment.lease.boot_id, services.work.work_id,
            services.assignment_epoch, occurrence, resource_index, uuid4().hex])

    def bind_tasks(self, *, create_task):
        if not callable(create_task) or self.create_task is not None and self.create_task != create_task:
            raise DataflowError('INVALID_CONTRACT', 'Request resource requires its original instance task owner')
        self.create_task = create_task

    async def astart(self):
        if self.closed or self.create_task is None:
            raise DataflowError('INVALID_CONTRACT', 'Request resource has no live original task binding')
        if self.manager is not None:
            return
        await self.sender.start()
        self.gate = self.sender.adaptive_gate() or RequestGate(self.concurrency)
        # The declared policy chooses one unambiguous egress. No URL-keyed pool
        # or per-request client is created, and environment proxies stay disabled.
        self.manager = ConnectionManager(ConnectionPolicy(max_clients=1,
            max_total_connections=self.concurrency, max_connections_per_client=self.concurrency),
            create_task=self.create_task)
        self.manager.start()

    def _request(self, method, url, headers, content):
        if (type(method) is not str or not method or len(method) > 32
                or not method.isascii() or not method.isalpha()
                or type(url) is not str or len(url) > 8192):
            raise DataflowError('INVALID_CONTRACT', 'HTTP method and URL must be bounded strings')
        parsed = urlsplit(url)
        if parsed.fragment or parsed.username is not None or parsed.password is not None:
            raise DataflowError('INVALID_CONTRACT', 'HTTP URL cannot contain credentials or a fragment')
        origin = request_origin(urlunsplit((parsed.scheme, parsed.netloc, '', '', '')))
        if content is not None and (type(content) is not bytes or len(content) > self.services.bounds.max_row_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'HTTP request body exceeds the current work byte bound')
        from collections.abc import Mapping
        if headers is not None and (not isinstance(headers, Mapping) or len(headers) > 128):
            raise DataflowError('INVALID_CONTRACT', 'HTTP headers must be a bounded mapping')
        actual, size = {}, 0
        for key, value in (() if headers is None else headers.items()):
            if (type(key) is not str or type(value) is not str or len(key) > 128 or len(value) > 4096
                    or not key.isascii() or not value.isascii() or '\r' in value or '\n' in value):
                raise DataflowError('INVALID_CONTRACT', 'HTTP headers are not bounded ASCII fields')
            key = key.lower()
            if key in actual or key in {'host', 'content-length', 'transfer-encoding', 'connection', 'proxy-connection'}:
                raise DataflowError('INVALID_CONTRACT', 'HTTP routing and framing headers are transport-owned')
            size += len(key) + len(value)
            if size > 65536:
                raise DataflowError('BUDGET_EXCEEDED', 'HTTP headers exceed 64 KiB')
            actual[key] = value
        if actual.get('accept-encoding', 'identity').lower() != 'identity':
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Bounded HTTP resources require identity content encoding')
        actual['accept-encoding'] = 'identity'
        route = self.sender.route
        names = set(route.credential_headers)
        known_auth = {'authorization', 'proxy-authorization', 'api-key', 'x-api-key', 'x-goog-api-key', 'cookie'}
        _, grant = route.for_request({'origin': origin, 'path': parsed.path or '/',
            'credentials': {key: value for key, value in actual.items() if key in names},
            'other_auth': bool((known_auth - names) & actual.keys()), 'interface': None, 'proxy': None})
        actual.update(grant['credentials'])
        return actual, grant['proxy']

    async def _reserve(self):
        self.services.check_stop()
        if self.sequence == 2**63 - 1:
            raise DataflowError('BUDGET_EXCEEDED', 'Request resource sequence is exhausted')
        self.sequence += 1
        operation_id = 'http_' + identity([self.operation_scope, self.sequence])
        # This is the original necessary requests ledger, independently of
        # instantaneous sender shares. Unknown external effects are not refunded.
        await self.sender.pool.run(self.services.journal.reserve, operation_id, {'requests': 1})

    @asynccontextmanager
    async def stream(self, method, url, *, headers=None, content=None, timeout_s=None):
        if self.closed or self.manager is None or self.sender.route is None:
            raise DataflowError('FENCED', 'Request resource is outside its original work lifetime')
        self.sender.route.access.check_active()
        actual_headers, proxy = self._request(method, url, headers, content)
        timeout = self.services.bounds.timeout_ms / 1000
        if timeout_s is not None:
            if type(timeout_s) not in (int, float) or not math.isfinite(timeout_s) or timeout_s <= 0:
                raise DataflowError('INVALID_CONTRACT', 'HTTP timeout must be finite and positive')
            timeout = min(timeout, timeout_s)
        deadline = asyncio.get_running_loop().time() + timeout
        from demiflow.execution.kernels.async_instance import current_callback_deadline
        callback_deadline = current_callback_deadline()
        if callback_deadline is not None:
            deadline = min(deadline, callback_deadline)
        context = self.sender.request_context(gate=self.gate, deadline=deadline)
        client = self.manager.client(proxy, proxy=proxy, capacity=self.concurrency,
            keepalive=self.concurrency, timeout=timeout, headers={'accept-encoding': 'identity'})
        # Response cookies never become implicit credentials on a later request.
        client.cookies.clear()
        # Necessary cumulative-budget I/O precedes instantaneous request
        # admission. A granted rate ticket must reach transport without an
        # intervening journal RPC or other event-loop suspension.
        async with asyncio.timeout_at(deadline):
            await self._reserve()
        context.check_active()
        async with self.sender.stream(client, method, url, timeout=timeout, headers=actual_headers,
                content=content, detached=True, route_proxy=proxy, gate=self.gate,
                request_context=context,
                # A raw HTTP resource cannot infer business batch membership
                # from bytes. Zero preserves that unknown, without body reads.
                observations=self.observations, sample_rows=0) as response:
            maximum = self.services.bounds.max_row_bytes
            if response.headers.get('content-encoding', 'identity').lower() != 'identity':
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Encoded HTTP response cannot satisfy the declared byte bound')
            length = response.headers.get('content-length')
            if length is not None and (not length.isdigit() or len(length) > 20 or int(length) > maximum):
                raise DataflowError('BUDGET_EXCEEDED', 'HTTP response exceeds the current work byte bound')
            response.stream = _BoundedResponse(response.stream, maximum, context.check_active)
            yield response

    async def aclose(self):
        self.closed = True
        if self.manager is not None:
            await self.manager.aclose()
        # Only actual transport close can release unknown outstanding permits.
        await self.sender.close()

    async def detach_work(self):
        await self.aclose()
        self.detached = True

    async def rebind_work(self, services):
        if not self.detached or self.sender.route is not None:
            raise DataflowError('FENCED', 'Request resource has not actually detached its earlier work')
        task_owner, reference = self.create_task, self.sender.reference
        self.__init__(services, self.occurrence, reference,
                      resource_index=self.resource_index, concurrency=self.concurrency)
        self.bind_tasks(create_task=task_owner)
        await self.astart()
