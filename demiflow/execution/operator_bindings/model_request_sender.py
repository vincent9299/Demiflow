"""Native model HTTP borrows the original run SenderRequestControl.

The adapter owns only an attachment and actual response-close bookkeeping. It
cannot create quota authority, change request identities or acknowledge rows.
"""
from contextlib import AsyncExitStack, asynccontextmanager
from functools import partial
from urllib.parse import urlsplit, urlunsplit

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import request_origin
from demiflow.services.blocking_io import BlockingIOPool
from demiflow.services.sender_requests import SenderRequestAccess
from .http_request_route import HttpRequestRoute


class ModelRequestSender:
    def __init__(self, services, occurrence, reference, concurrency, *, select_resources=False):
        self.services, self.occurrence, self.reference = services, occurrence, reference
        self.concurrency = concurrency
        self.route = self.pool = None
        self.pending_close = set()
        self.failed_send = False
        self.select_resources = select_resources
        self._close_task = None
        self._control_detached = False

    async def start(self):
        if self.route is not None:
            return
        journal = self.services.journal
        def check_active():
            self.services.check_stop()
            journal.check_request_share_work(self.occurrence, self.reference)
        check_active()
        from demiflow.execution.contracts.request_quota_keys import RequestQuotaKeys
        keys = RequestQuotaKeys(self.services.assignment.run_id, self.services.request_bindings)
        control = self.services.request_control
        pool = BlockingIOPool(1, name='demiflow-model-request-control')
        try:
            if self.select_resources:
                # Explicit callable resources reserve fixed per-instance route
                # workspace. Check its finite selected graph before resolving
                # credentials or constructing any transport owner.
                policy = keys.bindings.policies.get(self.reference)
                if policy is None:
                    raise DataflowError('FENCED', 'Request resource has no sealed policy')
                selected = set()
                for name in (*policy.accounts, *policy.egresses, *policy.services):
                    resource = keys.bindings.resources[name]
                    for member in resource.members if resource.kind == 'pool' else (name,):
                        selected.add(member)
                        if len(selected) > 32:
                            raise DataflowError('BUDGET_EXCEEDED', 'Explicit HTTP route exceeds 32 selected resources')
            access = SenderRequestAccess(check_active,
                partial(journal.request_quota_shares, self.occurrence), journal.return_quota_shares, lambda command: journal.cancel_quota_wait(command))
            route = HttpRequestRoute(control, access, self.reference, keys=keys, adaptive=True,
                                     select_resources=self.select_resources)
            if control is not None:
                control.attach(desired_concurrency=self.concurrency)
        except BaseException:
            await pool.aclose()
            raise
        self.route, self.pool = route, pool
        self._close_task = None
        self._control_detached = False

    def adaptive_gate(self):
        policy = self.route.policy.adaptive
        if policy is None:
            return None
        from demiflow.inference import resolve_request_gate
        return resolve_request_gate(policy=dict(policy), gate=None, concurrency=self.concurrency)

    def request_context(self, *, gate, deadline):
        from demiflow.services.contracts import ServiceRequestContext
        if self.route is None:
            raise DataflowError('FENCED', 'Request sender has no current work binding')
        return ServiceRequestContext(self.reference, self.route.keys.bindings,
                                     gate, deadline, self.route.access.check_active)

    def _identity(self, request, selection=None, *, proxy=None):
        route = self.route
        headers = {name.lower(): value for name, value in request.headers.items()}
        credential_names = set(route.credential_headers)
        known_auth = {'authorization', 'proxy-authorization', 'api-key', 'x-api-key', 'x-goog-api-key', 'cookie'}
        url = urlsplit(str(request.url))
        return route.for_request({
            'origin': request_origin(urlunsplit((url.scheme, url.netloc, '', '', ''))), 'path': url.path or '/',
            'credentials': {name: headers[name] for name in credential_names if name in headers},
            'other_auth': bool((known_auth - credential_names) & headers.keys() or url.username or url.password),
            'interface': None, 'proxy': proxy,
        }, resource_id=getattr(selection, 'resource_id', None))[0]

    @asynccontextmanager
    async def stream(self, client, method, url, *, timeout, select=None, rewrite=None,
                     detached=False, before_send=None, prepare_send=None, observations=None, sample_rows=None,
                     gate=None, request_context=None, route_proxy=None, elapsed=None, **kwargs):
        """Wait outside the service slot, admit, send, then release after real close.

        select is the original model service context. rewrite receives its actual
        endpoint, so every retry matches the actual account/egress/replica again.
        Detached media requests deliberately inherit no model authorization.
        before_send is a synchronous dispatch marker; all awaited preparation
        and necessary accounting must finish before entering this method.
        """
        import asyncio
        import httpx
        request_started = False
        try:
            if self.route is None:
                raise DataflowError('FENCED', 'Model request sender has not attached to its original work')
            route = self.route
            deadline = asyncio.get_running_loop().time() + timeout
            from demiflow.services.contracts import ServiceRequestContext
            context = request_context or self.request_context(gate=gate, deadline=deadline)
            if (type(context) is not ServiceRequestContext or context.policy_ref != self.reference
                    or context.bindings is not route.keys.bindings or context.gate is not gate):
                raise DataflowError('FENCED', 'Request context differs from the original bound sender')
            if context.deadline is not None:
                deadline = min(deadline, context.deadline)
            while True:
                route.access.check_active()
                context.check_active()
                if gate is not None:
                    await gate.wait_ready(deadline=deadline)
                    context.check_active()
                if self.failed_send:
                    raise DataflowError('FENCED', 'An earlier HTTP send has not proved its transport closed')
                selected = None
                async with AsyncExitStack() as stack:
                    await stack.enter_async_context(asyncio.timeout_at(deadline))
                    endpoint = await stack.enter_async_context(select()) if select is not None else None
                    actual_url = rewrite(endpoint) if rewrite is not None else url
                    actual_kwargs = {**kwargs, **(prepare_send() if prepare_send is not None else {})}
                    request = (httpx.Request(method, actual_url, **actual_kwargs) if detached
                               else client.build_request(method, actual_url, **actual_kwargs))
                    selected = self._identity(request, endpoint, proxy=route_proxy)
                    # Selection may have awaited another member's local slot.
                    # Recheck before spending shared capacity; on failure exit
                    # this slot before observing local readiness again.
                    if gate is not None and not gate._ready(deadline=deadline):
                        continue
                    route.access.check_active()
                    permit = None if route.control is None else route.control.try_start(route.access, selected, deadline)
                    if route.control is None or permit is not None:
                        if permit is not None:
                            self.pending_close.add(permit)
                        response = None
                        try:
                            # Both checks and try_start above are synchronous.
                            # There is no event-loop yield before this no-wait
                            # local entry, so another call cannot steal capacity.
                            if gate is not None:
                                entered = await stack.enter_async_context(gate.try_enter(
                                    identity=selected[0], deadline=None))
                                if not entered:
                                    raise DataflowError('INVALID_CONTRACT', 'Local request admission changed without yielding')
                            if before_send is not None:
                                import inspect
                                admitted = before_send()
                                if inspect.isawaitable(admitted):
                                    if inspect.iscoroutine(admitted):
                                        admitted.close()
                                    raise DataflowError('INVALID_CONTRACT',
                                        'The actual-send marker must not suspend request admission')
                                route.access.check_active()
                            from .request_diagnostics import request_sample
                            count = sample_rows() if callable(sample_rows) else sample_rows
                            sample = (stack.enter_context(request_sample(observations, count, elapsed=elapsed))
                                      if count is not None or elapsed is not None else None)
                            # All necessary accounting completed before shared
                            # admission; transport immediately consumes it.
                            request_started = True
                            response = await client.send(request, stream=True, auth=None, follow_redirects=False)
                            if sample is not None:
                                sample.status(response.status_code)
                                sample.bind_stream(response)
                            yield response
                        finally:
                            if response is not None:
                                try:
                                    await response.aclose()
                                except BaseException:
                                    self.failed_send = True
                                    raise
                                else:
                                    if permit is not None:
                                        route.control.local_closed(permit)
                                        self.pending_close.remove(permit)
                            else:
                                self.failed_send = True
                            # A failed send without a response retains its permit
                            # until the original client pool has actually closed.
                        return
                # Both service selection and local slot have exited before waiting.
                await route.control.wait_ready(route.access, selected, deadline)
        except BaseException as error:
            error.call = {**(getattr(error, 'call', None) or {}), 'request_sent': request_started}
            raise

    async def detach_idle(self):
        """Drop work authorization only after every admitted HTTP has closed."""
        if self.pending_close or self.failed_send:
            raise DataflowError('UNKNOWN_EFFECT', 'Cannot detach a sender with unconfirmed HTTP exit')
        await self.close()

    async def close(self):
        """Called only after all original HTTP clients have actually closed."""
        import asyncio
        if self.route is None:
            return
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close_owned())
        task = self._close_task
        cancelled = None
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError as error:
                cancelled = cancelled or error
            except BaseException:
                break
        try:
            task.result()
        except BaseException:
            if self._close_task is task:
                self._close_task = None
            raise
        if cancelled is not None:
            raise cancelled

    async def _close_owned(self):
        for permit in tuple(self.pending_close):
            self.route.control.local_closed(permit)
            self.pending_close.remove(permit)
        if not self._control_detached:
            if self.route.control is not None:
                await self.route.control.detach()
            self._control_detached = True
        await self.pool.aclose()
        self.route = self.pool = None


def bind_model_request_sender(actor, spec, *, services, node_id):
    from demiflow.operator_llm.routed import RoutedPromptActor
    from demiflow.operator_llm.native_actor import is_native_prompt_actor
    from demiflow.embeddings.runtime import EmbeddingActor
    from demiflow.execution.contracts.request_shares import sealed_request_policy_set
    from types import SimpleNamespace
    expected = set(sealed_request_policy_set(SimpleNamespace(kernel=spec)))
    members = actor.actors.items() if type(actor) is RoutedPromptActor else ((None, actor),)
    actual = set()
    for name, target in members:
        reference = getattr(target, '_request_policy', None)
        config = spec.configuration['routes'][name] if name is not None else spec.configuration
        if config.get('request_policy_ref') != reference:
            raise DataflowError('FENCED', 'Model request reference differs from its sealed declaration')
        if is_native_prompt_actor(target):
            work = services.work
            if work is None:
                raise DataflowError('FENCED', 'Model client requires its original logical work')
            target._runtime._batch_binding = (
                (services.assignment.run_id, services.assignment.action_id, work.work_id, services.assignment_epoch),
                services.check_stop)
        if reference is None:
            continue
        if type(target) is not EmbeddingActor and not is_native_prompt_actor(target):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Model adapter cannot control actual HTTP attempts')
        actual.add(reference)
        runtime = target if type(target) is EmbeddingActor else target._runtime
        runtime._request_sender = ModelRequestSender(services, node_id, reference, runtime.concurrency)
    if actual != expected:
        raise DataflowError('FENCED', 'Model request policy set differs from its sealed occurrence')
