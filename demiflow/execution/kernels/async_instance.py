"""One event loop for an operator's async lifecycle and calls, inside its worker."""
from __future__ import annotations

import asyncio
import concurrent.futures
import inspect
import threading
from contextvars import Context, ContextVar, copy_context
import time

from ..contracts.dataflow_errors import DataflowError


class CallbackDeadlineExceeded(DataflowError):
    """Only an explicit callback deadline whose owned work has fully drained."""
    def __init__(self):
        super().__init__('DEADLINE_EXCEEDED', 'operator callback exceeded hard_timeout')


_CALLBACK_WORK = ContextVar('demiflow_callback_work', default=None)
_SERVICE_WORK = ContextVar('demiflow_service_work', default=None)
CALLBACK_DEADLINE = ContextVar('demiflow_callback_deadline', default=None)


class _CallbackWork:
    def __init__(self, completion=None):
        self.tasks = set()
        self.completion = completion
        self.active = True
        self.loop = self.deadline = self.work_owner = self.services = None


def current_callback_deadline():
    """Read this live invocation's fixed deadline, including copied contexts."""
    owner = _CALLBACK_WORK.get()
    if owner is None:
        if CALLBACK_DEADLINE.get() is not None:
            raise DataflowError('FENCED', 'Callback deadline has no original owner')
        return None
    if (not owner.active or owner.loop is None or owner.deadline is None
            or owner.work_owner.services is not owner.services):
        raise DataflowError('FENCED', 'Callback context has retired from its original work')
    if owner.loop.time() >= owner.deadline:
        raise CallbackDeadlineExceeded()
    return owner.deadline


def _owned_task(loop, coroutine, *, context=None):
    owner = context.get(_CALLBACK_WORK) if context is not None else _CALLBACK_WORK.get()
    service = context.get(_SERVICE_WORK) if context is not None else _SERVICE_WORK.get()
    release = None
    try:
        release = owner.completion.hold() if owner is not None and owner.completion is not None else None
        task = asyncio.Task(coroutine, loop=loop, context=context)
    except BaseException:
        if release is not None:
            release()
        coroutine.close()
        raise
    if owner is not None:
        owner.tasks.add(task)
        task.add_done_callback(owner.tasks.discard)
        if release is not None:
            task.add_done_callback(release)
    elif service is not None:
        service._service_tasks.add(task)
        task.add_done_callback(service._service_done)
    return task


class _CancelledCall:
    """Carry callback cancellation across Future without losing its cause."""
    def __init__(self, error):
        self.error = error


class _AsyncWorkPool(concurrent.futures.ThreadPoolExecutor):
    """Keep the real futures that cancelling asyncio.to_thread cannot stop."""
    def __init__(self):
        super().__init__(thread_name_prefix="demiflow-operator-async-work")
        self._active = {}
        self._active_lock = threading.Lock()

    def submit(self, fn, /, *args, **kwargs):
        owner = _CALLBACK_WORK.get()
        release = owner.completion.hold() if owner is not None and owner.completion is not None else None
        if owner is None:
            owner = _SERVICE_WORK.get()
        # ThreadPoolExecutor can enqueue work and then fail to start a thread.
        # Register the original completion first, so that failure can cancel
        # an unstarted callback without releasing a callback already running.
        future = concurrent.futures.Future()
        pending = [copy_context(), fn, args, kwargs]
        with self._active_lock:
            self._active[future] = owner
        def done(completed):
            # A cancelled queue item must no longer retain the old input or
            # work Context while waiting for a physical pool thread to dequeue.
            pending.clear()
            with self._active_lock:
                self._active.pop(completed, None)
        future.add_done_callback(done)
        if release is not None:
            future.add_done_callback(release)
        def run():
            if not future.set_running_or_notify_cancel():
                return
            try:
                context, function, positional, keywords = pending
                result = context.run(function, *positional, **keywords)
            except BaseException as error:
                future.set_exception(error)
            else:
                future.set_result(result)
        from ...resources.capacity import track_owned_thread
        try:
            super().submit(run)
        except BaseException as primary:
            future.cancel()  # A real running callback keeps its original hold.
            for thread in tuple(self._threads):
                try:
                    track_owned_thread(thread)
                except BaseException as error:
                    primary.add_note(f'Original async thread registration failed: {error!r}')
            raise
        for thread in tuple(self._threads):
            track_owned_thread(thread)
        return future

    def pending_for(self, owner):
        with self._active_lock:
            return any(value is owner for value in self._active.values())

    def pending(self, *, exclude_service=None):
        with self._active_lock:
            return any(exclude_service is None or owner is not exclude_service for owner in self._active.values())

    def drain(self, timeout, *, exclude_service=None):
        deadline = time.monotonic() + timeout
        while True:
            with self._active_lock:
                pending = tuple(future for future, owner in self._active.items()
                                if exclude_service is None or owner is not exclude_service)
            if not pending:
                return
            _, unfinished = concurrent.futures.wait(pending, timeout=max(0, deadline - time.monotonic()))
            if unfinished:
                raise DataflowError("DEADLINE_EXCEEDED", "async operator threads did not drain before actor cleanup")


class AsyncInstance:
    def __init__(self, target, services, *, timeout=None, owner=None, await_calls=True, lifecycle=None,
                 resident=False, resources=None):
        self._shared = None
        self.target = target
        self.owner = target if owner is None else owner
        self.services = services
        self.await_calls = await_calls
        self.resident = resident
        # Explicit platform resources share the real instance loop; they are
        # not the callable's semantic state owner or lifecycle observer.
        self.resources = None
        self._resources_closed = True
        self._work_open = True
        self._work_detached = False
        self._adapter_detached = False
        self._resources_detached = False
        self._work_tasks = set()
        self._callback_work = set()
        self._active_callbacks = set()  # Physical owner includes shared views.
        self.timeout = services.bounds.timeout_ms / 1000
        self.callback_timeout = timeout
        self.loop = None
        self.thread = None
        self._loop_lock = threading.Lock()
        self._async_work = None
        self.native_scope = None
        self.native_call_ordinal = 0
        self._stopping = threading.Event()
        self._stop_reason = None
        self._tasks = set()  # Owned exclusively by this instance's event loop.
        self._service_tasks = set()  # Original client lifecycle, not a row callback.
        self._started = False
        self._stop_called = False
        self._close_called = False
        self._closed = False
        self._owner_task = None
        self._owner_release = None
        self._lifecycle_failure = None
        self.validation = None
        self.validation_args = ()
        self.validation_kwargs = {}
        self._observe_lifecycle = lifecycle
        self._lifecycle_contract = None
        self._lifecycle_hooks = None
        if lifecycle is not None:
            lifecycle('created', True)
        if resources is not None:
            self.bind_resources(resources)

    def bind_resources(self, resources):
        """Take cleanup ownership before wiring the original cold resources.

        Kernel construction retains this instance before invoking this method,
        so a partially failed binding still has the same physical close path.
        """
        if (self.resources is not None or self._closed or not self._work_open
                or self._shared is not None or self._stopping.is_set()):
            raise DataflowError('FENCED', 'Explicit resources require their original vacant resource binding')
        self.resources = resources
        self._resources_closed = False
        methods = ('bind_tasks', 'astart', 'aclose')
        if self.resident:
            methods += ('detach_work', 'rebind_work')
        if any(not callable(getattr(resources, method, None)) for method in methods):
            raise DataflowError('INVALID_CONTRACT', 'Explicit resources lack their instance lifecycle contract')
        resources.bind_tasks(create_task=self.create_service_task)

    def __getattr__(self, name):
        return getattr(self.target, name)

    def resolve(self, value, *, closing=False, timeout=None, callback_timeout=None, business_call=False,
                work_owner=None):
        work_owner = self if work_owner is None else work_owner
        if self._shared is not None:
            return self._shared.base.resolve(value, closing=closing, timeout=timeout,
                callback_timeout=callback_timeout, business_call=business_call, work_owner=work_owner)
        if not closing:
            try:
                self.check_lifecycle()
            except BaseException:
                if inspect.iscoroutine(value):
                    value.close()
                raise
        if not inspect.isawaitable(value):
            return value
        if self.loop is None:
            with self._loop_lock:
                if self.loop is None:
                    self.loop = asyncio.new_event_loop()
                    self.loop.set_task_factory(_owned_task)
                    self._async_work = _AsyncWorkPool()
                    self.loop.set_default_executor(self._async_work)
                    context = Context() if self.resident else copy_context()
                    self.thread = threading.Thread(target=context.run, args=(self.loop.run_forever,),
                                                   name="demiflow-operator-loop", daemon=True)
                    self.thread.start()
                    from ...resources.capacity import track_owned_thread
                    track_owned_thread(self.thread)
        from .concurrent_calls import _CALL_COMPLETION
        completion = _CALL_COMPLETION.get() if business_call and not closing else None
        deadline = time.monotonic() + (self.timeout if timeout is None else timeout)
        abandoned = threading.Event()

        def observe_exit(task):
            if not task.cancelled():
                error = task.exception()
                if (error is not None and abandoned.is_set() and business_call
                        and self._lifecycle_failure is None):
                    self._lifecycle_failure = error

        async def wait():
            task = asyncio.current_task()
            # Cancelling the cross-thread Future does not consume a later
            # Task failure. The original owner retains that cleanup failure
            # even after the synchronous caller has already left.
            task.add_done_callback(observe_exit)
            if not closing:
                self._tasks.add(task)
            if business_call and not closing:
                work_owner._work_tasks.add(task)
            try:
                if not closing and self._stopping.is_set():
                    if inspect.iscoroutine(value):
                        value.close()
                    raise DataflowError("CANCELLED", "operator is stopping")
                if not closing and business_call:
                    return await self._timed_callback(value, callback_timeout, completion=completion,
                                                      deadline=deadline, work_owner=work_owner)
                return await value
            except asyncio.CancelledError as exc:
                # asyncio's Future bridge otherwise replaces this with an empty
                # concurrent.futures.CancelledError. Cancellation stays local,
                # data-only failure transport later preserves the known type.
                return _CancelledCall(exc)
            finally:
                self._tasks.discard(task)
                work_owner._work_tasks.discard(task)
        # The real Task, not the cancellable concurrent Future, owns this hold.
        # The task factory takes it before scheduling any user coroutine.
        token = _CALLBACK_WORK.set(_CallbackWork(completion) if business_call and not closing else None)
        service_token = _SERVICE_WORK.set(None)
        try:
            future = asyncio.run_coroutine_threadsafe(wait(), self.loop)
        finally:
            _SERVICE_WORK.reset(service_token)
            _CALLBACK_WORK.reset(token)
        try:
            while True:
                if not closing:
                    if self._stopping.is_set():
                        raise DataflowError("CANCELLED", "operator is stopping")
                    self.services.check_stop()
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise DataflowError("DEADLINE_EXCEEDED", "operator call exceeded its deadline")
                try:
                    result = future.result(timeout=min(.05, remaining))
                except concurrent.futures.TimeoutError:
                    if not future.done():
                        continue
                    result = future.result()
                if isinstance(result, _CancelledCall):
                    raise result.error
                return result
        except BaseException:
            abandoned.set()
            if not closing and self._cancellation_reason() is not None:
                # Do not cancel the concurrent Future: that loses the reason
                # and can interrupt an already-draining journaled exchange.
                self.loop.call_soon_threadsafe(self._cancel_cooperative_tasks)
            else:
                future.cancel()
            raise

    async def _timed_callback(self, value, timeout, *, completion=None, deadline=None, work_owner=None):
        # A shared actor can be serving another occurrence concurrently. Own
        # only this invocation's tasks/to_thread work; never cancel all calls.
        owner = _CallbackWork(completion)
        work_owner = self if work_owner is None else work_owner
        work_owner._callback_work.add(owner)
        self._active_callbacks.add(owner)
        token = _CALLBACK_WORK.set(owner)
        if deadline is None:
            deadline = time.monotonic() + self.timeout
        owner.loop = asyncio.get_running_loop()
        owner.work_owner, owner.services = work_owner, work_owner.services
        owner.deadline = owner.loop.time() + (
            min(max(0, deadline - time.monotonic()), timeout) if timeout is not None
            else max(0, deadline - time.monotonic()))
        deadline_token = CALLBACK_DEADLINE.set(owner.deadline)
        cleanup = True
        call = None
        try:
            call = asyncio.ensure_future(value)
            self._tasks.add(call)
            call.add_done_callback(self._tasks.discard)
            done, _ = await asyncio.wait((call,), timeout=timeout)
            if done:
                result = call.result()
                cleanup = False
                return result
            call.cancel(self._cancellation_reason())
            try:
                result = await call
            except asyncio.CancelledError as exc:
                if self._stopping.is_set():
                    raise
                raise CallbackDeadlineExceeded() from exc
            # Match wait_for: a callback may intentionally handle cancel and
            # return, or translate it into its own business exception.
            return result
        finally:
            try:
                if call is not None:
                    # First drain the root call. It may be shielding an already
                    # admitted paid exchange on the fixed service-stop reason;
                    # cancelling descendants here would bypass that protocol.
                    if cleanup and not call.done() and not call.cancelling():
                        call.cancel(self._cancellation_reason())
                    while not call.done():
                        if time.monotonic() >= deadline:
                            raise DataflowError('DEADLINE_EXCEEDED',
                                'callback cancellation did not drain within original execution deadline')
                        await asyncio.wait((call,), timeout=.01)
                    while True:
                        pending = tuple(t for t in owner.tasks if not t.done())
                        if cleanup:
                            for task in pending:
                                if not task.cancelling():
                                    task.cancel(self._cancellation_reason())
                        if not pending and not self._async_work.pending_for(owner):
                            break
                        if time.monotonic() >= deadline:
                            for task in pending:
                                if not task.cancelling():
                                    task.cancel(self._cancellation_reason())
                            raise DataflowError('DEADLINE_EXCEEDED',
                                'callback work did not drain within original execution deadline')
                        if pending:
                            done, _ = await asyncio.wait(pending, timeout=.01)
                            for task in done:
                                if not task.cancelled():
                                    task.exception()  # Retire cancelled background work.
                        else:
                            await asyncio.sleep(.01)
            finally:
                owner.active = False
                if not any(not task.done() for task in owner.tasks) and not self._async_work.pending_for(owner):
                    work_owner._callback_work.discard(owner)
                    self._active_callbacks.discard(owner)
                CALLBACK_DEADLINE.reset(deadline_token)
                _CALLBACK_WORK.reset(token)

    def _cancellation_reason(self):
        from demiflow.execution.contracts.control_errors import cooperative_stop_error
        return cooperative_stop_error(self._stop_reason)

    def bind_lifecycle(self, facts):
        """Verify the sealed hooks on the actual adapted owner, before start."""
        if self._shared is not None:
            return self._shared.base.bind_lifecycle(facts)
        if facts is None:
            if self._lifecycle_contract is not None:
                raise DataflowError('FENCED', 'Shared lifecycle lost its original sealed facts')
            return  # Historical seals retain their original astart semantics.
        from collections.abc import Mapping
        names = {'start', 'astart', 'astop', 'close', 'aclose'}
        if (not isinstance(facts, Mapping) or set(facts) != {'schema', 'resolution', 'hooks'}
                or facts['schema'] != 'demiflow.operator_lifecycle.v1'
                or facts['resolution'] not in ('static', 'after_construct')
                or not isinstance(facts['hooks'], Mapping) or set(facts['hooks']) != names
                or any(type(value) is not bool and not (value is None and
                    facts['resolution'] == 'after_construct') for value in facts['hooks'].values())):
            raise DataflowError('INVALID_CONTRACT', 'Invalid original operator lifecycle facts')
        if self._lifecycle_contract is not None:
            if facts != self._lifecycle_contract:
                raise DataflowError('FENCED', 'Shared lifecycle differs from its original owner')
            return
        if self._started:
            raise DataflowError('FENCED', 'Lifecycle cannot change after original start')
        hooks = {}
        for name in names:
            # A plain function's arbitrary attributes are not actor hooks.
            hook = None if inspect.isroutine(self.owner) else getattr(self.owner, name, None)
            actual = callable(hook)
            expected = facts['hooks'][name]
            if expected is not None and actual is not expected:
                raise DataflowError('CORRUPT_ARTIFACT', 'Constructed owner differs from sealed lifecycle: ' + name)
            if actual:
                hooks[name] = hook
        self._lifecycle_contract, self._lifecycle_hooks = facts, hooks

    def _hook(self, *names):
        for name in names:
            value = (getattr(self.owner, name, None) if self._lifecycle_hooks is None
                     else self._lifecycle_hooks.get(name))
            if value is not None:
                return value
        return None

    async def _invoke_lifecycle(self, hook):
        result = hook()
        if inspect.isawaitable(result):
            return await result
        return result

    def start(self):
        if self._shared is not None:
            return self._shared.start()
        if self._closed or self._stopping.is_set():
            raise DataflowError("INVALID_CONTRACT", "cannot start a closed operator")
        if self._started:
            return
        # Even a partially failed start is owned and cleaned exactly once.
        self._started = True
        hook = self._hook('astart', 'start') if self._lifecycle_hooks is not None else self._hook('astart')
        if hook is not None or self.resources is not None:
            async def start_owner():
                started = asyncio.Event()
                self._owner_release = asyncio.Event()
                async def lifetime():
                    try:
                        if self.resources is not None:
                            await self.resources.astart()
                        if hook is not None:
                            result = hook()
                            if inspect.isawaitable(result):
                                await result
                        started.set()
                        await self._owner_release.wait()
                    except BaseException as exc:
                        self._lifecycle_failure = exc
                        started.set()
                self._owner_task = asyncio.create_task(lifetime())
                await started.wait()
                self.check_lifecycle()
            try:
                from .concurrent_calls import _CALL_COMPLETION
                context = Context() if self.resident else copy_context()
                context.run(_CALLBACK_WORK.set, None)
                context.run(CALLBACK_DEADLINE.set, None)
                context.run(_CALL_COMPLETION.set, None)
                context.run(self.resolve, start_owner())
            except BaseException:
                if self._observe_lifecycle is not None:
                    self._observe_lifecycle('started', False)
                raise
        if self._observe_lifecycle is not None:
            self._observe_lifecycle('started', True)

    def check_lifecycle(self):
        if self._shared is not None:
            return self._shared.base.check_lifecycle()
        if self._lifecycle_failure is not None:
            raise self._lifecycle_failure

    def __call__(self, value):
        self.check_lifecycle()
        if not self._work_open or self._stopping.is_set():
            raise DataflowError("CANCELLED", "operator is stopping or has no current work")
        if self.validation is not None:
            self.validation.inputs((value, *self.validation_args), self.validation_kwargs)
        result = self.target(value)
        if not self.await_calls and inspect.isawaitable(result):
            if inspect.iscoroutine(result):
                result.close()
            raise TypeError('synchronous callable declaration returned an awaitable')
        result = self.resolve(result, callback_timeout=self.callback_timeout, business_call=True)
        return self.validation.output(result) if self.validation is not None else result

    def create_service_task(self, coroutine):
        """Create an owned service task on this loop without a caller's row scope."""
        if self._shared is not None:
            return self._shared.base.create_service_task(coroutine)
        try:
            valid = asyncio.get_running_loop() is self.loop and self._started and not self._closed
        except RuntimeError:
            valid = False
        if not valid:
            coroutine.close()
            raise DataflowError('INVALID_CONTRACT', 'Service task requires its started, open owner loop')
        from .concurrent_calls import INVOCATION_SCOPE, _CALL_COMPLETION
        from ..worker.row_scope import clear_service_row_scope
        context = copy_context()
        context.run(_CALLBACK_WORK.set, None)
        context.run(_SERVICE_WORK.set, self)
        context.run(CALLBACK_DEADLINE.set, None)
        context.run(INVOCATION_SCOPE.set, None)
        context.run(_CALL_COMPLETION.set, None)
        context.run(clear_service_row_scope)
        return self.loop.create_task(coroutine, context=context)

    def _service_done(self, task):
        self._service_tasks.discard(task)
        if not task.cancelled():
            error = task.exception()
            if error is not None and self._lifecycle_failure is None:
                self._lifecycle_failure = error

    def detach_work(self, detach, *, deadline):
        """Retire this binding on its original loop, including failed/private work."""
        if self._work_detached:
            return
        if self._closed:
            raise DataflowError('FENCED', 'Cannot detach an owner that has physically closed')
        self._work_open = False
        base = self if self._shared is None else self._shared.base
        if self._shared is None and self._stopping.is_set():
            self._drain(background=True, deadline=deadline)

        async def drain_and_detach():
            current = asyncio.current_task()
            async def drain_tasks():
                while True:
                    if self._shared is None:
                        pending = asyncio.all_tasks() - {current, self._owner_task}
                        pending.difference_update(self._service_tasks)
                        threads = base._async_work.pending(exclude_service=base)
                    else:
                        # A view cannot drain or cancel another occurrence's
                        # callbacks on their common actor loop.
                        pending = set(self._work_tasks)
                        for owner in self._callback_work:
                            pending.update(owner.tasks)
                        pending = {task for task in pending if not task.done()}
                        threads = any(base._async_work.pending_for(owner) for owner in self._callback_work)
                    if not pending and not threads:
                        self._callback_work.clear()
                        return
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise DataflowError('DEADLINE_EXCEEDED', 'Previous operator work still has live tasks')
                    if pending:
                        await asyncio.wait(pending, timeout=min(.01, remaining))
                    else:
                        await asyncio.sleep(min(.01, remaining))
            await drain_tasks()
            if not self._adapter_detached:
                await detach(self.target, deadline=deadline)
                self._adapter_detached = True
            if not self._resources_detached:
                hook = getattr(self.resources, 'detach_work', None)
                if hook is not None:
                    await hook(deadline=deadline)
                self._resources_detached = True
            # Instance service owners can intentionally survive a work rebind.
            # Their provider's detach proves old work IO/authority has retired;
            # generic cleanup must not wait for the whole service lifetime.
            await drain_tasks()

        timeout = self._remaining(deadline)
        self.resolve(drain_and_detach(), closing=True, timeout=timeout)
        self._work_detached = True
        # Private final-close hooks may still need their original cleanup
        # capabilities. Only a reusable owner clears them before a new bind.
        if self.resident:
            self.services = None
        self.native_scope = None
        self.native_call_ordinal = 0

    def rebind_work(self, services, bind, *, deadline):
        if not self.resident or self._work_open or self.services is not None or self._stopping.is_set():
            raise DataflowError('FENCED', 'Previous operator work has not detached')
        if services.work is None:
            raise DataflowError('INVALID_CONTRACT', 'Resident work requires an authenticated work view')

        async def install():
            self.check_lifecycle()
            bound = bind(self.target)
            if inspect.isawaitable(bound):
                await bound
            if self.resources is not None:
                await self.resources.rebind_work(services, deadline=deadline)

        timeout = self._remaining(deadline)
        # Binding hooks can partially install this work before raising. Keep
        # that exact cleanup authority before entering them; the previous
        # work's successful detach cannot discharge the new binding.
        self.services = services
        self.timeout = services.bounds.timeout_ms / 1000
        self._work_detached = False
        self._adapter_detached = False
        self._resources_detached = False
        self.resolve(install(), closing=True, timeout=timeout)
        self._work_open = True

    def _remaining(self, deadline):
        if deadline is None:
            return self.timeout
        remaining = min(self.timeout, deadline - time.monotonic())
        if remaining <= 0:
            raise DataflowError('DEADLINE_EXCEEDED', 'Operator lifecycle exceeded the work deadline')
        return remaining

    def request_stop(self, reason=None):
        """Stop admission; only fixed cooperative reasons drain paid calls."""
        if self._shared is not None:
            return self._shared.base.request_stop(reason)
        from demiflow.execution.contracts.control_errors import cooperative_stop_error
        if not self._stopping.is_set():
            self._stop_reason = reason if cooperative_stop_error(reason) is not None else None
        self._stopping.set()
        if self.loop is not None and self._cancellation_reason() is not None:
            self.loop.call_soon_threadsafe(self._cancel_cooperative_tasks)

    def _cancel_cooperative_tasks(self):
        reason = self._cancellation_reason()
        if reason is None:
            return
        for task in tuple(self._tasks):
            if not task.cancelling():
                task.cancel(reason)

    def _drain(self, *, background=False, deadline=None, include_services=False):
        if self.loop is None:
            return
        async def cancel_pending():
            if self._cancellation_reason() is not None:
                # Only invocation roots receive the cooperative reason. Their
                # admitted effects may be shielded descendants; a broad cancel
                # would interrupt recording an already-paid response.
                self._cancel_cooperative_tasks()
                while True:
                    pending = {task for task in self._tasks if not task.done()}
                    threads = False
                    fixed_deadline = deadline
                    for owner in tuple(self._active_callbacks):
                        live = {task for task in owner.tasks if not task.done()}
                        thread_live = self._async_work.pending_for(owner)
                        if not live and not thread_live:
                            self._active_callbacks.discard(owner)
                            continue
                        pending.update(live)
                        threads = threads or thread_live
                        original = time.monotonic() + owner.deadline - owner.loop.time()
                        fixed_deadline = original if fixed_deadline is None else min(fixed_deadline, original)
                    if not pending and not threads:
                        break
                    if fixed_deadline is not None and time.monotonic() >= fixed_deadline:
                        raise DataflowError('DEADLINE_EXCEEDED',
                            'Admitted callback work has not drained within its original deadline')
                    if pending:
                        await asyncio.wait(pending, timeout=.01)
                    else:
                        await asyncio.sleep(.01)
            tasks = (asyncio.all_tasks() if background else set(self._tasks))
            tasks.discard(asyncio.current_task())
            tasks.discard(self._owner_task)
            if not include_services:
                tasks.difference_update(self._service_tasks)
            for task in tasks:
                # Repeated cancellation would interrupt the very finally block
                # whose completion makes it safe to release actor resources.
                if not task.cancelling():
                    task.cancel(self._cancellation_reason())
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
        timeout = self._remaining(deadline)
        self.resolve(cancel_pending(), closing=True, timeout=timeout)

    def close(self, *, deadline=None):
        if deadline is None:
            deadline = time.monotonic() + self.timeout
        if self._shared is not None:
            if not self._closed:
                # A failed final resource close retains this view's retry path.
                self._shared.release(self._shared_occurrence, deadline=deadline)
                self._closed = True
            return
        if self._closed:
            return
        self.request_stop()
        # A cancelled concurrent Future can be done before its coroutine's
        # finally block. Await that block before touching actor resources.
        self._drain(deadline=deadline)
        first_error = None
        try:
            hook = self._hook('astop')
            if not self._stop_called:
                self._stop_called = True
                completed = False
                try:
                    if hook is not None:
                        timeout = self._remaining(deadline)
                        self.resolve(self._invoke_lifecycle(hook), closing=True, timeout=timeout)
                    completed = True
                except BaseException as exc:
                    first_error = exc
                finally:
                    if self._observe_lifecycle is not None:
                        self._observe_lifecycle('stopped', completed)
            # Generic astart work drains before aclose. Trusted client service
            # tasks stay with their client until it settles and closes them.
            self._drain(background=True, deadline=deadline)
            if self._async_work is not None:
                self._async_work.drain(self._remaining(deadline), exclude_service=self)
            hook = self._hook('aclose', 'close')
            if not self._close_called:
                completed = False
                try:
                    if hook is not None:
                        timeout = self._remaining(deadline)
                        self.resolve(self._invoke_lifecycle(hook), closing=True, timeout=timeout)
                    completed = True
                    self._close_called = True
                except BaseException as exc:
                    first_error = first_error or exc
                finally:
                    if self._observe_lifecycle is not None:
                        self._observe_lifecycle('closed', completed)
        finally:
            # A failed owner close has not proved that its clients or service
            # children are done. Keep the original loop and resources so the
            # same owner can retry; final task cancellation would erase that
            # responsibility and can interrupt an admitted external operation.
            if not self._close_called:
                if first_error is not None:
                    raise first_error
                # Otherwise another drain failure is already propagating.
            if self._close_called and not self._resources_closed:
                # Business aclose may still use its explicit client. Only
                # after callbacks and that hook really exit may the resource
                # owner close connections and its managed service tasks.
                # Failed physical cleanup keeps this loop/owner available for
                # the original close retry instead of inventing a release.
                try:
                    self.resolve(self.resources.aclose(), closing=True,
                                 timeout=self._remaining(deadline))
                except BaseException as error:
                    if first_error is not None:
                        raise first_error from error
                    raise
                self._resources_closed = True
            if self._close_called and self.loop is not None:
                if self._owner_task is not None:
                    async def end_owner():
                        self._owner_release.set()
                        await self._owner_task
                    timeout = self._remaining(deadline)
                    self.resolve(end_owner(), closing=True, timeout=timeout)
                self._drain(background=True, deadline=deadline, include_services=True)
                self._async_work.drain(self._remaining(deadline))
                self.loop.call_soon_threadsafe(self.loop.stop)
                self.thread.join(timeout=self._remaining(deadline))
                if self.thread.is_alive():
                    raise DataflowError("DEADLINE_EXCEEDED", "operator loop did not stop")
                self.loop.close()
                self._async_work.shutdown(wait=True, cancel_futures=True)
                self.loop = None
        self._closed = True
        if first_error is not None:
            raise first_error
