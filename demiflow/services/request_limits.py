"""Run-scoped admission, host pacing and fatal service circuit boundaries."""

import asyncio
import time
from contextlib import asynccontextmanager


from demiflow.execution.contracts.control_errors import (
    ServiceStopped, COOPERATIVE_STOP_REASON, COOPERATIVE_RUN_STOP_REASON,
    COOPERATIVE_FAILURE_STOP_REASON, cooperative_stop_error, is_cooperative_stop_error)


async def drain_on_service_stop(awaitable, *, enabled):
    """Finish an already-admitted journaled exchange on cooperative stream/run stop.

    Ordinary caller cancellation still aborts promptly. The exchange owns its
    deadline and persistence; this helper never admits new work or publishes a
    result after cancellation. Both prompt and embedding actors use this rule.
    """
    task = asyncio.ensure_future(awaitable)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError as cancelled:
        draining = bool(enabled and cancelled.args and isinstance(cancelled.args[0], ServiceStopped))
        if draining:
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError as interrupted:
                    if interrupted.args and isinstance(interrupted.args[0], ServiceStopped):
                        continue
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                    raise
                except Exception:
                    break
        else:
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise cancelled


class _RequestReservation:
    """Hold capacity and the start order until the actual request begins."""
    def __init__(self, gate, started, *, pace_held=True):
        self.gate, self.started = gate, started
        self.used = False
        self.pace_held = pace_held

    def release_pace(self):
        if self.pace_held:
            self.pace_held = False
            self.gate.pace.release()

    async def __aenter__(self):
        if self.used: raise RuntimeError('Request reservation already consumed')
        await self.gate.wait_ready()
        self.used = True
        gate = self.gate
        gate.next_start = time.monotonic() + gate.interval_s
        gate.wait_s += time.monotonic() - self.started
        gate.active += 1; gate.admitted += 1; gate.peak = max(gate.peak, gate.active)
        self.release_pace()
        return self

    async def __aexit__(self, *_):
        self.gate.active -= 1


class RequestGate:
    def __init__(self, concurrency, *, failures=5, interval_s=0):
        if concurrency < 1 or failures < 1 or interval_s < 0: raise ValueError('invalid request gate')
        self.concurrency = concurrency
        self.sem = asyncio.Semaphore(concurrency)
        self.pace = asyncio.Lock()
        self.interval_s, self.failures = interval_s, failures
        self.next_start, self.consecutive, self.stopped = 0., 0, ''
        self.active, self.peak, self.admitted, self.wait_s = 0, 0, 0, 0.

    def begin_action(self):
        """Rebind run-scoped primitives/observations to the new event loop."""
        if self.active: raise RuntimeError('RequestGate is still active in another action')
        self.sem=asyncio.Semaphore(self.concurrency)
        self.pace=asyncio.Lock()
        self.next_start,self.consecutive,self.stopped=0.,0,''
        self.active,self.peak,self.admitted,self.wait_s=0,0,0,0.

    def check(self):
        if self.stopped: raise ServiceStopped(self.stopped)

    def _ready(self, *, deadline=None):
        self.check()
        now = time.monotonic()
        if deadline is not None and now >= deadline:
            raise TimeoutError('Request admission deadline expired')
        return self.active < getattr(self, 'capacity', self.concurrency) and now >= self.next_start

    async def wait_ready(self, *, identity=None, deadline=None):
        """Observe local capacity and pacing without reserving either.

        The real sender separately observes its original shared authority. No
        service slot, rate ticket or local active count is held during this wait.
        """
        while not self._ready(deadline=deadline):
            delay = (.02 if self.active >= getattr(self, 'capacity', self.concurrency)
                     else min(.02, max(.001, self.next_start-time.monotonic())))
            if deadline is not None:
                delay = min(delay, max(0, deadline-time.monotonic()))
            await asyncio.sleep(delay)

    @asynccontextmanager
    async def try_enter(self, *, identity=None, deadline=None):
        """Attempt local admission without awaiting; yield whether it succeeded.

        A sender checks readiness and acquires its original shared permit in the
        same event-loop turn, then enters here immediately before transport.
        """
        if not self._ready(deadline=deadline):
            yield False
            return
        self.active += 1
        self.admitted += 1
        self.peak = max(self.peak, self.active)
        self.next_start = time.monotonic() + self.interval_s
        try:
            yield True
        finally:
            self.active -= 1
            changed = getattr(self, 'changed', None)
            if changed is not None:
                changed.set()

    def result(self, *, success=False, transient=False, fatal='', elapsed_s=None, backpressure=False):
        if fatal: self.stopped = fatal
        elif success: self.consecutive = 0
        elif transient or backpressure:
            self.consecutive += 1
            if self.consecutive >= self.failures: self.stopped = 'service_consecutive_failure_limit'
        self.check()

    @asynccontextmanager
    async def reserve(self):
        """Wait before starting a worker deadline; count only actual admission.

        The consumer enters the returned permit immediately before HTTP. A
        cancelled reservation releases both locks without spending an attempt.
        Closing this context releases capacity, even if no HTTP was needed.
        """
        started = time.monotonic()
        self.check()
        async with self.sem:
            self.check()
            # With pacing disabled, independent preparations must not serialize
            # behind a start-order lock. Capacity still bounds both preparation
            # and the actual request. Paced gates retain ordered starts.
            paced = self.interval_s > 0
            if paced:
                await self.pace.acquire()
            permit = _RequestReservation(self, started, pace_held=paced)
            try:
                if self.interval_s:
                    await asyncio.sleep(max(0, self.next_start-time.monotonic()))
                self.check()
                yield permit
            finally:
                permit.release_pace()

    @asynccontextmanager
    async def enter(self):
        started = time.monotonic()
        while True:
            await self.wait_ready()
            async with self.try_enter() as admitted:
                if admitted:
                    self.wait_s += time.monotonic()-started
                    yield
                    return
