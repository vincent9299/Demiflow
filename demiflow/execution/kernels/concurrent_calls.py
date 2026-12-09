"""Bounded invocation slots inside one kernel; no journal or scheduling authority."""
from collections import deque
from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor, wait
from contextvars import ContextVar
from contextlib import contextmanager
import queue
import threading
from contextvars import copy_context
import time

from ..contracts.dataflow_errors import DataflowError
from ..worker.checkpoint_window import GROWTH_RESERVATION, growth_scope

INVOCATION_SCOPE = ContextVar('dataflow_invocation_scope', default=None)
INVOCATION_ORDINAL = ContextVar('dataflow_invocation_ordinal', default=None)
_CALL_COMPLETION = ContextVar('dataflow_call_completion', default=None)
_END = object()


def _discard_error_frames(error):
    """Discarded failures must not retain exited callbacks' borrowed inputs.

    The ordinary failure path still owns its original exception. This path is
    used only when stop discards that failure or after actual futures exit;
    clear_frames skips executing child frames and changes no release fact.
    """
    import traceback
    pending, seen = [error], set()
    while pending:
        value = pending.pop()
        if id(value) in seen:
            continue
        seen.add(id(value))
        traceback.clear_frames(value.__traceback__)
        pending.extend(item for item in (value.__cause__, value.__context__) if item is not None)
        if isinstance(value, BaseExceptionGroup):
            pending.extend(value.exceptions)


class _InvocationCompletion:
    """One live permit, separate from the stable paid invocation identity.

    Async tasks and real executor futures retain this owner independently of
    their waiters. Completing the outer waiter never retires their permits.
    """
    def __init__(self, slots, permit, *, on_finished=None):
        self._slots, self._permit = slots, permit
        self._lock = threading.Lock()
        self._holds = 0
        self._finished = self._retired = False
        self._retiring = self._permit_returned = False
        self._iterator = None
        self._on_finished = on_finished

    def hold(self):
        with self._lock:
            if self._retired or self._retiring or self._permit_returned:
                raise DataflowError('FENCED', 'Callback has already returned its execution permit')
            self._holds += 1
        returned = False

        def release(*_):
            nonlocal returned
            with self._lock:
                if returned:
                    return
                returned = True
                self._holds -= 1
            self._retire()
        return release

    def finish(self):
        with self._lock:
            self._finished = True
        self._retire()

    def _retire(self):
        with self._lock:
            if self._retired or self._retiring or not self._finished or self._holds:
                return
            self._retiring = True
        try:
            if not self._permit_returned:
                self._slots.finish(self._permit)
                with self._lock:
                    self._permit_returned = True
            if self._on_finished is not None:
                self._on_finished()
                with self._lock:
                    self._on_finished = None
            with self._lock:
                # Only actual success retires each original root. The job
                # retains this owner if a permit or notification must retry.
                iterator, self._iterator = self._iterator, None
                if iterator is not None:
                    iterator._completion = None
                    iterator._value = None
                self._slots = self._permit = None
                self._retired = True
        finally:
            with self._lock:
                self._retiring = False

    def returned(self, value):
        if isinstance(value, Iterator):
            self._iterator = _InvocationIterator(value, self)
            return self._iterator
        self.finish()
        return value

    def close(self):
        if self._iterator is not None:
            self._iterator.close()
        else:
            self.finish()


class _InvocationIterator:
    """Keep a callback's permit across yields until actual exhaustion/close."""
    def __init__(self, value, completion):
        self._value, self._completion = value, completion
        self._closed = False

    def __iter__(self):
        return self

    def __next__(self):
        if self._closed:
            raise StopIteration
        try:
            return next(self._value)
        except BaseException as primary:
            try:
                self.close()
            except BaseException as cleanup:
                if isinstance(primary, StopIteration):
                    raise
                primary.add_note('Original callback iterator cleanup remains pending: ' + repr(cleanup))
            raise

    def close(self):
        if not self._closed:
            close = getattr(self._value, 'close', None)
            if close is not None:
                close()
            self._closed = True
            self._value = None
        if self._completion is not None:
            self._completion.finish()


def invoke_callback(instance, value):
    """Report actual callback return before result conversion or backpressure."""
    completion = _CALL_COMPLETION.get()
    try:
        result = instance(value)
    except BaseException as primary:
        if completion is not None:
            try:
                completion.finish()
            except BaseException as cleanup:
                primary.add_note('Original callback completion remains pending: ' + repr(cleanup))
        raise
    return completion.returned(result) if completion is not None else result


class _CallHoldings:
    """One incremental parent/layout index for all actual invocation roots.

    Inputs survive callback/descendant exit. Producer, queued and delivered
    outputs have distinct root identities, while their native parents are
    counted once. This projects ownership; it creates no memory grant.
    Caller serializes mutations with the original invocation lock.
    """
    def __init__(self, bounds, limit, native_workspace=None):
        from .operator import _SpoolHolding
        self.bounds, self.limit = bounds, limit
        self.index = _SpoolHolding(bounds, native_workspace)
        self.roots = {}

    @property
    def size(self):
        return self.index.size + 256 * len(self.roots) if self.roots else 0

    @property
    def physical_size(self):
        return self.index.physical_size + 256 * len(self.roots) if self.roots else 0

    def replace(self, key, records, *, actual_output=False):
        records = tuple(records)
        old = self.roots.get(key, ())
        if len(old) == len(records) and all(a is b for a, b in zip(old, records)):
            return
        changed = []
        old_blocks = dict(self.index.blocks)
        try:
            for remove, values in ((True, old), (False, records)):
                for record in values:
                    _, update = self.index.prepare(record, remove=remove)
                    self.index.commit(update, account=False)
                    changed.append((record, remove))
            count = len(self.roots) - bool(old) + bool(records)
            size = self.index.size + 256 * count if count else 0
            # A producer can already have violated its bound. Retiring an
            # actual root must still be allowed while other roots exceed it.
            if records and size > self.limit and not actual_output:
                raise DataflowError('BUDGET_EXCEEDED', 'Invocation native holdings exceed original physical window')
            # Keep the old input/output pins through admission of the new
            # roots. A replacement may not fund itself with a live old body.
            physical_exceeded = (self.index.account_blocks(old_blocks | self.index.blocks, actual=actual_output)
                                 if records else False)
        except BaseException:
            for record, remove in reversed(changed):
                _, update = self.index.prepare(record, remove=not remove)
                self.index.commit(update, account=False)
            raise
        if records:
            self.roots[key] = records
        else:
            self.roots.pop(key, None)
        # Admission already published every surviving native block. Publish
        # again only when actual root replacement retired an old block; an
        # identical snapshot would only repeat validation and wakeups.
        retired = not records or any(key not in self.index.blocks for key in old_blocks)
        del old, old_blocks
        if retired:
            self.index.account_blocks(actual=actual_output)
        # A returned output already exists. Keep its actual owner even when a
        # producer violated its declared bound; close, not the error, retires it.
        if (size > self.limit or physical_exceeded) and actual_output:
            raise DataflowError('BUDGET_EXCEEDED', 'Actual invocation output exceeds original physical window')

    def retire(self, slot):
        for key in tuple(self.roots):
            if key[1] == slot:
                self.replace(key, ())


class ConcurrentCalls:
    """At most N inputs, N single-record outputs, and N active calls.

    Completed results drain without waiting for slower calls. Slow consumers backpressure the producing
    invocation itself; a generator result is never collected into a list.

    With a byte window, a call is admitted only while the window holds its charge: the input's actual
    encoded bytes plus ``output_reserve`` for the one output it may hold. A call that does not fit
    waits for earlier calls to finish; the window always holds one call on its own.
    """
    def __init__(self, count, *, check_stop, byte_limit=None, output_reserve=0,
                 execution_slots=None, occurrence_id=None, ordered=False, snapshot_pending=False,
                 bounds=None, resident_limit=None, native_workspace=None):
        if (type(count) is not int or not 0 < count < 2**63
                or type(ordered) is not bool or type(snapshot_pending) is not bool
                or byte_limit is not None and (type(byte_limit) is not int or not 0 < byte_limit < 2**63)
                or type(output_reserve) is not int or not 0 <= output_reserve < 2**63):
            raise DataflowError('INVALID_CONTRACT', 'Invalid bounded invocation configuration')
        self.count = count
        self.snapshot_pending = snapshot_pending
        self.check_stop = check_stop
        self.byte_limit = byte_limit
        self.output_reserve = output_reserve
        self.bytes_in_flight = 0
        self._charges = {}
        self._growth_jobs = {}
        self.execution_slots = execution_slots
        self.occurrence_id = occurrence_id
        self.ordered = ordered
        self._call_states = {}
        self._call_lock = threading.RLock()
        self._output_condition = threading.Condition(self._call_lock)
        self._output_pending = {}
        if (bounds is None) != (resident_limit is None) or resident_limit is not None and (
                type(resident_limit) is not int or not 0 < resident_limit <= bounds.max_resident_bytes):
            raise DataflowError('INVALID_CONTRACT', 'Invocation holdings require their original physical bound')
        self._holdings = None if bounds is None else _CallHoldings(bounds, resident_limit, native_workspace)
        self._bounds = bounds
        self._tracked_inputs = False
        self._business_active = set()
        self._output_waits = 0
        self._output_stopped = False
        self._stop_errors = {}
        self._restoring = False
        self._deferred_restore = None
        self._input_closed = False
        self.slots = deque(range(count))
        self.jobs = deque()
        self.stop = threading.Event()
        self.pool = ThreadPoolExecutor(max_workers=count, thread_name_prefix='demiflow-kernel-call')

    @property
    def retained_bytes(self):
        with self._call_lock:
            return ((0 if self._holdings is None else self._holdings.physical_size)
                    + 256 * len(self.pending_input_tokens()))

    def pending_input_tokens(self):
        """Return exact original inputs still owned by live or deferred calls.

        END delivery retires membership; callback return or output delivery
        alone cannot prove that the input is no longer pending.
        """
        if not self._tracked_inputs:
            return ()
        tokens = [token for _, _, _, metadata in self.jobs
                  for token in metadata.get('input_tokens', ())]
        if self._deferred_restore is not None:
            tokens.extend(token for item in self._deferred_restore[0]
                          for token in item.get('input_tokens', ()))
        return tuple(tokens)

    def _input_tokens(self, value, input):
        if value is None:
            return None
        from ..contracts.operator_checkpoint import decode_operator_input_tokens
        if self._bounds is None:
            raise DataflowError('INVALID_CONTRACT', 'Input positions require original bounded invocation services')
        count = len(input) if type(input) is tuple else 1
        tokens = decode_operator_input_tokens(value, bounds=self._bounds, count=count)
        decode_operator_input_tokens((*self.pending_input_tokens(), *tokens), bounds=self._bounds)
        self._tracked_inputs = True
        return tokens

    def _hold_input(self, slot, value):
        if self._holdings is not None:
            with self._call_lock:
                self._holdings.replace(('input', slot), value if type(value) is tuple else (value,))

    def _hold_output(self, slot, value):
        if self._holdings is not None and isinstance(value, tuple) and value[0] == 'row':
            with self._call_lock:
                self._holdings.replace(('producer', slot), (value[1],), actual_output=True)
                self._holdings.replace(('output', slot, id(value)), (value[1],), actual_output=True)

    def _release_output(self, slot, value):
        if isinstance(value, tuple) and value[0] == 'row':
            with self._output_condition:
                if self._holdings is not None:
                    self._holdings.replace(('output', slot, id(value)), ())
                if self._output_pending.get(slot) == id(value):
                    self._output_pending.pop(slot)
                    self._output_condition.notify_all()
                    # Publish the actual queue release here. Waiting calls no
                    # longer need an empty graph poll to reopen this demand.
                    self._report_demand()

    def _send_output(self, slot, output, value):
        self._hold_output(slot, value)
        row = isinstance(value, tuple) and value[0] == 'row'
        if row:
            with self._output_condition:
                self._output_pending[slot] = id(value)
        while not self.stop.is_set():
            try:
                output.put(value, timeout=.05)
                if row:
                    with self._output_condition:
                        while self._output_pending.get(slot) == id(value) and not self.stop.is_set():
                            self._output_condition.wait(.05)
                return
            except queue.Full:
                pass
        self._release_output(slot, value)
        if isinstance(value, tuple) and value[0] == 'error':
            self._retain_stop_error(slot, value[1])

    @property
    def pending(self):
        return bool(self.jobs or self._growth_jobs) or self._deferred_restore is not None

    def poll_ready(self):
        """Observe existing output or a changed permit generation, without admission.

        A running callback with an empty queue needs no graph continuation.
        Ordered output still waits for its first input; later controlled
        callbacks may need their original ordered admission attempt.
        Deferred restores are activated separately by the owning runner.
        """
        with self._call_lock:
            for _, output, _, _ in self.jobs:
                if not output.empty():
                    return True
                if self.ordered:
                    break
            if self.execution_slots is not None and not self.stop.is_set():
                for slot, _, _, _ in self.jobs:
                    state = self._call_states[slot]
                    if state['started']:
                        continue
                    if not state['scheduled'] and state['generation'] != self.execution_slots.generation:
                        return True
                    if self.ordered:
                        break
        return False

    @property
    def business_active(self):
        """Actual callback execution, excluding permission/output queue waiting."""
        with self._call_lock:
            return bool(self._business_active)

    @contextmanager
    def _business_step(self, slot):
        with self._call_lock:
            self._business_active.add(slot)
        try:
            yield
        finally:
            with self._call_lock:
                self._business_active.discard(slot)

    def _business_iterator(self, slot, compute, *, metadata):
        """Keep only executing factory/next/close in the finite slot observation."""
        with self._business_step(slot):
            iterator = iter(compute(slot))
            metadata['iterator'] = iterator
        primary = None
        try:
            while True:
                with self._business_step(slot):
                    try:
                        result = next(iterator)
                    except StopIteration:
                        return
                yield result
        except BaseException as exc:
            primary = exc
            raise
        finally:
            try:
                with self._business_step(slot):
                    close = getattr(iterator, 'close', None)
                    if close is not None:
                        try:
                            close()
                        except BaseException as exc:
                            if primary is None or isinstance(primary, GeneratorExit):
                                raise
                            primary.add_note('Business iterator close also failed: ' + str(exc))
                        else:
                            metadata.pop('iterator', None)
                    else:
                        metadata.pop('iterator', None)
            finally:
                # Normal close injects GeneratorExit. Keeping that exception
                # here would cycle through this frame and its compute closure,
                # retaining a finished call's original borrowed input until GC.
                primary = None

    def _close_job_iterator(self, slot, metadata):
        iterator = metadata.get('iterator')
        if iterator is not None:
            with self._business_step(slot):
                close = getattr(iterator, 'close', None)
                if close is not None:
                    close()
                metadata.pop('iterator', None)

    def _charge(self, input):
        from ..contracts.dataflow import Record
        if isinstance(input, Record):
            records = (input,)
        elif type(input) is tuple and input and all(isinstance(row, Record) for row in input):
            records = input
        else:
            raise DataflowError('INVALID_CONTRACT', 'Invocation input must be a Record or nonempty Record tuple')
        if any(type(row.encoded_bytes) is not int or not 0 <= row.encoded_bytes < 2**63 for row in records):
            raise DataflowError('INVALID_CONTRACT', 'Invocation input has invalid encoded bytes')
        size = sum(row.encoded_bytes for row in records)
        if size + self.output_reserve >= 2**63:
            raise DataflowError('BUDGET_EXCEEDED', 'Invocation input exceeds the bounded byte range')
        return size + self.output_reserve if self.byte_limit is not None else 0

    def submit(self, compute, *, scope, input=None, input_tokens=None):
        if self._input_closed or self.stop.is_set():
            raise DataflowError('INVALID_CONTRACT', 'Invocation input is closed')
        charge = self._charge(input)
        input_tokens = self._input_tokens(input_tokens, input)
        if self.byte_limit is not None and charge > self.byte_limit:
            raise DataflowError('BUDGET_EXCEEDED', 'call input exceeds the sealed worker call window')
        while True:
            short = self.byte_limit is not None and self.bytes_in_flight + charge > self.byte_limit
            if self.slots and not short:
                break
            yield from self.poll(wait_for=True, max_records=1)
        slot = self.slots[0]
        scope_value = scope(slot)
        self.slots.popleft()
        try:
            self._launch(slot, compute, input=input, scope=scope_value, emitted=0, input_tokens=input_tokens)
        except BaseException as primary:
            if not any(job[0] == slot for job in self.jobs):
                if self._holdings is not None:
                    with self._call_lock:
                        self._holdings.retire(slot)
                self.slots.appendleft(slot)
                growth = self._growth_jobs.pop(slot, None)
                if growth is not None:
                    try:
                        growth[1]()
                    except BaseException as cleanup:
                        # Keep the actual failed release for the same close
                        # path; do not lose it while propagating launch failure.
                        self._growth_jobs[slot] = growth
                        self._input_closed = True
                        primary.add_note('Original launch growth cleanup remains pending: ' + repr(cleanup))
            raise
        yield from self.poll(max_records=1)

    def _launch(self, slot, compute, *, input, scope, emitted, ordinal=None, input_tokens=None):
        if type(scope) is tuple:
            scope, ordinal = scope
        self._hold_input(slot, input)
        deferred_tokens = (0 if self._deferred_restore is None else
            sum(len(item.get('input_tokens', ())) for item in self._deferred_restore[0] if item['slot'] == slot))
        if (input_tokens is not None and self._holdings is not None
                and self.retained_bytes + 256 * (len(input_tokens) - deferred_tokens) > self._holdings.limit):
            raise DataflowError('BUDGET_EXCEEDED', 'Input positions exceed original invocation workspace')
        growth = GROWTH_RESERVATION.get()
        if growth is not None:
            self._growth_jobs[slot] = (growth, growth.hold(snapshot_safe=self.snapshot_pending))
        if self.execution_slots is not None:
            self._queue_controlled(slot, compute, input=input, scope=scope, emitted=emitted,
                                   ordinal=ordinal, input_tokens=input_tokens)
            return
        output = queue.Queue(maxsize=1)
        metadata = {'input': input, 'scope': scope, 'emitted': emitted,
                    **({} if ordinal is None else {'ordinal': ordinal}),
                    **({} if input_tokens is None else {'input_tokens': input_tokens})}
        future = Future()
        def send(value):
            self._send_output(slot, output, value)
        def run():
            if not future.set_running_or_notify_cancel():
                return
            token = INVOCATION_SCOPE.set(scope)
            ordinal_token = INVOCATION_ORDINAL.set(ordinal)
            growth_token = GROWTH_RESERVATION.set(growth)
            iterator = None
            try:
                iterator = self._business_iterator(slot, compute, metadata=metadata)
                for index, record in enumerate(iterator):
                    if self.stop.is_set():
                        break
                    self.check_stop()
                    if index >= emitted:
                        send(('row', record))
            except BaseException as exc:
                send(('error', exc))
            finally:
                try:
                    close = getattr(iterator, 'close', None)
                    if close is not None:
                        close()
                except BaseException as exc:
                    send(('error', exc))
                finally:
                    INVOCATION_SCOPE.reset(token)
                    INVOCATION_ORDINAL.reset(ordinal_token)
                    GROWTH_RESERVATION.reset(growth_token)
                    send(_END)
                    future.set_result(None)
        # Register the original owner before ThreadPoolExecutor may enqueue a
        # callback and then fail while creating its physical thread.
        self.jobs.append((slot, output, future, metadata))
        if self.byte_limit is not None:
            self._charges[slot] = self._charge(input)
            self.bytes_in_flight += self._charges[slot]
        try:
            self.pool.submit(copy_context().run, run)
        except BaseException:
            future.cancel()  # A real running callback refuses cancellation.
            raise
        from ...resources.capacity import track_owned_thread
        for thread in tuple(self.pool._threads):
            track_owned_thread(thread)

    def _queue_controlled(self, slot, compute, *, input, scope, emitted, ordinal, input_tokens):
        output, future = queue.Queue(maxsize=1), Future()
        metadata = {'input': input, 'scope': scope, 'emitted': emitted,
                    **({} if ordinal is None else {'ordinal': ordinal}),
                    **({} if input_tokens is None else {'input_tokens': input_tokens})}
        with self._call_lock:
            self._call_states[slot] = dict(compute=compute, started=False, scheduled=False,
                                           generation=None, callback_finished=False)
            self.jobs.append((slot, output, future, metadata))
            if self.byte_limit is not None:
                self._charges[slot] = self._charge(input)
                self.bytes_in_flight += self._charges[slot]
        if not self._restoring:
            # This original input now belongs to the call queue. Publish its
            # readiness before a real callback can take a previously idle slot.
            self._report_demand()
            self._activate_controlled()

    def _activate_controlled(self):
        if self.execution_slots is None or self.stop.is_set():
            return
        with self._call_lock:
            generation = self.execution_slots.generation
            for job in self.jobs:
                state = self._call_states[job[0]]
                if state['started']:
                    continue
                if not state['scheduled'] and state['generation'] != generation:
                    state['scheduled'] = True
                    try:
                        self.pool.submit(copy_context().run, self._run_controlled, job)
                    except BaseException:
                        # The same short lock excludes entry into compute.
                        # An enqueued dispatcher will see this cancellation.
                        state['scheduled'] = False
                        job[2].cancel()
                        raise
                    from ...resources.capacity import track_owned_thread
                    for thread in tuple(self.pool._threads):
                        track_owned_thread(thread)
                if self.ordered:
                    # First admission, not just delivery, follows input order.
                    break

    def hold_output_wait(self):
        """Keep a real runner output wait visible until its original exit.

        This is a local demand fact, not an execution permit or memory grant.
        Active callbacks and generators keep their actual permits throughout.
        """
        with self._call_lock:
            self._output_waits += 1
            self._report_demand()
        released = False
        def release():
            nonlocal released
            with self._call_lock:
                if released:
                    return
                released = True
                self._output_waits -= 1
                self._report_demand()
        return release

    def _report_demand(self):
        if self.execution_slots is None:
            return
        with self._call_lock:
            states = tuple(self._call_states.values())
            desired = sum(not state['callback_finished'] for state in states)
            blocked = self._output_waits or any(output.full() for _, output, _, _ in self.jobs)
            waiting = any(not state['started'] and state['generation'] is not None for state in states)
            reason = ('output_blocked' if blocked else 'share_wait' if waiting
                      else 'ready' if desired else 'input_wait')
            # Serialize observation and publication with actual completion; an
            # older poll cannot overwrite a newly installed physical wait.
            self.execution_slots.set_demand(self.occurrence_id, reason=reason, desired=min(self.count, desired))

    def _run_controlled(self, job):
        slot, output, future, metadata = job
        with self._call_lock:
            state = self._call_states.get(slot)
            if state is None:
                return  # Queued executor attempt retired before it could start.
            state['scheduled'] = False
            if self.stop.is_set() or future.cancelled():
                future.cancel()
                return
            generation = self.execution_slots.generation
            try:
                permit = self.execution_slots.try_begin(self.occurrence_id)
            except BaseException as exc:
                state['started'] = state['callback_finished'] = True
                output.put(('error', exc))
                future.set_exception(exc)
                return
            if permit is None:
                state['generation'] = generation
                return
            state['started'] = True
            future.set_running_or_notify_cancel()
        reported = growth_returned = False
        def finished():
            nonlocal reported, growth_returned
            with self._call_lock:
                state['callback_finished'] = True
            # The business pump may already be waiting in another kernel.
            # Publish only the latest local fact; the original Worker service
            # owns the coalesced RPC, including reclaim of now-idle grants.
            failures = []
            if not reported:
                try:
                    self._report_demand()
                except BaseException as error:
                    failures.append(error)
                else:
                    reported = True
            if growth_finished is not None and not growth_returned:
                try:
                    growth_finished()
                except BaseException as error:
                    failures.append(error)
                else:
                    growth_returned = True
            if len(failures) == 1:
                raise failures[0]
            if failures:
                raise BaseExceptionGroup('Original invocation completion has pending exits', failures)
        growth = self._growth_jobs.get(slot, (None, None))[0]
        growth_finished = None
        completion = _InvocationCompletion(self.execution_slots, permit, on_finished=finished)
        with self._call_lock:
            state['completion'] = completion
        scope_token = INVOCATION_SCOPE.set(metadata['scope'])
        ordinal_token = INVOCATION_ORDINAL.set(metadata.get('ordinal'))
        growth_token = GROWTH_RESERVATION.set(growth)
        completion_token = _CALL_COMPLETION.set(completion)
        iterator = None
        emitted = metadata['emitted']

        def send(value):
            self._send_output(slot, output, value)

        try:
            if growth is not None:
                growth_finished = growth.hold(snapshot_safe=self.snapshot_pending)
            iterator = self._business_iterator(slot, state['compute'], metadata=metadata)
            for index, record in enumerate(iterator):
                if self.stop.is_set():
                    break
                self.check_stop()
                if index >= emitted:
                    send(('row', record))
        except BaseException as exc:
            send(('error', exc))
        finally:
            try:
                close = getattr(iterator, 'close', None)
                if close is not None:
                    close()
                if 'iterator' not in metadata:
                    completion.close()
            except BaseException as exc:
                send(('error', exc))
            finally:
                _CALL_COMPLETION.reset(completion_token)
                INVOCATION_SCOPE.reset(scope_token)
                INVOCATION_ORDINAL.reset(ordinal_token)
                GROWTH_RESERVATION.reset(growth_token)
                send(_END)
                future.set_result(None)

    def snapshot(self):
        # Only the business thread changes membership/delivery counters. Futures
        # may finish concurrently, but their unconsumed results stay in queues.
        def image(slot, metadata):
            saved = {'slot': slot, 'input': metadata['input'], 'scope': metadata['scope'],
                     'emitted': metadata['emitted']}
            if 'ordinal' in metadata:
                saved['ordinal'] = metadata['ordinal']
            if 'input_tokens' in metadata:
                saved['input_tokens'] = metadata['input_tokens']
            return saved
        saved = [image(slot, metadata) for slot, _, _, metadata in self.jobs]
        if self._deferred_restore is not None:
            saved.extend(image(item['slot'], item) for item in self._deferred_restore[0])
        return saved

    def _validate_restore(self, images, *, slots):
        """Prove slot membership and retained input bounds before adoption."""
        from ..contracts.dataflow import Record
        if (self.pending or self._input_closed or self.stop.is_set()
                or not isinstance(images, list) or not isinstance(slots, list)):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Invalid invocation snapshot')
        occupied, tokens = [], []
        for item in images:
            if type(item) is not dict or set(item) - {'input_tokens'} not in ({'slot', 'input', 'scope', 'emitted'},
                    {'slot', 'input', 'scope', 'emitted', 'ordinal'}):
                raise DataflowError('CORRUPT_ARTIFACT', 'Invalid pending invocation')
            slot, scope, emitted, input = (item[k] for k in ('slot', 'scope', 'emitted', 'input'))
            if (type(slot) is not int or type(emitted) is not int or not 0 <= emitted < 2**63
                    or type(scope) is not str or len(scope) != 64
                    or any(c not in '0123456789abcdef' for c in scope)
                    or not (isinstance(input, Record) or type(input) is tuple
                        and input and all(isinstance(row, Record) for row in input))):
                raise DataflowError('CORRUPT_ARTIFACT', 'Invalid invocation identity or input')
            if 'ordinal' in item and (type(item['ordinal']) is not int or not 0 <= item['ordinal'] < 2**63):
                raise DataflowError('CORRUPT_ARTIFACT', 'Invalid original invocation ordinal')
            if 'input_tokens' in item:
                tokens.extend(self._input_tokens(item['input_tokens'], input))
            occupied.append(slot)
        if tokens:
            from ..contracts.operator_checkpoint import decode_operator_input_tokens
            decode_operator_input_tokens(tokens, bounds=self._bounds)
        if (any(type(slot) is not int for slot in slots)
                or sorted(slots + occupied) != list(range(self.count))):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Invocation slot membership differs')
        try:
            charge = sum(self._charge(item['input']) for item in images)
        except DataflowError as error:
            raise DataflowError('CORRUPT_ARTIFACT', 'Invalid pending invocation byte charge') from error
        if self.byte_limit is not None and charge > self.byte_limit:
            raise DataflowError('BUDGET_EXCEEDED', 'pending call inputs exceed their sealed worker window')
        if self._holdings is not None:
            candidate = _CallHoldings(self._holdings.bounds, self._holdings.limit)
            for item in images:
                value = item['input']
                candidate.replace(('input', item['slot']), value if type(value) is tuple else (value,))
            if candidate.physical_size + 256 * len(tokens) > self._holdings.limit:
                raise DataflowError('BUDGET_EXCEEDED', 'Pending input positions exceed original invocation workspace')
    def restore(self, images, *, slots, compute, defer=False):
        self._validate_restore(images, slots=slots)
        self.slots = deque(slots)
        if defer and images:
            for item in images:
                self._hold_input(item['slot'], item['input'])
            self._deferred_restore = (list(images), compute)
            return
        self._restoring = True
        try:
            for item in images:
                self._launch(item['slot'], lambda slot, input=item['input']: compute(slot, input),
                             input=item['input'], scope=item['scope'], emitted=item['emitted'], ordinal=item.get('ordinal'),
                             input_tokens=item.get('input_tokens'))
        except BaseException as error:
            # Retire only jobs whose real futures have exited. A launched call
            # that cannot stop immediately remains owned for normal cleanup.
            try:
                self.close(timeout=0)
            except BaseException as cleanup:
                error.add_note('Invocation restore cleanup remains pending: ' + str(cleanup))
            raise
        finally:
            self._restoring = False
        self._activate_controlled()

    def activate_restored(self, reserve=None):
        if self._deferred_restore is None:
            return True
        images, compute = self._deferred_restore
        while images:
            item = images[0]
            growth = None if reserve is None else reserve()
            if reserve is not None and growth is None:
                return False
            try:
                with growth_scope(growth):
                    self._launch(item['slot'], lambda slot, input=item['input']: compute(slot, input),
                                 input=item['input'], scope=item['scope'], emitted=item['emitted'], ordinal=item.get('ordinal'),
                                 input_tokens=item.get('input_tokens'))
            finally:
                if growth is not None:
                    growth.release()
            images.pop(0)
        self._deferred_restore = None
        return True

    def poll(self, *, wait_for=False, max_records=1):
        emitted = 0
        self._report_demand()
        while self.jobs and emitted < max_records:
            self.check_stop()
            self._activate_controlled()
            available = False
            jobs = tuple(self.jobs)
            if self.ordered:
                jobs = jobs[:1]
            for job in jobs:
                slot, output, future, metadata = job
                try:
                    value = output.get_nowait()
                except queue.Empty:
                    continue
                available = True
                if value is _END:
                    if not future.done():
                        output.put_nowait(_END)
                        available = False
                        continue
                    try:
                        self._close_job_iterator(slot, metadata)
                    except BaseException:
                        output.put_nowait(_END)
                        raise
                    with self._call_lock:
                        completion = self._call_states.get(slot, {}).get('completion')
                    if completion is not None:
                        try:
                            completion.close()
                        except BaseException:
                            output.put_nowait(_END)
                            raise
                        if not completion._retired:
                            # A real descendant still owns the same input.
                            # Keep the original EOF in its existing one-slot
                            # queue until the completion can actually retire.
                            output.put_nowait(_END)
                            available = False
                            continue
                    growth = self._growth_jobs.get(slot)
                    if growth is not None:
                        try:
                            growth[1]()
                        except BaseException:
                            output.put_nowait(_END)
                            raise
                    with self._call_lock:
                        self.jobs.remove(job)
                        self._call_states.pop(slot, None)
                        if self.byte_limit is not None:
                            self.bytes_in_flight -= self._charges.pop(slot)
                        self.slots.append(slot)
                        self._growth_jobs.pop(slot, None)
                        if self._holdings is not None:
                            self._holdings.retire(slot)
                    self._report_demand()
                    # Refill released capacity before blocking on another call.
                    return
                if value[0] == 'error':
                    raise value[1]
                if self.byte_limit is not None and self.output_reserve:
                    # The window admitted this call for its input and reserved
                    # output; an output beyond that would use unadmitted memory.
                    size, charge = getattr(value[1], 'encoded_bytes', 0), self._charges[slot]
                    if size > charge:
                        raise DataflowError('BUDGET_EXCEEDED',
                            f'a call returned a {size}-byte row; its window reserved {charge} bytes '
                            f'for its input and declared output')
                if metadata['emitted'] == 2**63 - 1:
                    raise DataflowError('BUDGET_EXCEEDED', 'Invocation output frontier exhausted its bounded range')
                emitted += 1
                metadata['emitted'] += 1
                # The job, not whichever input happens to drive poll(), owns
                # all fused downstream output qualification for this result.
                growth = self._growth_jobs.get(slot, (None, None))[0]
                try:
                    with growth_scope(growth):
                        yield value[1]
                finally:
                    self._release_output(slot, value)
                if emitted >= max_records:
                    return
            if not available:
                if not wait_for:
                    return
                time.sleep(.005)

    def finish(self):
        self._input_closed = True
        yield from self.drain()

    def drain(self):
        """Wait at a task-owner barrier without declaring input EOI."""
        if self._deferred_restore is not None:
            # The original runner must reserve restored output growth before
            # activation. EOF cannot bypass that admission or discard inputs.
            raise DataflowError('CAPACITY_PENDING', 'Restored invocations await their original admission', retryable=True)
        while self.pending:
            yield from self.poll(wait_for=True, max_records=1)

    def _retain_stop_error(self, slot, error):
        with self._call_lock:
            if self._output_stopped:
                from ..contracts.control_errors import is_cooperative_stop_error
                if is_cooperative_stop_error(error) and str(error) == 'terminal_satisfied':
                    # Original downstream satisfaction can reject a model
                    # admission already in flight. This input remains pending;
                    # real callback/child exit is still required by _close.
                    _discard_error_frames(error)
                    return
                # Each original job has at most one execution error and one
                # close error. Keep the first actual failure, not dropped EOF.
                previous = self._stop_errors.setdefault(slot, error)
                if previous is not error:
                    previous.add_note('Invocation cleanup also failed: ' + str(error))
                return
        _discard_error_frames(error)

    def stop_output(self):
        """Stop unneeded output; return True only after original calls exit.

        This nonblocking cleanup runs on the existing business pump. An active
        callback or owned child retains its input and permit until real exit;
        a failure is surfaced before the node can claim successful completion.
        """
        self._input_closed = self._output_stopped = True
        try:
            complete = self._close(timeout=0, nonblocking=True)
        except BaseException as cleanup:
            if self._stop_errors:
                primary = next(iter(self._stop_errors.values()))
                if primary is not cleanup:
                    primary.add_note('Original stopped invocation cleanup remains pending: ' + repr(cleanup))
                raise primary
            raise
        if self._stop_errors:
            raise next(iter(self._stop_errors.values()))
        return complete

    def close(self, *, timeout):
        self._close(timeout=timeout, nonblocking=False)
        for error in self._stop_errors.values():
            _discard_error_frames(error)
        self._stop_errors.clear()

    def _close(self, *, timeout, nonblocking):
        deadline = time.monotonic() + max(0, timeout)
        self.stop.set()
        with self._call_lock:
            for _, _, future, _ in self.jobs:
                # Manual completion futures also cover pool submissions that
                # never started. Real running callbacks refuse cancellation.
                future.cancel()
        futures = [future for _, _, future, _ in self.jobs if not future.cancelled()]
        self.pool.shutdown(wait=False, cancel_futures=True)
        _, pending = wait(futures, timeout=timeout) if futures else ((), ())
        if pending:
            if nonblocking:
                return False
            raise DataflowError('DEADLINE_EXCEEDED', 'Kernel invocations did not drain before actor cleanup')
        # A queued failure may have arrived just before stop. It will never be
        # polled now; removing the queue alone leaves exception/frame cycles.
        # No call can still write these queues after the actual future wait.
        for slot, output, future, metadata in self.jobs:
            while True:
                try:
                    value = output.get_nowait()
                except queue.Empty:
                    break
                if isinstance(value, tuple) and value[0] == 'error':
                    self._retain_stop_error(slot, value[1])
            if not future.cancelled() and (error := future.exception()) is not None:
                self._retain_stop_error(slot, error)
        while True:
            with self._call_lock:
                jobs = tuple(self.jobs)
                completions = tuple((slot, self._call_states.get(slot, {}).get('completion'), metadata)
                                    for slot, _, _, metadata in jobs)
            failures = []
            for slot, completion, metadata in completions:
                try:
                    self._close_job_iterator(slot, metadata)
                    if completion is not None:
                        completion.close()
                except BaseException as error:
                    failures.append(error)
            if len(failures) == 1:
                raise failures[0]
            if failures:
                raise BaseExceptionGroup('Original callback completions have not all exited', failures)
            if (all(completion is None or completion._retired for _, completion, _ in completions)
                    and (self.execution_slots is None
                         or self.execution_slots.callbacks_idle(self.occurrence_id))):
                break
            if nonblocking:
                return False
            if time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Original callback descendants have not exited')
            time.sleep(min(.005, max(0, deadline - time.monotonic())))
        with self._call_lock:
            growth = tuple(self._growth_jobs.items())
        failures = []
        for slot, value in growth:
            try:
                value[1]()
            except BaseException as error:
                failures.append(error)
            else:
                with self._call_lock:
                    self._growth_jobs.pop(slot, None)
        if len(failures) == 1:
            raise failures[0]
        if failures:
            raise BaseExceptionGroup('Original invocation growth exits remain pending', failures)
        # No real iterator, descendant, permit or growth exit remains. Only
        # now may the original metadata and its actual input roots retire.
        for _, _, _, metadata in self.jobs:
            metadata.clear()
        with self._call_lock:
            self.jobs.clear()
            self._call_states.clear()
            self._charges.clear()
            self._output_pending.clear()
            self._output_condition.notify_all()
            self._deferred_restore = None
            if self._holdings is not None:
                for key in tuple(self._holdings.roots):
                    self._holdings.replace(key, ())
            if nonblocking:
                # The original slots are free only after every actual owner
                # exited; a final state image retains valid slot membership.
                self.slots = deque(range(self.count))
        self.bytes_in_flight = 0
        return True
