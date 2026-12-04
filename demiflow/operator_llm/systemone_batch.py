"""Bounded transport coalescing. Each caller retains its ordinary row journal."""
import asyncio
from collections import deque
from dataclasses import dataclass
import json
import math


def encode_payload(value, limit):
    # Walk before encoding so a single giant string/container cannot cause an
    # unbounded JSONEncoder allocation. These limits concern encoded payloads,
    # not a claim that third-party model RSS is bounded by this value.
    remaining=limit
    def inspect(item, depth=0):
        nonlocal remaining
        if depth>32: raise ValueError('Batch request nesting exceeds 32')
        remaining-=1
        if isinstance(item,str): remaining-=len(item)
        elif isinstance(item,dict):
            for key,child in item.items(): inspect(key,depth+1); inspect(child,depth+1)
        elif isinstance(item,(list,tuple)):
            for child in item: inspect(child,depth+1)
        if remaining<0: raise ValueError('Batch request exceeds byte budget')
    inspect(value)
    output=bytearray()
    for chunk in json.JSONEncoder(ensure_ascii=False,allow_nan=False,separators=(',',':')).iterencode(value):
        raw=chunk.encode()
        if len(output)+len(raw)>limit: raise ValueError('Batch request exceeds byte budget')
        output.extend(raw)
    return bytes(output)


def batch_options(value):
    if value is None: return None
    fields = {'max_size','wait_ms','max_queue_rows','max_queue_bytes','max_batch_bytes','parallel'}
    if not isinstance(value,dict) or set(value)-fields:
        raise ValueError('systemone_batch requires a bounded batching policy')
    result = {'max_size':8,'wait_ms':5,'max_queue_rows':64,'max_queue_bytes':16*1024**2,
              'max_batch_bytes':4*1024**2,'parallel':1,**value}
    for key, maximum in [('max_size',64),('max_queue_rows',4096),('max_queue_bytes',64*1024**2),
                         ('max_batch_bytes',16*1024**2),('parallel',64)]:
        if type(result[key]) is not int or not 1<=result[key]<=maximum:
            raise ValueError('Invalid systemone_batch.'+key)
    if (type(result['wait_ms']) not in (int,float) or not math.isfinite(result['wait_ms'])
            or not 0<=result['wait_ms']<=1000):
        raise ValueError('systemone_batch.wait_ms must be 0..1000')
    if result['max_batch_bytes']>result['max_queue_bytes']:
        raise ValueError('Batch bytes must not exceed queue bytes')
    return result


@dataclass(frozen=True)
class BatchCallContext:
    """One row's original authorization and settlement, never a new ledger.

    work_key and policy/bindings identify compatible transport members. scope
    and settle remain per row; deadline is the original monotonic call bound.
    """
    scope: object
    work_key: tuple
    policy_ref: str | None
    bindings: object
    deadline: float
    check_active: object
    settle: object

    def compatible(self, other):
        return (other is not None and self.work_key == other.work_key
                and self.policy_ref == other.policy_ref and self.bindings is other.bindings)


@dataclass
class _Item:
    payload: bytes
    result: asyncio.Future
    arrived: float
    context: BatchCallContext | None = None
    phase: str = 'queued'
    sent: bool = False
    waiter_cancelled: bool = False
    error: BaseException | None = None


class _EmptyDispatch(Exception):
    pass


def _copy_error(error):
    clone = type(error).__new__(type(error), *error.args)
    clone.args = error.args
    clone.__dict__.update(error.__dict__)
    return clone


class BatchDispatch:
    """Select original members immediately before POST; freeze on real start."""
    def __init__(self, items, owner):
        self.items, self.owner = items, owner
        self.selected = self.sent = ()

    @property
    def deadline(self):
        values = [item.context.deadline for item in self.items if item.context is not None
                  and not item.waiter_cancelled and item.error is None]
        return min(values) if values else None

    def prepare(self):
        now = asyncio.get_running_loop().time()
        selected = []
        for item in self.items:
            if item.error is not None:
                continue
            if item.waiter_cancelled or item.result.cancelled():
                item.error = asyncio.CancelledError()
            elif self.owner.closed:
                item.error = RuntimeError('Batch transport closed before send')
            elif item.context is not None:
                try:
                    if now >= item.context.deadline:
                        raise TimeoutError('Batch member deadline expired before HTTP send')
                    item.context.check_active()
                except BaseException as error:
                    item.error = error
            if item.error is None:
                selected.append(item)
        self.selected = tuple(selected)
        if not self.selected:
            raise _EmptyDispatch()
        return [item.payload for item in self.selected]

    def started(self):
        self.sent = self.selected
        for item in self.sent:
            item.sent, item.phase = True, 'started'


class BatchTransport:
    """Bounded transport queue with each row's existing journal settlement.

    No retries, budgets or independent authority live here. The original client
    supplies settle; complete responses survive waiter cancellation. Queue,
    selected payloads and in-flight batches retain the existing hard bounds.
    """
    def __init__(self, options, send, *, create_task=None, controlled_send=False, managed=False):
        if managed and create_task is None:
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('INVALID_CONTRACT', 'Managed batch sender requires its original service task owner')
        self.options, self.send = batch_options(options), send
        self.controlled_send = controlled_send
        self._create_task = create_task or asyncio.create_task
        self.queue = deque()
        self.bytes = 0
        self.condition = asyncio.Condition()
        self.workers = []
        self.closed = False
        self._close_waiter = None

    async def submit(self, payload, *, context=None):
        if not isinstance(payload, bytes):
            raise TypeError('Batch input must be encoded bytes')
        if self.controlled_send and type(context) is not BatchCallContext:
            raise TypeError('Controlled batch requires its original row context')
        if len(payload)+1025 > self.options['max_batch_bytes']:
            raise ValueError('Single request exceeds systemone_batch.max_batch_bytes')
        loop = asyncio.get_running_loop()
        item = _Item(payload, loop.create_future(), loop.time(), context)
        try:
            async with asyncio.timeout_at(context.deadline if context is not None else None):
                await self._admit(item)
        except BaseException as error:
            if context is not None:
                return await context.settle(None, error, False)
            raise
        try:
            return await asyncio.shield(item.result)
        except asyncio.CancelledError as error:
            async with self.condition:
                item.waiter_cancelled = True
                if not item.sent:
                    error.batch_cancelled_before_dispatch = True
                if context is None:
                    try:
                        self.queue.remove(item)
                        self.bytes -= len(payload)
                    except ValueError:
                        pass
                    item.result.cancel()
                self.condition.notify_all()
            if context is not None:
                # The row keeps its original execution owner until its own
                # response/failure is settled. Never cancel the shared sender.
                while not item.result.done():
                    try:
                        await asyncio.shield(item.result)
                    except asyncio.CancelledError:
                        continue
                    except BaseException:
                        break
                if not item.result.cancelled():
                    item.result.exception()
            raise error

    async def _admit(self, item):
        async with self.condition:
            await self.condition.wait_for(lambda: self.closed or (
                len(self.queue) < self.options['max_queue_rows']
                and self.bytes+len(item.payload) <= self.options['max_queue_bytes']))
            if self.closed:
                raise RuntimeError('Batch transport is closed')
            item.arrived = asyncio.get_running_loop().time()
            self.queue.append(item)
            self.bytes += len(item.payload)
            if not self.workers:
                self.workers = [self._create_task(self._worker()) for _ in range(self.options['parallel'])]
            self.condition.notify_all()

    async def _take(self):
        async with self.condition:
            await self.condition.wait_for(lambda: self.closed or self.queue)
            if not self.queue:
                return None
            deadline = self.queue[0].arrived+self.options['wait_ms']/1000
            while not self.closed and len(self.queue) < self.options['max_size']:
                if sum(len(x.payload) for x in self.queue)+1024 >= self.options['max_batch_bytes']:
                    break
                remaining = deadline-asyncio.get_running_loop().time()
                if remaining <= 0:
                    break
                try:
                    await asyncio.wait_for(self.condition.wait(), remaining)
                except TimeoutError:
                    break
                if not self.queue:
                    return []
            batch, size = [], 1024
            while self.queue and len(batch) < self.options['max_size']:
                candidate = self.queue[0]
                if batch and batch[0].context is not None and not batch[0].context.compatible(candidate.context):
                    break
                if size+len(candidate.payload)+1 > self.options['max_batch_bytes']:
                    break
                item = self.queue.popleft()
                self.bytes -= len(item.payload)
                item.phase = 'selected'
                batch.append(item)
                size += len(item.payload)+1
            self.condition.notify_all()
            return batch

    async def _settle(self, item, result, error):
        if item.phase == 'settled':
            raise RuntimeError('Batch member was already settled')
        try:
            if item.context is not None:
                result = await item.context.settle(result, error, item.sent)
            elif error is not None:
                raise error
        except BaseException as failure:
            if not item.result.done():
                if isinstance(failure, asyncio.CancelledError):
                    item.result.cancel()
                else:
                    item.result.set_exception(failure)
        else:
            if not item.result.done():
                item.result.set_result(result)
        finally:
            item.phase = 'settled'
            item.context = None
            item.payload = b''
            item.error = None

    async def _worker(self):
        while True:
            batch = await self._take()
            if batch is None:
                return
            if not batch:
                continue
            dispatch = BatchDispatch(batch, self)
            results, failure = [], None
            try:
                if self.controlled_send:
                    results = await self.send(dispatch)
                else:
                    payloads = dispatch.prepare()
                    dispatch.started()
                    results = await self.send(payloads)
                if len(results) != len(dispatch.sent):
                    raise ValueError('Batch response count differs')
            except _EmptyDispatch:
                pass
            except BaseException as error:
                failure = error
            positions = {id(item): index for index, item in enumerate(dispatch.sent)}
            for item in batch:
                error = item.error or (_copy_error(failure) if failure is not None else None)
                result = results[positions[id(item)]] if error is None and id(item) in positions else None
                if result is None and error is None:
                    error = RuntimeError('Batch member was not sent')
                await self._settle(item, result, error)
            if isinstance(failure, asyncio.CancelledError):
                raise failure

    async def aclose(self):
        async with self.condition:
            self.closed = True
            self.condition.notify_all()
            if self._close_waiter is None:
                self._close_waiter = asyncio.gather(*self.workers, return_exceptions=True)
        # Closed selection rejects new POSTs. Started responses and every
        # member's original settlement finish before HTTP/journal pool closure.
        cancelled = None
        while not self._close_waiter.done():
            try:
                await asyncio.shield(self._close_waiter)
            except asyncio.CancelledError as error:
                cancelled = cancelled or error
        results = self._close_waiter.result()
        if cancelled is not None:
            raise cancelled
        for result in results:
            if isinstance(result, BaseException):
                raise result
