"""Only fully drained explicit callback deadlines may become business misses."""
import asyncio
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.async_instance import AsyncInstance, CallbackDeadlineExceeded


def services(timeout_ms=2000):
    from demiflow.execution.contracts.dataflow import RuntimeServices
    from test_runtime_v3_s import make_assignment, make_bounds
    from test_runtime_v3_k import FakeStore
    bounds = make_bounds(timeout_ms=timeout_ms)
    # Lifecycle component fixture: an actual physical RuntimeServices view has
    # work/assignment_epoch=None, not missing attributes or invented work grants.
    return RuntimeServices(store=FakeStore(), journal=None, bounds=bounds,
        assignment=make_assignment('callback-deadline', bounds),
        clock_ms=lambda: int(time.monotonic() * 1000), check_stop=lambda: None,
        constants={}, programs={}, host_source_domains=(), host_store_domains=('fake',))


@pytest.mark.parametrize('kind', ['row', 'batch'])
@pytest.mark.parametrize('caught', [False, True])
def test_explicit_callback_deadline_drains_child_and_finally(kind, caught):
    seen=[]
    async def child():
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(.01)
            seen.append('child')
    async def call(row):
        asyncio.create_task(child())
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(.01)
            seen.append('call')
    from demiflow import data
    from demiflow.execution.kernels.dataflow import _business_miss
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS
    source=data.from_items([{'id':i} for i in range(3)])
    options=dict(concurrency=1,hard_timeout=.01,label='probe',catch=(TimeoutError,) if caught else ())
    ds=(source.map_batches(call,batch_size=2,**options,batch_format='rows') if kind=='batch'
        else source.map(call,**options))
    spec=compile_kernel_spec(ds._plan.operations[-1],program_ref=None,bounds=PREFLIGHT_BOUNDS)
    instance=AsyncInstance(call,services(),timeout=.01)
    try:
        with pytest.raises(CallbackDeadlineExceeded) as failure:
            instance(None)
        assert sorted(seen)==['call','child']
        # Classification uses the actual drained exception and the compiler's
        # sealed catch policy; it does not depend on optional diagnostics.
        assert _business_miss(failure.value,spec.configuration)==(
            'TimeoutError' if caught else 'hard_timeout')
    finally:
        instance.close()


@pytest.mark.parametrize('returns', [False,True])
def test_callback_cancel_translation_preserves_actual_outcome(returns):
    async def call(row):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if returns:
                return row
            raise TimeoutError('business cancellation translation')
    instance=AsyncInstance(call,services(),timeout=.01)
    try:
        if returns:
            assert instance(7)==7
        else:
            with pytest.raises(TimeoutError,match='business cancellation translation'):
                instance(7)
    finally:
        instance.close()


def test_callback_deadline_drains_only_its_shared_owner_invocation():
    from demiflow.execution.kernels.shared import SharedActor
    class Actor:
        async def __call__(self,row):
            await asyncio.sleep(.12 if row=='long' else 10)
            return row
    owner=Actor(); group=SharedActor({'owner':'a','members':['a','b'],'state_owner':'b'},owner)
    first=group.acquire('a',owner,services(),timeout=.01,await_calls=True,lifecycle=None)
    second=group.acquire('b',owner,services(),timeout=.5,await_calls=True,lifecycle=None)
    try:
        with ThreadPoolExecutor(2) as pool:
            long=pool.submit(second,'long')
            with pytest.raises(CallbackDeadlineExceeded):
                first('short')
            assert long.result(timeout=1)=='long'
    finally:
        first.close(); second.close()


def test_callback_deadline_waits_for_actual_to_thread_completion():
    done=threading.Event()
    def blocking():
        time.sleep(.06)
        done.set()
    async def call(row):
        await asyncio.to_thread(blocking)
    instance=AsyncInstance(call,services(),timeout=.01)
    try:
        with pytest.raises(CallbackDeadlineExceeded):
            instance(None)
        assert done.is_set()
    finally:
        instance.close()


def test_undrained_background_work_is_fatal_general_deadline():
    release=threading.Event(); entered=threading.Event()
    def blocking():
        entered.set(); release.wait(2)
    async def call(row):
        await asyncio.to_thread(blocking)
    instance=AsyncInstance(call,services(60),timeout=.01)
    try:
        with pytest.raises(DataflowError) as failure:
            instance(None)
        assert entered.is_set()
        assert type(failure.value) is DataflowError
        assert failure.value.code=='DEADLINE_EXCEEDED'
    finally:
        release.set()
        instance.close()


def test_hard_timeout_does_not_change_actor_lifecycle_deadline():
    class Actor:
        async def astart(self):
            await asyncio.sleep(.03)
        async def __call__(self,row):
            return row
    instance=AsyncInstance(Actor(),services(),timeout=.005)
    try:
        instance.start()
        assert instance(1)==1
    finally:
        instance.close()


class ObservedDeadline:
    def __init__(self, path):
        self.path=str(path)
    def snapshot_state(self):
        return {}
    def restore_state(self, value):
        pass
    async def __call__(self, rows):
        try:
            await asyncio.Event().wait()
        finally:
            # Fixture-owned evidence records the actual callback input when
            # cancellation drains, independently of optional platform samples.
            with open(self.path+'.rows','a') as stream:
                stream.write(json.dumps(rows)+'\n')
            with open(self.path,'a') as stream:
                stream.write('cancelled\n')


@pytest.mark.parametrize('kind', ['row','batch'])
@pytest.mark.parametrize('caught', [False,True])
def test_native_deadline_preserves_inputs_and_actual_drain_without_diagnostics(tmp_path, kind, caught):
    from demiflow import data
    actor=ObservedDeadline(tmp_path/'cancelled')
    source=data.from_items([{'id':i} for i in range(3)])
    options=dict(concurrency=1,hard_timeout=.01,label='probe',catch=(TimeoutError,) if caught else ())
    ds=(source.map_batches(actor,batch_size=2,**options, batch_format='rows') if kind=='batch'
        else source.map(actor,**options))
    drained=[]
    result=ds.run(on_drain=drained.append)
    stats,=drained
    assert result.completion=='source_exhausted' and result.committed_output_rows==0
    calls=2 if kind=='batch' else 3
    assert (tmp_path/'cancelled').read_text().splitlines()==['cancelled']*calls
    actual_inputs=[json.loads(line) for line in (tmp_path/'cancelled.rows').read_text().splitlines()]
    expected=([[{'id':0},{'id':1}],[{'id':2}]] if kind=='batch'
              else [{'id':0},{'id':1},{'id':2}])
    assert actual_inputs==expected
    # D13 retires the default miss/failed-body writer. Actual cancellation,
    # members, and sealed exception classification are proved independently.
    assert stats.emitted==0 and stats.miss=={} and stats.dead_batches==[]


@pytest.mark.parametrize('reason,settled', [('cooperative:operator_stop_file',True),('cancel',False),('cooperative:other',False),(None,False)])
def test_explicit_deadline_preserves_only_original_cooperative_paid_drain(reason, settled):
    from demiflow.services.request_limits import drain_on_service_stop, COOPERATIVE_STOP_REASON
    if settled:
        reason=COOPERATIVE_STOP_REASON
    entered,finished,cancelled=threading.Event(),threading.Event(),threading.Event()
    async def exchange():
        entered.set()
        try:
            await asyncio.sleep(.08)
            finished.set()
        except asyncio.CancelledError:
            cancelled.set()
            raise
    async def call(row):
        await drain_on_service_stop(exchange(),enabled=True)
    instance=AsyncInstance(call,services(),timeout=.5)
    with ThreadPoolExecutor(1) as pool:
        task=pool.submit(instance,None)
        assert entered.wait(1)
        instance.request_stop(reason)
        with pytest.raises((DataflowError,asyncio.CancelledError)):
            task.result(2)
        instance.close()
    assert finished.is_set()==settled
    assert cancelled.is_set()!=settled
    assert not instance.thread.is_alive()
