"""Concurrent public actions share the original run execution authority."""
from contextvars import copy_context
import threading
import time
import traceback

import pytest

from demiflow import data
from test_execution_control_sdk import execution, observed, assert_lifetimes, wait_until
from _worker_event_fixtures import events


def run_actions(datasets):
    results, failures = {}, {}
    def consume(name,dataset):
        try:
            results[name]=dataset.take_all(max_rows=8,max_bytes=1<<20)
        except BaseException as error:
            failures[name]=error
    threads=[]
    for index,dataset in enumerate(datasets):
        context=copy_context()
        thread=threading.Thread(target=context.run,args=(consume,index,dataset),name=f'public-action-{index}')
        threads.append(thread); thread.start()
    return threads,results,failures


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('shared_node,cap',[(True,1),(True,2),(False,1),(False,2)])
def test_two_public_actions_share_original_node_or_group_limit(tmp_path, shared_node, cap, mode):
    path=str(tmp_path/'callbacks.jsonl'); release=tmp_path/'release'
    def callback(stage):
        def call(row):
            with observed(path,stage):
                deadline=time.monotonic()+12
                while not release.exists():
                    if time.monotonic()>=deadline: raise TimeoutError('test did not release the real callback')
                    time.sleep(.01)
                return row
        return call
    with execution(tmp_path/'run',groups={} if shared_node else {'shared':cap},mode=mode,workers=8) as run:
        first=data.range(1).map(callback('shared' if shared_node else 'A'),concurrency=1,
            node_concurrency=cap if shared_node else 1,concurrency_group=None if shared_node else 'shared')
        second=first if shared_node else data.range(1).map(callback('B'),concurrency=1,node_concurrency=1,concurrency_group='shared')
        threads,results,failures=run_actions((first,second))
        try:
            wait_until(lambda: failures or run._execution_shares is not None and len(run._execution_shares._actions)==2)
            if failures:
                pytest.fail("\n".join("".join(traceback.format_exception(value)) for value in failures.values()))
            wait_until(lambda: len([entry for entry in events(path) if entry['event']=='enter'])==cap)
            if cap == 1:
                wait_until(lambda: failures or bool(run._execution_shares._waiters))
                if failures:
                    pytest.fail('\n'.join(''.join(traceback.format_exception(value)) for value in failures.values()))
            # Both Actions are registered and their real work is admitted. A
            # global action lock would fail cap=2 before this release point.
            time.sleep(.12)
            assert len([entry for entry in events(path) if entry['event']=='enter'])==cap
            assert not any(entry['event']=='exit' for entry in events(path))
            authority=run._execution_shares
            assert len(authority._declarations)==(1 if shared_node else 2)
        finally:
            release.touch()
            for thread in threads: thread.join(18)
        assert not any(thread.is_alive() for thread in threads)
        assert not failures, failures
        assert results=={0:[{'id':0}],1:[{'id':0}]}
        assert run._execution_shares is authority
    _,peak=assert_lifetimes(path,limit=cap,minimum=cap)
    assert peak==cap


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_cancelled_await_keeps_real_thread_share_from_other_action_until_exit(tmp_path, mode):
    import asyncio
    from _worker_event_fixtures import emit
    path=str(tmp_path/'cancelled-thread.jsonl'); release=tmp_path/'thread-exit'; started=tmp_path/'thread-started'
    def blocking():
        with observed(path,'A-thread'):
            started.touch()
            deadline=time.monotonic()+14
            while not release.exists():
                if time.monotonic()>=deadline: raise TimeoutError('test did not release real child thread')
                time.sleep(.01)
    async def first_callback(row):
        task=asyncio.create_task(asyncio.to_thread(blocking))
        while not started.exists(): await asyncio.sleep(.005)
        task.cancel()
        try: await task
        except asyncio.CancelledError: pass
        emit(path,'await_cancelled')
        return row
    def second_callback(row):
        with observed(path,'B'):
            return row
    with execution(tmp_path/'run',groups={'shared':1},mode=mode,workers=8) as run:
        first=data.range(1).map_async(first_callback,concurrency=1,node_concurrency=1,concurrency_group='shared')
        second=data.range(1).map(second_callback,concurrency=1,node_concurrency=1,concurrency_group='shared')
        first_threads,first_results,first_failures=run_actions((first,))
        threads=first_threads
        try:
            wait_until(lambda: first_failures or any(item['event']=='await_cancelled' for item in events(path)))
            assert not first_failures, first_failures
            authority=run._execution_shares
            original_actions=set(authority._actions)
            other_threads,results,failures=run_actions((second,))
            threads+=other_threads
            wait_until(lambda: failures or any(waiter.binding.action_id not in original_actions
                                               for waiter in tuple(authority._waiters.values())))
            if failures: pytest.fail('\n'.join(''.join(traceback.format_exception(value)) for value in failures.values()))
            assert not any(item['event']=='exit' or item.get('stage')=='B' for item in events(path))
            assert sum(held.remaining for held in authority._grants.values())==1
            release.touch()
            for thread in threads: thread.join(18)
            assert not any(thread.is_alive() for thread in threads)
            assert not first_failures and not failures, (first_failures,failures)
            assert first_results==results=={0:[{'id':0}]}
        finally:
            release.touch()
            for thread in threads: thread.join(18)
    log,_=assert_lifetimes(path,limit=1)
    exit_a=next(i for i,item in enumerate(log) if item['event']=='exit' and item['stage']=='A-thread')
    enter_b=next(i for i,item in enumerate(log) if item['event']=='enter' and item['stage']=='B')
    assert exit_a<enter_b


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('cap',[2,4])
def test_concurrent_generator_actions_reserve_whole_progress_cohorts(tmp_path, cap, mode):
    path=str(tmp_path/'cohorts.jsonl'); release=tmp_path/'release'
    def generator(label):
        def expand(row):
            with observed(path,label+'-generator'):
                deadline=time.monotonic()+14
                while not release.exists():
                    if time.monotonic()>=deadline: raise TimeoutError('test did not release original generator')
                    time.sleep(.01)
                for n in range(3): yield {'id':n}
        return expand
    def scalar(label):
        def call(row):
            with observed(path,label+'-scalar'):
                time.sleep(.02)
                return row
        return call
    with execution(tmp_path/'run',groups={'shared':cap},mode=mode,workers=8) as run:
        def pipeline(label):
            return (data.range(1).flat_map(generator(label),concurrency_group='shared')
                .map(scalar(label+'-B'),concurrency_group='shared')
                .map(scalar(label+'-C'),concurrency_group='shared'))
        first,second=pipeline('A'),pipeline('B')
        first_threads,first_results,first_failures=run_actions((first,))
        threads=first_threads
        try:
            wait_until(lambda: first_failures or any(item.get('stage')=='A-generator' for item in events(path)))
            assert not first_failures,first_failures
            other_threads,results,failures=run_actions((second,))
            threads+=other_threads
            wait_until(lambda: failures or len(run._execution_shares._actions)==2)
            if failures: pytest.fail('\n'.join(''.join(traceback.format_exception(value)) for value in failures.values()))
            if cap==4:
                wait_until(lambda: first_failures or failures or any(item.get('stage')=='B-generator' for item in events(path)))
                if first_failures or failures:
                    pytest.fail('\n'.join(''.join(traceback.format_exception(value)) for value in (*first_failures.values(),*failures.values())))
                assert len(run._execution_shares._reserved)==2
            else:
                time.sleep(.15)
                assert not any(item.get('stage')=='B-generator' for item in events(path))
                assert len(run._execution_shares._reserved)==1
            release.touch()
            for thread in threads: thread.join(18)
            assert not any(thread.is_alive() for thread in threads)
            assert not first_failures and not failures,(first_failures,failures)
            assert first_results==results=={0:[{'id':i} for i in range(3)]}
        finally:
            release.touch()
            for thread in threads: thread.join(18)
    assert_lifetimes(path,limit=cap,minimum=2)


@pytest.mark.parametrize('child_still_running', [False, True])
def test_actual_input_borrow_releases_after_generator_and_children_without_gc(child_still_running):
    import gc
    from dataclasses import replace
    from demiflow.execution.kernels.concurrent_calls import _InvocationCompletion
    from demiflow.execution.exchange.dataflow_transport import read_peer
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from test_d11_transports import pair, record

    bounds = replace(resolve_runtime_policy({}, {}, provider='local')[1], timeout_ms=500)
    producer, consumer = pair(bounds, shared=True)
    row = record({'id': 1})
    locator = producer.put((row,), format='records', row_count=1,
        encoded_bytes=row.encoded_bytes, carriers=('local_channel',), deadline_ms=500)
    released, permits = [], []
    borrowed = read_peer(locator, bounds=bounds, receiver=consumer.endpoint,
        transport=consumer, deadline_ms=500, on_released=lambda: released.append(True))

    class Slots:
        def finish(self, permit):
            permits.append(permit)

    def callback_state(value):
        # Same retention path as OperatorKernel.push -> state['compute'] ->
        # _InvocationCompletion.on_finished, backed by a real local borrow.
        state = {'compute': lambda: value}
        return lambda: state.update(finished=True)

    was_enabled = gc.isenabled()
    gc.disable()
    try:
        completion = _InvocationCompletion(Slots(), 'permit',
            on_finished=callback_state(borrowed.body[0]))
        child_exit = completion.hold() if child_still_running else None
        iterator = completion.returned(iter(()))
        borrowed.close()
        with pytest.raises(StopIteration):
            next(iterator)
        with pytest.raises(StopIteration):
            next(iterator)
        del completion, iterator
        if child_still_running:
            assert permits == []
            assert consumer.drain_releases() == 0 and released == []
            child_exit()
        assert permits == ['permit']
        assert consumer.drain_releases() == 1 and released == [True]
    finally:
        if was_enabled:
            gc.enable()
        producer.release(locator['key'])
        producer.close(deadline_ms=500)
        consumer.close(deadline_ms=500)
