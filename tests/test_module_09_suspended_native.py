"""Original suspended stacks keep physical native roots through real exits."""
from types import SimpleNamespace as NS
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_graph_runner import (
    _DeliveryContinuation, _GraphContinuation, _KernelContinuation, _SourceContinuation, _InputHandoff)
from demiflow.execution.worker.suspended_records import SuspendedNative
from test_module_09_physical_native_holdings import setup, native_records


class RetryClose:
    def __init__(self): self.calls=0
    def close(self):
        self.calls+=1
        if self.calls==1:raise OSError('original iterator still owns output')


def runner_fixture():
    bounds,frame,_,batch=setup()
    rows=native_records(batch,bounds)
    runner=NS(bounds=bounds,e=NS(_frame_workspace=frame),_work_binding=(object(),1),
        _active_graph=None,_frame_call=lambda fn,*a,**k:fn(*a,**k),
        _receive_delivery_owned=lambda *a,**k:(x for x in ()))
    return runner,frame,batch,rows


@pytest.mark.parametrize('failure', [False, True])
def test_closed_graph_releases_its_actual_record_without_cyclic_gc(failure):
    import gc
    import weakref
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    runner, frame, batch, rows = runner_fixture()
    runner.services = NS(check_stop=lambda: None)
    reference = weakref.ref(rows[0])
    def steps(owner):
        yield 0
        raise RuntimeError('original graph failure')
    enabled = gc.isenabled()
    gc.disable()
    try:
        iterator = WorkerGraphRunner._graph_steps(runner, rows[0], steps)
        assert next(iterator) == 0
        if failure:
            with pytest.raises(RuntimeError, match='original graph failure') as error:
                next(iterator)
            assert error.value.__traceback__ is not None  # Preserve the reported failure.
        else:
            iterator.close()
        del iterator, rows, batch
        assert runner._active_graph is None and frame._native.body_bytes == 0
        assert reference() is None
    finally:
        if enabled:
            gc.enable()


@pytest.mark.parametrize('kind',['delivery','graph','kernel','source','handoff'])
def test_original_continuation_keeps_parent_during_unknown_close(kind):
    runner,frame,batch,rows=runner_fixture()
    close=RetryClose()
    reader=NS(pending_record=None)
    if kind=='delivery':
        owner=_DeliveryContinuation(runner,{})
        owner.records=close
    elif kind=='graph':
        owner=_GraphContinuation(runner,rows[0])
        nested=owner.retain('node',rows[0],NS(_batch=list(rows)))
        nested.output=rows[1];nested.results=close
    elif kind=='kernel':
        owner=_KernelContinuation(runner,'node',NS(_batch=list(rows),_batch_ordinal=0))
        owner.results=close
    elif kind=='source':
        owner=_SourceContinuation(runner,'source','split',reader,None)
        owner.iterator=close
    else:
        owner=_InputHandoff(runner,reader,'source',lambda _:close)
        owner.native_records=rows
    owner.record=rows[0]
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    with pytest.raises(OSError,match='still owns'):owner.close()
    assert not owner.closed and frame._native.body_bytes==batch.get_total_buffer_size()
    owner.close()
    assert owner.closed and frame._native.body_bytes==0
    owner.close()
    assert close.calls==2


def test_input_handoff_and_arrow_values_share_the_original_parent():
    runner,frame,batch,rows=runner_fixture()
    owner=_InputHandoff(runner,NS(),'source',lambda _:(x for x in ()))
    owner.native_records=rows
    arrays=SuspendedNative(runner);arrays.replace((batch,batch.column(0)))
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    assert owner.held_record_bytes<owner._record_holds.size
    owner.native_records=();owner.close()
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    arrays.close();assert frame._native.body_bytes==0


def test_actual_arrow_output_overflow_stays_owned_until_close():
    runner,frame,batch,_=runner_fixture()
    owner=SuspendedNative(runner)
    frame.limit=frame._used()+1024
    with pytest.raises(DataflowError,match='Actual suspended'):owner.replace((batch,))
    assert owner.values and frame._native.body_bytes==batch.get_total_buffer_size()
    owner.close();assert frame._native.body_bytes==0


def test_batch_queue_transfer_keeps_parent_until_original_callback_exit():
    from demiflow.execution.kernels.operator import _SpoolHolding
    from test_module_09_kernel_cleanup import kernel_for
    runner,frame,batch,rows=runner_fixture()
    kernel=kernel_for(lambda row:row)
    kernel._services.native_workspace=frame
    kernel._batch_holding=_SpoolHolding(kernel._services.bounds,frame)
    for row in rows:kernel._append_batch(row)
    original=tuple(kernel._batch)
    kernel._replace_batch((),invoking=True)
    assert not kernel._batch and frame._native.body_bytes==batch.get_total_buffer_size()
    def callback(batch, *, input_tokens=None):
        assert input_tokens is None
        yield batch[0]
    kernel._invoke_batch_owned=callback
    result=kernel._invoke_batch(original)
    assert next(result) is rows[0] and kernel._invoking_batches
    assert list(result)==[] and not kernel._invoking_batches
    assert frame._native.body_bytes==0
    kernel.close()


def test_failed_batch_callback_keeps_roots_until_kernel_close():
    from demiflow.execution.kernels.operator import _SpoolHolding
    from test_module_09_kernel_cleanup import kernel_for
    _,frame,batch,rows=runner_fixture()
    kernel=kernel_for(lambda row:row)
    kernel._services.native_workspace=frame
    kernel._batch_holding=_SpoolHolding(kernel._services.bounds,frame)
    for row in rows:kernel._append_batch(row)
    batch_rows=tuple(kernel._batch);kernel._replace_batch((),invoking=True)
    def callback(batch, *, input_tokens=None):
        assert input_tokens is None
        yield batch[0]
        raise OSError('callback unknown exit')
    kernel._invoke_batch_owned=callback
    result=kernel._invoke_batch(batch_rows);next(result)
    with pytest.raises(OSError):next(result)
    assert kernel._invoking_batches and frame._native.body_bytes==batch.get_total_buffer_size()
    kernel.close();assert frame._native.body_bytes==0


def test_computed_arrow_handoff_survives_publication_failure_and_real_cleanup_retry():
    import threading
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    base,frame,batch,rows=runner_fixture()
    runner=WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.__dict__.update(vars(base))
    def publish(*a,**kw):
        runner._arrow_current_records.native_records=rows
        raise OSError('publication result unknown')
    runner._accept_arrow_result_owned=publish
    with pytest.raises(OSError,match='publication'):
        runner._accept_arrow_result('terminal',batch,positions=batch.column(0),producer=None,source_split=None,version=None)
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    close=RetryClose()
    runner._active_finishes={'original':close}
    runner._join_probe=None;runner._finite={};runner._condition=threading.RLock()
    runner._close_queued_roots=lambda:None
    with pytest.raises(OSError,match='still owns'):runner._close_business_roots()
    assert runner._arrow_pending_roots and frame._native.body_bytes==batch.get_total_buffer_size()
    runner._close_business_roots()
    assert not runner._arrow_pending_roots and frame._native.body_bytes==0
