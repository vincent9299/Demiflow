"""Finite test observations of actual shared call admission and executing steps."""
import os
from contextlib import contextmanager


def install():
    path = os.environ.get('DEMIFLOW_TEST_CALL_EVENTS')
    if not path:
        return
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    from _worker_event_fixtures import emit
    submit, step = ConcurrentCalls.submit, ConcurrentCalls._business_step
    if getattr(submit, '_test_call_probe', False):
        return
    def fields(calls):
        return dict(capacity=calls.count, byte_limit=calls.byte_limit,
                    output_reserve=calls.output_reserve, occurrence=calls.occurrence_id)
    def observed_submit(calls, compute, *, scope, input=None):
        charge = calls._charge(input)
        emit(path, 'call_admission', **fields(calls),
             byte_wait=calls.byte_limit is not None and calls.bytes_in_flight + charge > calls.byte_limit)
        yield from submit(calls, compute, scope=scope, input=input)
    @contextmanager
    def observed_step(calls, slot):
        with step(calls, slot):
            with calls._call_lock:
                active = len(calls._business_active)
            emit(path, 'call_active', **fields(calls), active=active)
            yield
    observed_submit._test_call_probe = True
    ConcurrentCalls.submit, ConcurrentCalls._business_step = observed_submit, observed_step
