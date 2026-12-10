"""Only a refused passive copy retries; original deadline and errors survive."""
from threading import Condition, Event
from types import SimpleNamespace as NS
import time
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.snapshot import _completion_native_capture


def fixture():
    return NS(services=NS(check_stop=lambda: None), _condition=Condition(),
              e=NS(_cancel_event=Event()))


def pending(**changes):
    values = dict(native_workspace_bytes=110, resident_limit_bytes=100,
                  checkpoint_workspace_bytes=20)
    values.update(changes)
    return DataflowError('CAPACITY_PENDING', 'original overlap', retryable=True, context=values)


def test_passive_copy_retries_same_inputs_and_does_not_reenter_business():
    original, calls = object(), []
    def copy(value):
        calls.append(value)
        if len(calls) == 1:
            raise pending()
        return value
    assert _completion_native_capture(fixture(), copy, original, deadline=time.monotonic()+1) is original
    assert calls == [original, original]


@pytest.mark.parametrize('mode', ['no_proof', 'cleanup', 'deadline'])
def test_refused_capture_cannot_relax_admission_or_extend_original_deadline(mode):
    error = pending(checkpoint_workspace_bytes=0) if mode == 'no_proof' else pending()
    if mode == 'cleanup':
        error.add_note('Original cleanup still owns its root')
    calls = []
    def copy():
        calls.append(1)
        raise error
    with pytest.raises(DataflowError) as caught:
        _completion_native_capture(fixture(), copy, deadline=time.monotonic()+(.015 if mode == 'deadline' else 1))
    if mode == 'deadline':
        assert caught.value.code == 'DEADLINE_EXCEEDED'
    else:
        assert caught.value is error and calls == [1]
