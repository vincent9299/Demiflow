"""Confirmed-effect notes survive bounded, data-only failure transport."""
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_failures import failure_payload, restore_failure


def test_confirmed_publication_and_secondary_failure_notes_survive_rpc_hops():
    error = RuntimeError('completion callback failed')
    notes = ['after confirmed publication; the original ACK remains valid',
             'secondary failure callback failure']
    for note in notes:
        error.add_note(note)
    for _ in range(3):
        error = restore_failure(failure_payload(error))
        assert type(error) is RuntimeError and str(error) == 'completion callback failed'
        assert error.__notes__[:2] == notes


@pytest.mark.parametrize('depth', [0, 1])
def test_notes_and_traceback_share_the_original_text_allowance(depth):
    error = RuntimeError('original')
    for _ in range(10):
        error.add_note('n' * 2000)
    payload = failure_payload(error, _depth=depth)
    assert len(payload['notes']) == 4 and all(len(n) == 512 for n in payload['notes'])
    payload['traceback'] = 't' * 8000
    restored = restore_failure(payload, _depth=depth)
    assert sum(map(len, restored.__notes__)) <= (2048 if depth else 8000)
    assert restored.__notes__[:4] == ['n' * 512] * 4


@pytest.mark.parametrize('notes', [['n' * 513], ['n'] * 5, [1], {'note': 'text'}, 'text'])
def test_unknown_note_shapes_are_rejected(notes):
    payload = failure_payload(RuntimeError('original'))
    payload['notes'] = notes
    with pytest.raises(DataflowError, match='Failure notes'):
        restore_failure(payload)


def test_exception_note_capture_does_not_invoke_business_attribute_hooks():
    class Failure(RuntimeError):
        def __getattribute__(self, name):
            if name in ('__dict__', '__notes__'):
                raise AssertionError('business attribute hook invoked')
            return super().__getattribute__(name)
    error = Failure('original')
    BaseException.__dict__['__dict__'].__get__(error)['__notes__'] = ['confirmed']
    assert failure_payload(error, builtin_base=True)['notes'] == ['confirmed']


@pytest.mark.parametrize('group', [False, True])
def test_http_sanitization_also_excludes_notes_from_remote_reconstruction(group):
    import httpx
    request = httpx.Request('GET', 'https://example.invalid/path?token=secret')
    error = httpx.HTTPStatusError('secret response', request=request,
                                response=httpx.Response(500, request=request))
    error.add_note('secret body or headers')
    if group:
        error = ExceptionGroup('secret outer message', [error])
        error.add_note('secret outer note')
    payload = failure_payload(error)
    assert 'notes' not in payload
    payload['notes'] = ['secret forged note']
    payload['traceback'] = 'secret forged traceback'
    restored = restore_failure(payload)
    assert not getattr(restored, '__notes__', ())
