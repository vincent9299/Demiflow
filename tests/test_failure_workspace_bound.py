"""Failure demand is known before formatting its bounded frame identities."""
import json
import linecache
import traceback

from demiflow.execution.contracts.dataflow_failures import failure_memory_bound, failure_payload, restore_failure
from demiflow.execution.contracts.record_codec import metadata_structure_bound


def fail(depth):
    if depth:
        return fail(depth - 1)
    raise ValueError('original business failure')


def test_failure_frames_do_not_expand_source_locals_or_full_traceback(monkeypatch):
    try:
        fail(200)
    except ValueError as error:
        def forbidden(*args, **kwargs):
            raise AssertionError('failure projection must not expand the traceback or source')
        monkeypatch.setattr(traceback, 'format_exc', forbidden)
        monkeypatch.setattr(linecache, 'getline', forbidden)
        payload = failure_payload(error)
        assert 0 < len(payload['traceback']) <= 8000
        assert payload['traceback'].count('File ') <= 32
        assert 'ValueError' in payload['traceback']
        assert failure_memory_bound(error) >= 3 * metadata_structure_bound(payload)
        restored = restore_failure(json.loads(json.dumps(payload)))
        assert type(restored) is ValueError and str(restored) == 'original business failure'


def test_pure_demand_uses_actual_bounded_exception_members_without_user_methods():
    class Unknown(RuntimeError):
        def __str__(self):
            raise AssertionError('demand query must not call exception formatting')
    single = Unknown('message')
    assert 0 < failure_memory_bound(single) < 1 << 20
    nested = single
    for _ in range(8):
        nested = ExceptionGroup('group', [nested] * 16)
    bound = failure_memory_bound(nested)
    assert failure_memory_bound(single) < bound < 12 << 20


def test_original_group_depth_nodes_and_child_trace_limits_still_hold():
    error = ValueError('message')
    for _ in range(8):
        error = ExceptionGroup('group', [error] * 16)
    payload = failure_payload(error)
    pending = [(payload, 0)]
    count = 0
    while pending:
        item, depth = pending.pop()
        count += 1
        assert depth <= 4
        assert len(item['traceback']) <= (8000 if depth == 0 else 2048)
        pending.extend((child, depth + 1) for child in item.get('children', ()))
    assert count <= 32
    assert failure_memory_bound(error) >= 3 * metadata_structure_bound(payload)
    restored = restore_failure(json.loads(json.dumps(payload)))
    assert isinstance(restored, BaseExceptionGroup)


def test_message_projection_never_calls_unknown_formatters_or_expands_large_args():
    class Opaque:
        def __str__(self):
            raise AssertionError('opaque args must not be expanded')
        __repr__ = __str__

    class Custom(ValueError):
        def __str__(self):
            raise AssertionError('unknown user formatter must not run')

    payload = failure_payload(Custom('original bounded text'), builtin_base=True)
    assert payload['message'] == 'original bounded text'
    assert 'Custom' in payload['traceback']
    assert type(restore_failure(payload)) is ValueError
    payload = failure_payload(Custom(Opaque()), builtin_base=True)
    assert payload['message'] == 'Custom (message formatting unavailable)'
    payload = failure_payload(ValueError('x' * 10_000_000))
    assert payload['message'] == 'x' * 2048
    payload = failure_payload(ValueError([Opaque()] * 100000))
    assert payload['message'] == 'ValueError (message formatting unavailable)'
    class Base(ValueError):
        code = 'RESOURCE_INFEASIBLE'
    class Child(Base):
        pass
    assert failure_payload(Child('original'))['code'] == 'RESOURCE_INFEASIBLE'
    class UnknownCode(ValueError):
        @property
        def code(self):
            raise AssertionError('unknown descriptor must not run')
    assert failure_payload(UnknownCode('original'))['code'] == 'INTERNAL_PROTOCOL'
