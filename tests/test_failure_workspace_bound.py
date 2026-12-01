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
