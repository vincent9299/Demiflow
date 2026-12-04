"""Required action receipts survive retirement of the checked observation writer."""

from types import SimpleNamespace

import pytest

from demiflow.execution.pipeline.checked import _Consumption, _ExecutionObservations


@pytest.mark.parametrize('rows', [None, 0, 2])
def test_materialized_receipt_keeps_original_count_and_handle(tmp_path, rows):
    events = []
    owner = _ExecutionObservations(nodes=(), edges=(), actions=('action-1',), operators=(),
        source_root=tmp_path, limits={}, record=lambda *event: events.append(event),
        check_stop=lambda: None)
    consumption = _Consumption(owner, 'action-1', None, None)
    handle = SimpleNamespace(row_count=rows)
    consumption.materialized(handle)
    assert consumption.completed
    assert events == [('action-1', 'materialized', {'rows': rows})]
    assert owner.handles[id(handle)] == 'action-1'
    assert not hasattr(owner, 'observations')
    assert not hasattr(owner, 'flush_observations')


@pytest.mark.parametrize('rows', [None, 0, 2])
def test_consumption_receipts_do_not_invent_unknown_counts(tmp_path, rows):
    events = []
    owner = _ExecutionObservations(nodes=(), edges=(), actions=('action-1',), operators=(),
        source_root=tmp_path, limits={}, record=lambda *event: events.append(event),
        check_stop=lambda: None)
    consumed = _Consumption(owner, 'action-1', None, None)
    consumed.consumed(rows=rows)
    ran = _Consumption(owner, 'action-1', None, None)
    ran.ran(SimpleNamespace(committed_output_rows=rows, completion='source_exhausted'))
    assert consumed.completed and ran.completed
    assert events == [('action-1', 'consumed', {'rows': rows}),
                      ('action-1', 'consumed', {'rows': rows, 'completion': 'source_exhausted'})]
