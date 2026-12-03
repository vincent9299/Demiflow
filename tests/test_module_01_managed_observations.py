"""Optional managed observations keep unknown materialized row counts."""

from types import SimpleNamespace

from demiflow.execution.pipeline.checked import _Consumption, _ExecutionObservations


def test_unknown_materialized_rows_do_not_fail_optional_observation(tmp_path):
    events = []
    owner = _ExecutionObservations(nodes=(), edges=(), actions=('action-1',), operators=(),
        source_root=tmp_path, limits={}, record=lambda *event: events.append(event),
        check_stop=lambda: None, observe=lambda *args: None)
    owner.matching_action = 'action-1'
    key = owner._match('action-1')
    consumption = _Consumption(owner, 'action-1', None, None)
    handle = SimpleNamespace(row_count=None)
    consumption.materialized(handle)
    assert consumption.completed
    assert events == [('action-1', 'materialized', {'rows': None})]
    assert owner.observations[key]['rows_output'] is None
    assert owner.observations[key]['calls'] == 1
