"""Original call membership survives ordinary batches, laziness and recovery."""
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import record_identity as identity
from demiflow.execution.kernels import dataflow
from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
from demiflow.execution.operator_bindings.work import bind_invocation
from demiflow.execution.worker.row_scope import RowScope, current_row_scope, set_row_scope
from test_runtime_v3_k import rec, spec, services


def test_arbitrary_batch_uses_call_identity_not_positional_input_identity():
    records = (rec({'v': 3}, sequence=0), rec({'v': 4}, sequence=1))
    seen = []
    def callback(rows):
        scope = current_row_scope()
        seen.append((scope.record_ids, scope.ordinal))
        return [{'v': 9}, {'v': 8}, {'v': 7}]
    kernel = spec('MapBatchesOp', {'batch_format': 'rows'})
    def run(ordinal):
        return list(dataflow.invoke_batch(kernel, records, instance=callback,
                                         services=services(), ordinal=ordinal))
    first, replay, next_call = run(4), run(4), run(5)
    assert seen == [(tuple(r.record_id for r in records), ordinal) for ordinal in (4, 4, 5)]
    keys = {r.record_id for r in first}
    assert len(keys) == 3 and not keys.intersection(r.record_id for r in records)
    assert [r.record_id for r in first] == [r.record_id for r in replay]
    assert not keys.intersection(r.record_id for r in next_call)


def test_duplicate_input_members_remain_distinct_positions():
    record = rec({'v': 1})
    def callback(rows):
        assert current_row_scope().record_ids == (record.record_id, record.record_id)
        return rows
    output = list(dataflow.invoke_batch(spec('MapBatchesOp', {'batch_format': 'rows'}),
        (record, record), instance=callback, services=services(), ordinal=2))
    assert len(output) == 2 and output[0].record_id != output[1].record_id


def test_lazy_batch_next_and_close_keep_scope_without_leaking_it():
    records = (rec({'v': 1}),)
    observed = []
    def callback(rows):
        try:
            observed.append(current_row_scope())
            yield rows[0]
            observed.append(current_row_scope())
            yield rows[0]
        finally:
            observed.append(current_row_scope())
    outer = RowScope(identity(['outer']))
    set_row_scope(outer)
    output = dataflow.invoke_batch(spec('MapBatchesOp', {'batch_format': 'rows'}),
        records, instance=callback, services=services(), ordinal=7)
    try:
        next(output)
        assert current_row_scope() is outer
        next(output)
        assert current_row_scope() is outer
        output.close()
        assert current_row_scope() is outer
        assert len(observed) == 3 and all(s.ordinal == 7 and s.record_ids == (records[0].record_id,)
                                         for s in observed)
    finally:
        output.close()
        set_row_scope(None)


def test_restored_pending_call_uses_saved_original_ordinal_and_members():
    records = (rec({'v': 1}), rec({'v': 2}, sequence=1))
    scope = identity(['original', 13])
    observed = []
    calls = ConcurrentCalls(1, check_stop=lambda: None)
    def compute(slot, original):
        def callback(rows):
            observed.append(current_row_scope())
            return rows
        return dataflow.invoke_batch(spec('MapBatchesOp', {'batch_format': 'rows'}),
            original, instance=callback, services=services())
    try:
        calls.restore([{'slot': 0, 'input': records, 'scope': scope, 'ordinal': 13, 'emitted': 0}],
                      slots=[], compute=compute)
        result = list(calls.finish())
        assert len(result) == 2
        assert observed[0].occurrence == scope and observed[0].ordinal == 13
        assert observed[0].record_ids == tuple(r.record_id for r in records)
        assert [r.record_id for r in result] == [identity(['dataflow-record-v3', 'batch', scope, i])
                                               for i in range(2)]
    finally:
        calls.close(timeout=10)


def test_old_pending_scope_without_ordinal_never_reexecutes_callback():
    records = (rec({'v': 1}),)
    calls = ConcurrentCalls(1, check_stop=lambda: None)
    def compute(slot, original):
        return dataflow.invoke_batch(spec('MapBatchesOp', {'batch_format': 'rows'}), original,
            instance=lambda _: pytest.fail('missing original ordinal must fail before business code'),
            services=services())
    try:
        calls.restore([{'slot': 0, 'input': records, 'scope': identity(['old']), 'emitted': 0}],
                      slots=[], compute=compute)
        with pytest.raises(DataflowError, match='original ordinal'):
            list(calls.finish())
    finally:
        calls.close(timeout=10)


def test_empty_batch_does_not_invoke_or_invent_members():
    assert list(dataflow.invoke_batch(spec('MapBatchesOp', {'batch_format': 'rows'}), (),
        instance=lambda _: pytest.fail('empty input has no invocation'), services=services())) == []


def test_common_binding_never_calls_a_user_named_hook():
    class User:
        def bind_invocation(self, **kwargs):
            pytest.fail('user method is not a platform adapter')
    scope = RowScope(identity(['call']), record_ids=('record',), ordinal=3)
    set_row_scope(scope)
    try:
        bind_invocation(User(), record_ids=('record',), ordinal=3)
        with pytest.raises(DataflowError, match='differs'):
            bind_invocation(User(), record_ids=('another',), ordinal=3)
    finally:
        set_row_scope(None)


def test_native_one_to_one_batch_preserves_and_checks_exact_members():
    records = (rec({'v': 1}), rec({'v': 2}, sequence=1))
    kernel = spec('embedding')
    output = list(dataflow.invoke_batch(kernel, records, instance=lambda rows: rows,
        services=services(), ordinal=3))
    assert [r.record_id for r in output] == [r.record_id for r in records]
    with pytest.raises(DataflowError, match='member count'):
        list(dataflow.invoke_batch(kernel, records, instance=lambda rows: rows[:1],
            services=services(), ordinal=3))
    with pytest.raises(DataflowError, match='excess members'):
        list(dataflow.invoke_batch(kernel, records, instance=lambda rows: rows + rows[:1],
            services=services(), ordinal=3))


def test_kernel_rejects_missing_pending_ordinal_before_creating_owner(monkeypatch):
    from demiflow.execution.kernels.operator import OperatorKernel
    kernel = OperatorKernel(spec('MapOp'), services=services(), partition_id='p0')
    monkeypatch.setattr(kernel, '_slot_instance', lambda slot: pytest.fail('invalid history constructed an owner'))
    with pytest.raises(DataflowError, match='original invocation ordinal'):
        kernel._apply_image({'inflight_calls': [{'slot': 0, 'input': rec({'v': 1}),
            'scope': identity(['old']), 'emitted': 0}]})
