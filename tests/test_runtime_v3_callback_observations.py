"""D13 default-off diagnostics preserve control, business results and recovery."""
from types import SimpleNamespace
import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.journal.dataflow_operator_observations import CallbackObservations, validated


def transform(row):
    if row['n'] == 0:
        raise LookupError('missing')
    return row


def keep_odd(row):
    return bool(row['n'] % 2)


def flow(label='prepare'):
    return data.from_items([{'n': i} for i in range(8)]).map(
        transform, execution='inline', catch=(LookupError,), label=label).filter(keep_odd)


def test_original_cut_restores_business_without_diagnostic_counts(tmp_path, monkeypatch):
    import json
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    class Interrupted(Exception):
        pass
    original = DataflowCheckpointCoordinator.commit
    def stop(coordinator, *args, **kwargs):
        result = original(coordinator, *args, **kwargs)
        assert not result.cut.final
        seen = 0
        for contribution in result.contributions:
            for stage in coordinator._physical.stages:
                for partition in stage.partitions:
                    ref = contribution.operator_states.get(identity(['worker-frontier', partition]))
                    if ref is None:
                        continue
                    doc = json.loads(b''.join(coordinator._store.read(ref,
                        max_bytes=coordinator._physical.bounds.max_state_bytes)))
                    assert doc['schema'] == 'demiflow.worker-frontier.v6'
                    assert all(set(value) == {'rows_output'} for value in doc['metrics'].values())
                    seen += 1
        assert seen
        raise Interrupted()
    with pytest.raises(Interrupted), RunContext.start(tmp_path/'run', limits={'checkpoint_rows': 2,
            'checkpoint_interval_ms': 60000}) as run:
        ref = run.ref
        with monkeypatch.context() as patch:
            patch.setattr(DataflowCheckpointCoordinator, 'commit', stop)
            flow().run()
    with RunContext.resume(ref) as run:
        before = run.journal.execution_commits('action-1')
        observed = []
        result = flow().run(on_drain=observed.append)
        stats, = observed
        assert result.committed_output_rows == stats.emitted == 4
        assert not stats.miss
        assert not stats.metrics.get('stage_processing_latency')
        assert run.journal.execution_commits('action-1')[:len(before)] == before


def test_display_labels_are_sealed_without_changing_execution_identity(tmp_path):
    plans = []
    for label in ('before', 'after'):
        with RunContext.start(tmp_path/label) as run:
            observed = []
            result = flow(label).run(on_drain=observed.append)
            stats, = observed
            assert not stats.miss
            assert not stats.metrics.get('stage_processing_latency')
            seal = run.journal.source_binding('action-1-dataflow-sealed')
            assert label in seal['observation_labels'].values()
            plans.append((seal['dag_id'], seal['plan_id']))
    assert plans[0] == plans[1]


def test_historical_callback_facts_remain_readable_without_new_report_writer():
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    value = dict(count=100, total_ns=4950, min_ns=0, max_ns=99, miss={'LookupError': 100})
    assert validated(value) == value
    smaller = dict(count=1, total_ns=3, min_ns=3, max_ns=3, miss={'drop': 1})
    assert validated(smaller) == smaller
    assert value['count'] == 100  # Reading a different sample never rewrites history.
    with pytest.raises(DataflowError, match='invalid'):
        validated({**smaller, 'count':True})


def test_actual_output_handoff_stays_bounded_without_default_queue_report(tmp_path):
    with RunContext.start(tmp_path/'run'):
        observed = []
        flow().run(on_drain=observed.append)
        stats, = observed
    assert 'queues' not in stats.metrics
    facts = CallbackObservations()
    facts.hold_output(37)
    assert facts.output_handoff() == {'current': 1, 'encoded_bytes': 37}
    with pytest.raises(Exception, match='occupied'):
        facts.hold_output(1)
    facts.release_output()
    assert facts.output_handoff()['current'] == facts.output_handoff()['encoded_bytes'] == 0


def test_default_callback_path_never_reads_a_fine_clock(tmp_path, monkeypatch):
    import time
    from demiflow.execution.kernels.operator import OperatorKernel
    from demiflow.execution.contracts import state_codec
    original = OperatorKernel._snapshot_bytes
    def forbid():
        raise AssertionError('default callback took a diagnostic clock')
    def image(kernel, *args, **kwargs):
        raw = original(kernel, *args, **kwargs)
        value = state_codec.loads(raw, max_bytes=kernel._services.bounds.max_state_bytes)
        assert 'callback_observations' not in value
        return raw
    monkeypatch.setattr(time, 'perf_counter_ns', forbid)
    monkeypatch.setattr(OperatorKernel, '_snapshot_bytes', image)
    with RunContext.start(tmp_path / 'run'):
        assert flow().take_all(max_rows=8, max_bytes=65536) == [{'n': i} for i in (1, 3, 5, 7)]


@pytest.mark.parametrize('failure,kind', [(None, 0), (LookupError('private body'), 1), (TimeoutError('private body'), 2)])
def test_selected_callback_emits_one_numeric_sample_and_keeps_original_error(failure, kind):
    from demiflow.execution.kernels.dataflow import _observed_call
    samples = []
    def callback():
        if failure is not None:
            raise failure
        return {'private': 'body'}
    if failure is None:
        assert _observed_call(callback, observe=lambda *v: samples.append(v)) == {'private': 'body'}
    else:
        with pytest.raises(type(failure)) as result:
            _observed_call(callback, observe=lambda *v: samples.append(v))
        assert result.value is failure
    assert len(samples) == 1 and samples[0][0] >= 0 and samples[0][1] == kind
    assert all(type(value) is int for value in samples[0])
