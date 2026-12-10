"""Live counters cannot infer an assignment's tracking authority from payloads."""
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.journal.dataflow_operator_observations import validated_node_counters


@pytest.mark.parametrize('tracked', (False, True))
def test_original_worker_projection_matches_exact_tracking_bit(tracked):
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._metrics = {'node': {'rows_input': 7 if tracked else None, 'rows_output': 5}}
    runner._track_input_progress = tracked
    runner.partition = 'p0'
    payload = runner._metrics_payload('node')
    assert validated_node_counters(payload['metrics'], track_input_progress=tracked) == (
        {'rows_input': 7, 'rows_output': 5} if tracked else {'rows_output': 5})
    with pytest.raises(DataflowError, match='tracked'):
        validated_node_counters(payload['metrics'], track_input_progress=not tracked)


@pytest.mark.parametrize('metrics,tracked', [
    ({'rows_input': None, 'rows_output': 5}, False),
    ({'rows_input': 0, 'rows_output': 5}, False),
    ({'rows_input': None, 'rows_output': 5}, True),
    ({'rows_input': 7, 'rows_output': True}, True),
    ({'rows_output': 2**63}, False),
    ({'rows_output': -1}, False),
    ({'rows_output': 5, 'calls': 0}, False),
    ({'rows_output': 5}, 0),
])
def test_invented_missing_extra_and_out_of_range_live_fields_are_rejected(metrics, tracked):
    with pytest.raises(DataflowError, match='nonnegative int63'):
        validated_node_counters(metrics, track_input_progress=tracked)


@pytest.mark.parametrize('tracked', (False, True))
def test_actual_worker_driver_and_journal_agree_on_live_counters(tracked):
    from types import SimpleNamespace as Value
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._track_input_progress = tracked
    execution = DataflowExecution.__new__(DataflowExecution)
    stage = Value(occurrences=('source', 'map'))
    assignment = Value(stages=(stage,), track_input_progress=tracked)
    execution._endpoints = {'allocation': Value(execution_view=lambda: Value(assignment=assignment))}
    execution._scheduler = Value(leases={'allocation': Value(stage_id='stage')})
    execution._node_metrics, execution._chunk_metric_origins = {}, {}
    execution._graph_finished, execution._report_keys = {}, {}
    execution._driver_diagnostics = None
    execution._bounds = Value(max_control_bytes=1 << 20)
    execution._graph = Value(sources=('source',), nodes=tuple(
        Value(occurrence_id=occ, kernel=Value(configuration={'graph_observe': True})) for occ in stage.occurrences))
    execution._works, execution._phase_work_assignments = {}, {}
    for partition, counts in [('p0', (3, 7)), ('p1', (11, 13))]:
        runner.partition = partition
        for ordinal, count in enumerate(counts):
            work_id = partition + str(ordinal)
            execution._works[work_id] = Value(work_id=work_id, partition_id=partition, chunk=object())
            execution._phase_work_assignments[work_id] = ('allocation', 'boot', ordinal + 1)
            for occurrence in stage.occurrences:
                runner._metrics = {occurrence: {'rows_input': count + 2 if tracked else None, 'rows_output': count}}
                event = Value(kind='progress', allocation_id='allocation', boot_id='boot',
                    work_id=work_id, assignment_epoch=ordinal + 1,
                    payload={**runner._metrics_payload(occurrence), 'node_finished': True})
                execution._handle_event(event)
                execution._handle_event(event)
    assert execution._checkpoint_frontiers() == (34, {'map': 34})
    assert execution._node_metrics[('map', 'p0')] == {
        'rows_input': 14 if tracked else None, 'rows_output': 10}
    assert len(execution._graph_finished) == 4
