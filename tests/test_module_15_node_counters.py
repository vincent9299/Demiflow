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
