"""A partial fanout or refusal cannot publish completed producer progress."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_runtime_v3_k import rec


def runner():
    value = WorkerGraphRunner.__new__(WorkerGraphRunner)
    value._direct_collection = None
    from test_runtime_v3_x import make_bounds
    value.bounds = make_bounds()
    value.services = NS(check_stop=lambda: None)
    value._frame_call = lambda *args, **kwargs: None
    value._metrics = {'producer': {'rows_output': 4}}
    value._dirty_metrics = set()
    value._outgoing = {'producer': tuple(NS(edge_id=name, consumer=name, input_port='main')
                                       for name in ('first', 'second'))}
    value._closed_outputs = set()
    value.e = NS(_node_specs={'first': object(), 'second': object()})
    return value


@pytest.mark.parametrize('fail_at', ['first', 'second'])
def test_partial_output_keeps_last_complete_progress_without_replaying_success(fail_at):
    value = runner()
    accepted = []
    primary = RuntimeError('original downstream error')
    def push(occurrence, port, record, owner):
        assert value._metrics['producer']['rows_output'] == 4
        if occurrence == fail_at:
            raise primary
        accepted.append((occurrence, record))
        return iter(())
    value._push_node_steps = push
    record = rec({'body': 'same original row'})
    with pytest.raises(RuntimeError) as error:
        value._output('producer', record)
    assert error.value is primary
    assert value._metrics['producer']['rows_output'] == 4 and not value._dirty_metrics
    assert accepted == ([] if fail_at == 'first' else [('first', record)])


def test_success_marks_one_producer_record_after_all_fanout_acceptances():
    value = runner()
    seen = []
    def push(occurrence, port, record, owner):
        seen.append((occurrence, value._metrics['producer']['rows_output']))
        return iter(())
    value._push_node_steps = push
    value._output('producer', rec({'body': 'one record'}))
    assert seen == [('first', 4), ('second', 4)]
    assert value._metrics['producer']['rows_output'] == 5
    assert value._dirty_metrics == {'producer'}


def test_counter_overflow_rejects_before_any_downstream_effect():
    value = runner()
    value._metrics['producer']['rows_output'] = 2**63 - 1
    value._push_node_steps = lambda *a: pytest.fail('output escaped before counter preflight')
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        value._output('producer', rec({'body': 'blocked'}))
    assert value._metrics['producer']['rows_output'] == 2**63 - 1
    assert not value._dirty_metrics


@pytest.mark.parametrize('failure', [False, True])
def test_nested_demand_completion_waits_for_original_fanout_boundary(failure):
    value = runner()
    value._finished = set()
    value._work_binding = None
    value.partition = 'p'
    value.e._node_specs['producer'] = NS(kernel=NS(kind='MapOp', configuration={'graph_observe': True}))
    value._metrics_payload = lambda occ: {'rows_output': value._metrics[occ]['rows_output']}
    events = []
    value._flush_metrics = lambda: events.append(('flush', value._metrics['producer']['rows_output']))
    value._send = lambda kind, payload: events.append((kind, payload))
    value._edge_eoi = lambda edge, part: events.append(('eoi', edge))
    value._incoming = {}
    value._relational_regions = {}
    value._active_finishes = {}
    primary = RuntimeError('last output edge failed')

    def push(occurrence, port, record, owner):
        assert value._metrics['producer']['rows_output'] == 4
        if occurrence == 'first':
            value._finish_node('producer')
            value._close_inputs('producer')
            assert value._active_outputs['producer'][:2] == [True, True]
        assert not events and not value._finished
        if occurrence == 'second' and failure:
            raise primary
        return iter(())

    value._push_node_steps = push
    if failure:
        with pytest.raises(RuntimeError) as error:
            value._output('producer', rec({'body': 'original'}))
        assert error.value is primary
        assert not events and not value._finished
        assert value._metrics['producer']['rows_output'] == 4
    else:
        value._output('producer', rec({'body': 'original'}))
        assert value._finished == {'producer'}
        assert events == [('flush', 5), ('eoi', 'first'), ('eoi', 'second'),
                          ('progress', {'rows_output': 5, 'node_finished': True})]
    assert not value._active_outputs


def test_actual_limit_finishes_after_its_last_original_output(tmp_path, monkeypatch):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    finished = []
    original = WorkerGraphRunner._finish_node
    def finish(value, occurrence):
        original(value, occurrence)
        if occurrence in value._finished:
            assert occurrence not in value._active_outputs
            finished.append(value._metrics[occurrence]['rows_output'])
    monkeypatch.setattr(WorkerGraphRunner, '_finish_node', finish)
    def identity_row(row):
        return row
    with RunContext.start(tmp_path / 'run',
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread'),
            limits={'timeout_s': 10, 'checkpoint_rows': 1000,
                    'max_row_bytes': 4096, 'max_batch_bytes': 4096,
                    # Small current images/metadata fit inside the unchanged 64 MiB storage ceiling.
                    'max_state_bytes': 1024**2, 'max_control_bytes': 8*1024**2,
                    'max_scratch_bytes': 64*1024**2}):
        assert data.range(6).map(identity_row, concurrency=1, node_concurrency=1).limit(2).take_all(
            max_rows=8, max_bytes=65536) == [{'id': 0}, {'id': 1}]
    assert finished and all(value >= 2 for value in finished)
