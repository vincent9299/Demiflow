"""Worker consumes already-authenticated ACK prefixes without inventing ranges."""
from copy import deepcopy
from threading import Condition
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds


def test_confirmed_prefix_retires_only_whole_members_and_preserves_later_and_partial_blocks():
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.partition, runner.bounds = 'consumer', make_bounds()
    edge = identity('edge')
    runner.e = SimpleNamespace(_input_specs=(make('ExchangeSpec', edge_id=edge, route_epoch=1),))
    stream = dict(kind='edge', edge_id=edge, producer_partition='producer', target_partition='consumer', route_epoch=1)
    def block(name, first, last, rows):
        return dict(delivery_id=identity(name), block_id=identity(['body', name]),
            first_route_sequence=first, last_route_sequence=last, row_count=2, rows=rows)
    full = block('old full', 0, 2, [[0, 2]])
    partial = block('old partial', 3, 5, [[1, 2]])
    late = block('new after capture', 6, 8, [[0, 2]])
    original = {item['delivery_id']: item for item in (full, partial, late)}
    runner._checkpoint_input_blocks = {(edge, 'producer'): deepcopy(original)}
    runner._checkpoint_output_blocks = {edge: {key: dict(stream=stream, block=deepcopy(value))
                                              for key, value in original.items()}}
    runner._checkpoint_prefix = dict(inputs=[], outputs=[], output_positions=[])
    prefix = dict(inputs=[dict(stream=stream, through_route=6, rows=4)],
                  outputs=[dict(stream=stream, through_route=6, rows=4)],
                  output_positions=[dict(occurrence_id=identity('operator'), partition_id='consumer',
                                         output_port='main', end_output=4)])
    runner.install_checkpoint_prefix(prefix)
    for table in (runner._checkpoint_input_blocks, runner._checkpoint_output_blocks):
        assert set(next(iter(table.values()))) == {partial['delivery_id'], late['delivery_id']}
    size = runner._checkpoint_metadata_bytes
    runner.install_checkpoint_prefix(prefix)
    assert runner._checkpoint_metadata_bytes == size
    changed = deepcopy(prefix)
    changed['output_positions'][0]['end_output'] = 3
    with pytest.raises(DataflowError, match='output position moved backwards'):
        runner.install_checkpoint_prefix(changed)
    changed = deepcopy(prefix)
    changed['inputs'][0]['through_route'] = 5
    with pytest.raises(DataflowError, match='prefix moved backwards'):
        runner.install_checkpoint_prefix(changed)


@pytest.mark.parametrize('quantum_paused', [True, False])
def test_fixed_capture_reopens_only_quantum_pause_without_refunding_hard_credit(quantum_paused):
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._condition = Condition()
    runner._async_capture = runner._publication_overlap = False
    runner._source_checkpoint_paused = quantum_paused
    runner._park_requested = False
    runner._cut = runner._sealed_cut = None
    runner._paused = runner._idle_sent = True
    runner._source_credit = {'rows': 6, 'bytes': 1000}
    runner._unconfirmed_rows, runner._unconfirmed_bytes = (2 if quantum_paused else 6), 300
    runner._source_rows_since_cut = runner._source_quantum = 2
    runner.wake = lambda: None
    before = runner._unconfirmed_rows, runner._unconfirmed_bytes, dict(runner._source_credit)
    runner.captured_progress()
    assert runner._source_overlap and runner._paused is not quantum_paused
    assert before == (runner._unconfirmed_rows, runner._unconfirmed_bytes, runner._source_credit)


def test_retired_capture_receipt_must_repeat_the_entire_confirmed_prefix():
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from test_checkpoint_control import case
    command, assignment, work, bounds = case()
    executor = DataflowWorkerExecutor(services=SimpleNamespace(bounds=bounds, store=SimpleNamespace(), assignment=assignment), mailbox=SimpleNamespace())
    saved = SimpleNamespace(capture_id=command['capture_id'], cut=SimpleNamespace(cut_id=identity('cut')),
                            assignment_epoch=command['assignment_epoch'])
    prefix = dict(inputs=[], outputs=[], output_positions=[])
    from demiflow.execution.contracts.local_boundary import decode_checkpoint_prefix
    executor._checkpoint_released = (saved, work, identity('commit'),
        decode_checkpoint_prefix(prefix, bounds=bounds), ((saved, work),))
    replies = []
    executor._emit_checkpoint_released = lambda *args: replies.append(args)
    receipt = dict(kind='receipt', cut_id=saved.cut.cut_id, capture_id=saved.capture_id,
        work_id=work.work_id, assignment_epoch=saved.assignment_epoch, commit_id=identity('commit'), next_prefix=prefix)
    executor.receive(receipt)
    assert replies == [(saved, work)]
    changed = deepcopy(receipt)
    changed['next_prefix']['output_positions'] = [dict(occurrence_id=identity('extra output'),
        partition_id=work.partition_id, output_port='main', end_output=1)]
    with pytest.raises(DataflowError, match='retired prefix'):
        executor.receive(changed)
    assert replies == [(saved, work)]
