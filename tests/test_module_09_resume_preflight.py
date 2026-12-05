"""Malformed resume cannot change original source permission or saved occupancy."""
from copy import deepcopy
import threading

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.execution_shares import SourceWindowGrant, encode_source_window_grant
from demiflow.execution.worker.checkpoint_budget import CheckpointEntryBound, CheckpointOutputBound, WorkCheckpointWindow
from demiflow.execution.worker.checkpoint_window import CheckpointWindow
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.execution.worker.source_chunks import SourceWindowUse
from test_runtime_v3_x import make_bounds


def case():
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._condition = threading.Condition()
    runner.bounds = make_bounds(max_row_bytes=64)
    runner._work_binding = (PartitionWork('demiflow.partition_work.v1', 'b'*64, 'stage', 'p0', (), ()), 2)
    entry = CheckpointEntryBound(('source', None), 1, (CheckpointOutputBound('e'*64, 2, 128, 2),))
    spec = WorkCheckpointWindow('stage', 2, {entry.entry: entry}, 4, 10000, {})
    runner._checkpoint_window = CheckpointWindow(spec, wake=lambda: None,
        restore_cut_id='a'*64, max_row_bytes=64)
    runner._source_window = SourceWindowUse(bounds=runner.bounds, admit=lambda size: None)
    runner._source_splits = ('original-split',)
    runner._source_quantum, runner._source_live_quantum, runner._source_park_quantum = 3, 10, 2
    runner._observation_rows, runner._source_rows_since_cut = 3, 2
    runner._source_checkpoint_paused = runner._park_requested = runner._paused = True
    runner._checkpoint_wait_requested = runner._idle_sent = True
    runner._publication_overlap = runner._park_mode = False
    runner._checkpoint_wait_signature = ('original',)
    runner._cut, runner._sealed_cut = 'cut', 'sealed'
    runner._frame_metadata_bytes = 512
    runner._consumed_deliveries = {'delivery': 1}
    command = dict(kind='resume', work_id='b'*64, assignment_epoch=2,
        source_credit=encode_source_window_grant(SourceWindowGrant('1', 2, 128), bounds=runner.bounds),
        restored_output_holds={'restore_cut_id': 'a'*64, 'sequence': 1,
            'outputs': {'e'*64: {'rows': 1, 'deliveries': 1}}},
        durable_peers_live=True, observation_rows=4, publishing=True)
    return runner, command


def state(runner):
    values = {name: value for name, value in vars(runner).items()
              if name not in ('_condition', 'bounds', '_source_window', '_checkpoint_window')}
    window, source = runner._checkpoint_window, runner._source_window
    return (deepcopy(values), source.snapshot(), source._current, source._last,
        deepcopy(window._output_held), deepcopy(window._restored_outputs), window._restore_sequence)


@pytest.mark.parametrize('field,value', [('durable_peers_live', 1), ('observation_rows', True),
    ('observation_rows', -1), ('observation_rows', 2**63), ('publishing', 1),
    ('source_credit', {'rows': 2, 'bytes': 128})])
def test_late_invalid_field_cannot_apply_earlier_output_or_runner_changes(field, value):
    runner, command = case()
    before = state(runner)
    with pytest.raises(DataflowError):
        runner._resume_business({**command, field: value})
    assert state(runner) == before


@pytest.mark.parametrize('failure', ['changed_grant', 'metadata_capacity', 'wrong_output_cut', 'excess_output'])
def test_each_actual_owner_refusal_leaves_both_original_windows_unchanged(failure):
    runner, command = case()
    if failure == 'changed_grant':
        runner._source_window.install(SourceWindowGrant('1', 1, 64))
    elif failure == 'metadata_capacity':
        frame = FrameWorkspace(1, lambda _: None)
        runner._source_window._admit = lambda size: frame.claim('business', size)
    elif failure == 'wrong_output_cut':
        command['restored_output_holds']['restore_cut_id'] = 'f'*64
    else:
        command['restored_output_holds']['outputs']['e'*64] = {'rows': 100, 'deliveries': 100}
    before = state(runner)
    with pytest.raises(DataflowError):
        runner._resume_business(command)
    assert state(runner) == before


def test_valid_resume_adopts_both_original_windows_then_opens_same_runner():
    runner, command = case()
    runner._resume_business(command)
    assert runner._source_window.available() == (2, 128)
    assert runner._checkpoint_window._output_held['e'*64] == [1, 64, 1]
    assert runner._source_quantum == 10 and runner._observation_rows == 4
    assert runner._publication_overlap and not runner._paused and runner._cut is None
    # A source grant is not a checkpoint ACK, even when both share a resume.
    assert runner._consumed_deliveries == {'delivery': 1}
    assert runner._source_rows_since_cut == 0
    runner._source_window.accept_slice(1, 32)
    runner._resume_business(command)
    assert runner._source_window.available() == (1, 96)  # No replay replenishment.
    assert runner._checkpoint_window._output_held['e'*64] == [1, 64, 1]
