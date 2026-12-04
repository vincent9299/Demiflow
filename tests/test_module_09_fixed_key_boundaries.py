"""Fixed-source control failures do not reach algorithm or terminal effects."""
from types import SimpleNamespace as NS

import pyarrow as pa
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.key_exclusion import FixedKeyExclusion


def runner_for_scan(*, track=True):
    runner = NS(_finished=set(), services=NS(check_stop=lambda: None),
        _before_source_read=lambda: True, _track_input_progress=track,
        _source_window=NS(available=lambda: (1, 1024), accept_slice=lambda *args: None),
        bounds=NS(max_output_rows=1, max_batch_bytes=1024), _source_overlap=True,
        _metrics={key: dict(rows_output=0, **({'rows_input': 0} if track else {}))
                  for key in ('l', 'r', 'p', 'x', 't')},
        _dirty_metrics=set(), _source_rows_since_cut=0, _terminal_rows=0)
    runner._check_metric = WorkerGraphRunner._check_metric
    runner._next_metric = WorkerGraphRunner._next_metric.__get__(runner)
    runner._note_input = WorkerGraphRunner._note_input.__get__(runner)
    return runner


@pytest.mark.parametrize('occurrence,field', [('r', 'rows_output'), ('p', 'rows_output'),
    ('x', 'rows_input'), ('p', 'rows_input')])
def test_scan_overflow_rejects_before_algorithm_push_or_other_metric_changes(occurrence, field):
    runner = runner_for_scan()
    runner._metrics[occurrence][field] = 2**63 - 1
    calls = []
    owner = FixedKeyExclusion(('l', 'r', 'p', 'x', 't'), {},
        {'r': NS(advance=lambda *args: ((0, 0, pa.table({'k': [1]})), 1, 8))},
        NS(push=lambda *args: calls.append(args)))
    before = {key: dict(value) for key, value in runner._metrics.items()}
    with pytest.raises(DataflowError, match='int63'):
        owner.step(runner)
    assert runner._metrics == before and not calls and not runner._dirty_metrics


def test_disabled_input_observation_still_accounts_original_key_outputs():
    runner = runner_for_scan(track=False)
    calls = []
    owner = FixedKeyExclusion(('l', 'r', 'p', 'x', 't'), {},
        {'r': NS(advance=lambda *args: ((0, 0, pa.table({'k': [1]})), 1, 8))},
        NS(push=lambda *args: calls.append(args)))
    assert owner.step(runner) == 1
    assert calls and runner._metrics['r']['rows_output'] == runner._metrics['p']['rows_output'] == 1
    assert all('rows_input' not in value for value in runner._metrics.values())


def test_selected_output_overflow_precedes_any_terminal_admission():
    runner = runner_for_scan()
    runner._metrics['x']['rows_output'] = 2**63 - 1
    runner._accept_arrow_result = lambda *args, **kwargs: pytest.fail('overflow reached terminal')
    owner = FixedKeyExclusion(('l', 'r', 'p', 'x', 't'), {}, {}, None)
    owner.selection = iter([(pa.array([0]), pa.table({'k': [1]}), 1)])
    with pytest.raises(DataflowError, match='int63'):
        owner.step(runner)
    assert runner._metrics['x']['rows_output'] == 2**63 - 1


def test_scan_eof_retains_failed_close_before_finishing_original_source():
    runner = runner_for_scan()
    closes, finished = [], []
    def close():
        closes.append(True)
        if len(closes) == 1:
            raise RuntimeError('original scan remains active')
    scan = NS(advance=lambda *args: None, close=close)
    owner = FixedKeyExclusion(('l', 'r', 'p', 'x', 't'), {'l': 'split'}, {'l': scan}, None)
    runner._finish_source_split = lambda *args: finished.append(args)
    with pytest.raises(RuntimeError, match='scan remains active'):
        owner.step(runner)
    assert owner.scans == {'l': scan} and not finished
    assert owner.step(runner) == 1
    assert not owner.scans and finished == [('split', 'l')] and len(closes) == 2
