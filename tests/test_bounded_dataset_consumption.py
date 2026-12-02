"""D09 through the public Dataset API, original runtime, and run journal."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import sys

import pyarrow as pa
import pytest

from demiflow import data
from demiflow.data.dataset import Dataset
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.pipeline.run_context import RunContext


def test_take_supports_original_batch_formats_and_never_starts_zero_limit_source(tmp_path):
    def fail_if_called(row):
        raise AssertionError('zero-row preview ran an upstream UDF')

    with RunContext.start(tmp_path / 'run') as run, _local_execution(
            workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        source = data.range(7)
        assert source.map(fail_if_called).take(0, format='pyarrow').num_rows == 0
        assert source.take(2) == [{'id': 0}, {'id': 1}]
        assert source.take(2, format='default')['id'].tolist() == [0, 1]
        assert source.take(2, format='numpy')['id'].tolist() == [0, 1]
        assert source.take(2, format='pandas')['id'].tolist() == [0, 1]
        arrow = source.take(2, format='pyarrow')
        assert isinstance(arrow, pa.Table) and arrow.to_pylist() == [{'id': 0}, {'id': 1}]
        assert run.journal.execution_action('action-6')['declaration']['kind'] == 'take'
        assert run.journal.execution_action('action-6')['declaration']['arguments'] == {
            'limit': 2, 'format': 'pyarrow'}
        assert run.journal.execution_action('action-2')['declaration']['arguments'] == {'limit': 2}
        assert 'take' in run.journal.execution_commits('action-6')[-1]['receipts']


def test_complete_limit_requires_eoi_and_byte_limit_applies_to_real_result(tmp_path):
    with RunContext.start(tmp_path / 'exact') as run, _local_execution(
            workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        source = data.range(3).map(lambda row: row)
        assert source.take_all(max_rows=3, max_bytes=65536) == [{'id': 0}, {'id': 1}, {'id': 2}]
        action = run.journal.execution_action('action-1')
        assert action['declaration']['arguments'] == {'max_rows': 3, 'max_bytes': 65536}
        assert action['result'] is not None
        assert run.journal.execution_status()['status'] == 'running'
        assert data.range(0).take_all(max_rows=0, max_bytes=sys.getsizeof([])) == []

    with pytest.raises(ValueError, match='take_all limit of 2 rows'), RunContext.start(
            tmp_path / 'row-overflow') as run, _local_execution(
                workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        try:
            data.range(3).map(lambda row: row).take_all(max_rows=2, max_bytes=65536)
        finally:
            assert run.journal.execution_action('action-1')['result'] is None

    for name, count, maximum in [('empty', 0, sys.getsizeof([]) - 1), ('nonempty', 1, 1024)]:
        with pytest.raises(DataflowError, match='bounded terminal window'), RunContext.start(
                tmp_path / name), _local_execution(
                    workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
            data.range(count).map(lambda row: {'payload': b'a' * 8192}).take_all(
                max_rows=count, max_bytes=maximum)


def test_run_output_row_limit_is_stricter_than_the_user_limit(tmp_path):
    with pytest.raises(DataflowError, match='output row budget|disk/row budget') as failure, RunContext.start(
            tmp_path / 'run-cap', limits={'max_output_rows': 2}), _local_execution(
                workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        data.range(3).take_all(max_rows=4, max_bytes=65536)
    assert failure.value.code == 'BUDGET_EXCEEDED'


def test_formatted_projection_failure_never_returns_a_public_success(tmp_path, monkeypatch):
    from demiflow.execution.outputs import terminals

    def fail_conversion(*args, **kwargs):
        raise ArithmeticError('injected projection error')

    monkeypatch.setattr(terminals, '_convert_batch', fail_conversion)
    with pytest.raises(ArithmeticError, match='injected projection error'), RunContext.start(
            tmp_path / 'convert') as run, _local_execution(
                workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        try:
            data.range(2).take(2, format='pyarrow')
        finally:
            assert run.journal.execution_action('action-1')['result'] is None



def test_public_arguments_reject_before_binding_an_action(tmp_path):
    with RunContext.start(tmp_path / 'run') as run, _local_execution(
            workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        rows = data.range(1)
        for value in (True, 1.25, -1, "2"):
            with pytest.raises(ValueError):
                rows.take(value)
            with pytest.raises(ValueError):
                rows.take_all(max_rows=value, max_bytes=4096)
        with pytest.raises(ValueError, match='format'):
            rows.take(1, format='list')
        with pytest.raises(ValueError, match='max_bytes'):
            rows.take_all(max_rows=1, max_bytes=0)
        with pytest.raises(TypeError, match='max_rows'):
            rows.take_all()
        assert run.journal.execution_action('action-1') is None
    assert not hasattr(Dataset, 'take_batch')
    assert not hasattr(Dataset, 'collect_summary')


def test_explain_aggregate_uses_the_graph_without_source_or_live_action(monkeypatch):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.executors.dataflow_api import explain_dataset

    def forbidden(*args, **kwargs):
        pytest.fail('capability report entered a live action or opened the row source')

    source = data.from_iter(forbidden).count()
    monkeypatch.setattr(dataflow, 'make_driver_services', forbidden)
    report = explain_dataset(source._source, source._plan, provider='local', options={})
    assert not report.supported and report.reasons == ('unresolved: source facts missing', 'unresolved: source access domains unavailable')
    assert report.recovery == 'checkpoint' and report.required_profiles


@pytest.mark.parametrize('retired', ['take_batch', 'collect_summary', 'take_all'])
def test_retired_unconfirmed_consumption_is_rejected_before_driver(tmp_path, monkeypatch, retired):
    from demiflow.execution.action_driver import dataflow

    with pytest.raises(KeyboardInterrupt), RunContext.start(tmp_path / 'old') as run:
        run_ref = run.ref
        run.journal.bind_execution_action(run.fence, 'action-1', {
            'kind': retired, 'arguments': {'limit': 1}})
        raise KeyboardInterrupt

    def fail_if_activated(*args, **kwargs):
        pytest.fail('retired action entered driver services')

    monkeypatch.setattr(dataflow, 'make_driver_services', fail_if_activated)
    with pytest.raises(RecoveryContractError, match='only as an original confirmed result'), RunContext.resume(
            run_ref) as run, _local_execution(
                workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        data.range(1).take_all(max_rows=1, max_bytes=65536)
