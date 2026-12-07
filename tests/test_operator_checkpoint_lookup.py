"""Pinned lookup results use original local heads without saving read handles."""
import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize('selected', [False, True])
def test_lookup_stateless_declaration_does_not_open_the_table(monkeypatch, selected):
    import lance
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    class MutablePredicate:
        def __call__(self, row): return True
        def snapshot_state(self): return {'count': 0}
        def restore_state(self, value): pass
    def forbidden(*args, **kwargs):
        raise AssertionError('Passive lookup declaration opened its table')
    monkeypatch.setattr(lance, 'dataset', forbidden)
    def spec(when):
        operation = data.from_items([]).map_lookup(
            {'uri': '/absent', 'version': 1}, on='id', when=when)._plan.operations[-1]
        return compile_kernel_spec(operation, program_ref=None,
            bounds=resolve_runtime_policy({}, {}, provider='local')[1])
    current = spec((lambda row: row['id'] != 1) if selected else None)
    assert current.state == 'none'
    assert current.configuration['execution_contract']['pending_image']['snapshot_pending'] is False
    mutable = spec(MutablePredicate())
    assert mutable.state == 'adapter'
    assert 'pending_image' not in mutable.configuration['execution_contract']


@pytest.mark.parametrize(('mode', 'selected'), [('thread', False), ('process', True)])
def test_confirmed_lookup_restores_original_results_without_reopening_table(
        tmp_path, monkeypatch, operator_store_capability, mode, selected):
    from pathlib import Path
    from demiflow.execution.action_driver import dataflow, operator_execution
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    import lance
    import pyarrow as pa
    uri = str(tmp_path / 'lookup.lance')
    lance.write_dataset(pa.table({'tenant': ['a', 'b', 'a'], 'id': [1, 1, 2],
        'value': ['A', 'B', 'C']}), uri)
    source = {'uri': uri, 'version': 1}
    original = [dict(tenant='a', id=n % 3, row=n) for n in range(8)]
    expected = [dict(row, matches=([{'value': 'A' if row['id'] == 1 else 'C'}]
        if row['id'] else [])) if not selected or row['row'] % 2 == 0 else row for row in original]
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Lookup recovery requested a global cut or recompiled its original plan')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    def pipeline():
        return data.from_items(original).map_lookup(source, on=['tenant', 'id'], columns=['value'],
            max_bytes=1024, concurrency=1,
            when=(lambda row: row['row'] % 2 == 0) if selected else None).take_all(
                max_rows=8, max_bytes=1 << 20)
    def interrupt(execution, heads, capacity):
        raise RuntimeError('interrupt after confirmed lookup results')
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    with pytest.raises(RuntimeError, match='confirmed lookup results'):
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 1536 << 20, 'max_scratch_bytes': 512 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(operator_execution, '_publish', interrupt)
                pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
        assert not finalizer.is_alive()
    assert run._lease is None
    Path(source['uri']).rename(tmp_path / 'original-lookup.lance')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution) as resumed:
        assert pipeline() == expected
        assert resumed.journal.execution_commits('action-1')[-1]['status'] == 'acked'
