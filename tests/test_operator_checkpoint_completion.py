"""Actual independent receipts gate the existing natural completion proof."""
import pytest

from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_operator_checkpoint_remote import independent_unfused
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize('direction', ['inputs', 'outputs'])
def test_changed_natural_prefix_cannot_override_durable_unit_receipts(
        tmp_path, monkeypatch, operator_store_capability, direction):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint import operator_completion
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    original, changed = operator_completion.validate_operator_completion, []
    def corrupt(**kwargs):
        if not changed:
            frontiers = thaw_json(kwargs['frontiers'])
            for doc in frontiers.values():
                items = doc['exact_coverage']['prefix'][direction]
                if items and items[0]['rows']:
                    items[0]['rows'] -= 1
                    items[0]['through_route'] -= 1
                    changed.append(True)
                    kwargs['frontiers'] = frontiers
                    break
        return original(**kwargs)
    monkeypatch.setattr(operator_completion, 'validate_operator_completion', corrupt)
    with pytest.raises(DataflowError, match='independently confirmed original ranges'):
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 60,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=ExecutionConfig(workers=3, partitions=1, worker_mode='thread')):
            data.range(3).select_columns(['id']).take_all(max_rows=10, max_bytes=1048576)
    assert changed == [True]


@pytest.mark.parametrize('durability', ['ephemeral', 'durable'])
def test_long_forward_run_keeps_no_legacy_per_delivery_checkpoint_history(
        tmp_path, monkeypatch, operator_store_capability, durability):
    import time
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from test_checkpoint_window_sdk import separated
    separated(monkeypatch, durability)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    original, observations = WorkerGraphRunner._remember_checkpoint_block, []
    def observe(runner, payload, **kwargs):
        result = original(runner, payload, **kwargs)
        observations.append(len(runner._consumed_deliveries) + sum(len(values) for table in
            (runner._checkpoint_input_blocks, runner._checkpoint_output_blocks) for values in table.values()))
        return result
    monkeypatch.setattr(WorkerGraphRunner, '_remember_checkpoint_block', observe)
    pump, material, sampled = dataflow.DataflowExecution._pump_once, [], [0.0]
    def observe_material(owner, **kwargs):
        result = pump(owner, **kwargs)
        if durability == 'durable' and time.monotonic() - sampled[0] >= .25:
            sampled[0] = time.monotonic()
            with owner._action.context.journal._connection() as db:
                frames, = db.execute('SELECT count(*) FROM runtime_dataflow_objects o '
                    'JOIN runtime_dataflow_staging s ON s.reservation_id=o.charge_id '
                    "WHERE json_extract(s.publication,'$.media_type')='application/x-demiflow-record-frames-v1'").fetchone()
                receipts, = db.execute('SELECT count(*) FROM runtime_dataflow_staging '
                    'WHERE operator_delivery_id IS NOT NULL').fetchone()
            material.append((frames, receipts))
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', observe_material)
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 150,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=3, partitions=1, worker_mode='thread')):
        assert data.range(41).select_columns(['id']).take_all(max_rows=50, max_bytes=1048576) == [
            {'id': index} for index in range(41)]
    assert len(observations) >= 41 and max(observations) == 0
    if durability == 'durable':
        # These bounds allow several collector/compaction pages to lag the
        # two-row source window. End-of-run cleanup cannot satisfy this check.
        assert len(material) > 10 and 0 < max(row[0] for row in material) <= 16
        assert 0 < max(row[1] for row in material) <= 32


@pytest.mark.parametrize('consumed', [80, 100, 101])
def test_final_publication_requires_edge_conservation_not_matching_versions(consumed):
    from types import SimpleNamespace
    from demiflow.execution.checkpoint.operator_publication import validate_final_inputs
    from demiflow.execution.contracts.operator_checkpoint import operator_unit_id
    from test_operator_checkpoint_contract import manifest, unit
    from test_runtime_v3_x import make_bounds
    bounds = make_bounds()
    first = manifest(version=9, expected=8, output=((0, 100),))
    first['inputs'] = []
    first['completion'] = dict(reason='input_exhausted', evidence_refs=[])
    second = manifest(version=12, expected=11)
    second['candidate']['unit'] = unit('consumer')
    second['outputs'] = []
    second['completion'] = dict(reason='input_exhausted', evidence_refs=[])
    second['inputs'] = [dict(stream=first['outputs'][0]['stream'], input_port='main',
        represented=((0, consumed),), completed=((0, consumed),), pending=())]
    assert first['candidate']['version'] != second['candidate']['version']
    graph = SimpleNamespace(edges=(SimpleNamespace(edge_id='out', producer='operator',
        consumer='consumer', output_port='main'),))
    if consumed == 100:
        validate_final_inputs((first,second),graph=graph,bounds=bounds)
        second['inputs'][0].update(completed=((0,80),), pending=((80,100),))
        with pytest.raises(DataflowError, match='pending input'):
            validate_final_inputs((first,second),graph=graph,bounds=bounds)
    else:
        with pytest.raises(DataflowError, match='unconsumed original output range'):
            validate_final_inputs((first,second),graph=graph,bounds=bounds)
