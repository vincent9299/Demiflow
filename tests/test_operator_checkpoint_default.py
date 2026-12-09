"""Ordinary SDK entry and final live callbacks use the independent protocol."""
import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.seal.sealed_plans import load_execution_plan


@pytest.fixture(autouse=True)
def independent(monkeypatch):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from test_operator_checkpoint_finite_kernels import forbid_cuts
    forbidden = forbid_cuts(monkeypatch)
    monkeypatch.setattr(DataflowCheckpointCoordinator, '__init__', forbidden)


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_ordinary_run_requires_no_new_store_declaration(tmp_path, mode):
    flow = data.from_items([{'id': index} for index in range(6)])
    result = flow.run(directory=tmp_path / 'run',
        execution=ExecutionConfig(workers=1, partitions=1, worker_mode=mode))
    assert result.committed_output_rows == 6
    physical = load_execution_plan(result.run_ref.directory, result.action_id)['physical']
    assert physical.operator_checkpoint is not None
    journal = RunJournal(result.run_ref.directory)
    with journal._connection() as db:
        assert db.execute('SELECT count(*) FROM runtime_sources WHERE checkpoint_cut_key IS NOT NULL').fetchone() == (0,)
        assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)


def test_default_owner_refusal_cannot_fall_back_to_a_global_cut(tmp_path, monkeypatch):
    from demiflow.execution.compiler_support import capabilities
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    monkeypatch.setattr(capabilities, 'operator_checkpoint_unit_limits', lambda *args, **kwargs: None)
    with pytest.raises(DataflowError, match='original local owner proofs') as failed:
        data.range(1).run(directory=tmp_path / 'run',
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread'))
    assert failed.value.code == 'UNSUPPORTED_CAPABILITY'


def test_default_source_window_collects_native_batches_within_original_budget(tmp_path):
    import lance
    import pyarrow as pa
    from demiflow.execution.hosts.capacity import local_capacity_domain
    from test_host_domain_proofs import declaration

    expected = [dict(id=index, value=index * 2) for index in range(512)]
    uri = str(tmp_path / 'source.lance')
    lance.write_dataset(pa.Table.from_pylist(expected), uri)
    limits = dict(memory_bytes=1536 << 20, max_scratch_bytes=512 << 20,
        max_state_bytes=1 << 20, max_control_bytes=16 << 20,
        max_row_bytes=4096, max_batch_bytes=8192, timeout_s=90)
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=declaration(tmp_path)):
        with RunContext.start(tmp_path / 'run', limits=limits,
                execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
            rows = data.read_lance(uri, version=1, batch_size=256).select_columns(
                ['id', 'value']).take_all(max_rows=512, max_bytes=1 << 20)
            assert rows == expected
            physical = load_execution_plan(run.directory, 'action-1')['physical']
            assert physical.operator_checkpoint is not None
            assert run.limits['checkpoint_unconfirmed_rows'] == 4096
            # This original budget fits above 64, up to the 128 row target.
            # Keep that room for asynchronous coalescing without increasing
            # the source target, native scan batch or collector allowance.
            buffered = {unit['limits']['output_rows']
                for unit in physical.operator_checkpoint['units'].values()}
            assert len(buffered) == 1 and 64 < next(iter(buffered)) <= 128
    assert run._lease is None


@pytest.mark.parametrize('count, downstream', [(3, False), (65, False), (65, True)])
def test_final_live_callback_publishes_original_result_without_recreating_callback(tmp_path, monkeypatch, count, downstream):
    from demiflow.execution.action_driver import dataflow, operator_execution
    if count == 65:
        from demiflow.execution.worker import operator_plan
        limits = operator_plan.operator_checkpoint_limits
        def narrow(*args, **kwargs):
            return limits(*args, **{**kwargs, 'output_rows': 1})
        monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', narrow)
    def pipeline(observations):
        def callback(row):
            observations.append(row['id'])
            return row
        result = data.range(count).map(callback, execution='thread', concurrency=1)
        if downstream:
            result = result.select_columns(['id'])
        return result.take_all(max_rows=count, max_bytes=1 << 20)
    before = []
    publish = operator_execution._publish
    def interrupted(owner, heads, capacity):
        assert all(head['completion'] is not None for head in heads)
        raise RuntimeError('interrupt after independently final live callback')
    monkeypatch.setattr(operator_execution, '_publish', interrupted)
    config = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    with pytest.raises(RuntimeError, match='independently final live callback'):
        with RunContext.start(tmp_path / 'run', execution=config, limits={'timeout_s': 90}) as run:
            reference = run.ref
            pipeline(before)
    sealed = load_execution_plan(reference.directory, 'action-1')
    assert sealed['physical'].recovery == 'attempt_only'
    assert any(node.kernel.configuration.get('thread_attempt') for node in sealed['graph'].nodes)
    if downstream:
        assert [node.kernel.state for node in sealed['graph'].nodes if node.kernel.kind == 'SelectColumnsOp'] == ['none']
        from types import SimpleNamespace
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.planning.operator_checkpoints import validate_operator_checkpoint_topology
        changed = SimpleNamespace(**{**vars(sealed['physical']), 'recovery': 'resumable'})
        with pytest.raises(DataflowError, match='Opaque state progress'):
            validate_operator_checkpoint_topology(sealed['graph'], changed)
    assert before == list(range(count))
    monkeypatch.setattr(operator_execution, '_publish', publish)
    def forbidden(*args, **kwargs):
        raise AssertionError('Final live result was recompiled')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    after = []
    with RunContext.resume(reference, execution=config):
        assert pipeline(after) == [{'id': index} for index in range(count)]
    assert after == [] and before == list(range(count))


def test_partial_live_state_cannot_be_replaced_or_executed_on_resume(tmp_path):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    def pipeline(observations):
        def callback(row):
            observations.append(row['id'])
            if row['id'] == 2:
                raise RuntimeError('unfinished external mutable state')
            return row
        return data.range(6).map(callback, execution='thread', concurrency=1).take_all(max_rows=6, max_bytes=65536)
    config = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    before = []
    with pytest.raises(RuntimeError, match='unfinished external mutable state'):
        with RunContext.start(tmp_path / 'run', execution=config) as run:
            reference = run.ref
            pipeline(before)
    assert before == [0, 1, 2]
    after = []
    with pytest.raises(DataflowError, match='no complete independent result'):
        with RunContext.resume(reference, execution=config):
            pipeline(after)
    assert after == [] and before == [0, 1, 2]


@pytest.mark.parametrize('kind', ['limit', 'take'])
def test_attempt_only_callback_keeps_original_early_demand(tmp_path, kind):
    observations = []
    def callback(row):
        observations.append(row['id'])
        return row
    with RunContext.start(tmp_path / 'run', limits={'timeout_s': 30},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
        result = data.range(1000).map(callback, execution='thread', concurrency=1).select_columns(['id'])
        rows = result.take(1) if kind == 'take' else result.limit(1).take_all(max_rows=1, max_bytes=65536)
        assert rows == [{'id': 0}]
    assert 1 <= len(observations) < 1000


@pytest.mark.parametrize('scope', ['whole', 'batch'])
def test_attempt_only_output_keeps_native_write_protocol(tmp_path, scope):
    import lance
    import pyarrow as pa
    observations = []
    def callback(row):
        observations.append(row['id'])
        return row
    target = tmp_path / 'table.lance'
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 512 << 20, 'timeout_s': 60},
            execution=ExecutionConfig(workers=3, partitions=1, worker_mode='thread', batch_rows=2)):
        result = data.range(6).map(callback, execution='thread', concurrency=1).write_lance(
            str(target), mode='create', schema=pa.schema([('id', pa.int64())]), commit_scope=scope).run()
    assert result.committed_output_rows == 6
    saved = lance.dataset(str(target))
    assert sorted(saved.to_table().to_pylist(), key=lambda row: row['id']) == [{'id': i} for i in range(6)]
    assert saved.version == (3 if scope == 'batch' else 1)
    assert sorted(observations) == list(range(6))


def test_confirmed_opaque_output_is_not_permission_to_resume_mutable_state(tmp_path, monkeypatch):
    import json
    import time
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.worker import operator_plan
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    limits = operator_plan.operator_checkpoint_limits
    monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits',
        lambda *args, **kwargs: limits(*args, **{**kwargs, 'output_rows': 1}))
    def pipeline(observations):
        def callback(row):
            observations.append(row['id'])
            time.sleep(.02)
            return row
        return data.range(65).map(callback, execution='thread', concurrency=1).take_all(max_rows=65, max_bytes=1 << 20)
    pump = dataflow.DataflowExecution._pump_once
    interrupted = []
    def stop_after_original_output(owner, **kwargs):
        value = pump(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        opaque = {node.occurrence_id for node in owner._graph.nodes if node.kernel.state == 'nonrecoverable'}
        partial = [head for head in heads if head['candidate']['unit']['occurrence_id'] in opaque
            and head['completion'] is None and head['outputs']]
        if partial:
            interrupted.extend(partial)
            raise RuntimeError('interrupt after confirmed original opaque output')
        return value
    config = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    before = []
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', stop_after_original_output)
    with pytest.raises(RuntimeError, match='confirmed original opaque output'):
        with RunContext.start(tmp_path / 'run', execution=config, limits={'timeout_s': 60}) as run:
            reference = run.ref
            pipeline(before)
    assert interrupted and 0 < len(before) < 65
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', pump)
    after = []
    with pytest.raises(DataflowError, match='no complete independent result'):
        with RunContext.resume(reference, execution=config):
            pipeline(after)
    assert after == []


def test_original_round_trigger_settings_cannot_start_a_new_cut(tmp_path):
    with RunContext.start(tmp_path / 'run',
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread'),
            limits={'checkpoint_rows': 1, 'checkpoint_interval_ms': 1, 'timeout_s': 45}) as run:
        result = data.range(33).select_columns(['id']).run()
        assert result.committed_output_rows == 33
        assert len(run.journal.execution_commits('action-1')) == 1
