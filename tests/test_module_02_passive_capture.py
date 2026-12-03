"""Real SDK preview and explain use the compiler without admitting execution."""
import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import CapabilityReport
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.execution.pipeline.managed_native import capture_managed_pipeline, capture_pipeline
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.dataflow_policy import DEFAULT_LIMITS


def forbidden(*args, **kwargs):
    raise AssertionError('Passive construction acquired execution or called business code')


@pytest.fixture
def passive_only(monkeypatch):
    from demiflow.execution.action_driver import dataflow, services
    monkeypatch.setattr(RunContext, '__enter__', forbidden)
    monkeypatch.setattr(services, 'resolve_action_runtime', forbidden)
    monkeypatch.setattr(dataflow, 'snapshot_source', forbidden)
    monkeypatch.setattr(dataflow.DataflowExecution, 'start', forbidden)


@pytest.mark.parametrize('submission', [False, True])
def test_public_first_action_capture_keeps_original_graph_and_no_host(passive_only, submission):
    reached = []

    def entry():
        result = data.range(3).map(forbidden).take_all(max_rows=4, max_bytes=65536)
        reached.append(result)

    def configured_preview():
        with local_execution(worker_mode='thread', workers=2, batch_rows=7, block_size=7):
            return entry()

    observed = []
    if submission:
        captured = capture_managed_pipeline(entry, {}, limits=DEFAULT_LIMITS,
                                            on_compiled=observed.append)
        assert captured.submission['action_id'] == 'action-1'
        assert captured.submission['outputs'] == []
    else:
        captured = capture_pipeline(configured_preview, {}, on_compiled=observed.append)
        assert captured.submission is None
        assert captured.policy.max_active_workers == 2
    assert captured.kind == 'take_all' and captured.provider == 'local'
    assert [n.kernel.kind for n in captured.compiled.graph.nodes] == ['range', 'MapOp', 'take_all']
    assert len(observed) == 1 and not reached and not captured.entry_completed


def test_public_write_preview_retains_write_operator_without_target_io(passive_only, tmp_path):
    import pyarrow as pa
    from demiflow.lance.model import LanceWriteSpec
    target = tmp_path / 'not-created.lance'

    def entry():
        return data.range(3).write(LanceWriteSpec(str(target), mode='create',
            schema=pa.schema([('id', pa.int64())])), mode='create').run()

    captured = capture_managed_pipeline(entry, {}, limits=DEFAULT_LIMITS)
    assert captured.kind == 'run'
    assert [n.kernel.kind for n in captured.compiled.graph.nodes][-2:] == ['WriteOp', 'run']
    assert captured.submission['outputs'][0]['uri'] == str(target)
    assert not target.exists()


def test_executor_explain_keeps_real_compiler_without_a_run(passive_only):
    dataset = data.range(3).map(forbidden)
    report = dataset._executor.plan(dataset._source, dataset._plan, 'run')
    assert type(report) is CapabilityReport
