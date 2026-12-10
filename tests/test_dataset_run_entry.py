"""The public Dataset entry preserves real run identity and recovery authority."""
from dataclasses import replace
import json
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig, RunRef
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.run_context import RunContext, current_run
from test_operator_checkpoint_execution import operator_store_capability


def test_user_sdk_exposes_dataset_run_without_internal_context_lifecycle():
    import demiflow
    import demiflow.execution as execution
    import demiflow.pipeline as pipeline
    from demiflow.forge.runtime.context.sdk import build_reference, select_apis
    from demiflow.forge.schema import ForgeError
    internal = ('RunContext', 'current_run', 'PipelineBackend', 'PipelineBundleRef',
        'PipelineExecutionEnvironment', 'PipelineExecutionTarget', 'PipelineRunObservation',
        'PipelineRunObserver', 'PipelineRunReadiness', 'PipelineRunRequest', 'PipelineRunResult',
        'PlatformRuntimeIdentity', 'BundlePackages', 'RUNTIME_PACKAGE_PATH',
        'load_bundle_packages', 'prepare_candidate_environment', 'backend_for',
        'inspect_pipeline_run_readiness')
    for name in internal:
        assert name not in execution.__all__ and name not in dir(execution)
        with pytest.raises(AttributeError):
            getattr(execution, name)
    for name in (*internal, 'Pipeline'):
        assert name not in demiflow.__all__ and name not in dir(demiflow)
        with pytest.raises(AttributeError):
            getattr(demiflow, name)
    assert pipeline.__all__ == ['PipelineProgram', 'ResourceAPI']
    assert not hasattr(pipeline, 'Pipeline')
    from demiflow.pipeline.core import Pipeline
    assert not hasattr(Pipeline, 'run')
    assert callable(Pipeline._execute_program)
    assert demiflow.PipelineProgram is pipeline.PipelineProgram
    reference = build_reference()
    for name in ('run', 'take', 'take_all', 'materialize', 'iter_rows', 'iter_batches'):
        selected, = select_apis(reference, api='demiflow.data:Dataset.' + name)
        assert selected['documentation'].strip()
    for name in internal:
        with pytest.raises(ForgeError):
            select_apis(reference, api='demiflow.execution:' + name)


@pytest.fixture
def independent(monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    from test_operator_checkpoint_finite_kernels import forbid_cuts
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    forbid_cuts(monkeypatch)


def test_internal_program_dispatch_uses_only_its_admitted_driver(tmp_path, monkeypatch, independent):
    from demiflow.pipeline.core import Pipeline, PipelineExecution
    from demiflow.execution.pipeline.local_kernel import current_dataset_executor
    cfg = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    results = []
    class Program:
        def run(self, ctx):
            results.append(ctx.data.range(2).run())
            results.append(data.range(3).run())
    program = Pipeline('fixture', 'fixture', Program(), PipelineExecution('portable'))
    def forbidden(*args, **kwargs):
        raise AssertionError('Program dispatcher created or rebound a run')
    with RunContext.start(tmp_path/'managed', execution=cfg) as run:
        executor = run.default_executor
        monkeypatch.setattr(RunContext, 'start', forbidden)
        monkeypatch.setattr(executor, 'bind_declaration_scope', forbidden)
        with pytest.raises(RecoveryContractError, match='owning active Driver'):
            program._execute_program(dataset_executor=object())
        program._execute_program(dataset_executor=executor)
        # Dataset actions may already have borrowed this exact port; repeat
        # dispatch must not replace that binding or start another lifetime.
        program._execute_program(dataset_executor=executor)
        assert [result.action_id for result in results] == ['action-1', 'action-2', 'action-3', 'action-4']
        assert all(result.run_ref == run.ref for result in results)
        assert current_dataset_executor() is executor
    with pytest.raises(RecoveryContractError, match='owning active Driver'):
        program._execute_program(dataset_executor=executor)
    assert len(results) == 4 and current_run() is None
    assert current_dataset_executor() is None


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_public_new_run_is_durable_and_never_guesses_resume(tmp_path, independent, mode):
    flow = data.from_items([{'id': i} for i in range(4)])
    cfg = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    first = flow.run(directory=tmp_path/'first', execution=cfg)
    second = flow.run(directory=tmp_path/'second', execution=cfg)
    assert first.run_ref != second.run_ref
    assert first.committed_output_rows == second.committed_output_rows == 4
    assert flow._executor._last_metadata.run_ref == second.run_ref
    journal = RunJournal(first.run_ref.directory)
    assert journal.recovery_identity()['execution'] == cfg.durable_value()
    assert journal.execution_status()['status'] == 'succeeded'
    with pytest.raises(RecoveryContractError, match='already exists'):
        flow.run(directory=tmp_path/'first', execution=cfg)
    with pytest.raises(RecoveryContractError, match='completed run'):
        flow.run(resume=first)
    assert journal.execution_status()['attempt'] == 1
    assert current_run() is None and flow._executor.execution_binding is None


@pytest.mark.parametrize('mode,selection', [('thread', 'reference'), ('process', 'directory')])
def test_public_resume_uses_original_confirmed_rows_and_configuration(
        tmp_path, monkeypatch, independent, mode, selection, execution=None):
    from demiflow.execution.action_driver import dataflow
    from test_operator_checkpoint_state import hold_source_after
    # Final physical window metadata must fit even with a longer original
    # material path; do not rely on a short temporary directory's spare bytes.
    tmp_path = tmp_path / ('original-selection-' * 6)
    tmp_path.mkdir()
    audit = str(tmp_path/'original-calls.jsonl')
    def paid(row):
        import json
        import uuid
        original = dict(id=row['id'], answer=uuid.uuid4().hex)
        with open(audit, 'a') as out:
            out.write(json.dumps(original) + '\n')
        return original
    def flow():
        return data.from_items([{'id': i} for i in range(8)]).map(paid)
    pump, confirmed = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'MapOp']
        with owner._action.context.journal._connection() as db:
            head = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "json_extract(head,'$.candidate.unit.occurrence_id')=? AND "
                "json_extract(head,'$.inputs[0].completed[0][1]')>0 AND "
                "json_extract(head,'$.completion') IS NULL", (occurrence,)).fetchone()
        if head:
            confirmed.append(json.loads(head[0]))
            raise RuntimeError('original infrastructure interruption')
        return result
    release = hold_source_after(monkeypatch, 2, max_grant_rows=2)
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    cfg = execution or ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    with pytest.raises(RuntimeError, match='original infrastructure interruption') as caught:
        flow().run(directory=tmp_path/'run', execution=cfg)
    reference = caught.value.run_ref
    assert reference.directory == str(tmp_path/'run')
    assert any(reference.run_id in note for note in caught.value.__notes__)
    journal = RunJournal(reference.directory)
    identity = journal.recovery_identity()
    assert journal.execution_status()['attempt'] == 1
    before = [json.loads(row) for row in Path(audit).read_text().splitlines()]
    with pytest.raises(RecoveryContractError, match='identity does not match'):
        flow().run(resume=replace(reference, run_id='different'))
    with pytest.raises(RecoveryContractError, match='configuration changed'):
        flow().run(resume=reference, execution=replace(cfg, workers=2))
    assert journal.execution_status()['attempt'] == 1
    release()
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', pump)
    def forbidden(*args, **kwargs):
        raise AssertionError('Resume recompiled the original physical plan')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    result = flow().run(resume=reference if selection == 'reference' else tmp_path/'run')
    assert result.run_ref == reference and result.action_id == 'action-1'
    assert result.committed_output_rows == 8 and result.completion == 'source_exhausted'
    assert journal.execution_status()['attempt'] == 2
    assert journal.recovery_identity() == identity
    after = [json.loads(row) for row in Path(audit).read_text().splitlines()]
    for start, end in confirmed[0]['inputs'][0]['completed']:
        for index in range(start, end):
            assert [row for row in after if row['id'] == index] == [row for row in before if row['id'] == index]
    assert sorted(row['id'] for row in after) == list(range(8))
    assert current_run() is None


def test_capture_run_settings_remain_passive_and_conflicts_are_rejected(tmp_path, monkeypatch):
    from demiflow.execution.pipeline.managed_native import capture_pipeline
    def forbidden(*args, **kwargs):
        raise AssertionError('Pure capture touched execution or saved history')
    monkeypatch.setattr(RunContext, '__enter__', forbidden)
    monkeypatch.setattr(RunJournal, 'recovery_identity', forbidden)
    cfg = ExecutionConfig(workers=1, partitions=2, worker_mode='process', batch_rows=3)
    captured = capture_pipeline(lambda: data.range(3).run(execution=cfg, resume=tmp_path/'missing'), {})
    assert captured.kind == 'run'
    assert captured.policy.max_active_workers == 1 and captured.policy.default_partitions == 2
    assert not list(tmp_path.iterdir())
    with pytest.raises(RecoveryContractError, match='capture configuration'):
        capture_pipeline(lambda: data.range(3).run(execution=cfg), {}, execution=replace(cfg, workers=2))


@pytest.mark.parametrize('arguments,error', [
    ({'execution': {}}, TypeError), ({'resume': True}, TypeError),
    ({'directory': ''}, ValueError), ({'resume': ''}, ValueError),
    ({'resume': RunRef(None, 'original')}, ValueError),
    ({'directory': 'new', 'resume': 'old'}, ValueError),
])
def test_invalid_selection_precedes_run_creation(monkeypatch, arguments, error):
    def forbidden(*args, **kwargs):
        raise AssertionError('Invalid selection created a run')
    monkeypatch.setattr(RunContext, '__enter__', forbidden)
    with pytest.raises(error):
        data.range(1).run(**arguments)


def test_missing_resume_never_creates_a_directory(tmp_path):
    with pytest.raises(RecoveryContractError, match='no original run'):
        data.range(1).run(resume=tmp_path/'missing')
    assert not (tmp_path/'missing').exists()


def test_business_failure_preserves_exception_and_reference_without_retry(tmp_path, independent):
    def fail_business(row):
        raise ValueError('original business error')
    with pytest.raises(ValueError, match='original business error') as caught:
        data.range(2).map(fail_business).run(directory=tmp_path/'failed',
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread'))
    journal = RunJournal(caught.value.run_ref.directory)
    assert journal.recovery_identity()['run_id'] == caught.value.run_ref.run_id
    assert journal.execution_status()['attempt'] == 1
    assert current_run() is None


def test_original_implicit_configuration_is_used_without_new_options(tmp_path):
    flow = data.range(3)
    original = flow._executor.execution_config
    result = flow.run(directory=tmp_path/'implicit')
    assert result.committed_output_rows == 3
    assert RunJournal(result.run_ref.directory).recovery_identity()['execution'] == original.durable_value()
    assert flow._executor.execution_binding is None


def test_managed_actions_keep_their_original_owner_and_sequence(tmp_path, independent):
    cfg = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    with RunContext.start(tmp_path/'managed', entry_identity='managed-entry', execution=cfg) as run:
        first = data.range(2).run(execution=cfg)
        second = data.range(3).run()
        assert first.run_ref == second.run_ref == run.ref
        assert (first.action_id, second.action_id) == ('action-1', 'action-2')
        with pytest.raises(RecoveryContractError, match='active managed entry'):
            data.range(1).run(directory=tmp_path/'wrong')
        assert run.position == 2 and not (tmp_path/'wrong').exists()
    with pytest.raises(RecoveryContractError, match='owning managed entry'):
        data.range(2).run(resume=first)
def test_run_capture_uses_declared_memory_without_starting_image_work(tmp_path, monkeypatch):
    from demiflow.collect.image_resize import EncodeImage
    from demiflow.execution.host.inspection import capture_managed_pipeline
    from demiflow.execution.host.control import DEFAULT_LIMITS, host_native_limits
    from demiflow.execution.pipeline.run_context import RunContext

    def forbidden(*args, **kwargs):
        raise AssertionError('Pure capture started a run or image computation')
    monkeypatch.setattr(RunContext, 'start', forbidden)
    monkeypatch.setattr(EncodeImage, '__call__', forbidden)
    target = tmp_path / 'uncreated.lance'
    def entry():
        return (data.from_items([{'raw': b'unread'}])
            .map(EncodeImage(column='raw', output='image', profile='oriented_white_bicubic_v1',
                max_side=17, max_bytes=65536, memory_bytes=256 << 20), execution='thread')
            .select_columns(['image']).write_lance(str(target), mode='create').run())
    limits = {**DEFAULT_LIMITS, 'memory_bytes': 1 << 30}
    captured = capture_managed_pipeline(entry, {}, limits=limits,
        inherited_native_resources=host_native_limits(limits))
    assert captured.compiled.graph.nodes and not target.exists()
    with pytest.raises(ValueError, match='RESOURCE_INFEASIBLE'):
        capture_managed_pipeline(entry, {}, limits=DEFAULT_LIMITS,
            inherited_native_resources=host_native_limits(DEFAULT_LIMITS))
