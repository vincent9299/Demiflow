"""Original training and model transactions over independent row versions."""
import pytest

from test_operator_checkpoint_execution import operator_store_capability
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from training_capacity import managed_training_capacity
from training_action_programs import answer_steps
from test_training_dataset_action import (
    recipe, positive,
    test_two_model_steps_share_one_fit_across_dataset_actions,
    test_managed_trainer_runs_in_an_allocated_process,
    test_duplicate_input_rows_are_each_answered,
    test_unreachable_budget_is_rejected_before_managed_allocation,
    test_managed_native_checkpoint_reconciliation_runs_in_cpu_unit,
)


@pytest.fixture(autouse=True)
def independent_training(monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Training requested a common checkpoint cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)


def _derived_predictions(root):
    from demiflow import data
    train = data.read_lance(str(root / 'train.lance'), version=1).filter(positive)
    models = train.fit(recipe=recipe()).select(steps=[1, 3])
    return answer_steps(data.from_items([{'x': 7}, {'x': 8}]), models).write_lance(
        str(root / 'scores.lance'), mode='create')


@pytest.mark.parametrize('boundary', ['fixed_input', 'final_heads'])
def test_derived_training_cold_resume_reuses_original_input_and_model(
        tmp_path, monkeypatch, boundary, execution=None):
    import lance
    import pyarrow as pa
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.training_deployment import TrainingDeployment
    from demiflow.execution.checkpoint import fit_inputs
    from demiflow.execution.action_driver import operator_execution
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_training_domain import Provider, setup_request
    lance.write_dataset(pa.table({'x': [0, 1, 2]}), str(tmp_path / 'train.lance'))
    _, binding = setup_request(tmp_path)
    provider = Provider()
    deployment = TrainingDeployment('project', binding, provider)
    reached = []
    original_input = fit_inputs.publish_independent_training_input
    original_publish = operator_execution._publish
    def fail_after_input(*args, **kwargs):
        result = original_input(*args, **kwargs)
        reached.append(result)
        raise RuntimeError('interrupt after independent fixed input ACK')
    def fail_before_final(*args, **kwargs):
        reached.append(True)
        raise RuntimeError('interrupt before independent final publication')
    if boundary == 'fixed_input':
        monkeypatch.setattr(fit_inputs, 'publish_independent_training_input', fail_after_input)
    else:
        monkeypatch.setattr(operator_execution, '_publish', fail_before_final)
    with pytest.raises(RuntimeError, match='interrupt (after|before) independent'):
        with RunContext.start(tmp_path / 'run', training=deployment, execution=execution) as run:
            reference = run.ref
            _derived_predictions(tmp_path).run()
    assert len(reached) == 1
    assert len(provider.sends) == int(boundary == 'final_heads')
    monkeypatch.setattr(fit_inputs, 'publish_independent_training_input', original_input)
    monkeypatch.setattr(operator_execution, '_publish', original_publish)
    from demiflow.execution.action_driver import dataflow
    def forbidden_compile(*args, **kwargs):
        raise AssertionError('Cold training recovery recompiled its original plan')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden_compile)
    if boundary == 'final_heads':
        original_binding = RunJournal.source_binding
        def wrong_model(journal, key, **kwargs):
            value = original_binding(journal, key, **kwargs)
            return {'model_digest': 'f' * 64} if isinstance(value, dict) and set(value) == {'model_digest'} else value
        with monkeypatch.context() as changed:
            changed.setattr(RunJournal, 'source_binding', wrong_model)
            with pytest.raises(DataflowError, match='model binding differs'):
                with RunContext.resume(reference, training=deployment, execution=execution):
                    _derived_predictions(tmp_path).run()
        assert len(provider.sends) == 1
    with RunContext.resume(reference, training=deployment, execution=execution) as resumed:
        _derived_predictions(tmp_path).run()
        if boundary == 'fixed_input':
            _check_fixed_input_receipts(resumed)
    assert len(provider.sends) == 1
    assert next(iter(provider.jobs.values()))[0].inputs['train'].rows == 2
    target = lance.dataset(str(tmp_path / 'scores.lance'))
    assert target.version == 1
    assert sorted((row['step'], row['x']) for row in target.to_table().to_pylist()) == [
        (1, 7), (1, 8), (3, 7), (3, 8)]
    if boundary == 'fixed_input':
        uri, version = reached[0]
        assert version == 1 == lance.dataset(uri).version


def _check_fixed_input_receipts(run):
    """Original native bytes are readable; changed input identity is refused."""
    from copy import deepcopy
    from hashlib import sha256
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.execution.outputs.write_history import confirmed_private_artifact_reference
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    bounds = load_execution_plan(run.directory, 'action-1')['physical'].bounds
    page = run.journal.native_recovery_material_page(run.fence, kind='private_artifacts', bounds=bounds)
    assert page['next_after'] is None
    checked = set()
    for row in page['items']:
        commit_id = row['commit_id'] or row.get('reference_commit_id')
        if commit_id is None:
            continue
        commit = run.journal.execution_commit(commit_id)
        scope = run.journal.native_recovery_commit_scope(run.fence, commit['action_id'], bounds=bounds)
        declaration = scope['declaration']
        if declaration.get('kind') != 'fixed_dataset':
            continue
        raw = (run.directory / row['path']).read_bytes()
        assert confirmed_private_artifact_reference(row, declaration=declaration, commit=commit, bounds=bounds) == dict(
            path=row['path'], bytes=len(raw), sha256=sha256(raw).hexdigest())
        checked.add('ipc' if row['path'].endswith('.arrow') else 'marker')
        for field, value in [('source', 'f' * 64), ('input', 'f' * 64), ('target', '/foreign')]:
            changed = deepcopy(declaration)
            changed[field] = value
            with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
                confirmed_private_artifact_reference(row, declaration=changed, commit=commit, bounds=bounds)
    assert checked == {'ipc', 'marker'}


def test_partial_answers_are_reused_after_recovery_and_no_row_is_answered_twice(tmp_path, monkeypatch):
    from dataclasses import replace
    import json
    import threading
    import lance
    import pyarrow as pa
    from demiflow import data
    from demiflow.execution import ExecutionConfig
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.training_deployment import TrainingDeployment
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.worker.finite_input import FiniteInputDrain
    from test_operator_checkpoint_finite_reader import force_original_finite_edges
    from test_training_domain import Provider, setup_request
    from demiflow.operator_llm import parse_prompt_pack
    from training_action_programs import AUDIT_PACK, AuditedResponder
    force_original_finite_edges(monkeypatch)
    lance.write_dataset(pa.table({'x': [0, 1, 2]}), str(tmp_path / 'train.lance'))
    _, binding = setup_request(tmp_path)
    provider = Provider()
    deployment = TrainingDeployment('project', binding, provider)
    audit = tmp_path / 'predictions.jsonl'
    responder = replace(recipe().responder, factory=AuditedResponder,
        parameters={'audit': str(audit)},
        parameter_schema={'type': 'object', 'properties': {'audit': {'type': 'string'}}})
    def pipeline():
        fit = data.read_lance(str(tmp_path / 'train.lance'), version=1).fit(
            recipe=replace(recipe(), responder=responder)).select(steps=[1])
        return data.from_items([{'x': index} for index in range(8)]).map_prompt(
            'audit', config=parse_prompt_pack(AUDIT_PACK), inputs={'x': 'x'},
            outputs={'answer': 'answer', 'model': 'model'}, model=fit, max_requests=16,
        ).take_all(max_rows=8, max_bytes=65536)
    release, reached, saved = threading.Event(), threading.Event(), []
    step, pump = FiniteInputDrain._step_frame, dataflow.DataflowExecution._pump_once
    def pause(reader, owner, edge, entry, position):
        result = yield from step(reader, owner, edge, entry, position)
        node = reader.runner.e._node_specs[edge.consumer]
        if node.kernel.configuration.get('predict_step') is not None and reader._selected == 2:
            reached.set()
            while not release.wait(.01):
                reader._services.check_stop()
        return result
    def interrupt(execution, **kwargs):
        result = pump(execution, **kwargs)
        predictors = {node.occurrence_id for node in execution._graph.nodes
                      if node.kernel.configuration.get('predict_step') is not None}
        with execution._action.context.journal._connection() as db:
            rows = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL "
                "AND json_extract(head,'$.completion') IS NULL "
                "AND json_array_length(head,'$.inputs[0].completed')>0 LIMIT 8").fetchall()
        for row, in rows:
            head = json.loads(row)
            if head['candidate']['unit']['occurrence_id'] in predictors:
                saved.append(head)
                raise RuntimeError('interrupt confirmed partial prediction')
        return result
    config = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    try:
        with pytest.raises(RuntimeError, match='confirmed partial prediction'):
            with RunContext.start(tmp_path / 'run', training=deployment, execution=config) as run:
                reference = run.ref
                with monkeypatch.context() as patch:
                    patch.setattr(FiniteInputDrain, '_step_frame', pause)
                    patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                    pipeline()
    finally:
        release.set()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None and len(saved) == 1
    # Each row is one request: the interruption follows a confirmed prefix of answered rows.
    (first, confirmed), = saved[0]['inputs'][0]['completed']
    assert first == 0 and 1 <= confirmed < 8
    before = [json.loads(line) for line in audit.read_text().splitlines()]
    assert confirmed <= len(before) < 8
    def forbidden(*args, **kwargs):
        raise AssertionError('Partial prediction recovery recompiled the sealed graph')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, training=deployment, execution=config):
        result = pipeline()
    after = [json.loads(line) for line in audit.read_text().splitlines()]
    assert len(provider.sends) == 1
    assert sorted(row['x'] for row in result) == list(range(8))
    assert {row['model'] for row in result} == {before[0]['model']}
    # Confirmed answers are reused, never asked again; only a request that was still unconfirmed at the
    # interruption may be answered once more, within the same cumulative request budget.
    settled = [row for row in before if row['x'] < confirmed]
    assert len(settled) == confirmed
    for row in settled:
        assert [item for item in after if item['x'] == row['x']] == [row]
        assert next(item for item in result if item['x'] == row['x']) == row
    assert 8 <= len(after) <= 8 + len(before) - confirmed


@pytest.mark.parametrize('shared_input', [False, True])
def test_parent_model_value_starts_only_after_original_model_publication(tmp_path, shared_input):
    import lance
    import pyarrow as pa
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.training_deployment import TrainingDeployment
    from test_training_domain import Provider, setup_request
    lance.write_dataset(pa.table({'x': [0, 1, 2]}), str(tmp_path / 'train.lance'))
    _, binding = setup_request(tmp_path)
    provider = Provider()
    deployment = TrainingDeployment('project', binding, provider)
    with RunContext.start(tmp_path / 'run', training=deployment):
        train = data.read_lance(str(tmp_path / 'train.lance'), version=1)
        if shared_input:
            train = train.filter(positive)
        first = train.fit(recipe=recipe()).select(steps=[1])
        second = train.fit(recipe=recipe(), resume_from=first).select(steps=[3])
        inputs = train if shared_input else data.from_items([{'x': 7}, {'x': 8}])
        result = answer_steps(inputs, second).take_all(
            max_rows=2, max_bytes=65536)
    assert result == [dict(x=value, step=3) for value in ((1, 2) if shared_input else (7, 8))]
    assert len(provider.sends) == 2
    requests = [provider.jobs[key][0] for key in provider.sends]
    assert requests[0].parent is None
    assert requests[1].parent.step == 1 and requests[1].parent.resume_files
