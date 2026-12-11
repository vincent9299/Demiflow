"""Current child write scopes keep their actual trained model before publication."""
import json
from contextlib import closing

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.lance import LanceWriteSpec
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.training_deployment import TrainingDeployment
from demiflow.execution.journal.training_index import TrainingIndex
from demiflow.execution.journal.run_reader import read_run
from demiflow.execution.journal.dataflow_stage_facts import stream_scope
from test_training_dataset_action import recipe
from training_action_programs import answer_steps
from test_training_domain import setup_request
from test_training_initial_proof import DeadlineProvider


def _holds(binding):
    with closing(TrainingIndex(binding, readonly=True)._open()) as db:
        return [dict(row) for row in db.execute("SELECT * FROM fit_holds WHERE kind != 'active'")]


@pytest.mark.parametrize('scope', ['whole', 'batch'])
@pytest.mark.parametrize('failure', [False, True], ids=['confirmed', 'after-publish-before-receipt'])
def test_native_write_retains_model_before_publish_and_confirms_only_original_ack(tmp_path, monkeypatch, scope, failure):
    from demiflow.execution.checkpoint import commit
    source, target = str(tmp_path / 'source.lance'), str(tmp_path / 'scores.lance')
    lance.write_dataset(pa.table({'x': [0, 1]}), source)
    _, binding = setup_request(tmp_path)
    provider = DeadlineProvider()
    deployment = TrainingDeployment('project', binding, provider)
    seen = []
    directory = tmp_path / 'run'

    def fault(name, commit_id):
        if name not in ('before_sink_commit', 'after_sink_commit_before_receipt'):
            return
        fact = run.journal.execution_commit(commit_id)
        declaration = stream_scope(run.journal, 'action-1', fact['action_id']) if fact['action_id'] != 'action-1' else None
        if not declaration or declaration.get('schema') != 'demiflow.write.v1':
            return
        holds = _holds(binding)
        assert len(holds) == 1 and holds[0]['kind'] == 'pending_table'
        provenance = json.loads(holds[0]['target'])['provenance']
        assert provenance['parent_action_id'] == 'action-1'
        assert provenance['write_occurrence'] == declaration['node_id']
        assert provenance['uri'] == target
        seen.append((name, declaration['node_id']))
        if failure and name == 'after_sink_commit_before_receipt':
            raise RuntimeError('original publication lost its receipt')

    monkeypatch.setattr(commit, 'fault_point', fault)
    def execute():
        nonlocal run
        with RunContext.start(directory, training=deployment) as run:
            train = data.read_lance(source, version=1)
            fitted = train.fit(recipe=recipe()).select(steps=[1, 3])
            scores = answer_steps(data.from_items([{'x': 7}, {'x': 8}]), fitted)
            schema = pa.schema([('x', pa.int64()), ('step', pa.int64())])
            scores.write(LanceWriteSpec(target, mode='create', schema=schema), mode='create', commit_scope=scope).run()
    run = None
    if failure:
        with pytest.raises(Exception, match='original publication lost its receipt'):
            execute()
    else:
        execute()
    assert seen and len(provider.sends) == 1
    hold, = _holds(binding)
    assert hold['kind'] == ('pending_table' if failure else 'table')
    node = seen[0][1]
    before = (directory / 'run.sqlite').read_bytes()
    with read_run(directory) as reader:
        history = reader.training_outputs(1, node)
        if failure:
            assert history is None
        else:
            summary, = history['models']
            provenance = reader.training_provenance(1, node, summary['occurrence'])
            assert summary['action_id'] == node and summary['parent_action_id'] == 'action-1'
            assert summary['selected_steps'] == [1, 3]
            assert provenance['provenance']['write_occurrence'] == node
            assert summary['uri'] == target and summary['version'] == lance.dataset(target).version
    assert (directory / 'run.sqlite').read_bytes() == before
    if not failure:
        assert sorted((r['step'], r['x']) for r in lance.dataset(target).to_table().to_pylist()) == [
            (1, 7), (1, 8), (3, 7), (3, 8)]
