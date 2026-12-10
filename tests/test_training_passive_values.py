"""Real public training declarations must match every passive value/input port."""
from copy import deepcopy
import importlib.util
import sys

import pytest

from demiflow import data
from demiflow.execution.pipeline.sequence_admission import check_logical_declarations
from demiflow.execution.contracts.pipeline import validate_action_permissions
from demiflow.forge.flow_check import FlowChecker
from demiflow.forge.runs.sequence_permissions import action_permissions
from test_managed_sequence_permissions import catalog


MODEL = '''from pathlib import Path
class Responder:
    def __init__(self, *, model, parameters):
        raise AssertionError('passive validation instantiated responder')
    def __call__(self, request):
        raise AssertionError('passive validation answered')
class OtherResponder:
    def __init__(self, *, model, parameters):
        raise AssertionError('passive validation instantiated another responder')
    def __call__(self, request):
        raise AssertionError('passive validation answered')
def trainer(request, context):
    raise AssertionError('passive validation submitted training')
def other_trainer(request, context):
    raise AssertionError('passive validation submitted another training')
'''
FLOW = '''from demiflow import data
from passive_models import Responder, trainer

def recipe(seed):
    spec = data.ResponderSpec(factory=Responder)
    return data.TrainingRecipe(trainer=trainer, responder=spec, train_schema={'x':'int64'},
        monitor_schemas={'valid':{'x':'int64'}}, base_model_digest='a'*64, environment_digest='b'*64,
        model_format='test.weights', budget={'optimizer_updates':3}, save_steps=[1,3],
        topology={'nodes':1,'world_size':1,'gpus_per_node':0}, parameters={'seed':seed},
        parameter_schema={'type':'object','properties':{'seed':{'type':'integer'}},'required':['seed']})

def run(*, train_rows, monitor_rows, seed, parent_seed, steps, parent_steps):
    parent = data.from_items([{'x':0}]).fit(recipe=recipe(parent_seed),
        monitors={'valid':data.from_items([{'x':2}])})
    fitted = data.from_items(train_rows).fit(recipe=recipe(seed),
        monitors={'valid':data.from_items(monitor_rows)}, resume_from=parent.select(steps=parent_steps))
    return data.from_items([{'x':7}]).map_prompt('echo', config='prompts.yaml', inputs={'x':'x'},
        outputs={'x':'x'}, model=fitted.select(steps=steps), model_output='step', max_requests=4,
        options={'timeout_s':60,'max_request_bytes':1048576,'max_response_bytes':1048576}).run()
'''
PARAMETERS = dict(train_rows=[{'x':1}], monitor_rows=[{'x':2}], seed=11,
                  parent_seed=12, steps=[1,3], parent_steps=[1])


def _module(name, path, monkeypatch):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, module)
    spec.loader.exec_module(module)
    return module


def _original(tmp_path, catalog, *, later=False, gpus=0):
    (tmp_path / 'flows').mkdir()
    (tmp_path / 'passive_models.py').write_text(MODEL)
    from training_action_programs import STEP_PACK
    (tmp_path / 'prompts.yaml').write_text(STEP_PACK)
    text = FLOW.replace("'a'*64", repr('a' * 64)).replace("'b'*64", repr('b' * 64))
    if later:
        text = text.replace('    parent =', '    data.range(1).run()\n    parent =')
    text = text.replace("'gpus_per_node':0", "'gpus_per_node':" + str(gpus))
    (tmp_path / 'flows/main.py').write_text(text)
    from demiflow.forge.project_bindings import resolve_flow_resources
    report = FlowChecker(tmp_path, catalog, {}, {}, resource_resolver=lambda tree, refs, bindings:
        resolve_flow_resources(tmp_path, tree, refs, bindings)).inspect('flows/main.py:run', PARAMETERS)
    assert report['status'] == 'checked', report['diagnostics']
    return action_permissions(report)


@pytest.mark.parametrize('change', ['none', 'train_rows', 'monitor_rows', 'seed', 'parent_seed',
                                    'steps', 'parent_steps', 'trainer', 'responder'])
def test_actual_public_model_and_parent_inputs_are_checked_without_execution(tmp_path, catalog, monkeypatch, change):
    permissions = _original(tmp_path, catalog)
    permission, = permissions['actions']
    rows = {row['id']: row for row in permissions['declarations']}
    assert len(permission['source_refs']) == 5  # holdout + train/monitor for both fits
    assert len(permission['value_refs']) == 2
    models = _module('passive_models', tmp_path / 'passive_models.py', monkeypatch)
    flow = _module('flows.main', tmp_path / 'flows/main.py', monkeypatch)
    params = deepcopy(PARAMETERS)
    if change in ('train_rows', 'monitor_rows'):
        params[change] = [{'x':999}]
    elif change in ('seed', 'parent_seed'):
        params[change] = 999
    elif change == 'steps':
        params['steps'] = [3]
    elif change == 'parent_steps':
        params['parent_steps'] = [3]
    elif change == 'trainer':
        flow.trainer = models.other_trainer
    elif change == 'responder':
        flow.Responder = models.OtherResponder
    captured = []
    monkeypatch.setattr(data.Dataset, 'run', lambda self, **kwargs: captured.append(self))
    monkeypatch.chdir(tmp_path)
    flow.run(**params)
    dataset, = captured
    def check():
        check_logical_declarations(dataset._source, dataset._plan, permission, rows, {}, {},
                                   source_root=tmp_path, instances={})
    if change == 'none':
        check()
    else:
        with pytest.raises(Exception, match='differs|outside'):
            check()
    assert not list(tmp_path.rglob('run.sqlite'))
    assert not list(tmp_path.rglob('launch.json'))


def test_missing_transitive_training_source_or_parent_value_never_grants_permission(tmp_path, catalog):
    original = _original(tmp_path, catalog)
    for field in ('source_refs', 'value_refs'):
        changed = deepcopy(original)
        changed['actions'][0][field].pop(0)
        with pytest.raises(ValueError, match='closure'):
            validate_action_permissions(changed)


@pytest.mark.parametrize('gpus', [0, 1])
def test_later_original_training_requirements_do_not_create_host_capacity(tmp_path, catalog, gpus):
    from demiflow.execution.contracts.pipeline import NATIVE_SEQUENCE_SUBMISSION_FORMAT
    from demiflow.forge.runs.sequence_permissions import training_topologies
    from demiflow.forge.runs.native_resources import select
    from demiflow.forge.schema import ForgeError
    permissions = _original(tmp_path, catalog, later=True, gpus=gpus)
    assert len(permissions['actions']) == 2 and permissions['actions'][0]['value_refs'] == []
    report = dict(nodes=[], native_contract=dict(format=NATIVE_SEQUENCE_SUBMISSION_FORMAT, permissions=permissions))
    topologies = training_topologies(report)
    assert len(topologies) == 2 and all(row['gpus_per_node'] == gpus for row in topologies)
    if gpus:
        with pytest.raises(ForgeError, match='explicit managed deployment'):
            select(report, None, workspace=tmp_path, training_deployment={'hosting':'EngineManaged'})
    else:
        assert select(report, None, workspace=tmp_path, training_deployment={'hosting':'EngineManaged'}) is None
    assert not list(tmp_path.rglob('launch.json'))
