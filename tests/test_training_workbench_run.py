"""A registered project flow runs through the native Workbench worker and history readers."""
from dataclasses import replace
import json

import lance
import pytest

from demiflow.forge.development.check import register_flow
from demiflow.workbench.graph.model import get
from demiflow.forge.runs import manager as runs

from demiflow.workbench.runs.view import snapshot
from test_forge_runs import execute
from test_training_domain import setup_request


@pytest.fixture
def root(tmp_path, monkeypatch):
    from demiflow.forge.project import initialize_project
    from demiflow.workbench.projects import workspace
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'runtime-domain'))
    target = tmp_path / 'workspace'
    initialize_project(target, name='managed-training')
    for directory in ('flows', 'operators', 'data'):
        (target / directory).mkdir(exist_ok=True)
    _, control = workspace.load_workspace_control(target)
    expected = workspace.content_digest(control)
    control['locations']['local'] = {'root': 'data', 'writable': True}
    workspace.save_workspace_control(target, control, expected=expected)
    return target


@pytest.mark.parametrize(('native', 'gpu'), [(False, 0), (True, 0), (False, 1), (True, 1)],
                         ids=['checked-cpu', 'native-cpu', 'checked-gpu', 'native-gpu'])
def test_registered_native_training_run_seals_and_reports_model_evidence(root, tmp_path, monkeypatch, native, gpu):
    run_registered_training(root, tmp_path, monkeypatch, native=native, gpu=gpu)


def run_registered_training(root, tmp_path, monkeypatch, *, native=False, gpu=0):
    run_id = _run_training(root, tmp_path, monkeypatch, native=native, gpu=gpu)
    output, = runs.show(root, run_id)['outputs']
    _, ref, location = runs.result_table(root, run_id, output['name'], attempt=1)
    graph = get(root, basis_kind='run', run_id=run_id, attempt=1)
    action, = [a for a in graph['logical']['actions'] if a['action_id'] == output['parent_action_id']]
    assert action['status'] == 'sealed' and action['version'] == 'v4'
    output_history, = snapshot(root, run_id, attempt=1)['outputs']
    provenance, = output_history['training']['models']
    assert not output_history['training']['has_more']
    assert provenance['selected_steps'] == [400,800]
    assert (provenance['uri'], provenance['version']) == (str(location), ref.lance_version)
    assert len(provenance['manifest_digest']) == 64
    assert 'configuration schema:' not in runs.logs(root,run_id)['text']
    assert provenance['action_id'] == output_history['action_id'] and provenance['attempt'] == 1
    return run_id


def _run_training(root, tmp_path, monkeypatch, *, native=False, gpu=0, reconcile=False):
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'private-resources'))
    (root / 'operators' / 'training.py').write_text('''from hashlib import sha256
from demiflow.execution.contracts.training import FitResult, ProjectObject, TrainingSnapshotRef

def managed_trainer(request, context):
    import os
    if request.semantics['topology']['gpus_per_node']:
        assert os.environ['CUDA_VISIBLE_DEVICES'] == 'gpu-test'
    snapshots = []
    for step in request.semantics['save_steps']:
        path = context.model_dir / str(step)
        payload = str(step).encode()
        path.write_bytes(payload)
        obj = ProjectObject(str(path), sha256(payload).hexdigest(), len(payload))
        snapshot = TrainingSnapshotRef(step, 'native.test', {'weights':obj})
        context.report_snapshot(snapshot)
        snapshots.append(snapshot)
    return FitResult(request.instance_id, request.fit_key, tuple(snapshots), step)

class StepResponder:
    def __init__(self, *, model, parameters):
        self.step = model['step']
    def __call__(self, request):
        return {'x': request.fields['x']}
''')
    if reconcile:
        (root / 'operators' / 'training.py').write_text('''import os

def inspect_step(request, *, work_dir, model_dir):
    (work_dir / 'inspection-pid').write_text(str(os.getpid()))
    return {'step':400, 'files':{'weights':model_dir / '400'},
            'resume_files':{'optimizer':model_dir / 'optimizer'}}

def managed_trainer(request, context):
    if request.restart_snapshot is None:
        (context.model_dir / '400').write_text('400')
        (context.model_dir / 'optimizer').write_text('optimizer-400')
        os._exit(77)
    from pathlib import Path
    assert request.restart_snapshot.step == 400
    assert Path(request.restart_snapshot.resume_files['optimizer'].uri).read_text() == 'optimizer-400'
    path = context.model_dir / '800'
    path.write_text('800')
    context.report_snapshot(800, files={'weights':path})
    return None

managed_trainer.reconcile = inspect_step

class StepResponder:
    def __init__(self, *, model, parameters):
        self.step = model['step']
    def __call__(self, request):
        return {'x': request.fields['x']}
''')
    flow = '''from demiflow import data
from demiflow.lance import LanceWriteSpec
from operators.training import managed_trainer, StepResponder

def run(*, digest, target):
    responder = data.ResponderSpec(factory=StepResponder)
    recipe = data.TrainingRecipe(trainer=managed_trainer, responder=responder,
        train_schema={'x':'int64'}, base_model_digest=digest, environment_digest=digest,
        model_format='native.test', budget={'optimizer_updates':800}, save_steps=[400,800],
        topology={'nodes':1,'world_size':1,'gpus_per_node':0})
    fitted = data.from_items([{'x':1}]).fit(recipe=recipe)
    holdout = data.from_items([{'x':5},{'x':7}])
    scores = holdout.map_prompt('echo', config='prompts/echo.yaml', inputs={'x':'x'}, outputs={'x':'x'},
        model=fitted.select(steps=[400,800]), model_output='step', max_requests=8,
        options={'timeout_s':60,'max_request_bytes':1048576,'max_response_bytes':1048576})
    return scores.write(LanceWriteSpec(target['uri'], mode='create'), mode='create').run()
'''
    if gpu:
        from test_workbench_native_gpu import deployment as resource_deployment
        resources = resource_deployment(tmp_path)
        inventory = tmp_path / 'deployment-inventory.json'
        inventory.write_text(json.dumps(resources['device_inventory']))
        monkeypatch.setenv('DEMIFLOW_DEVICE_INVENTORY', str(inventory))
        monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', resources['resource_root'])
        monkeypatch.setenv('DEMIFLOW_WORKBENCH_GPU_VIRTUAL_BYTES', str(resources['virtual_address_bytes']))
        flow = flow.replace("'gpus_per_node':0", "'gpus_per_node':1")
    if native:
        flow = flow.replace('from demiflow import data', 'from demiflow import data\nimport pyarrow as pa').replace(
            "LanceWriteSpec(target['uri'], mode='create')", "LanceWriteSpec(target['uri'], mode='create', schema=pa.schema([('x', pa.int64()), ('step', pa.int64())]))")
    (root / 'flows' / 'train.py').write_text(flow)
    from training_action_programs import STEP_PACK
    (root / 'prompts').mkdir(exist_ok=True)
    (root / 'prompts' / 'echo.yaml').write_text(STEP_PACK)
    _, binding = setup_request(tmp_path, managed=True)
    binding = replace(binding, provider_options={'cpu_millis': 100, 'memory_bytes': 16 << 20})
    deployment = tmp_path / 'deployment.json'
    deployment.write_text(json.dumps(dict(project_id='project', project_root=str(root), binding=binding.to_dict())))
    monkeypatch.setenv('DEMIFLOW_TRAINING_DEPLOYMENT', str(deployment))
    params = 'flows/train.json'
    target = {'kind': 'output', 'location_id': 'local', 'relative_uri': 'native-scores.lance'} if native else {
        'kind':'output','location_id':'local','relative_uri':'scores.lance'}
    (root / params).write_text(json.dumps(dict(format='demiflow_forge_flow_parameters_v1',
        arguments={'digest':'a'*64, 'target':target})))
    entry = 'flows/train.py:run'
    if native:
        from _forge_project_fixtures import declare_existing_flow
        declare_existing_flow(root, entry, params=params)
    else:
        register_flow(root, entry, params=params)
    from demiflow.execution.hosts.capacity import local_capacity_domain
    import os
    with local_capacity_domain(os.environ['DEMIFLOW_RESOURCE_ROOT'], scratch_bytes=2 << 20):
        prepared = runs.prepare(root, entry, params=params)
    assert runs._load(root, prepared['run_id'])[1]['manifest']['capacity_scratch_bytes'] == 2 << 20
    assert prepared['status'] == 'prepared'
    # Start must use the already sealed deployment and inventory. The parent
    # may have since been restarted with an entirely different environment.
    monkeypatch.delenv('DEMIFLOW_TRAINING_DEPLOYMENT')
    monkeypatch.delenv('DEMIFLOW_DEVICE_INVENTORY', raising=False)
    with local_capacity_domain(str(tmp_path / 'later-domain'), scratch_bytes=4 << 20):
        result = execute(root, prepared)
    run_id = prepared['run_id']
    assert result['status'] == 'succeeded', (result, runs.logs(root, run_id))
    if gpu:
        from pathlib import Path
        records = [json.loads(p.read_bytes()) for p in
                   (Path(resources['resource_root']) / 'devices' / 'allocations').glob('*.json')]
        assert len(records) == 1 and records[0]['state'] == 'RELEASED'
    output, = result['outputs']
    _, ref, location = runs.result_table(root, run_id, output['name'], attempt=1)
    assert ref.row_count == 4
    rows = lance.dataset(str(location), version=ref.lance_version).to_table().to_pylist()
    assert sorted((r['step'], r['x']) for r in rows) == [(400,5),(400,7),(800,5),(800,7)]
    return run_id


def test_workbench_sealed_scratch_reaches_training_inspection_and_resume(root, tmp_path, monkeypatch):
    import os
    run_id = _run_training(root, tmp_path, monkeypatch, native=True, reconcile=True)
    directory = runs.directory(root, run_id)
    launches = {p.parent.name: json.loads(p.read_bytes()) for p in (directory / 'training').glob('*/launch.json')}
    assert len(launches) == 3
    inspector_key, = [key for key, launch in launches.items() if 'inspect_source' in launch]
    original = directory / 'training' / launches[inspector_key]['inspect_source']['key']
    assert int((original / 'inspection-pid').read_text()) != os.getpid()
    units = directory.with_name(directory.name + '-driver-resources') / 'units'
    grants = [json.loads(p.read_bytes()) for p in units.glob('fit-*/*/envelope.json')]
    assert len(grants) == 3 and len({g['scratch_bytes'] for g in grants}) == 1
    assert all(0 < g['scratch_bytes'] < 2 << 20 and g['memory_bytes'] == 16 << 20
               and g['cpu_millis'] == 100 for g in grants)
    assert not (tmp_path / 'later-domain/allocations').exists()
    for path in units.glob('fit-*/*/cleanup.json'):
        proof = json.loads(path.read_bytes())
        assert all(proof[key] for key in ('birth_identity_gone', 'unit_stopped', 'descendants_empty'))
    assert not list(units.parent.rglob('payload-scratch/*.json'))
