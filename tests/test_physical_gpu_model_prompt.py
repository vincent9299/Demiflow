"""Opt-in physical proof: a model trained on a real GPU answers prompts on that GPU.

Run only on explicitly authorised, idle hardware with DEMIFLOW_PHYSICAL_GPU=1
and DEMIFLOW_PHYSICAL_GPU_UUID, like test_runtime_v3_physical_gpu.py, whose
fixture selects the device, declares the one-device inventory and proves after
the test that every grant was released and every CUDA process exited.
"""
import hashlib
import io
import json
import os

import pytest

from demiflow import data
from demiflow.data.training import ResponderSpec, TrainingRecipe
from demiflow.execution.contracts.training import FitBinding
from demiflow.execution.hosts.capacity import local_capacity_domain
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.training_deployment import TrainingDeployment
from demiflow.operator_llm import parse_prompt_pack
from physical_gpu_model_programs import GpuResponder, train_on_gpu
from test_runtime_v3_physical_gpu import _calls, physical_gpu  # noqa: F401  (the fixture)

STEPS = (100, 400)
ANSWER = {'y': 'number', 'device': 'string', 'answer_pid': 'integer', 'answer_visible': 'string',
          'trained_pid': 'integer', 'trained_visible': 'string', 'trained_started': 'number',
          'trained_step': 'integer', 'trained_parameter_device': 'string'}
PACK = parse_prompt_pack(json.dumps({'schema_version': 'demiflow_prompt_pack_v2', 'prompts': {
    'line': {'version': 'v1', 'input_mode': 'fields', 'fields': ['x'],
             'response_schema': {'type': 'object', 'required': sorted(ANSWER),
                                 'properties': {name: {'type': kind} for name, kind in ANSWER.items()}}},
    'say': {'version': 'v1', 'response_format': 'text', 'template': '{{ x }}',
            'response_schema': {'type': 'object', 'required': ['result'],
                                'properties': {'result': {'type': 'string'}}}},
    'invert': {'version': 'v1', 'response_format': 'image', 'template': '{{ instruction }} {{ source | image }}'}}}))


def test_a_model_trained_on_the_device_answers_json_text_and_image_prompts_on_it(tmp_path, physical_gpu):
    import lance
    import numpy
    import pyarrow as pa
    import torch
    from PIL import Image
    from demiflow.objects import _local_path
    selected, evidence = physical_gpu
    xs = [i / 32 - 1 for i in range(64)]
    lance.write_dataset(pa.table({'x': pa.array(xs, pa.float64()),
                                  'y': pa.array([3 * x + 2 for x in xs], pa.float64())}), str(tmp_path / 'train.lance'))
    recipe = TrainingRecipe(
        trainer=train_on_gpu,
        responder=ResponderSpec(
            factory=GpuResponder, model_formats=('torch.state_dict',),
            parameters={'reject_x': 13.0, 'evidence': str(evidence)},
            parameter_schema={'type': 'object', 'required': ['reject_x', 'evidence'],
                              'properties': {'reject_x': {'type': 'number'}, 'evidence': {'type': 'string'}}},
            native_options={'ray': {'worker_resources': {'gpu': 1, 'memory_bytes': 6 << 30}}}),
        train_schema={'x': 'double', 'y': 'double'}, base_model_digest=hashlib.sha256(b'no base model').hexdigest(),
        environment_digest=hashlib.sha256(torch.__version__.encode()).hexdigest(), model_format='torch.state_dict',
        budget={'optimizer_updates': max(STEPS)}, save_steps=STEPS,
        parameters={'seed': 7, 'learning_rate': 0.05, 'evidence': str(evidence)},
        parameter_schema={'type': 'object', 'required': ['seed', 'learning_rate', 'evidence'],
                          'properties': {'seed': {'type': 'integer'}, 'learning_rate': {'type': 'number'},
                                         'evidence': {'type': 'string'}}},
        topology={'nodes': 1, 'world_size': 1, 'gpus_per_node': 1})
    project = tmp_path / 'project'
    project.mkdir()
    binding = FitBinding(str(project), str(project / 'models'), 'physical-gpu/local', 'EngineManaged', 1 << 30, 1000, 8,
                         max_resumes=1, provider_options={'cpu_millis': 2000, 'memory_bytes': 8 << 30})
    pixels = numpy.array([[(x * 30, y * 40, 200 - x * 20) for x in range(8)] for y in range(6)], dtype=numpy.uint8)
    encoded = io.BytesIO()
    Image.fromarray(pixels, 'RGB').save(encoded, format='PNG')
    images = {'object_store': str(tmp_path / 'objects'), 'io_workers': 1, 'prepare_workers': 1, 'response_workers': 1,
              'limits': {'max_images': 3, 'max_image_bytes': 4096, 'max_text_bytes': 2048, 'max_pixels': 64,
                         'max_total_pixels': 192, 'max_request_bytes': 16384, 'max_response_bytes': 16384}}
    limits = {'timeout_s': 300, 'memory_bytes': 16 << 30, 'max_rss_bytes': 16 << 30}
    with local_capacity_domain(str(tmp_path / 'capacity'), scratch_bytes=64 << 20), \
            RunContext.start(tmp_path / 'run', limits=limits, training=TrainingDeployment('physical-gpu', binding)):
        model = data.read_lance(str(tmp_path / 'train.lance'), version=1).fit(recipe=recipe).select(steps=list(STEPS))
        lines = data.from_items([{'x': 10.0}, {'x': -4.0}, {'x': None}, {'x': 13.0}]).map_prompt(
            'line', config=PACK, inputs={'x': 'x'}, outputs={name: name for name in ANSWER}, model=model,
            model_output='step', error_output='error', call_output='call', max_requests=64,
        ).take_all(max_rows=16, max_bytes=1 << 20)
        said = data.from_items([{'x': 10.0}, {'x': 0.5}]).map_prompt(
            'say', config=PACK, inputs={'x': 'x'}, output='said', model=model, model_output='step',
            max_requests=16).take_all(max_rows=8, max_bytes=1 << 20)
        edited = data.from_items([{'instruction': 'invert it', 'source': [encoded.getvalue()]},
                                  {'instruction': 'broken request', 'source': [encoded.getvalue()]}]).map_prompt(
            'invert', config=PACK, inputs={'instruction': 'instruction', 'source': 'source'}, output='edited',
            call_output='call', error_output='error', max_requests=16, model=model, model_output='step',
            options=images).take_all(max_rows=8, max_bytes=1 << 20)

    good = [row for row in lines if row.get('error') is None]
    bad = [row for row in lines if row.get('error') is not None]
    assert sorted((row['x'], row['step']) for row in good) == sorted((x, step) for x in (-4.0, 10.0) for step in STEPS)
    assert sorted((row['x'] is None, row['step'], row['error']['category']) for row in bad) == sorted(
        [(False, step, 'invalid_response') for step in STEPS] + [(True, step, 'provider_error') for step in STEPS])
    # Training and answering ran in their own processes, each seeing exactly the granted device.
    assert {row['device'] for row in good} == {row['trained_parameter_device'] for row in good} == {'cuda:0'}
    assert {row['answer_visible'] for row in good} == {row['trained_visible'] for row in good} == {selected['uuid']}
    trainers = {(row['trained_pid'], row['trained_started']) for row in good}
    answerers = {row['answer_pid'] for row in good}
    assert len(trainers) == 1 and len(answerers) == len(STEPS) and os.getpid() not in answerers | {next(iter(trainers))[0]}
    assert all(row['trained_step'] == row['step'] for row in good)
    # The model was really trained: the later checkpoint is closer to y = 3x + 2 and inverts the picture.
    for x in (10.0, -4.0):
        errors = {row['step']: abs(row['y'] - (3 * x + 2)) for row in good if row['x'] == x}
        assert errors[max(STEPS)] < errors[min(STEPS)] and errors[max(STEPS)] < 0.01, errors
    assert sorted((row['step'], row['x']) for row in said) == sorted((step, x) for step in STEPS for x in (0.5, 10.0))
    assert all(f'from step {row["step"]} on cuda:0' in row['said'] for row in said)
    inverted = 255 - pixels.astype(numpy.int16)
    distance = {}
    for row in edited:
        if row['instruction'] == 'broken request':
            assert row['edited'] is None and row['error']
            continue
        assert row['error'] is None and set(row['edited']) >= {'uri', 'sha256'}
        stored = numpy.asarray(Image.open(_local_path(row['edited']['uri'])).convert('RGB'), dtype=numpy.int16)
        assert stored.shape == inverted.shape
        distance[row['step']] = float(numpy.abs(stored - inverted).mean())
    assert len(edited) == 2 * len(STEPS) and set(distance) == set(STEPS)
    assert distance[max(STEPS)] < distance[min(STEPS)] and distance[max(STEPS)] < 1, distance
    # One training process, and one answering process per checkpoint for each of the three actions.
    processes = _calls(evidence)
    assert len({call['pid'] for call in processes}) == 1 + 3 * len(STEPS)
    assert {call['visible'] for call in processes} == {selected['uuid']} and {call['device_count'] for call in processes} == {1}
    ledger = tmp_path / 'capacity' / 'devices'
    grants = [json.loads(path.read_text()) for path in
              (*(ledger / 'allocations').glob('*.json'), *(ledger / 'released').glob('*/*.json'))]
    assert len(grants) == 1 + 3 * len(STEPS)
    assert all([device['device_id'] for device in grant['devices']] == [selected['uuid']] for grant in grants)
