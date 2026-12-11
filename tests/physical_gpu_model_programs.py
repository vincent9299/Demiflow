"""A small model that really trains and answers on a CUDA device.

Used by the opt-in physical proof in test_physical_gpu_model_prompt.py. The
network has two parts so one fitted model answers three prompt kinds: a line
``y = 3x + 2`` for JSON and text answers, and a 1x1 convolution that learns to
invert a picture for image answers. The trainer and the responder use only what
the public training guide gives them.
"""


def _network():
    import torch

    class Network(torch.nn.Module):
        def __init__(self):
            super().__init__()
            self.line = torch.nn.Linear(1, 1)
            self.recolor = torch.nn.Conv2d(3, 3, 1)

    return Network()


def _device_facts(evidence, name, **facts):
    """Record which process used which device; the test later proves that process exited."""
    import json
    import os
    from pathlib import Path
    import torch
    measured = {'pid': os.getpid(), 'visible': os.environ.get('CUDA_VISIBLE_DEVICES', ''),
                'device_count': torch.cuda.device_count(), 'device_name': torch.cuda.get_device_name(0), **facts}
    (Path(evidence) / f'{os.getpid()}-{name}.json').write_text(json.dumps(measured))
    return measured


def train_on_gpu(request, context):
    import json
    import time
    import lance
    import torch
    if not torch.cuda.is_available() or torch.cuda.device_count() != 1:
        raise RuntimeError('the trainer was not given exactly one CUDA device')
    device = torch.device('cuda')
    source = request.inputs['train']
    table = lance.dataset(source.uri, version=source.version).to_table(columns=['x', 'y'])
    if table.num_rows != source.rows:
        raise RuntimeError('the trainer read another table than the fixed training input')
    x = torch.tensor(table['x'].to_pylist(), dtype=torch.float32, device=device).unsqueeze(1)
    y = torch.tensor(table['y'].to_pylist(), dtype=torch.float32, device=device).unsqueeze(1)
    parameters = request.semantics['parameters']
    torch.manual_seed(parameters['seed'])
    network = _network().to(device)
    optimizer = torch.optim.Adam(network.parameters(), lr=parameters['learning_rate'])
    pictures = torch.Generator(device=device).manual_seed(parameters['seed'])
    started = time.time()
    checkpoints = {}
    for step in range(1, request.semantics['budget']['optimizer_updates'] + 1):
        context.check_cancelled()
        batch = torch.rand(16, 3, 8, 8, device=device, generator=pictures)
        line_loss = torch.nn.functional.mse_loss(network.line(x), y)
        picture_loss = torch.nn.functional.mse_loss(network.recolor(batch), 1 - batch)
        optimizer.zero_grad()
        (line_loss + picture_loss).backward()
        optimizer.step()
        if step in request.semantics['save_steps']:
            weights = context.model_dir / f'weights-{step}.pt'
            torch.save(network.state_dict(), weights)
            report = context.model_dir / f'training-{step}.json'
            report.write_text(json.dumps(_device_facts(
                parameters['evidence'], 'train', step=step, started=started, line_loss=float(line_loss),
                picture_loss=float(picture_loss), parameter_device=str(next(network.parameters()).device))))
            context.report_snapshot(step, files={'weights': weights, 'training': report})
            checkpoints[step] = {'weights': weights, 'training': report}
    return {'checkpoints': checkpoints, 'metrics': {'final_line_loss': float(line_loss)}}


class GpuResponder:
    """Loads one checkpoint on the node's device and answers one request at a time."""

    def __init__(self, *, model, parameters):
        import json
        from pathlib import Path
        import torch
        if not torch.cuda.is_available() or torch.cuda.device_count() != 1:
            raise RuntimeError('the answering node was not given exactly one CUDA device')
        self.device = torch.device('cuda')
        self.step = model['step']
        self.network = _network()
        self.network.load_state_dict(torch.load(model['files']['weights']['uri'], map_location=self.device))
        self.network.to(self.device).eval()
        self.training = json.loads(Path(model['files']['training']['uri']).read_text())
        self.reject = parameters['reject_x']
        self.facts = _device_facts(parameters['evidence'], f'answer-{self.step}', step=self.step)

    def _line(self, value):
        import torch
        with torch.no_grad():
            return float(self.network.line(torch.tensor([[float(value)]], device=self.device)))

    def __call__(self, request):
        import io
        if request.response_format == 'image':
            if 'broken' in request.prompt:
                return b'not an image'
            import numpy
            import torch
            from PIL import Image
            source = Image.open(io.BytesIO(request.images[0])).convert('RGB')
            pixels = torch.tensor(numpy.asarray(source), dtype=torch.float32, device=self.device) / 255
            with torch.no_grad():
                edited = self.network.recolor(pixels.permute(2, 0, 1).unsqueeze(0))[0].permute(1, 2, 0)
            buffer = io.BytesIO()
            Image.fromarray((edited.clamp(0, 1) * 255).round().to(torch.uint8).cpu().numpy(), 'RGB').save(
                buffer, format='PNG')
            return buffer.getvalue()
        device = str(next(self.network.parameters()).device)
        if request.response_format == 'text':
            return f'{self._line(request.prompt):.4f} from step {self.step} on {device}'
        value = request.fields['x']
        if value is None:
            raise ValueError('x is missing')
        if value == self.reject:
            return {'y': 'not a number'}
        return {'y': self._line(value), 'device': device, 'answer_pid': self.facts['pid'],
                'answer_visible': self.facts['visible'], 'trained_pid': self.training['pid'],
                'trained_visible': self.training['visible'], 'trained_started': self.training['started'],
                'trained_step': self.training['step'], 'trained_parameter_device': self.training['parameter_device']}

    def close(self):
        import torch
        self.network = None
        torch.cuda.empty_cache()
