"""Optional worker timing borrows existing memory and preserves business control."""
from types import SimpleNamespace

import pytest

from demiflow.execution.worker.diagnostics import (
    attach_samples, diagnostic_kernel_window, make_worker_diagnostics)
from demiflow.execution.journal.diagnostic_buffer import SAMPLE
from demiflow.resources.contracts import ResourceProfile
from test_runtime_v3_c import make, bounds, sha


def binding(*, state='none', capacity=65536):
    spec = make('KernelSpec', state=state, configuration={'codec_min_bytes': 16384},
        profile=ResourceProfile(requests={'cpu_millis': 1000, 'memory_bytes': 131072}))
    assignment = SimpleNamespace(diagnostics=(('callback_timing', 1.),),
                                 diagnostic_buffer_bytes=capacity)
    return spec, make_worker_diagnostics(assignment, (('other', 'map'), (('map', spec, 131072),)))


def test_buffer_uses_original_stateless_window_without_sealed_configuration_change():
    spec, diagnostic = binding()
    adjusted = diagnostic_kernel_window(spec, 'map', diagnostic)
    assert adjusted.configuration == spec.configuration
    assert adjusted.profile.requests['memory_bytes'] + diagnostic.capacity_bytes == 131072
    assert adjusted.profile.requests['memory_bytes'] >= 16384
    assert diagnostic.occurrences == {'other': 0, 'map': 1}
    diagnostic.buffer.close()
    for state in ('auto_json', 'adapter', 'nonrecoverable'):
        assert binding(state=state)[1] is None
    assert binding(capacity=512)[1] is None


def test_attachment_keeps_required_fields_and_drops_when_no_room_or_optional_failure(monkeypatch):
    _, diagnostic = binding()
    diagnostic.buffer.bind_epoch(1)
    payload = {'occurrence_id': 'map', 'partition_id': 'p0',
               'metrics': {'rows_input': 2, 'rows_output': 2}}
    event = make('WorkerEvent', schema='demiflow.dataflow_event.v4', kind='progress',
                 work_id=sha('work'), assignment_epoch=1, payload=payload)
    assert diagnostic.buffer.offer(1, 'callback_timing', 10, 2, 0, 1)
    sampled = attach_samples(event, diagnostics=diagnostic, bounds=bounds())
    import base64
    assert tuple(SAMPLE.iter_unpack(base64.b64decode(sampled.payload['diagnostic_samples']))) == (
        (1, 1, 10, 2, 0, 1),)
    assert {k: sampled.payload[k] for k in payload} == event.payload
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    required = len(encode_wire(event, type_name='WorkerEvent', bounds=bounds()))
    assert diagnostic.buffer.offer(1, 'callback_timing', 10, 2, 0, 1)
    from demiflow.execution.contracts import recovery_contract
    with monkeypatch.context() as narrow:
        narrow.setattr(recovery_contract, 'MAX_DOCUMENT_BYTES', required + 128)
        assert attach_samples(event, diagnostics=diagnostic, bounds=bounds()) is event
    def broken(**kwargs):
        raise RuntimeError('optional ring unavailable')
    monkeypatch.setattr(diagnostic.buffer, 'drain', broken)
    assert attach_samples(event, diagnostics=diagnostic, bounds=bounds()) is event
    # Required control cannot be made legal by a working or broken sampler.
    with pytest.raises(Exception, match='[Bb]udget|[Bb]ytes|limit|exceed'):
        attach_samples(event, diagnostics=diagnostic, bounds=bounds(max_control_bytes=32))
    diagnostic.buffer.close()


def test_real_worker_samples_callbacks_and_physically_releases_optional_buffer(tmp_path, monkeypatch):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
    from demiflow.execution.worker import diagnostics as module
    made, sent = [], []
    original_make, original_attach = module.make_worker_diagnostics, module.attach_samples
    def capture_make(*args, **kwargs):
        result = original_make(*args, **kwargs)
        if result is not None:
            made.append(result)
        return result
    def capture_frame(*args, **kwargs):
        result = original_attach(*args, **kwargs)
        if 'diagnostic_samples' in result.payload:
            sent.append(result)
        return result
    monkeypatch.setattr(module, 'make_worker_diagnostics', capture_make)
    monkeypatch.setattr(module, 'attach_samples', capture_frame)
    config = ExecutionConfig(workers=2, worker_mode='thread',
        diagnostics=(('callback_timing', 1.),), diagnostic_buffer_bytes=65536)
    with RunContext.start(tmp_path / 'run', execution=config):
        result = data.range(4).map(lambda row: {'v': row['id'] + 1}).take_all(max_rows=4, max_bytes=65536)
    assert result == [{'v': i + 1} for i in range(4)]
    assert made and sent
    assert all(item.buffer._ring is None and item.buffer._scratch is None for item in made)
    assert all(event.assignment_epoch > 0 for event in sent)
