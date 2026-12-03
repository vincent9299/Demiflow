"""Kernel-owned image containers and all finite ports validate before adoption."""
import pytest

from demiflow.execution.contracts import state_codec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import IMAGE_MEDIA_TYPE, OperatorKernel
from test_module_09_image_positions import full_image_kernel
from test_runtime_v3_k import InputPort, rec, spec
from test_module_09_kernel_work_binding import bound_services as services
from test_module_09_restore_authorization import bind_original


def image_of(kernel):
    return state_codec.loads(kernel.snapshot(), max_bytes=kernel._services.bounds.max_state_bytes)


def store_image(kernel, image):
    raw = state_codec.dumps(image, max_bytes=kernel._services.bounds.max_state_bytes)
    ref = kernel._services.store.put(iter((raw,)), max_bytes=len(raw), media_type=IMAGE_MEDIA_TYPE)
    return bind_original(kernel, ref)


def original_state(kernel):
    return (kernel._image, kernel._restored, kernel._batch, kernel._batch_ordinal,
            kernel._groups, kernel._group_base, kernel._timer_deadline, kernel._emitted,
            kernel._recovery_rows, tuple((name, port._count, port.eoi, tuple(port._refs))
                                         for name, port in kernel._ports.items()))


@pytest.mark.parametrize('started', [False, True])
@pytest.mark.parametrize('field,value', [
    ('ports', {'foreign': {}}), ('batch', ()), ('batch', [{}]),
    ('groups', []), ('groups', {'key': [False]}), ('group_base', []),
    ('timer_deadline', 123), ('batch_remaining_ms', True),
    ('inflight_calls', {}), ('aggregate_state', {}),
])
def test_invalid_containers_leave_original_image_and_business_state_unchanged(started, field, value):
    source = full_image_kernel()
    source.start()
    image = image_of(source)
    source.close()
    target = full_image_kernel()
    if started:
        target.start()
    try:
        image[field] = value
        before = original_state(target)
        with pytest.raises(DataflowError):
            target.restore(store_image(target, image))
        assert original_state(target) == before
    finally:
        target.close()


def test_invalid_call_slot_membership_precedes_batch_adoption():
    kernel = full_image_kernel()
    kernel.start()
    try:
        image = image_of(kernel)
        image['batch'] = [rec({'held': 'original'})]
        image['call_slots'] = [0, 0]
        before = original_state(kernel)
        with pytest.raises(DataflowError, match='slot membership'):
            kernel.restore(store_image(kernel, image))
        assert original_state(kernel) == before
        assert list(kernel._calls.slots) == [0, 1]
    finally:
        kernel.close()


def finite_pair():
    declaration = spec('join', {'on': ['key'], 'how': 'inner'}, inputs=[
        InputPort('left', 'finite_complete'), InputPort('right', 'finite_complete')])
    svc = services()
    return declaration, svc


@pytest.mark.parametrize('failure', ['second_count', 'missing_port', 'extra_port'])
def test_all_ports_remain_empty_after_late_failure_and_valid_retry_reads_original_rows(failure, monkeypatch):
    declaration, svc = finite_pair()
    source = OperatorKernel(declaration, services=svc, partition_id='p0')
    source.start()
    rows = {'left': rec({'key': 1, 'left': (b'left', -0.0)}),
            'right': rec({'key': 1, 'right': 'original'})}
    for name, row in rows.items():
        assert list(source.push(name, row)) == []
        source._ports[name].finish()
    image = image_of(source)
    target = OperatorKernel(declaration, services=svc, partition_id='p0')
    target.start()
    bad = {**image, 'ports': {name: dict(snap) for name, snap in image['ports'].items()}}
    if failure == 'second_count':
        bad['ports']['right']['count'] += 1
    elif failure == 'missing_port':
        del bad['ports']['right']
    else:
        bad['ports']['foreign'] = dict(bad['ports']['right'])
    try:
        before = original_state(target)
        with monkeypatch.context() as patch:
            patch.setattr(svc.store, 'release', lambda *a, **kw: pytest.fail('unadopted image owner was released'))
            with pytest.raises(DataflowError):
                target.restore(store_image(target, bad))
        assert original_state(target) == before
        assert all(not port._refs and not port._borrowed and not port._pending for port in target._ports.values())
        target.restore(store_image(target, image))
        assert target._restored and target._image is None
        for name, port in target._ports.items():
            assert port.count == 1 and port.eoi
            assert list(port.records()) == [rows[name]]
    finally:
        source.close()
        target.close()


def test_group_timer_and_material_validation_precedes_original_group_replacement():
    declaration = spec('StreamGroupBatchesOp', {'on': ['key'], 'max_rows': 8, 'max_batch': 8,
        'flush_interval': 30, 'chunk_bytes': 4096, 'buffer_bytes': 8192, 'max_groups': 8,
        'output': 'items'}, inputs=[InputPort('input', 'incremental')], state='auto_json')
    svc = services()
    source = OperatorKernel(declaration, services=svc, partition_id='p0')
    target = OperatorKernel(declaration, services=svc, partition_id='p0')
    source.start()
    target.start()
    try:
        assert list(source.push('input', rec({'key': 'a', 'value': b'original'}))) == []
        image = image_of(source)
        assert image['groups'] and image['group_materials']
        before = original_state(target)
        for update in ({'group_remaining_ms': -1}, {'group_materials': {}}, {'timer_deadline': 55}):
            with pytest.raises(DataflowError):
                target.restore(store_image(target, {**image, **update}))
            assert original_state(target) == before
        target.restore(store_image(target, image))
        assert target._groups == source._groups
        assert target._group_materials == source._group_materials
        assert target._group_buffer_bytes == source._group_buffer_bytes > 0
    finally:
        source.close()
        target.close()
