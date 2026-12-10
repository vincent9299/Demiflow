"""Invalid original cursors cannot adopt state or invoke semantic hooks."""
import pytest

from demiflow.execution.contracts import state_codec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import IMAGE_VERSION
from test_module_09_kernel_cleanup import kernel_for
from test_module_09_restore_authorization import bind_original


def full_image_kernel():
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.kernels.operator import OperatorKernel
    passive = kernel_for(lambda row: row)
    spec = replace(passive._spec, configuration={**thaw_json(passive._spec.configuration), 'concurrency': 2})
    passive.close()
    return OperatorKernel(spec, services=passive._services, partition_id='p0')


@pytest.mark.parametrize('field', ['output_cursor', 'call_ordinal', 'batch_ordinal'])
@pytest.mark.parametrize('invalid', [True, -1, 2**63, '2', 2.0])
def test_full_image_invalid_position_cannot_change_original_kernel(field, invalid):
    kernel = full_image_kernel()
    kernel.start()
    try:
        image = state_codec.loads(kernel.snapshot(), max_bytes=kernel._services.bounds.max_state_bytes)
        assert image['schema_version'] == IMAGE_VERSION
        image[field] = invalid
        raw = state_codec.dumps(image, max_bytes=kernel._services.bounds.max_state_bytes)
        ref = kernel._services.store.put(iter((raw,)), max_bytes=len(raw),
            media_type='application/x-demiflow-kernel-image-v3')
        bind_original(kernel, ref)
        before = kernel._image, kernel._restored, kernel._emitted, kernel._batch_ordinal
        with pytest.raises(DataflowError, match='cursor'):
            kernel.restore(ref)
        assert (kernel._image, kernel._restored, kernel._emitted, kernel._batch_ordinal) == before
    finally:
        kernel.close()


def test_full_snapshot_rejects_invalid_position_before_user_state_hook(monkeypatch):
    kernel = full_image_kernel()
    kernel.start()
    try:
        kernel._emitted = True
        monkeypatch.setattr(kernel, '_snapshot_state', lambda *a: pytest.fail('invalid cursor reached hook'))
        with pytest.raises(DataflowError, match='cursor'):
            kernel.snapshot()
    finally:
        kernel.close()
