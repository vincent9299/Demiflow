"""A safe full image cannot lose internal records through pure-image selection."""
import threading

import pytest

from demiflow.execution.contracts import state_codec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import IMAGE_VERSION, PURE_IMAGE_VERSION, IMAGE_MEDIA_TYPE, kernel_image_bound
from test_module_09_image_positions import full_image_kernel
from test_module_09_restore_authorization import bind_original, pure_kernel
from test_runtime_v3_k import rec
from test_module_09_kernel_work_binding import bound_services as services


def restored_partial(row):
    # Use the original general image and decoder to install real pending input;
    # no private snapshot method is patched to return a made-up result.
    template = full_image_kernel()
    template.start()
    try:
        image = state_codec.loads(template.snapshot(), max_bytes=template._services.bounds.max_state_bytes)
    finally:
        template.close()
    kernel = pure_kernel(services())
    kernel.start()
    identity = state_codec.loads(kernel.snapshot(), max_bytes=kernel._services.bounds.max_state_bytes)
    assert identity['schema_version'] == PURE_IMAGE_VERSION
    image.update({k: v for k, v in identity.items() if k != 'schema_version'})
    image.update(schema_version=IMAGE_VERSION, batch=[row], call_slots=None)
    raw = state_codec.dumps(image, max_bytes=kernel._services.bounds.max_state_bytes)
    ref = kernel._services.store.put(iter((raw,)), max_bytes=len(raw), media_type=IMAGE_MEDIA_TYPE)
    kernel.restore(bind_original(kernel, ref))
    return kernel


def test_restored_partial_input_uses_full_original_image_and_keeps_members_and_counters():
    row = rec({'body': (b'original', -0.0)})
    kernel = restored_partial(row)
    try:
        assert kernel.checkpoint_ready and kernel._batch == [row]
        raw = kernel.snapshot()
        image = state_codec.loads(raw, max_bytes=kernel._services.bounds.max_state_bytes)
        assert image['schema_version'] == IMAGE_VERSION
        assert image['batch'] == [row]
        assert image['batch_ordinal'] == kernel._batch_ordinal
        assert image['output_cursor'] == kernel._emitted
        assert kernel._batch == [row]
        assert len(raw) <= kernel_image_bound(kernel.spec, bounds=kernel._services.bounds)
    finally:
        kernel.close()


def test_full_fallback_cannot_enlarge_the_original_pure_image_budget():
    row = rec({'body': b'x' * 20000})
    kernel = restored_partial(row)
    try:
        with pytest.raises(DataflowError) as error:
            kernel.snapshot()
        assert error.value.code == 'BUDGET_EXCEEDED'
        assert kernel._batch == [row]
    finally:
        kernel.close()


def test_full_fallback_does_not_discard_an_actual_child_without_pending_input_image():
    from demiflow.execution.kernels.concurrent_calls import _InvocationCompletion
    from test_execution_slots_runtime import OCCURRENCE, calls, slots
    owner, _ = slots()
    kernel = pure_kernel(services(), OCCURRENCE)
    kernel.start()
    kernel._calls = calls(owner)
    completion = _InvocationCompletion(owner, owner.try_begin(OCCURRENCE))
    release_hold = completion.hold()
    release, entered = threading.Event(), threading.Event()
    def child():
        entered.set()
        assert release.wait(3)
        release_hold()
    thread = threading.Thread(target=child)
    thread.start()
    try:
        assert entered.wait(1)
        completion.finish()
        assert not kernel.pending_calls and not owner.callbacks_idle(OCCURRENCE)
        with pytest.raises(DataflowError, match='actual callback child exit'):
            kernel.snapshot()
        release.set()
        thread.join(2)
        assert not thread.is_alive() and owner.callbacks_idle(OCCURRENCE)
        image = state_codec.loads(kernel.snapshot(), max_bytes=kernel._services.bounds.max_state_bytes)
        assert image['schema_version'] == PURE_IMAGE_VERSION
    finally:
        release.set()
        thread.join(2)
        kernel.close()
