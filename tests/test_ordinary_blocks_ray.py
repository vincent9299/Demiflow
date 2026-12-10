"""Optional real Ray Core reuses ordinary blocks and the same recovery proof."""
from contextlib import nullcontext
import tempfile

import pytest


@pytest.mark.parametrize('ack_index', [1, 2])
def test_actual_ray_ordinary_block_cold_resume_retains_original_prefix(tmp_path, monkeypatch, ack_index):
    ray = pytest.importorskip('ray')
    from pathlib import Path
    from demiflow.data.api import _use_executor
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.executors.ray import RayDatasetExecutor
    from runtime_v3_support import _RayDataBlocker
    import test_checkpoint_window_sdk as proof
    from ordinary_blocks_business import slow_identity

    assert Path(ray.__file__).is_file() and not ray.is_initialized()
    observed, blocks, events = [], [], []
    original = DataflowExecution._handle_event
    def event(execution, value):
        result = original(execution, value)
        observed.append(execution._policy.provider)
        events.append((value.kind, execution._policy.fusion, execution._policy.durability))
        if value.kind == 'data':
            blocks.append(value.payload['block']['row_count'])
        return result
    monkeypatch.setattr(DataflowExecution, '_handle_event', event)
    # Preserve 16 rows and the original business/checkpoint/row/byte windows.
    # Ray's indivisible mailbox-pull plus K3 raw window needs over 4 MiB of
    # control room. Explicitly request 8 MiB (less than its 64 MiB default),
    # which also seals the actual finite capture metadata within the original
    # 64 MiB scratch ceiling; no business or scratch grant is enlarged.
    monkeypatch.setattr(proof, '_local_execution', lambda **options: nullcontext())
    monkeypatch.setattr(proof, 'slow_identity', slow_identity)
    monkeypatch.setattr(proof, 'LIMITS', {**proof.LIMITS, 'max_control_bytes': 8 * 1024**2})
    executor = RayDatasetExecutor(workers=4)
    with tempfile.TemporaryDirectory(prefix='demiflow-block-ray-', dir='/tmp') as directory:
        try:
            with _RayDataBlocker() as blocker:
                ray.init(address='local', num_cpus=4, num_gpus=0, include_dashboard=False,
                    object_store_memory=100 * 1024**2, _temp_dir=directory)
                with _use_executor(executor):
                    try:
                        proof.test_separate_real_workers_cold_resume_original_boundary_without_duplicate_rows(
                            tmp_path, monkeypatch, 'ephemeral', 'thread', ack_index)
                    except BaseException as error:
                        error.add_note('Actual provider/block/policy events: ' + repr((observed, blocks, events)))
                        raise
                assert observed and set(observed) == {'ray_core'}
                # Each business row sleeps 20 ms, longer than the original
                # 10 ms partial-block deadline. Timing may legitimately seal
                # single rows; every actual block must obey the same sealed
                # four-row admission window. Multirow sealing is separately
                # proved with fast real producers in test_ordinary_blocks.
                assert blocks and all(1 <= rows <= 4 for rows in blocks)
                assert not blocker.attempts
        finally:
            executor.close()
            ray.shutdown()
    assert not ray.is_initialized()
