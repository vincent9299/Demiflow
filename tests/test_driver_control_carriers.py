"""Real optional Ray carrier; run explicitly with the isolated Ray interpreter."""
from pathlib import Path
import tempfile

from demiflow.data.api import DataAPI
from demiflow.execution.executors.ray import RayDatasetExecutor
from demiflow.execution.pipeline.run_context import RunContext


def test_real_ray_pull_and_k3_materialize_only_after_original_raw_admission(tmp_path, monkeypatch):
    import ray
    from runtime_v3_support import _RayDataBlocker
    from demiflow.execution.action_driver.control_residency import _FrameAdmission
    assert Path(ray.__file__).is_file() and not ray.is_initialized()
    admitted = []
    reserve = _FrameAdmission.reserve_pull
    def record(port, maximum):
        result = reserve(port, maximum)
        if result:
            admitted.append((maximum, port.owner.budget.usage()['ingress']))
        return result
    monkeypatch.setattr(_FrameAdmission, 'reserve_pull', record)
    executor = RayDatasetExecutor(workers=1)
    api = DataAPI(executor=executor)
    with _RayDataBlocker() as blocked:
        try:
            ray.init(address='local', num_cpus=2, num_gpus=0, include_dashboard=False,
                object_store_memory=128*1024**2, _temp_dir=tempfile.mkdtemp(prefix='d13-ray-', dir='/tmp'))
            with RunContext.start(tmp_path/'run', limits={'timeout_s':60}) as run:
                assert api.range(3).run().committed_output_rows == 3
                assert not any(run._driver_control_budget.usage().values())
            assert admitted and all(held >= 3*maximum for maximum, held in admitted)
        finally:
            executor.close()
            ray.shutdown()
        assert not blocked.attempts and not ray.is_initialized()
