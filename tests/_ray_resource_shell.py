"""Real Ray actors for resource-only tests; these have no Worker execution grant."""
import time
import ray
from demiflow.execution.hosts.ray_worker_host import RayControlConnector


@ray.remote(max_restarts=0, max_task_retries=0)
class OwnedResourceShell:
    def __init__(self, launch, spec, boot):
        self.spec, self.boot = spec, boot
        self.delay = launch.get('identity_delay', 0)

    def identity(self):
        time.sleep(self.delay)
        self.delay = 0
        return {'spec_hash': self.spec, 'boot_id': self.boot}

    def close(self):
        return None


class ResourceShellConnector(RayControlConnector):
    """Use the real resource provider without constructing a legacy WorkerRuntime."""
    def host_class(self):
        return OwnedResourceShell

    def stage(self, allocation_id, launch_spec):
        assert set(launch_spec) <= {'boot_id', 'identity_delay'}
        assert isinstance(launch_spec['boot_id'], str)
        self._staged[allocation_id] = dict(launch_spec)
