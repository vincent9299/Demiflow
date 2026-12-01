"""Actual model service binding inside an admitted worker."""

from demiflow.execution.contracts.dataflow_kinds import MANAGED_HTTP_DEVICES_FIELD

import asyncio
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.services.http import restore_managed_http

def restore_worker_managed_http(value):
    """Only admitted workers instantiate the owner with original unit custody."""
    from demiflow.services.http import ManagedHTTPService, _HTTPOwner
    restore_managed_http(value)  # Revalidate the original canonical declaration.

    class WorkerOwner(_HTTPOwner):
        def __init__(self, declaration):
            super().__init__(declaration)
            # Rebinding a reusable service must not replace a running child's
            # original cleanup owner with the next work's spawn permission.
            self._process_control = getattr(declaration, '_worker_process_control', None)

        def _spawn_process(self, env):
            if self._process_control is None:
                self._process_control = getattr(self.declaration, '_worker_process_control', None)
            if self._process_control is None:
                raise DataflowError('FENCED', 'Managed worker service has no admitted process port')
            return self._process_control.spawn(self.declaration.command,
                cwd=self.declaration.root, env=env, shutdown_timeout_s=self.declaration.shutdown_timeout_s,
                resource_fds=self._resource_fds)

        async def _release(self):
            if self._process is not None:
                await self._process_control.close(self._process,
                    shutdown_timeout_s=self.declaration.shutdown_timeout_s)
                self._process = None
            if self._log_pump is not None:
                pump, self._log_pump = self._log_pump, None
                await asyncio.to_thread(pump.close)
            self._stack.close()

        async def aclose(self):
            if self._closed and self._process is not None:
                await self._release()  # A prior unknown close can be retried.
            else:
                await super().aclose()

    class WorkerService(ManagedHTTPService):
        def bind(self, model=None):
            super().bind(model)  # Original endpoint/model validation, no spawn.
            if self.gpus:
                # Original DevicePool is the only GPU allocator. This owner
                # keeps only port locks; the child receives its verified grant.
                cpu = ManagedHTTPService(**dict(value['parameters'], gpus=[]))
                cpu._worker_process_control = getattr(self, '_worker_process_control', None)
                return WorkerOwner(cpu)
            return WorkerOwner(self)

    return WorkerService(**value['parameters'])


def bind_worker_service(actor, spec, *, services, node_id, service=None):
    service = actor.service if service is None else service
    if service is None:
        return
    if services.processes is None:
        raise DataflowError('FENCED', 'Managed service has no admitted worker process port')
    control = services.processes.operator(node_id)
    binding = control.device_binding()
    if bool(spec.configuration.get(MANAGED_HTTP_DEVICES_FIELD)) != (binding is not None):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed service device facts differ from the sealed declaration')
    if tuple(service.gpus) != (() if binding is None else tuple(binding['indices'])):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed service GPU declaration differs from its original device binding')
    service._worker_process_control = control
