"""Actual model service binding inside an admitted worker."""

from demiflow.execution.contracts.dataflow_kinds import MANAGED_HTTP_DEVICES_FIELD

import asyncio
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.services.http import restore_managed_http, _HTTPOwner


class WorkerHTTPOwner(_HTTPOwner):
    """Keep the original spawned process's cleanup capability across work."""

    def __init__(self, declaration):
        super().__init__(declaration)
        self._process_control = None

    def _spawn_process(self, env):
        control = getattr(self.declaration, '_worker_process_control', None)
        if control is None:
            raise DataflowError('FENCED', 'Managed worker service has no admitted process port')
        process = control.spawn(self.declaration.command,
            cwd=self.declaration.root, env=env, shutdown_timeout_s=self.declaration.shutdown_timeout_s,
            resource_fds=self._resource_fds)
        self._process_control = control
        return process

    async def _release(self):
        if self._process is not None:
            await self._process_control.close(self._process,
                shutdown_timeout_s=self.declaration.shutdown_timeout_s)
            self._process = None
        if self._log_pump is not None:
            pump = self._log_pump
            await asyncio.to_thread(pump.close)
            self._log_pump = None
        self._stack.close()

    async def aclose(self):
        if self._closed:
            await self._release()  # A prior unknown close can be retried.
        else:
            await super().aclose()


def validate_idle_worker_service(owner):
    if owner is None:
        return
    if type(owner) is not WorkerHTTPOwner or owner._closed:
        raise DataflowError('FENCED', 'Resident service lacks its original healthy worker owner')
    if owner._startup is not None:
        if not owner._startup.done() or owner._startup.cancelled() or owner._startup.exception() is not None:
            raise DataflowError('FENCED', 'Resident service startup has not completed successfully')
        if owner._process is None or owner._process.poll() is not None:
            raise DataflowError('FENCED', 'Resident service process has exited')
    if owner._log_pump is not None and owner._log_pump.error is not None:
        raise DataflowError('FENCED', 'Resident service log owner failed')


def rebind_idle_worker_service(owner, service):
    validate_idle_worker_service(owner)
    if owner is not None:
        # The CPU projection may be a separate declaration object. Updating its
        # future spawn authority never changes _process_control for a live child.
        owner.declaration._worker_process_control = service._worker_process_control

def restore_worker_managed_http(value):
    """Only admitted workers instantiate the owner with original unit custody."""
    from demiflow.services.http import ManagedHTTPService
    restore_managed_http(value)  # Revalidate the original canonical declaration.

    class WorkerService(ManagedHTTPService):
        def bind(self, model=None):
            super().bind(model)  # Original endpoint/model validation, no spawn.
            if self.gpus:
                # Original DevicePool is the only GPU allocator. This owner
                # keeps only port locks; the child receives its verified grant.
                cpu = ManagedHTTPService(**dict(value['parameters'], gpus=[]))
                cpu._worker_process_control = getattr(self, '_worker_process_control', None)
                return WorkerHTTPOwner(cpu)
            return WorkerHTTPOwner(self)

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
