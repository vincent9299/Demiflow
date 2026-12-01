"""Child process control bound to the original worker's admitted work.

HTTP declarations, health probes, log pumps and port locks belong to10. This
module only starts and observes command trees under the original process unit.
"""
import os
import signal
import subprocess
import time

from demiflow.resources.process_group import spawn_command
from demiflow.execution.contracts.dataflow_errors import DataflowError


async def close_owned_service(process, *, shutdown_timeout_s):
    """Bound control wait; unknown tree ownership retains its original unit."""
    import asyncio
    if process is not None:
        try:
            os.kill(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        deadline = time.monotonic() + shutdown_timeout_s
        while process.poll() is None and time.monotonic() < deadline:
            await asyncio.sleep(min(.01, max(0, deadline - time.monotonic())))
        if process.poll() is None:
            # Never turn failed observation into a synthetic exit by killing
            # its guardian. The guardian owns the same FD while it retries.
            raise DataflowError('UNKNOWN_EFFECT', 'Managed service cleanup is unconfirmed; original unit and port ownership retained')
        process.wait(timeout=0)


class _OwnedProcessControl:
    def __init__(self, *, constants, occurrence_id, check):
        self._constants, self._occurrence, self._check = constants, occurrence_id, check
        self._process = None
        self._started = False

    def device_binding(self):
        from demiflow.execution.contracts.dataflow_kinds import MANAGED_HTTP_DEVICES_FIELD
        self._check()
        if MANAGED_HTTP_DEVICES_FIELD not in self._constants.get('constants', {}).get(self._occurrence, {}):
            return None
        from .managed_devices import device_binding
        from demiflow.resources.capacity import inherited_envelope
        binding = device_binding(self._constants, self._occurrence)
        envelope = inherited_envelope()
        if envelope is None or envelope['memory_bytes'] < binding['max_rss_bytes']:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed GPU service has no original worker memory grant')
        visible = os.environ.get('CUDA_VISIBLE_DEVICES', '').split(',')
        if set(visible) != set(binding['device_ids']) or len(visible) != len(binding['device_ids']):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed GPU service UUIDs differ from the actual worker grant')
        return binding

    def spawn(self, command, *, cwd, env, shutdown_timeout_s, resource_fds=()):
        if self._started:
            raise DataflowError('FENCED', 'An operator process lifecycle can start only once')
        binding = self.device_binding()  # Includes original stop/work grant check.
        if binding is not None:
            env = {**env, 'CUDA_VISIBLE_DEVICES': ','.join(binding['device_ids']),
                   'CUDA_DEVICE_ORDER': 'PCI_BUS_ID'}
        process = spawn_command(command, cwd=cwd, env=env, shutdown_timeout_s=shutdown_timeout_s,
            max_rss_bytes=binding['max_rss_bytes'] if binding else None,
            resource_fds=resource_fds, stdout=subprocess.PIPE)
        self._started, self._process = True, process
        return process

    async def close(self, process, *, shutdown_timeout_s):
        # Cleanup stays usable after work revocation, but only for this exact
        # original process. It cannot launch work or retire someone else's unit.
        if process is None:
            if self._process is not None:
                raise DataflowError('FENCED', 'Original operator process still exists')
            return
        if process is not self._process:
            raise DataflowError('FENCED', 'Process cleanup differs from its original owner')
        await close_owned_service(process, shutdown_timeout_s=shutdown_timeout_s)
        self._process = None


def bind_work_processes(*, assignment, work, assignment_epoch, constants, journal, check_stop):
    """09 calls after its existing work/epoch admission and journal binding.

    This metadata projection neither reserves resources nor loads a service.
    Every spawn checks that original work grant; actual exit uses the same unit.
    """
    stage = next((stage for stage in assignment.stages if stage.stage_id == work.stage_id), None)
    if (stage is None or work.stage_id != assignment.lease.stage_id
            or work.partition_id not in assignment.lease.partition_ids
            or type(assignment_epoch) is not int or not 0 < assignment_epoch < 2**63):
        raise DataflowError('FENCED', 'Process port is outside the original worker work')
    occurrences = frozenset(stage.occurrences)

    def check():
        check_stop()
        journal.check_grant()

    class WorkProcesses:
        def operator(self, occurrence_id):
            if occurrence_id not in occurrences:
                raise DataflowError('FENCED', 'Process port is outside the admitted operator set')
            return _OwnedProcessControl(constants=constants, occurrence_id=occurrence_id, check=check)

    return WorkProcesses()
