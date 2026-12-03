"""Child process control bound to the original worker's admitted work.

HTTP declarations, health probes, log pumps and port locks belong to10. This
module only starts and observes command trees under the original process unit.
"""
import os
import time
import uuid
from demiflow.execution.contracts.dataflow_errors import DataflowError


class _OwnedProcessControl:
    def __init__(self, *, constants, occurrence_id, check, assignment, journal, file_slots, control_memory):
        self._constants, self._occurrence, self._check = constants, occurrence_id, check
        self._assignment,self._journal=assignment,journal
        self._file_slots,self._control_memory=file_slots,control_memory
        self._process = None
        self._started = False
        self._intent = 'child-'+uuid.uuid4().hex
        self._intent_recorded=False
        self._request=None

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
        """Keep legacy service logs while using the same durable birth/exec gate."""
        deadline=time.monotonic()+max(0,(self._assignment.lease.expires_at_ms-int(time.time()*1000))/1000)
        steps=self._start(command,cwd=cwd,env=env,shutdown_timeout_s=shutdown_timeout_s,
            resource_fds=resource_fds,limit=65536,deadline=deadline,legacy=True)
        for _ in steps:
            from .guarded_process import remaining
            time.sleep(min(.01,remaining(deadline)))
        process=self._process
        process._legacy_stdout=True
        os.set_blocking(process._stdout.stream.fileno(),True)
        return process

    def ipc_requirements(self, *, limit):
        """Return the actual bounded FD/buffer peak without creating resources."""
        from .guarded_process import requirements
        return requirements(limit)

    async def spawn_ipc(self, command, *, cwd, env, shutdown_timeout_s, limit, deadline):
        """Open bounded command pipes only after the original durable birth ACK."""
        import asyncio
        from .guarded_process import remaining
        for _ in self._start(command,cwd=cwd,env=env,shutdown_timeout_s=shutdown_timeout_s,
                resource_fds=(),limit=limit,deadline=deadline):
            await asyncio.sleep(min(.01,remaining(deadline)))
        return self._process

    def _start(self, command, *, cwd, env, shutdown_timeout_s, resource_fds, limit, deadline, legacy=False):
        from .guarded_process import GuardedCommand, physical_owner, remaining, validate_launch
        from demiflow.execution.contracts.recovery_contract import identity
        remaining(deadline)
        validate_launch(command,env,shutdown_timeout_s,resource_fds,max_files=self._assignment.bounds.max_open_files)
        binding=self.device_binding()
        if binding is not None:
            env={**env,'CUDA_VISIBLE_DEVICES':','.join(binding['device_ids']),'CUDA_DEVICE_ORDER':'PCI_BUS_ID'}
        # A retry retains one intent/physical tree. Different inputs cannot
        # reuse an uncertain original creation, even if its ACK was lost.
        request=identity([list(command),str(cwd),env,shutdown_timeout_s,list(resource_fds),limit,legacy])
        if self._request is not None and self._request!=request or self._started:
            raise DataflowError('FENCED','Original process lifecycle cannot start another command')
        if self._process is None:
            owner=physical_owner(self._assignment)
            self._process=GuardedCommand(owner,self._intent,limit=limit,
                file_slots=self._file_slots,control_memory=self._control_memory,inherited_files=len(resource_fds))
            self._process._control_owner=self
            self._request=request
        process=self._process
        if process._closed:
            raise DataflowError('FENCED','Original child intent has been permanently closed')
        if not self._intent_recorded:
            self._journal.child_process_intent(intent_id=self._intent,occurrence_id=self._occurrence)
            self._intent_recorded=True
        self._check()
        remaining(deadline)
        process.create(command,cwd=cwd,env=env,shutdown_timeout_s=shutdown_timeout_s,
            resource_fds=resource_fds,max_rss_bytes=binding['max_rss_bytes'] if binding else None,deadline=deadline,merge_stderr=legacy)
        while not process.observe_birth(self._assignment.bounds):
            remaining(deadline)
            yield
        if process._birth_reply is None:
            reply=self._journal.child_process_birth(intent_id=self._intent,birth=process.birth)
            process._birth_reply=self._verify_reply(process,reply)
        self._check()
        remaining(deadline)
        while not process.open_exec():
            remaining(deadline)
            yield
        self._started=True

    def _verify_reply(self, process, reply):
        from demiflow.execution.contracts.worker_process import child_process_birth_digest, decode_child_process_reply
        from demiflow.execution.contracts.dataflow import thaw_json
        reply=decode_child_process_reply(thaw_json(reply),bounds=self._assignment.bounds)
        if reply['intent_id']!=process.intent_id or reply['birth_digest']!=child_process_birth_digest(process.birth):
            raise DataflowError('FENCED','Durable child ACK differs from its original physical birth')
        return reply

    def _bind_existing(self, process, *, deadline):
        from .guarded_process import physical_owner, remaining
        remaining(deadline)
        self._check()
        owner=physical_owner(self._assignment)
        if (process._closed or not process._opened or process._stdin.pending is not None
                or process.owner!=owner or self._process not in (None,process)):
            raise DataflowError('FENCED','Child rebind differs from the original live allocation or undrained pipe')
        reply=self._journal.bind_child_request_scope(intent_id=process.intent_id,occurrence_id=self._occurrence)
        reply=self._verify_reply(process,reply)
        remaining(deadline)
        self._check()
        # The original journal authenticates actual old-request drain. No
        # snapshot of 10's domain buffers or a caller dict can substitute.
        self._process,self._intent,self._started=process,process.intent_id,True
        self._intent_recorded=True
        process._birth_reply=reply
        process._control_owner=self

    async def close(self, process, *, shutdown_timeout_s):
        # Cleanup stays usable after work revocation, but only for this exact
        # original process. It cannot launch work or retire someone else's unit.
        if process is None:
            process=self._process
            if process is None:
                return
        if process is not self._process:
            raise DataflowError('FENCED', 'Process cleanup differs from its original owner')
        proof=await process.close_tree(shutdown_timeout_s=shutdown_timeout_s,bounds=self._assignment.bounds)
        if not process._retired:
            self._journal.child_process_retired(intent_id=process.intent_id,exit_proof=proof)
            process._retired=True
        # Retain the original handle and single-use identity after retirement;
        # retries cannot resurrect it or create a second tree.


def bind_work_processes(*, assignment, work, assignment_epoch, constants, journal, check_stop,
                        file_slots, control_memory):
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
        def __init__(self):
            self._operators=[]

        def operator(self, occurrence_id):
            """Create one bounded, retained lifecycle for this original occurrence."""
            if occurrence_id not in occurrences:
                raise DataflowError('FENCED', 'Process port is outside the admitted operator set')
            if len(self._operators)>=assignment.bounds.max_pending_events:
                raise DataflowError('BUDGET_EXCEEDED','Original work child inventory exceeds its bound')
            control=_OwnedProcessControl(constants=constants,occurrence_id=occurrence_id,
                check=check,assignment=assignment,journal=journal,file_slots=file_slots,control_memory=control_memory)
            self._operators.append(control)
            return control

        async def close(self, *, shutdown_timeout_s):
            """Drain every independent child and retain all unknown cleanup owners."""
            first_error=None
            for control in self._operators:
                if control._process is not None:
                    try:
                        await control.close(control._process,shutdown_timeout_s=shutdown_timeout_s)
                    except Exception as error:
                        if first_error is None:
                            first_error=error
            if first_error is not None:
                raise first_error

    return WorkProcesses()
