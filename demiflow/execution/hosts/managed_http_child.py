"""Child process control bound to the original worker's admitted work.

HTTP declarations, health probes, log pumps and port locks belong to10. This
module only starts and observes command trees under the original process unit.
"""
import os
import time
import uuid
from demiflow.execution.contracts.dataflow_errors import DataflowError


def _device_binding(constants, occurrence, check, assignment):
    from demiflow.execution.contracts.dataflow_kinds import MANAGED_HTTP_DEVICES_FIELD
    check()
    if MANAGED_HTTP_DEVICES_FIELD not in constants.get('constants', {}).get(occurrence, {}):
        return None
    from .managed_devices import device_binding
    from demiflow.resources.capacity import inherited_envelope
    binding = device_binding(constants, occurrence)
    envelope = inherited_envelope()
    if envelope is None or envelope['memory_bytes'] < binding['max_rss_bytes']:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed GPU service has no original worker memory grant')
    visible = os.environ.get('CUDA_VISIBLE_DEVICES', '').split(',')
    if set(visible) != set(binding['device_ids']) or len(visible) != len(binding['device_ids']):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed GPU service UUIDs differ from the actual worker grant')
    return binding



class _OwnedProcessControl:
    def __init__(self, *, constants, occurrence_id, check, assignment, journal, file_slots, control_memory):
        self._constants, self._occurrence, self._check = constants, occurrence_id, check
        self._assignment,self._journal=assignment,journal
        self._file_slots,self._control_memory=file_slots,control_memory
        self._process = None
        self._started = False
        self._intent = 'child-'+uuid.uuid4().hex
        self._intent_recorded=False
        self._intent_control=None
        self._request=None

    def device_binding(self):
        return _device_binding(self._constants, self._occurrence, self._check, self._assignment)

    def spawn(self, command, *, cwd, env, shutdown_timeout_s, resource_fds=(), network_policy=None):
        """Keep legacy service logs while using the same durable birth/exec gate."""
        # The immutable startup assignment may predate a confirmed renewal.
        # Current business authority is checked through the original journal;
        # use the original finite control duration, never that stale expiry.
        deadline=time.monotonic()+self._assignment.bounds.timeout_ms/1000
        steps=self._start(command,cwd=cwd,env=env,shutdown_timeout_s=shutdown_timeout_s,
            resource_fds=resource_fds,limit=65536,deadline=deadline,legacy=True,network_policy=network_policy)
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

    async def spawn_ipc(self, command, *, cwd, env, shutdown_timeout_s, limit, deadline, network_policy=None):
        """Open bounded command pipes only after the original durable birth ACK."""
        import asyncio
        from .guarded_process import remaining
        for _ in self._start(command,cwd=cwd,env=env,shutdown_timeout_s=shutdown_timeout_s,
                resource_fds=(),limit=limit,deadline=deadline,network_policy=network_policy):
            await asyncio.sleep(min(.01,remaining(deadline)))
        return self._process

    def _start(self, command, *, cwd, env, shutdown_timeout_s, resource_fds, limit, deadline, legacy=False, network_policy=None):
        from .guarded_process import GuardedCommand, physical_owner, remaining, validate_launch
        from demiflow.execution.contracts.recovery_contract import identity
        remaining(deadline)
        if network_policy not in (None, 'deny_external_v1'):
            raise DataflowError('INVALID_CONTRACT', 'Unknown original child network policy')
        validate_launch(command,env,shutdown_timeout_s,resource_fds,max_files=self._assignment.bounds.max_open_files)
        instance = getattr(self, '_instance_owner', None)
        if instance is not None:
            instance.admit_launch(self, limit=limit, inherited_files=len(resource_fds))
        binding=self.device_binding()
        if binding is not None:
            env={**env,'CUDA_VISIBLE_DEVICES':','.join(binding['device_ids']),'CUDA_DEVICE_ORDER':'PCI_BUS_ID'}
        # A retry retains one intent/physical tree. Different inputs cannot
        # reuse an uncertain original creation, even if its ACK was lost.
        request=identity([list(command),str(cwd),env,shutdown_timeout_s,list(resource_fds),limit,legacy,network_policy])
        if self._request is not None and self._request!=request:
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
        if self._started:
            return  # Exact retry borrows the same already opened physical tree.
        if not self._intent_recorded:
            self._intent_control=self._journal.child_process_intent(intent_id=self._intent,occurrence_id=self._occurrence)
            self._intent_recorded=True
        if network_policy is not None:
            from demiflow.execution.contracts.worker_process import validate_child_process_control
            validate_child_process_control('child_process_intent', self._intent_control)
            if (self._intent_control['intent_id'] != self._intent
                    or self._intent_control['occurrence_id'] != self._occurrence):
                raise DataflowError('FENCED', 'Original journal returned another child intent')
            from types import MappingProxyType
            self._intent_control = MappingProxyType(dict(self._intent_control))
        self._check()
        remaining(deadline)
        process.create(command,cwd=cwd,env=env,shutdown_timeout_s=shutdown_timeout_s,
            resource_fds=resource_fds,max_rss_bytes=binding['max_rss_bytes'] if binding else None,
            deadline=deadline,merge_stderr=legacy,network_policy=network_policy)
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

    def _bind_existing(self, process, *, deadline, journal=None, check=None):
        from .guarded_process import physical_owner, remaining
        remaining(deadline)
        check = self._check if check is None else check
        journal = self._journal if journal is None else journal
        check()
        owner=physical_owner(self._assignment)
        if (process._closed or process._close_deadline is not None or not process._opened or process._stdin.pending is not None
                or process.owner!=owner or self._process not in (None,process)):
            raise DataflowError('FENCED','Child rebind differs from the original live allocation or undrained pipe')
        reply=journal.bind_child_request_scope(intent_id=process.intent_id,occurrence_id=self._occurrence)
        reply=self._verify_reply(process,reply)
        remaining(deadline)
        check()
        self._journal, self._check = journal, check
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


def bind_instance_processes(*, assignment, constants, journal, check_stop, file_slots, control_memory, graph=None):
    """Bind the one physical allocation owner to its existing FD/memory accounts."""
    from .process_owner import ProcessOwner
    return ProcessOwner(assignment=assignment, constants=constants, journal=journal,
                        check_stop=check_stop, file_slots=file_slots, control_memory=control_memory, graph=graph)


def bind_work_processes(*, instance_owner, work, assignment_epoch):
    """Borrow the original instance owner after admitting this work and epoch."""
    from .process_owner import ProcessOwner
    if type(instance_owner) is not ProcessOwner:
        raise DataflowError('FENCED', 'Work processes require the original physical owner')
    return instance_owner.bind_work(work, assignment_epoch=assignment_epoch)
