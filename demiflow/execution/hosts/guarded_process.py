"""Bounded command pipes and evidence inside one original allocation unit."""
import asyncio
from contextlib import ExitStack
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.resources.child_guardian import CONTROL_BYTES, LAUNCH_BYTES, receive, send
from demiflow.resources.contracts import document, spec_hash
from demiflow.resources.evidence import read_evidence_file
from demiflow.resources.process_observation import held_unit, machine_identity, visibility, UNIT_ENV
from demiflow.resources.process_unit import _save, birth_start, process_identity


def remaining(deadline):
    if type(deadline) not in (float, int) or not math.isfinite(deadline):
        raise DataflowError('INVALID_CONTRACT', 'Child operation requires an absolute finite deadline')
    left = deadline - time.monotonic()
    if left <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'Original child operation deadline elapsed')
    return left


def requirements(limit):
    """Bound startup FD peak, both pipe buffers and bootstrap copies before IO.

    20 slots cover two data pipes, the control pair, gate, Popen error pipe,
    evidence/temp/directory IO, and process probes at their overlapping peak.
    The original unit and caller's retained resource FDs are already held.
    Command/environment/bootstrap documents are separately capped at 64 KiB;
    read/write account for bytes plus transient memoryview/bytearray copies.
    """
    from demiflow.execution.contracts.worker_process import ProcessIORequirements
    if type(limit) is not int or not 0 < limit <= (2**63-1-4*1024*1024)//8:
        raise DataflowError('INVALID_CONTRACT', 'Child IPC requires a positive bounded frame limit')
    return ProcessIORequirements(20, 4*(limit+1), 2*limit,
                                 32*LAUNCH_BYTES, 16*CONTROL_BYTES)


def _read(path):
    raw = read_evidence_file(path)
    if raw is None:
        raise DataflowError('UNKNOWN_EFFECT', 'Original child physical evidence is unavailable')
    try:
        return json.loads(raw)
    except (ValueError, UnicodeError) as error:
        raise DataflowError('UNKNOWN_EFFECT', 'Original child evidence is unreadable') from error


def validate_launch(command, env, shutdown_timeout_s, resource_fds, *, max_files):
    """Reject unbounded input before copying or hashing launch metadata."""
    if (type(command) not in (tuple,list) or not 0<len(command)<=1024
            or type(env) is not dict or len(env)>1024
            or type(resource_fds) is not tuple or len(resource_fds)>max_files
            or any(type(fd) is not int or fd<3 for fd in resource_fds)
            or type(shutdown_timeout_s) not in (int,float) or not math.isfinite(shutdown_timeout_s)
            or shutdown_timeout_s<=0):
        raise DataflowError('INVALID_CONTRACT','Invalid original command launch shape')
    total=0
    for value in command:
        if type(value) is not str or '\x00' in value:
            raise DataflowError('INVALID_CONTRACT','Invalid original command argument')
        total+=len(value)
    for key,value in env.items():
        if type(key) is not str or type(value) is not str or '\x00' in key or '\x00' in value or '=' in key:
            raise DataflowError('INVALID_CONTRACT','Invalid original child environment')
        total+=len(key)+len(value)
    if total>LAUNCH_BYTES//4:
        raise DataflowError('BUDGET_EXCEEDED','Child launch input exceeds original bootstrap holding')


def physical_owner(assignment):
    """Derive the original host/provider birth from the actually inherited unit."""
    from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
    unit = held_unit()
    if len(unit) != 1:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Child execution needs an originally held allocation unit')
    lock = Path(os.readlink('/proc/self/fd/'+str(unit[0])))
    if lock.name != 'unit.lock' or lock.resolve() != lock:
        raise DataflowError('FENCED', 'Child unit is not the original allocation lock')
    directory = lock.parent
    scope = runtime_scope_id(assignment.plan_id, assignment.attempt)
    identity = _read(directory/'identity.json')
    if (identity['scope_id'], identity['allocation_id']) != (scope, assignment.lease.allocation_id):
        raise DataflowError('FENCED', 'Child unit differs from its original assignment')
    # All records are produced by this module's existing physical providers.
    if (directory/'thread.json').exists():
        record = _read(directory/'thread.json')
        if record['boot_id'] != assignment.lease.boot_id:
            raise DataflowError('FENCED', 'Child thread allocation boot differs')
        provider_uid = 'local-'+spec_hash(record['identity'])[:32]
    elif (directory/'ray-process.json').exists():
        record = _read(directory/'ray-process.json')
        if record['boot_id'] != assignment.lease.boot_id:
            raise DataflowError('FENCED', 'Child Ray allocation boot differs')
        provider_uid = 'ray-'+record['spec_hash'][:32]
    else:
        record = _read(directory/'process.json')
        provider_uid = 'local-'+spec_hash(record['identity'])[:32]
    st = os.fstat(unit[0])
    unit_identity = {'device': st.st_dev, 'inode': st.st_ino}
    parent = process_identity(os.getpid())
    if (record['identity']['unit'] != unit_identity
            or any(record['identity'][k] != parent[k] for k in ('pid','start'))):
        raise DataflowError('FENCED', 'Child parent does not own the original unit birth')
    visible = visibility()
    return dict(directory=directory, unit_fd=unit[0], unit=unit_identity,
        parent=parent, machine_id=machine_identity(), host_boot_id=visible['boot_id'],
        pid_namespace=visible['pid_namespace'], provider_uid=provider_uid,
        scope_id=scope, host_id=assignment.lease.host_id, run_id=assignment.run_id,
        attempt=assignment.attempt, fence=assignment.fence,
        allocation_id=assignment.lease.allocation_id, boot_id=assignment.lease.boot_id)


def evidence_reference(directory, intent):
    # The verifier reconstructs this path from its original provider root. A
    # caller-supplied path or matching-looking digest never grants authority.
    return 'df-child-evidence:v1:'+hashlib.sha256(document([str(directory), intent])).hexdigest()


class GuardedCommand:
    """Original command handle; only close proves the complete supervised tree."""
    def __init__(self, owner, intent_id, *, limit, file_slots, control_memory, inherited_files=0):
        self.owner, self.intent_id, self.limit = owner, intent_id, limit
        self._directory = owner['directory']/'children'/intent_id
        self._holds = ExitStack()
        self._guardian = self._control = self._birth = None
        self._guardian_birth = None
        self._birth_message = None
        self._stdin = self._stdout = None
        self._closed = False
        self._close_deadline = None
        self._exec_sent = False
        self._opened = False
        self._creating = False
        self._birth_reply = None
        self._retired = False
        self._retirement_proof = None
        self._control_owner = None
        self._network_binding = None
        self._network_policy = None
        cost = requirements(limit)
        try:
            self._holds.enter_context(file_slots(cost.file_slots+2*inherited_files))
            self._holds.enter_context(control_memory(cost.resident_bytes, owner=intent_id))
        except BaseException:
            self._holds.close()
            raise

    def _save_owner(self, *, spawn_entered):
        fields={k:v for k,v in self.owner.items() if k not in ('directory','unit_fd')}
        _save(self._directory/'owner.json',dict(fields,spawn_entered=spawn_entered))

    @property
    def network_binding(self):
        """Original verified pre-exec isolation, or None for an ordinary child."""
        return self._network_binding

    @property
    def pid(self):
        """Actual command PID, distinct from its retained supervisor PID."""
        return self.birth.command['pid']

    @property
    def birth(self):
        """Original physical birth observed before user code could execute."""
        if self._birth is None:
            raise DataflowError('UNKNOWN_EFFECT', 'Original command birth is not yet observed')
        return self._birth

    @property
    def stdin(self):
        """Single admitted command-write frame, with explicit drain."""
        return self._stdin

    @property
    def stdout(self):
        """Command output only; lifecycle control has a separate socket."""
        if getattr(self,'_legacy_stdout',False):
            return self._stdout.stream
        return self._stdout

    @property
    def returncode(self):
        """Actual command status; this alone never authorizes unit reclamation."""
        if self._guardian is None:
            return None
        try:
            terminal = _read(self._directory/'command-exit.json')
        except DataflowError:
            return None
        if self._birth is None or terminal['pid'] != self.birth.command['pid']:
            raise DataflowError('FENCED', 'Command status differs from original physical birth')
        return terminal['returncode']

    def poll(self):
        """Read command status for the existing synchronous service consumer."""
        return self.returncode

    def create(self, command, *, cwd, env, shutdown_timeout_s, deadline, resource_fds=(), max_rss_bytes=None, merge_stderr=False, network_policy=None):
        remaining(deadline)
        if self._creating:
            if self._guardian is None:
                raise DataflowError('UNKNOWN_EFFECT', 'Original child creation remains unconfirmed')
            return
        if (not isinstance(command, (tuple, list)) or not command
                or any(type(arg) is not str or '\x00' in arg for arg in command)
                or type(env) is not dict or any(type(k) is not str or type(v) is not str for k,v in env.items())
                or type(shutdown_timeout_s) not in (int,float) or not math.isfinite(shutdown_timeout_s)
                or shutdown_timeout_s <= 0):
            raise DataflowError('INVALID_CONTRACT', 'Child command requires bounded original process parameters')
        # Check peak input size before constructing copies for Popen/JSON.
        if sum(len(v) for v in command)+sum(len(k)+len(v) for k,v in env.items()) > LAUNCH_BYTES//4:
            raise DataflowError('BUDGET_EXCEEDED', 'Child command/environment exceeds bootstrap holding')
        document([list(command),env], LAUNCH_BYTES)
        if network_policy is not None:
            from demiflow.resources.network_isolation import POLICY, validate_inherited_files
            if network_policy != POLICY:
                raise DataflowError('INVALID_CONTRACT', 'Unknown original child network isolation')
            validate_inherited_files((self.owner['unit_fd'], *resource_fds))
        self._network_policy = network_policy
        self._directory.mkdir(parents=True, exist_ok=False)
        declaration = dict(parent=self.owner['parent'], unit=self.owner['unit'], command=list(command),
            directory=str(self._directory), shutdown_timeout_s=shutdown_timeout_s,
            startup_deadline=deadline, max_rss_bytes=max_rss_bytes,merge_stderr=merge_stderr,
            network_policy=network_policy, resource_fds=list(resource_fds))
        raw = document(declaration, LAUNCH_BYTES).decode('utf-8')
        driver, guardian = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        driver.setblocking(False)
        self._control = driver
        self._creating = True  # Once Popen is entered, never infer never_spawned.
        try:
            self._save_owner(spawn_entered=True)
            from demiflow.resources import child_guardian
            inherited = tuple(dict.fromkeys((self.owner['unit_fd'],guardian.fileno(),*resource_fds)))
            self._guardian = subprocess.Popen([sys.executable,'-I','-B',child_guardian.__file__,raw,str(guardian.fileno())],
                cwd=cwd, env={**env,UNIT_ENV:str(self.owner['unit_fd'])}, pass_fds=inherited,
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                bufsize=0, start_new_session=True)
            self._guardian_birth = process_identity(self._guardian.pid)
            self._stdin = CommandStdin(self._guardian.stdin, self.limit)
            self._stdout = CommandStdout(self._guardian.stdout, self.limit)
        finally:
            guardian.close()

    def observe_birth(self, bounds):
        if self._birth is not None:
            return True
        if self._birth_message is None:
            try:
                self._birth_message = receive(self._control)
            except BlockingIOError:
                return False
            except Exception as error:
                raise DataflowError('UNKNOWN_EFFECT', 'Child birth control is unconfirmed') from error
        value=self._birth_message
        from demiflow.execution.contracts.worker_process import ChildProcessBirth, encode_child_process_fact
        if value.keys() != {'kind','parent','guardian','command','unit'} or value['kind'] != 'born':
            raise DataflowError('FENCED', 'Unknown original child birth reply')
        physical = _read(self._directory/'physical.json')
        if value != dict(kind='born',**physical) or physical['parent'] != self.owner['parent'] or physical['unit'] != self.owner['unit']:
            raise DataflowError('FENCED', 'Child control differs from its original durable physical observation')
        terminal = None
        if birth_start(physical['command']['pid']) != physical['command']['start']:
            terminal = _read(self._directory/'terminal.json')
        if (physical['guardian'] != self._guardian_birth
                or terminal is not None and (terminal['physical'] != physical or terminal['descendants_empty'] is not True)):
            raise DataflowError('UNKNOWN_EFFECT', 'Original guardian or command birth is unavailable')
        fields = {k:self.owner[k] for k in ('run_id','attempt','fence','scope_id','allocation_id','boot_id',
            'provider_uid','host_id','machine_id','host_boot_id','pid_namespace')}
        fact = ChildProcessBirth('demiflow.child_process_birth.v1', **fields, intent_id=self.intent_id,
            **physical, evidence_ref=evidence_reference(self.owner['directory'],self.intent_id))
        if self._network_policy is not None:
            from demiflow.resources.network_isolation import POLICY_DIGEST
            from ..contracts.browser_network import (
                SCHEMA, browser_network_policy_digest, validate_network_binding)
            network = _read(self._directory/'network.json')
            observed = network['observation']
            if (network['physical'] != physical or observed['policy'] != self._network_policy
                    or observed['policy_digest'] != POLICY_DIGEST
                    or any(os.readlink('/proc/'+str(physical[k]['pid'])+'/ns/net') != observed['network_namespace']
                           for k in ('guardian', 'command'))):
                raise DataflowError('FENCED', 'Child isolation differs from its original pre-exec observation')
            binding = dict(schema=SCHEMA, child_intent=self._control_owner._intent_control,
                allocation_id=fact.allocation_id, boot_id=fact.boot_id,
                policy=self._network_policy, policy_digest=browser_network_policy_digest(bounds=bounds),
                isolation_id=observed['isolation_id'], observation_revision=observed['observation_revision'])
            self._network_binding = validate_network_binding(binding, birth=fact,
                occurrence_id=self._control_owner._occurrence, bounds=bounds)
        _save(self._directory/'birth.json', encode_child_process_fact(fact,bounds=bounds))
        self._birth = fact
        return True

    def open_exec(self):
        if not self._exec_sent:
            send(self._control, {'kind':'exec'})
            self._exec_sent = True
        if self._opened:
            return True
        try:
            reply = receive(self._control)
        except BlockingIOError:
            return False
        except Exception as error:
            raise DataflowError('UNKNOWN_EFFECT', 'Original child exec gate acknowledgement is unknown') from error
        if reply != {'kind':'exec_opened'}:
            raise DataflowError('FENCED', 'Unexpected original child exec confirmation')
        self._opened = True
        return True

    async def wait(self, *, deadline):
        """Wait for this command's exit; descendant cleanup is a separate close."""
        while self.returncode is None:
            await asyncio.sleep(min(.01,remaining(deadline)))
        return self.returncode

    async def bind_work(self, process_control, *, deadline):
        """Reuse this original tree only through another authenticated 08 port."""
        remaining(deadline)
        from .managed_http_child import _OwnedProcessControl
        from .process_owner import _ProcessPort
        if type(process_control) not in (_OwnedProcessControl, _ProcessPort):
            raise DataflowError('FENCED', 'Child rebind requires the original narrow process port')
        process_control._bind_existing(self,deadline=deadline)

    async def close_tree(self, *, shutdown_timeout_s, bounds):
        """Retain the first deadline and original handle until observed tree exit."""
        from demiflow.execution.contracts.worker_process import ChildExitProof, child_process_birth_digest
        if self._retirement_proof is not None:
            return self._retirement_proof
        if self._close_deadline is None:
            if type(shutdown_timeout_s) not in (int,float) or not math.isfinite(shutdown_timeout_s) or shutdown_timeout_s <= 0:
                raise DataflowError('INVALID_CONTRACT', 'Child close needs a positive finite duration')
            self._close_deadline = time.monotonic()+shutdown_timeout_s
        if not self._creating:
            self._closed = True  # Permanently revoke before any physical creation.
            proof = ChildExitProof('demiflow.child_process_exit.v1',self.intent_id,'never_spawned',
                evidence_reference(self.owner['directory'],self.intent_id),int(time.time()*1000),None)
            self._directory.mkdir(parents=True,exist_ok=True)
            self._save_owner(spawn_entered=False)
        else:
            if self._guardian is None:
                raise DataflowError('UNKNOWN_EFFECT', 'Original child Popen outcome remains unknown')
            from demiflow.resources.process_unit import _signal_birth
            if self._guardian.poll() is None:
                _signal_birth(self._guardian.pid,self._guardian_birth['start'],signal.SIGTERM)
            while self._guardian.poll() is None and time.monotonic() < self._close_deadline:
                await asyncio.sleep(max(0,min(.01,self._close_deadline-time.monotonic())))
            if self._guardian.poll() is None:
                raise DataflowError('UNKNOWN_EFFECT', 'Original guardian has not proved complete tree exit')
            # Birth may have arrived while cancellation interrupted startup.
            if self._birth is None:
                self.observe_birth(bounds)
            terminal = _read(self._directory/'terminal.json')
            expected = {k:dict(getattr(self.birth,k)) for k in ('parent','guardian','command','unit')}
            if (terminal['physical'] != expected or terminal['descendants_empty'] is not True
                    or birth_start(self.birth.guardian['pid']) == self.birth.guardian['start']
                    or birth_start(self.birth.command['pid']) == self.birth.command['start']):
                raise DataflowError('UNKNOWN_EFFECT', 'Original child terminal proof is incomplete')
            proof = ChildExitProof('demiflow.child_process_exit.v1',self.intent_id,'tree_exited',
                self.birth.evidence_ref,int(time.time()*1000),child_process_birth_digest(self.birth),True,True,True)
        from demiflow.execution.contracts.worker_process import encode_child_process_fact
        _save(self._directory/'exit.json',encode_child_process_fact(proof,bounds=bounds))
        # Physical buffers and FDs can be released independently of an unknown
        # journal retirement ACK; the original handle/intent remains retained.
        for stream in (self._stdin,self._stdout,self._control):
            if stream is not None:
                stream.close()
        self._holds.close()
        self._retirement_proof = proof
        self._closed = True
        return proof


class CommandStdin:
    """One original bytes frame; partial writes retain its undrained suffix."""
    def __init__(self, stream, limit):
        self.stream,self.limit,self.pending,self.offset = stream,limit,None,0
        os.set_blocking(stream.fileno(),False)

    def write(self, data):
        """Accept <= limit bytes only after the preceding frame drained."""
        if type(data) is not bytes or len(data)>self.limit:
            raise DataflowError('BUDGET_EXCEEDED','Child write frame exceeds its original byte limit')
        if self.pending is not None:
            raise DataflowError('CAPACITY_PENDING','Original child write frame remains undrained')
        self.pending,self.offset=data,0

    async def drain(self, *, deadline):
        """Write the same pending frame within one absolute deadline."""
        while self.pending is not None:
            remaining(deadline)
            try:
                self.offset+=os.write(self.stream.fileno(),memoryview(self.pending)[self.offset:])
            except BlockingIOError:
                await asyncio.sleep(min(.01,remaining(deadline)))
                continue
            if self.offset==len(self.pending):
                self.pending,self.offset=None,0

    def close(self):
        """Close the original pipe and release its actual retained frame."""
        self.stream.close()
        self.pending=None


class CommandStdout:
    """Hard-bounded raw line reader; oversized output retains cleanup ownership."""
    def __init__(self, stream, limit):
        self.stream,self.limit,self.buffer=stream,limit,bytearray()
        self.eof=False
        os.set_blocking(stream.fileno(),False)

    async def readline(self, *, deadline):
        """Return one <= limit line or b'' at EOF without reading past the bound."""
        while True:
            remaining(deadline)
            position=self.buffer.find(b'\n')
            count=position+1 if position>=0 else len(self.buffer) if self.eof else 0
            if count>self.limit or len(self.buffer)>self.limit and position<0:
                raise DataflowError('BUDGET_EXCEEDED','Child output line exceeds its original byte limit')
            if count or self.eof:
                value=bytes(memoryview(self.buffer)[:count])
                del self.buffer[:count]
                return value
            try:
                raw=os.read(self.stream.fileno(),min(65536,self.limit+1-len(self.buffer)))
            except BlockingIOError:
                await asyncio.sleep(min(.01,remaining(deadline)))
                continue
            if not raw:
                self.eof=True
            self.buffer.extend(raw)

    def close(self):
        """Release this actual read buffer only after its original pipe closes."""
        self.stream.close()
        self.buffer.clear()
