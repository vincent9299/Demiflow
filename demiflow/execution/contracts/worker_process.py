"""Local ports for child processes inside an already admitted worker unit."""
from typing import Mapping, Protocol
from dataclasses import dataclass, fields

from .dataflow_errors import DataflowError


def _invalid(message):
    return DataflowError('INVALID_CONTRACT', message)


def _uint(value, *, positive=False):
    if type(value) is not int or not int(positive) <= value <= 2**63 - 1:
        raise _invalid('Process fact requires a bounded integer')


def _text(value):
    if type(value) is not str or not 0 < len(value) <= 256 or '\x00' in value:
        raise _invalid('Process fact requires bounded nonempty text')


def _process(value):
    from demiflow.resources.contracts import _plain_mapping
    if _plain_mapping(value) is None or set(value) != {'pid', 'start'}:
        raise _invalid('Process birth requires original pid and start')
    _uint(value['pid'], positive=True)
    if (type(value['start']) is not str or not 1 <= len(value['start']) <= 32
            or not value['start'].isascii() or not value['start'].isdecimal()):
        raise _invalid('Process start must retain the original Linux birth string')
    from types import MappingProxyType
    return MappingProxyType(dict(value))


def _unit(value):
    from demiflow.resources.contracts import _plain_mapping
    if _plain_mapping(value) is None or set(value) != {'device', 'inode'}:
        raise _invalid('Process unit requires original device and inode')
    _uint(value['device'])
    _uint(value['inode'], positive=True)
    from types import MappingProxyType
    return MappingProxyType(dict(value))


@dataclass(frozen=True)
class ChildProcessBirth:
    """08's observed physical birth; shape equality alone proves no authority."""
    schema: str
    run_id: str
    attempt: int
    fence: str
    scope_id: str
    allocation_id: str
    boot_id: str
    provider_uid: str
    host_id: str
    intent_id: str
    machine_id: str
    host_boot_id: str
    pid_namespace: str
    parent: Mapping
    guardian: Mapping
    command: Mapping
    unit: Mapping
    evidence_ref: str

    def __post_init__(self):
        if self.schema != 'demiflow.child_process_birth.v1':
            raise _invalid('Unknown child birth version')
        _uint(self.attempt)
        for name in ('run_id', 'fence', 'scope_id', 'allocation_id', 'boot_id',
                     'provider_uid', 'host_id', 'intent_id', 'machine_id', 'host_boot_id', 'pid_namespace'):
            _text(getattr(self, name))
        if type(self.evidence_ref) is not str or not 0 < len(self.evidence_ref) <= 4096 or '\x00' in self.evidence_ref:
            raise _invalid('Invalid original child evidence reference')
        for name in ('parent', 'guardian', 'command'):
            object.__setattr__(self, name, _process(getattr(self, name)))
        object.__setattr__(self, 'unit', _unit(self.unit))
        if len({self.parent['pid'], self.guardian['pid'], self.command['pid']}) != 3:
            raise _invalid('Child parent, guardian and command require distinct births')


@dataclass(frozen=True)
class ChildExitProof:
    """Original intent terminal evidence; never a substitute for 08 verification."""
    schema: str
    intent_id: str
    kind: str
    evidence_ref: str
    observed_at_ms: int
    birth_digest: str | None
    guardian_gone: bool | None = None
    command_gone: bool | None = None
    descendants_empty: bool | None = None

    def __post_init__(self):
        if self.schema != 'demiflow.child_process_exit.v1':
            raise _invalid('Unknown child exit version')
        _text(self.intent_id)
        _uint(self.observed_at_ms)
        if type(self.evidence_ref) is not str or not 0 < len(self.evidence_ref) <= 4096 or '\x00' in self.evidence_ref:
            raise _invalid('Invalid original child exit evidence reference')
        flags = (self.guardian_gone, self.command_gone, self.descendants_empty)
        if self.kind == 'never_spawned':
            if self.birth_digest is not None or any(flag is not None for flag in flags):
                raise _invalid('Never-spawned proof cannot contain a physical birth or exit claims')
        elif self.kind == 'tree_exited':
            from .dataflow import _sha256
            _sha256(self.birth_digest, 'ChildExitProof.birth_digest')
            if any(flag is not True for flag in flags):
                raise _invalid('Tree exit requires all three actual exit facts')
        else:
            raise _invalid('Unknown child exit kind')


def encode_child_process_fact(value, *, bounds):
    """Project one closed physical fact inside its original control envelope."""
    from .dataflow import thaw_json
    from .recovery_contract import document
    if type(value) not in (ChildProcessBirth, ChildExitProof):
        raise _invalid('Expected an original typed child process fact')
    result = {part.name: thaw_json(getattr(value, part.name)) for part in fields(value)}
    if type(value) is ChildExitProof and value.kind == 'never_spawned':
        for name in ('guardian_gone', 'command_gone', 'descendants_empty'):
            del result[name]
    document(result, maximum=min(8192, bounds.max_control_bytes))
    return result


def decode_child_process_fact(value, *, bounds):
    """Validate and freeze an original fact; no process, path or network IO."""
    from .local_boundary import _Budget
    from dataclasses import replace
    value = _Budget(replace(bounds, max_control_bytes=min(8192, bounds.max_control_bytes)), durable=False).copy(value)
    if type(value) is not dict:
        raise _invalid('Child process fact must be an object')
    schema = value.get('schema')
    cls = ChildProcessBirth if schema == 'demiflow.child_process_birth.v1' else ChildExitProof if schema == 'demiflow.child_process_exit.v1' else None
    if cls is None:
        raise _invalid('Unknown child process fact version')
    expected = {part.name for part in fields(cls)}
    if cls is ChildExitProof and value.get('kind') == 'never_spawned':
        expected -= {'guardian_gone', 'command_gone', 'descendants_empty'}
    if value.keys() != expected:
        raise _invalid('Unknown or missing child process fact field')
    result = cls(**value)
    encode_child_process_fact(result, bounds=bounds)
    return result


def child_process_birth_digest(birth):
    """Canonical original birth digest, excluding work and assignment epochs."""
    from .dataflow import thaw_json
    from .recovery_contract import identity
    if type(birth) is not ChildProcessBirth:
        raise _invalid('Birth digest requires a typed original physical birth')
    return identity({part.name: thaw_json(getattr(birth, part.name)) for part in fields(birth)})


def validate_child_process_control(kind, payload, *, identity=None):
    """Validate the closed original WorkerEvent body and its physical binding.

    The original host verifies actual evidence; this only checks data. Retired
    events retain their original cleanup work even after business revocation.
    """
    from demiflow.resources.contracts import _plain_mapping
    from .dataflow import _ident, _sha256
    branch = {'child_process_intent': 'occurrence_id', 'child_process_birth': 'birth',
              'bind_child_request_scope': 'occurrence_id', 'child_process_retired': 'exit_proof'}.get(kind)
    if (branch is None or _plain_mapping(payload) is None
            or payload.keys() != {'schema', 'operation_id', 'intent_id', branch}
            or payload['schema'] != 'demiflow.child_process_control.v1'):
        raise _invalid('Unknown or missing child lifecycle control field')
    _ident(payload['operation_id'], 'Child control operation')
    _ident(payload['intent_id'], 'Child control intent')
    if branch == 'occurrence_id':
        _sha256(payload[branch], 'Child control occurrence')
        return
    value = payload[branch]
    if _plain_mapping(value) is None:
        raise _invalid('Child lifecycle requires an original closed physical fact')
    validate_child_process_fact_fields(value)
    if value['intent_id'] != payload['intent_id']:
        raise _invalid('Child lifecycle fact differs from the original intent')
    if branch == 'birth':
        if value['schema'] != 'demiflow.child_process_birth.v1':
            raise _invalid('Child birth command requires a birth fact')
        if identity is not None and any(value[key] != identity[key] for key in
                ('run_id', 'attempt', 'fence', 'scope_id', 'allocation_id', 'boot_id')):
            raise DataflowError('FENCED', 'Child birth differs from the original event owner')
    elif value['schema'] != 'demiflow.child_process_exit.v1':
        raise _invalid('Child retirement requires an original exit proof')


def validate_child_process_fact_fields(value):
    """Check a fact without constructing a DTO or touching original evidence."""
    from demiflow.resources.contracts import _plain_mapping
    from .dataflow import _sha256
    if _plain_mapping(value) is None:
        raise _invalid('Child physical fact requires a plain object')
    from types import SimpleNamespace
    from .dataflow_codec import _Projection
    budget = _Projection(SimpleNamespace(max_control_bytes=8192, max_depth=32), emit=False, exact_only=True)
    budget.plain_map(value, budget.json, 0)
    if value.get('schema') == 'demiflow.child_process_birth.v1':
        if value.keys() != {part.name for part in fields(ChildProcessBirth)}:
            raise _invalid('Unknown or missing child birth field')
        _uint(value['attempt'])
        for name in ('run_id', 'fence', 'scope_id', 'allocation_id', 'boot_id', 'provider_uid',
                     'host_id', 'intent_id', 'machine_id', 'host_boot_id', 'pid_namespace'):
            _text(value[name])
        for name in ('parent', 'guardian', 'command'):
            _process(value[name])
        _unit(value['unit'])
        if len({value[name]['pid'] for name in ('parent', 'guardian', 'command')}) != 3:
            raise _invalid('Child process births must be distinct')
    elif value.get('schema') == 'demiflow.child_process_exit.v1':
        expected = {'schema', 'intent_id', 'kind', 'evidence_ref', 'observed_at_ms', 'birth_digest'}
        if value.get('kind') == 'tree_exited':
            expected |= {'guardian_gone', 'command_gone', 'descendants_empty'}
        if value.keys() != expected:
            raise _invalid('Unknown or missing child exit field')
        _text(value['intent_id'])
        _uint(value['observed_at_ms'])
        if value['kind'] == 'tree_exited':
            _sha256(value['birth_digest'], 'Original child birth digest')
            if any(value[name] is not True for name in ('guardian_gone', 'command_gone', 'descendants_empty')):
                raise _invalid('Tree exit requires every physical exit fact')
        elif value['kind'] != 'never_spawned' or value['birth_digest'] is not None:
            raise _invalid('Invalid never-spawned proof')
    else:
        raise _invalid('Unknown child physical fact version')
    evidence = value['evidence_ref']
    if type(evidence) is not str or not 0 < len(evidence) <= 4096 or '\x00' in evidence:
        raise _invalid('Invalid child evidence reference')


def encode_child_process_control(kind, *, operation_id, intent_id, bounds,
                                 occurrence_id=None, birth=None, exit_proof=None):
    """Encode one closed child lifecycle command on the existing journal lane."""
    value = {'schema': 'demiflow.child_process_control.v1', 'operation_id': operation_id, 'intent_id': intent_id}
    if kind in ('child_process_intent', 'bind_child_request_scope') and birth is None and exit_proof is None:
        value['occurrence_id'] = occurrence_id
    elif kind == 'child_process_birth' and occurrence_id is None and exit_proof is None:
        value['birth'] = encode_child_process_fact(birth, bounds=bounds)
    elif kind == 'child_process_retired' and occurrence_id is None and birth is None:
        value['exit_proof'] = encode_child_process_fact(exit_proof, bounds=bounds)
    validate_child_process_control(kind, value)
    from .recovery_contract import document
    document(value, maximum=bounds.max_control_bytes)
    return value


def decode_child_process_reply(value, *, bounds):
    """Decode birth/rebind ACK data; it cannot authorize a self-reported binding."""
    from .local_boundary import _Budget, _freeze
    from .dataflow import _sha256, _ident
    from .request_shares import RequestSenderBinding, _fields
    value = _Budget(bounds, durable=False).copy(value)
    if type(value) is not dict or value.keys() != {'intent_id', 'birth_digest', 'sender_id', 'request_binding'}:
        raise _invalid('Unknown or missing child process reply field')
    _ident(value['intent_id'], 'Child reply intent')
    _sha256(value['birth_digest'], 'Child reply birth')
    _sha256(value['sender_id'], 'Child reply sender')
    if value['request_binding'] is not None:
        binding = RequestSenderBinding(**_fields(value['request_binding'], RequestSenderBinding))
        if (binding.sender_id != value['sender_id'] or binding.work_id is None or binding.scope_id is None
                or len(binding.policy_refs) > 32):
            raise _invalid('Child reply binding differs from its original sender or work')
    return _freeze(value)


def encode_child_process_reply(value, *, bounds):
    """Encode the same bounded birth/rebind ACK; no binding is inferred."""
    from .dataflow import thaw_json
    return thaw_json(decode_child_process_reply(value, bounds=bounds))


@dataclass(frozen=True)
class ProcessIORequirements:
    """08's passive bound for original startup and simultaneous IPC holding."""
    file_slots: int
    read_bytes: int
    write_bytes: int
    bootstrap_bytes: int
    fixed_bytes: int

    def __post_init__(self):
        for part in fields(self):
            _uint(getattr(self, part.name))
        _uint(self.resident_bytes)

    @property
    def resident_bytes(self):
        """Total original raw-buffer and fixed-memory holding, without a grant."""
        return self.read_bytes + self.write_bytes + self.bootstrap_bytes + self.fixed_bytes


class GuardedStdin(Protocol):
    def write(self, data: bytes) -> None:
        """Accept one frame <= limit, only when no undrained frame is held."""
        ...
    async def drain(self, *, deadline: float) -> None:
        """Drain that same frame within the current operation's absolute deadline."""
        ...


class GuardedStdout(Protocol):
    async def readline(self, *, deadline: float) -> bytes:
        """Return one <= limit frame or b'' at EOF; overflow retains cleanup."""
        ...


class GuardedProcess(Protocol):
    """Actual command IPC; command exit does not prove the entire tree exited."""
    @property
    def pid(self) -> int: ...
    @property
    def birth(self) -> ChildProcessBirth: ...
    @property
    def returncode(self) -> int | None: ...
    @property
    def stdin(self) -> GuardedStdin: ...
    @property
    def stdout(self) -> GuardedStdout: ...
    async def wait(self, *, deadline: float) -> int:
        """Wait only for this original command, without extending the deadline."""
        ...
    async def bind_work(self, process_control: 'OwnedProcessControl', *, deadline: float) -> None:
        """Rebind the same birth after actual old-work drain; never respawn."""
        ...


class OwnedProcessControl(Protocol):
    """Start and close one operator child under its already admitted unit."""
    def device_binding(self) -> Mapping | None:
        """Read and verify this operator's original optional device grant."""
        ...

    def spawn(self, command, *, cwd, env, shutdown_timeout_s, resource_fds=()):
        """Start one command tree under the original unit and current work grant."""
        ...

    def ipc_requirements(self, *, limit: int) -> ProcessIORequirements:
        """Bound actual FD/buffer peaks before creation; no IO or idle-capacity query."""
        ...

    async def spawn_ipc(self, command, *, cwd, env, shutdown_timeout_s,
                        limit: int, deadline: float) -> GuardedProcess:
        """Open bounded command IPC after durable birth ACK within this deadline."""
        ...

    async def close(self, process, *, shutdown_timeout_s) -> None:
        """Confirm tree exit; first close fixes its deadline and retries retain it.

        Unknown exit retains this original handle, FD/control holds and cleanup
        owner across work changes; wait/returncode alone cannot release them.
        """
        ...


class WorkerProcessControl(Protocol):
    """Project only permitted operator lifecycles from an authenticated work."""
    def operator(self, occurrence_id: str) -> OwnedProcessControl:
        """Bind one lifecycle to an occurrence in this authenticated work."""
        ...
