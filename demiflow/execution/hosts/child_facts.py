"""Physical child verification through the original admitted host provider."""
import threading
from weakref import WeakKeyDictionary

from demiflow.execution.contracts.dataflow_errors import DataflowError

_providers=WeakKeyDictionary()
_lock=threading.Lock()


def register_provider(worker_host, provider):
    """Retain only the admitted run's current connection, never a new allocation."""
    with _lock:
        _providers[worker_host]=provider


def verify_child_process_fact(*, worker_host, allocation, intent_id, birth=None, exit_proof=None, bounds, deadline):
    """Verify original physical facts; malformed or unreadable evidence never grants."""
    from collections.abc import Mapping
    from demiflow.resources.contracts import ResourceError
    if (not isinstance(allocation, Mapping)
            or not {'scope_id','allocation_id','document'} <= allocation.keys()
            or not isinstance(allocation['document'], Mapping)):
        raise DataflowError('INVALID_CONTRACT', 'Child verification needs the complete original resource row')
    try:
        return _verify_child_process_fact(worker_host=worker_host, allocation=allocation,
            intent_id=intent_id, birth=birth, exit_proof=exit_proof, bounds=bounds, deadline=deadline)
    except ResourceError as error:
        code = 'FENCED' if error.code in ('FENCED', 'ARTIFACT_MISMATCH') else 'UNKNOWN_EFFECT'
        raise DataflowError(code, 'Original provider cannot verify child evidence') from error
    except (OSError, KeyError, ValueError, TypeError) as error:
        raise DataflowError('UNKNOWN_EFFECT', 'Original child evidence is unavailable or malformed') from error


def _verify_child_process_fact(*, worker_host, allocation, intent_id, birth=None, exit_proof=None, bounds, deadline):
    """Authenticate original evidence through 08, without journal-side path IO.

    A matching fact alone is insufficient. The original provider must still
    expose the same physical observation domain and allocation evidence root.
    Missing original connection or unreadable evidence remains unknown.
    """
    from .guarded_process import remaining
    from ..contracts.dataflow import WorkerHostRef
    from ..contracts.worker_process import ChildProcessBirth, ChildExitProof, encode_child_process_fact
    remaining(deadline)
    if type(worker_host) is not WorkerHostRef or (birth is None and exit_proof is None):
        raise DataflowError('FENCED','Child verification requires its original admitted host and fact')
    worker_host.__post_init__()
    for value,kind in ((birth,ChildProcessBirth),(exit_proof,ChildExitProof)):
        if value is not None:
            if type(value) is not kind or value.intent_id!=intent_id:
                raise DataflowError('FENCED','Child verification differs from the original intent')
            encode_child_process_fact(value,bounds=bounds)
    with _lock:
        provider=_providers.get(worker_host)
    if provider is None:
        raise DataflowError('UNKNOWN_EFFECT','Original run provider is not connected for child verification')
    if birth is not None and birth.run_id!=worker_host.execution_binding[0]:
        raise DataflowError('FENCED','Child fact belongs to another admitted run')
    from demiflow.resources.local import LocalResourceProvider
    if isinstance(provider,LocalResourceProvider):
        verify_local_child(provider.unit,allocation,intent_id=intent_id,birth=birth,exit_proof=exit_proof,
                           bounds=bounds,deadline=deadline)
        return
    verify=getattr(provider,'verify_child_process_fact',None)
    if verify is None:
        raise DataflowError('UNKNOWN_EFFECT','Original provider child observation is unavailable')
    verify(allocation,intent_id=intent_id,birth=birth,exit_proof=exit_proof,bounds=bounds,deadline=deadline)
    remaining(deadline)


def verify_local_child(unit, allocation, *, intent_id, birth=None, exit_proof=None, bounds, deadline):
    """Verify local/Thread child evidence against the original provider unit."""
    from .guarded_process import _read, evidence_reference, remaining
    from ..contracts.worker_process import encode_child_process_fact, child_process_birth_digest, decode_child_process_fact
    from demiflow.resources.contracts import identifier
    from demiflow.resources.process_observation import machine_identity, visibility
    from demiflow.resources.process_unit import birth_start
    remaining(deadline)
    identifier(intent_id)
    directory=unit.directory(allocation['scope_id'],allocation['allocation_id'])
    child=directory/'children'/intent_id
    original=_read(child/'owner.json')
    reference=evidence_reference(directory,intent_id)
    observed=allocation['document']
    if (original['scope_id']!=allocation['scope_id'] or original['allocation_id']!=allocation['allocation_id']
            or original['provider_uid']!=observed['provider_uid']
            or observed['boot_id'] is not None and original['boot_id']!=observed['boot_id']):
        raise DataflowError('FENCED','Child owner differs from the original persisted allocation')
    visible=visibility()
    if (original['machine_id'],original['host_boot_id'],original['pid_namespace'])!=(machine_identity(),visible['boot_id'],visible['pid_namespace']):
        raise DataflowError('UNKNOWN_EFFECT','Original child machine/boot/namespace is unavailable')
    st=(directory/'unit.lock').stat(follow_symlinks=False)
    if {'device':st.st_dev,'inode':st.st_ino}!=original['unit']:
        raise DataflowError('UNKNOWN_EFFECT','Original allocation unit evidence was replaced')
    if birth is not None:
        raw=encode_child_process_fact(birth,bounds=bounds)
        if raw!=_read(child/'birth.json') or birth.evidence_ref!=reference:
            raise DataflowError('FENCED','Claimed birth differs from original physical evidence')
        if any(raw[k]!=v for k,v in original.items() if k not in ('spawn_entered',)):
            raise DataflowError('FENCED','Original child birth differs from its allocation owner')
        physical=_read(child/'physical.json')
        if any(physical[k]!=raw[k] for k in ('parent','guardian','command','unit')):
            raise DataflowError('FENCED','Original guardian physical record differs from child birth')
        if exit_proof is None and any(birth_start(raw[k]['pid'])!=raw[k]['start'] for k in ('guardian','command')):
            raise DataflowError('UNKNOWN_EFFECT','Original child birth is no longer live before its execution ACK')
    if exit_proof is not None:
        if encode_child_process_fact(exit_proof,bounds=bounds)!=_read(child/'exit.json') or exit_proof.evidence_ref!=reference:
            raise DataflowError('FENCED','Claimed child exit differs from original durable evidence')
        if exit_proof.kind=='never_spawned':
            if birth is not None or original['spawn_entered'] is not False or (child/'physical.json').exists():
                raise DataflowError('FENCED','An attempted physical birth cannot be declared never spawned')
        else:
            if birth is None:
                birth=decode_child_process_fact(_read(child/'birth.json'),bounds=bounds)
                # Validate the loaded birth against the same owner, unit and
                # physical record before it can authenticate the exit digest.
                verify_local_child(unit,allocation,intent_id=intent_id,birth=birth,
                    exit_proof=exit_proof,bounds=bounds,deadline=deadline)
                return
            terminal=_read(child/'terminal.json')
            if (child_process_birth_digest(birth)!=exit_proof.birth_digest or terminal['descendants_empty'] is not True
                    or terminal['physical']!={k:dict(getattr(birth,k)) for k in ('parent','guardian','command','unit')}
                    or birth_start(birth.guardian['pid'])==birth.guardian['start']
                    or birth_start(birth.command['pid'])==birth.command['start']):
                raise DataflowError('UNKNOWN_EFFECT','Original child subtree exit is unconfirmed')
    remaining(deadline)
