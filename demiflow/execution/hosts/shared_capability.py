"""Observe host-local sealed backing and descriptor passing within the probe grant."""
from contextlib import ExitStack
import array
import errno
import mmap
import os
import socket


def probe_shared_memory(*, store, bounds, deadline):
    """Prove the local native primitive; this is never pair authorization.

    One byte, one sealed memfd and one Unix socketpair exercise the same Linux
    primitives as the original transport. The transferred descriptor must name
    that exact immutable backing and expose its byte read-only. All descriptors
    and mappings exit before a successful reply; no capability is inferred from
    provider name, operating-system name or a user declaration.
    """
    from .domain_probe import remaining
    from ..contracts.record_codec import admit_workspace
    from ..exchange.dataflow_transport import _memfd, _ADD_SEALS, _GET_SEALS, _SEALS, fcntl
    if (not hasattr(socket, 'SCM_RIGHTS') or not hasattr(socket.socket, 'sendmsg')
            or not hasattr(socket.socket, 'recvmsg')):
        return False
    admit_workspace(4096, bounds)
    try:
        # mmap retains a duplicate FD too: original+two sockets+received+map=5.
        with store.file_slots(5), ExitStack() as owned:
            fd = _memfd('demiflow-host-shared-probe')
            owned.callback(os.close, fd)
            os.ftruncate(fd, 1)
            with mmap.mmap(fd, 1, access=mmap.ACCESS_WRITE) as writable:
                writable[0] = 71
            fcntl.fcntl(fd, _ADD_SEALS, _SEALS)
            sender, receiver = socket.socketpair()
            owned.enter_context(sender); owned.enter_context(receiver)
            sender.settimeout(remaining(deadline) / 1000)
            receiver.settimeout(remaining(deadline) / 1000)
            rights = array.array('i', [fd])
            if sender.sendmsg([b'S'], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, rights)]) != 1:
                return False
            raw, ancillary, flags, _ = receiver.recvmsg(1, socket.CMSG_SPACE(rights.itemsize),
                getattr(socket, 'MSG_CMSG_CLOEXEC', 0))
            received = []
            for level, kind, payload in ancillary:
                if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                    values = array.array('i')
                    values.frombytes(payload[:len(payload) - len(payload) % values.itemsize])
                    for item in values:
                        owned.callback(os.close, item)
                        os.set_inheritable(item, False)
                        received.append(item)
            if raw != b'S' or flags & getattr(socket, 'MSG_CTRUNC', 0) or len(received) != 1:
                return False
            other = received[0]
            original, observed = os.fstat(fd), os.fstat(other)
            if ((original.st_dev, original.st_ino, original.st_size)
                    != (observed.st_dev, observed.st_ino, observed.st_size)
                    or fcntl.fcntl(other, _GET_SEALS) & _SEALS != _SEALS):
                return False
            with mmap.mmap(other, 1, flags=mmap.MAP_PRIVATE, prot=mmap.PROT_READ) as readonly:
                valid = readonly[0] == 71
            remaining(deadline)
            return valid
    except OSError as error:
        if error.errno not in (errno.ENOSYS, errno.EOPNOTSUPP, errno.EPERM, errno.EACCES, errno.EINVAL,
                              errno.EAFNOSUPPORT, errno.EPROTONOSUPPORT):
            raise
        return False


def observe_host_shared_memory(host, *, store, bounds, deadline, provider=None):
    """Obtain only a closed bool from the original authenticated host carrier."""
    from .domain_probe import invoke_probe, request
    from ..contracts.dataflow_errors import DataflowError
    reply = invoke_probe(host, request('shared_memory', {}, bounds),
        store=store, bounds=bounds, deadline=deadline, provider=provider)
    if reply.get('complete') is not True:
        return False
    result = reply.get('result')
    if type(result) is not dict or set(result) != {'shared_memory'} or type(result['shared_memory']) is not bool:
        raise DataflowError('INVALID_CONTRACT', 'Host shared-memory observation has an invalid shape')
    return result['shared_memory']
