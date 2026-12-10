"""Linux child-only network isolation, established before any business exec.

An empty user-owned network namespace isolates routes and interfaces. Dropped
capabilities, no-new-privileges and a syscall filter keep descendants there.
Only inherited pipes/files and locally created Unix socket pairs remain useful;
no inherited network socket or namespace descriptor is admitted.
"""
import ctypes
import errno
import hashlib
import json
import os
import stat

POLICY = 'deny_external_v1'
POLICY_DIGEST = hashlib.sha256(
    b'demiflow.browser_network.linux-user-net-ns.capless.nnp.no-connect-no-dgram-no-uring.v1'
).hexdigest()


def validate_inherited_files(fds):
    """Reject sockets and namespace handles before an isolated child is born."""
    for fd in fds:
        mode = os.fstat(fd).st_mode
        target = os.readlink('/proc/self/fd/' + str(fd))
        if not (stat.S_ISFIFO(mode) or stat.S_ISREG(mode) and target.startswith('/')):
            raise ValueError('Isolated child may inherit only original files and pipes')


def _checked(result, operation):
    if result != 0:
        code = ctypes.get_errno()
        raise OSError(code, operation + ': ' + os.strerror(code))


def _filter():
    # libseccomp resolves native syscall numbers and checks the architecture.
    # clone3's opaque pointer cannot be inspected: ENOSYS selects libc's clone
    # fallback, whose namespace flags are filtered explicitly.
    lib = ctypes.CDLL('libseccomp.so.2', use_errno=True)
    lib.seccomp_init.argtypes = [ctypes.c_uint32]
    lib.seccomp_init.restype = ctypes.c_void_p
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    lib.seccomp_syscall_resolve_name.restype = ctypes.c_int
    class Compare(ctypes.Structure):
        _fields_ = [('arg', ctypes.c_uint), ('op', ctypes.c_int),
                    ('mask', ctypes.c_uint64), ('value', ctypes.c_uint64)]
    lib.seccomp_rule_add_array.argtypes = [
        ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint,
        ctypes.POINTER(Compare)]
    lib.seccomp_load.argtypes = [ctypes.c_void_p]
    lib.seccomp_release.argtypes = [ctypes.c_void_p]
    context = lib.seccomp_init(0x7fff0000)  # SCMP_ACT_ALLOW
    if not context:
        raise OSError('Cannot allocate original child network syscall filter')
    try:
        def deny(name, code=errno.EPERM, compare=None):
            syscall = lib.seccomp_syscall_resolve_name(name.encode('ascii'))
            if syscall < 0:
                return
            result = lib.seccomp_rule_add_array(context, 0x50000 | code, syscall,
                int(compare is not None), None if compare is None else ctypes.byref(compare))
            if result:
                raise OSError(-result, 'Cannot install network syscall rule: ' + name)
        for name in ('setns', 'unshare', 'connect', 'io_uring_setup', 'io_uring_enter', 'io_uring_register'):
            deny(name)
        deny('clone3', errno.ENOSYS)
        for flag in (0x10000000, 0x40000000):  # CLONE_NEWUSER / CLONE_NEWNET
            deny('clone', compare=Compare(0, 7, flag, flag))  # MASKED_EQ
        # Chromium's profile singleton needs a local stream listener. No
        # connecting socket or datagram can reach a host service. Datagram
        # pairs are also refused: sendmsg could otherwise name another peer.
        deny('socket', compare=Compare(0, 1, 1, 0))
        deny('socketpair', compare=Compare(0, 1, 1, 0))
        for name in ('socket', 'socketpair'):
            deny(name, compare=Compare(1, 7, 15, 2))  # MASKED_EQ SOCK_DGRAM
        result = lib.seccomp_load(context)
        if result:
            raise OSError(-result, 'Cannot activate original network syscall filter')
    finally:
        lib.seccomp_release(context)


def enter_isolation():
    """Isolate this dedicated supervisor and every future descendant.

    Never call in a Worker/driver: only its separately spawned guardian or a
    disposable capability probe may enter. Failure prevents business exec.
    """
    libc = ctypes.CDLL(None, use_errno=True)
    previous = os.readlink('/proc/self/ns/net')
    uid, gid = os.getuid(), os.getgid()
    _checked(libc.unshare(0x10000000), 'create child user namespace')
    with open('/proc/self/setgroups', 'w') as stream:
        stream.write('deny')
    with open('/proc/self/uid_map', 'w') as stream:
        stream.write(f'0 {uid} 1')
    with open('/proc/self/gid_map', 'w') as stream:
        stream.write(f'0 {gid} 1')
    _checked(libc.unshare(0x40000000), 'create child network namespace')
    current = os.readlink('/proc/self/ns/net')
    if current == previous:
        raise RuntimeError('Child network namespace did not change')
    # Prevent privilege restoration during exec, including setuid executables.
    _checked(libc.prctl(38, 1, 0, 0, 0), 'set child no-new-privileges')
    for capability in range(64):
        result = libc.prctl(24, capability, 0, 0, 0)  # CAPBSET_DROP
        if result and ctypes.get_errno() != errno.EINVAL:
            _checked(result, 'drop child capability bounding set')
    class Header(ctypes.Structure):
        _fields_ = [('version', ctypes.c_uint32), ('pid', ctypes.c_int)]
    class Data(ctypes.Structure):
        _fields_ = [('effective', ctypes.c_uint32), ('permitted', ctypes.c_uint32),
                    ('inheritable', ctypes.c_uint32)]
    header, data = Header(0x20080522, 0), (Data * 2)()
    _checked(libc.capset(ctypes.byref(header), data), 'drop child capabilities')
    _filter()
    return dict(policy=POLICY, policy_digest=POLICY_DIGEST,
                isolation_id='net-'+current.removeprefix('net:[').removesuffix(']'),
                network_namespace=current,
                observation_revision=1)


if __name__ == '__main__':
    print(json.dumps(enter_isolation(), sort_keys=True), flush=True)
