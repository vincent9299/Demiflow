"""Linux x86-64 confinement primitives used only by the fixed child launcher.

Landlock mediates filesystem paths with the rights the running kernel's ABI
offers; a minimal seccomp denylist blocks the escapes Landlock cannot express
(socket/namespace/io_uring/ptrace, signalling every process, and truncation on
kernels before Landlock ABI 3) while allowing normal syscalls.
"""
import ctypes
import ctypes.util
import errno
import os
import platform
import socket
import stat

LIBC = ctypes.CDLL(None, use_errno=True)
SECCOMP = ctypes.CDLL(ctypes.util.find_library('seccomp'), use_errno=True)
READ_DIR = 1 << 3
READ = (1 << 2) | READ_DIR
EXEC = 1 << 0
WRITE = (1 << 1) | (1 << 4) | (1 << 5) | (1 << 7) | (1 << 8) | (1 << 12)
REFER = 1 << 13
TRUNCATE = 1 << 14
SCOPE_SIGNAL = 1 << 1


def landlock_abi():
    """Return kernel Landlock ABI version (0 if unavailable)."""
    abi = LIBC.syscall(444, 0, 0, 1)
    return int(abi) if abi >= 1 else 0


def tree_usage(paths, maximum=8192):
    """Bounded trusted accounting without following directory/link aliases."""
    count, used = 0, 0
    pending = []
    try:
        for path in paths:
            try:
                info = os.stat(path, follow_symlinks=False)
            except (FileNotFoundError, NotADirectoryError):
                continue
            if stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
                count += 1
                used += info.st_size
            elif stat.S_ISDIR(info.st_mode):
                try:
                    pending.append(os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC))
                except (FileNotFoundError, NotADirectoryError):
                    continue
            else:
                raise RuntimeError('Sandbox writable scope contains an unsupported inode')
        while pending:
            descriptor = pending.pop()
            try:
                try:
                    with os.scandir(descriptor) as entries:
                        for entry in entries:
                            count += 1
                            if count > maximum:
                                raise RuntimeError('Sandbox writable file count exceeded budget')
                            try:
                                info = entry.stat(follow_symlinks=False)
                            except (FileNotFoundError, NotADirectoryError):
                                continue
                            if stat.S_ISDIR(info.st_mode):
                                try:
                                    pending.append(os.open(entry.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                                                           dir_fd=descriptor))
                                except (FileNotFoundError, NotADirectoryError):
                                    continue
                            elif stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
                                used += info.st_size
                            else:
                                raise RuntimeError('Sandbox writable scope contains an unsupported inode')
                except (FileNotFoundError, NotADirectoryError):
                    continue
            finally:
                os.close(descriptor)
        return used, count
    finally:
        for descriptor in pending:
            os.close(descriptor)


def checked(result, label):
    if result < 0:
        raise OSError(ctypes.get_errno(), label)
    return result


def prctl(option, *args):
    return checked(LIBC.prctl(option, *args), 'prctl failed')


def landlock(read_paths, write_paths, runtime_paths, identities, *, read_policy='scoped', traversal_paths=(),
             denied_paths=(), credential_read_path=None):
    if platform.machine() != 'x86_64':
        raise RuntimeError('The development sandbox requires the qualified x86-64 ABI')
    if read_policy not in {'scoped', 'inherit_os'}:
        raise RuntimeError('Unsupported Landlock read policy')
    abi = checked(LIBC.syscall(444, 0, 0, 1), 'Landlock unavailable')
    if abi < 1:
        raise RuntimeError('Landlock ABI 1 is required')

    class Rules(ctypes.Structure):
        _fields_ = [('handled_access_fs', ctypes.c_uint64), ('handled_access_net', ctypes.c_uint64),
                    ('scoped', ctypes.c_uint64)]

    class PathRule(ctypes.Structure):
        _pack_ = 1
        _fields_ = [('access', ctypes.c_uint64), ('fd', ctypes.c_int32)]

    # Optional rights follow the kernel's Landlock ABI and are granted only on
    # writable paths. REFER (ABI 2, Linux 5.19) permits reparenting
    # (cross-directory rename/link); the kernel denies it with EXDEV whenever
    # it is not handled and granted. TRUNCATE (ABI 3, Linux 6.2) mediates
    # truncation per path; older kernels rely on the seccomp truncation rules.
    # Signal scoping (ABI 6, Linux 6.12) denies signals to processes outside
    # this domain. It never restricts the unconfined supervisor or
    # parent-death signals, whose sender is outside the domain, nor signals
    # between domain members.
    refer_bit = REFER if abi >= 2 else 0
    truncate_bit = TRUNCATE if abi >= 3 else 0
    scoped = SCOPE_SIGNAL if abi >= 6 else 0
    rules = Rules(((1 << 13) - 1) | refer_bit | truncate_bit, 0, scoped)
    # Pass only the attribute prefix in use: handled_access_fs, or all three
    # fields when scoping (handled_access_net stays 0, network is unmediated).
    rules_size = ctypes.sizeof(rules) if scoped else ctypes.sizeof(ctypes.c_uint64)
    file_mask = EXEC | (1 << 1) | (1 << 2) | truncate_bit
    flags = os.O_PATH | os.O_CLOEXEC | os.O_NOFOLLOW

    def add(fd, rights, directory):
        access = rights if directory else rights & file_mask
        if access:
            attr = PathRule(access, fd)
            checked(LIBC.syscall(445, descriptor, 1, ctypes.byref(attr), 0), 'Landlock path rule')

    fixed_reads = {'/dev/null', '/dev/zero', '/dev/urandom'}
    if credential_read_path:
        fixed_reads.add(credential_read_path)
    inherited = read_policy == 'inherit_os'

    # A Landlock grant covers all descendants. Split only the ancestors of a
    # denied name, and grant their public siblings as whole subtrees. Nothing
    # is read from the denied targets. Directory FDs pin each lookup while
    # the rules are built. The kernel owns the resulting policy after exec.
    denied = set(denied_paths) | {'/dev'}
    split = set()
    private_dirs = set()
    private_inodes = set()
    split_path_bytes = 0
    for path in denied:
        if path.count('/') > 256:
            raise RuntimeError('Sandbox denied path exceeds the directory depth budget')
        try:
            info = os.stat(path, follow_symlinks=False)
        except (FileNotFoundError, NotADirectoryError, PermissionError):
            info = None
        if info:
            private_inodes.add((info.st_dev, info.st_ino))
        while path != '/':
            path = os.path.dirname(path)
            if path not in split:
                split_path_bytes += len(os.fsencode(path))
                if len(split) >= 16384 or split_path_bytes > 8 * 1024**2:
                    raise RuntimeError('Sandbox denied directory inventory exceeds admission budget')
                split.add(path)
            if info is None or not stat.S_ISREG(info.st_mode):
                private_dirs.add(path)

    # Shared OS scratch directories (/tmp, /var/tmp) host unrelated services and
    # may hold hundreds of thousands of transient entries. Under inherit_os keep
    # them non-ambient and descend only into direct children explicitly required
    # by the sandbox's read/runtime scope (TMPDIR is already private_home).
    scratch_children = {}
    if inherited:
        for candidate in ('/tmp', '/var/tmp'):
            for root in dict.fromkeys((candidate, os.path.realpath(candidate))):
                if root != '/' and os.path.isdir(root):
                    scratch_children.setdefault(root, set())
        for bound in (*(p for p in read_paths if p not in fixed_reads), *runtime_paths):
            for scratch, names in scratch_children.items():
                prefix = scratch + '/'
                if bound.startswith(prefix):
                    child_name = bound[len(prefix):].split('/', 1)[0]
                    if child_name:
                        names.add(child_name)
        for scratch in scratch_children:
            path = scratch
            while True:
                if path not in split:
                    split_path_bytes += len(os.fsencode(path))
                    if len(split) >= 16384 or split_path_bytes > 8 * 1024**2:
                        raise RuntimeError('Sandbox denied directory inventory exceeds admission budget')
                    split.add(path)
                private_dirs.add(path)
                if path == '/':
                    break
                path = os.path.dirname(path)
    remaining = 262144

    def grant_read(fd, path, info, rights):
        nonlocal remaining
        if path in denied or (info.st_dev, info.st_ino) in private_inodes:
            return
        directory = stat.S_ISDIR(info.st_mode)
        if path not in split:
            if directory or stat.S_ISREG(info.st_mode):
                add(fd, rights, directory)
            return
        if not directory:
            return
        if path not in private_dirs:
            # File-only exclusions allow normal directory listing. Never
            # grant recursive READ_DIR above a private or absent subtree.
            add(fd, rights & READ_DIR, True)
        scan_fd = os.open('.', os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC, dir_fd=fd)
        try:
            if path in scratch_children:
                for name in sorted(scratch_children[path]):
                    remaining -= 1
                    if remaining < 0:
                        raise RuntimeError('Sandbox visibility exceeds the 262144 directory-entry admission budget')
                    child_path = os.path.join(path, name)
                    if child_path in denied:
                        continue
                    try:
                        child_fd = os.open(name, flags, dir_fd=scan_fd)
                    except (FileNotFoundError, NotADirectoryError):
                        continue
                    try:
                        child_info = os.fstat(child_fd)
                        if stat.S_ISLNK(child_info.st_mode):
                            continue
                        grant_read(child_fd, child_path, child_info, rights)
                    finally:
                        os.close(child_fd)
                return
            with os.scandir(scan_fd) as entries:
                for entry in entries:
                    remaining -= 1
                    if remaining < 0:
                        raise RuntimeError('Sandbox visibility exceeds the 262144 directory-entry admission budget')
                    child_path = os.path.join(path, entry.name)
                    if child_path in denied or entry.is_symlink():
                        continue
                    try:
                        child_fd = os.open(entry.name, flags, dir_fd=scan_fd)
                    except (FileNotFoundError, NotADirectoryError):
                        continue
                    try:
                        grant_read(child_fd, child_path, os.fstat(child_fd), rights)
                    finally:
                        os.close(child_fd)
        finally:
            os.close(scan_fd)

    read_grants = [('/', READ | EXEC)] if inherited else [
        *((path, READ) for path in read_paths if path not in fixed_reads),
        *((path, READ | EXEC) for path in runtime_paths),
    ]
    descriptor = checked(LIBC.syscall(444, ctypes.byref(rules), rules_size, 0), 'Landlock ruleset')
    try:
        for path, rights in read_grants:
            fd = os.open(path, flags)
            try:
                info = os.fstat(fd)
                if path != '/' and [info.st_dev, info.st_ino] != identities[path]:
                    raise RuntimeError('Sandbox scope identity changed before confinement')
                grant_read(fd, path, info, rights)
            finally:
                os.close(fd)
        rule_groups = (([p for p in read_paths if p in fixed_reads], READ),
                       (write_paths, WRITE | refer_bit | truncate_bit | READ | (EXEC if inherited else 0)),
                       (traversal_paths, READ_DIR))
        for paths, rights in rule_groups:
            for path in paths:
                fd = os.open(path, flags)
                try:
                    info = os.fstat(fd)
                    if [info.st_dev, info.st_ino] != identities[path]:
                        raise RuntimeError('Sandbox scope identity changed before confinement')
                    add(fd, rights, stat.S_ISDIR(info.st_mode))
                finally:
                    os.close(fd)
        prctl(38, 1, 0, 0, 0)  # no_new_privs
        checked(LIBC.syscall(446, descriptor, 0), 'Landlock restrict_self')
    finally:
        os.close(descriptor)


def drop_capabilities():
    # NOROOT and NO_SETUID_FIXUP are locked, as is ambient capability raising.
    # KEEP_CAPS remains off. UID 0 is mapped to the invoking host UID; this does
    # not claim to create a dedicated host account or retain host capabilities.
    prctl(28, 1 | 2 | 4 | 8 | 32 | 64 | 128, 0, 0, 0)
    for number in range(64):
        if LIBC.prctl(24, number, 0, 0, 0) < 0 and ctypes.get_errno() != errno.EINVAL:
            checked(-1, 'Capability bounding-set drop')
    prctl(47, 4, 0, 0, 0)  # PR_CAP_AMBIENT_CLEAR_ALL

    class Header(ctypes.Structure):
        _fields_ = [('version', ctypes.c_uint32), ('pid', ctypes.c_int)]

    class Caps(ctypes.Structure):
        _fields_ = [('effective', ctypes.c_uint32), ('permitted', ctypes.c_uint32),
                    ('inheritable', ctypes.c_uint32)]

    header = Header(0x20080522, 0)
    caps = (Caps * 2)()
    checked(LIBC.capset(ctypes.byref(header), caps), 'Capability clear')
    prctl(38, 1, 0, 0, 0)


def seccomp(*, direct_network=False, verifier=False):
    sec = SECCOMP
    sec.seccomp_init.argtypes = [ctypes.c_uint32]
    sec.seccomp_init.restype = ctypes.c_void_p
    sec.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    sec.seccomp_syscall_resolve_name.restype = ctypes.c_int
    sec.seccomp_load.argtypes = [ctypes.c_void_p]
    sec.seccomp_release.argtypes = [ctypes.c_void_p]

    class Compare(ctypes.Structure):
        _fields_ = [('arg', ctypes.c_uint), ('op', ctypes.c_uint),
                    ('a', ctypes.c_uint64), ('b', ctypes.c_uint64)]

    sec.seccomp_rule_add_array.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int,
                                         ctypes.c_uint, ctypes.POINTER(Compare)]
    # Default allow (SCMP_ACT_ALLOW = 0x7fff0000) with a minimal static BPF denylist.
    # libseccomp automatically rejects non-native architectures (i386/x32).
    context = sec.seccomp_init(0x7fff0000)
    if not context:
        raise RuntimeError('seccomp context unavailable')

    denied = 0x00050000 | errno.EPERM
    enosys = 0x00050000 | errno.ENOSYS

    def rule(name, conditions=(), action=denied, *, optional=False):
        number = sec.seccomp_syscall_resolve_name(name.encode())
        if number < 0:
            if optional:
                return
            raise RuntimeError('Unrecognized required seccomp syscall: ' + name)
        comparisons = (Compare * len(conditions))(*(Compare(*args) for args in conditions))
        result = sec.seccomp_rule_add_array(context, action, number, len(conditions), comparisons)
        if result:
            raise RuntimeError('Cannot install seccomp rule: ' + name)

    try:
        # 1. Truncation changes bytes. From Landlock ABI 3 the TRUNCATE right
        #    confines it to writable paths. Older Landlock checks neither
        #    truncate(2) nor O_RDONLY|O_TRUNC opens, so deny exactly those.
        #    ftruncate(fd) stays allowed: it needs a descriptor opened for
        #    writing, and Landlock mediates write opens.
        if landlock_abi() < 3:
            rule('truncate', action=denied)
            rule('truncate64', action=denied, optional=True)
            for name, position in (('open', 1), ('openat', 2)):
                mask = os.O_ACCMODE | os.O_TRUNC
                rule(name, ((position, 7, mask, os.O_RDONLY | os.O_TRUNC),), action=denied)

        # 2. Block pathname/abstract AF_UNIX socket creation while allowing socketpair.
        rule('socket', ((0, 4, 1, 0),), action=denied)

        # 3. Block namespace creation flags on clone, indirect clone3/openat2, unshare/setns, and io_uring.
        for ns_bit in (0x00000080, 0x00020000, 0x02000000, 0x04000000,
                       0x08000000, 0x10000000, 0x20000000, 0x40000000):
            rule('clone', ((0, 7, ns_bit, ns_bit),), action=denied)
        for name in ('unshare', 'setns'):
            rule(name, action=denied)
        for name in ('clone3', 'openat2', 'io_uring_setup', 'io_uring_enter', 'io_uring_register'):
            rule(name, action=enosys)

        # 4. No cross-process inspection, and never signal every process this
        #    UID may signal: kill(-1, sig). pid_t is 32-bit, so compare only
        #    the low word whatever the register's upper half holds.
        for name in ('ptrace', 'process_vm_readv', 'process_vm_writev'):
            rule(name, action=denied)
        rule('kill', ((0, 7, 0xffffffff, 0xffffffff),), action=denied)

        # chmod/chown/utime/xattr stay native: Landlock cannot restrict them by
        # path and seccomp cannot tell project from outside paths, so a block
        # here would break them inside the project on every kernel. The
        # capability report states that outside metadata is not enforced.
        checked(sec.seccomp_load(context), 'seccomp_load')
    finally:
        sec.seccomp_release(context)
