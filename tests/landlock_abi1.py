"""Test children inside a Landlock domain that refuses links and renames into another directory.

Every Landlock ABI 1 right is granted on /; REFER never is, and the kernel denies it even when a ruleset does not
handle it. Reparenting then fails with EXDEV, as in the development sandbox on Linux before 5.19.
usage: python -m landlock_abi1 CODE [ARG...]   (CODE runs as __main__ with sys.argv = ['-c', ARG...])

`python -m landlock_abi1 --like-sandbox WRITABLE[:WRITABLE...] CODE [ARG...]` confines like a development session
that inherits the user's reads: every entry under / is readable, / itself is not (it is the parent of private
directories), and only /dev/null and the listed paths are writable.
"""
import ctypes
import os
import platform
import sys


def abi():
    if not sys.platform.startswith('linux') or platform.machine() != 'x86_64':
        return 0
    value = ctypes.CDLL(None, use_errno=True).syscall(444, 0, 0, 1)
    return value if value > 0 else 0


def restrict(writable=None):
    libc = ctypes.CDLL(None, use_errno=True)

    class Attr(ctypes.Structure):
        _fields_ = [('handled_access_fs', ctypes.c_uint64)]

    class PathRule(ctypes.Structure):
        _pack_ = 1
        _fields_ = [('allowed_access', ctypes.c_uint64), ('parent_fd', ctypes.c_int32)]

    rights = (1 << 13) - 1
    ruleset = libc.syscall(444, ctypes.byref(Attr(rights)), ctypes.sizeof(Attr), 0)
    assert ruleset >= 0

    def allow(path, access):
        if not os.path.isdir(path):
            access &= (1 << 3) - 1  # execute, write and read: the rights a file rule may carry
        descriptor = os.open(path, os.O_PATH | os.O_CLOEXEC)
        try:
            assert libc.syscall(445, ruleset, 1, ctypes.byref(PathRule(access, descriptor)), 0) == 0
        finally:
            os.close(descriptor)

    if writable is None:
        allow('/', rights)
    else:
        read_dir, read_file, execute = 1 << 3, 1 << 2, 1 << 0
        for name in os.listdir('/'):
            path = '/' + name
            if os.path.islink(path):
                continue
            allow(path, read_dir | read_file | execute if os.path.isdir(path) else read_file | execute)
        for path in ['/dev/null', *writable]:
            allow(path, rights)
    assert libc.prctl(38, 1, 0, 0, 0) == 0 and libc.syscall(446, ruleset, 0) == 0


if __name__ == '__main__':
    if sys.argv[1] == '--like-sandbox':
        restrict([path for path in sys.argv[2].split(':') if path])
        del sys.argv[1:3]
    else:
        restrict()
    code = sys.argv[1]
    sys.argv = ['-c'] + sys.argv[2:]
    exec(compile(code, '<landlock child>', 'exec'), {'__name__': '__main__'})
