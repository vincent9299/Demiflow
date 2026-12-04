"""Original-unit child supervisor with a separate durable-birth execution gate.

Only the owning worker starts this helper. The command PID is born behind a
pipe gate; neither command stdout nor stdin carries lifecycle messages. The
subreaper retains the original allocation lock until every descendant exits.
"""
import ctypes
import json
import os
from pathlib import Path
import select
import signal
import socket
import sys
import time

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    __package__ = 'demiflow.resources'

from .contracts import document
from .process_observation import descendants, drain_owned, inherited_unit, signal_owned
from .process_unit import _save, birth_start, process_identity

CONTROL_BYTES = 8192
LAUNCH_BYTES = 65536


def send(control, value):
    raw = document(value, CONTROL_BYTES)
    if control.send(raw) != len(raw):
        raise RuntimeError('Incomplete original child control packet')


def receive(control):
    raw, _, flags, _ = control.recvmsg(CONTROL_BYTES)
    if flags & socket.MSG_TRUNC or not raw:
        raise RuntimeError('Truncated original child control packet')
    return json.loads(raw)


class _Command:
    """waitpid adapter for the existing original-subtree drain operation."""
    def __init__(self, pid, directory):
        self.pid, self.returncode, self.directory = pid, None, directory

    def poll(self):
        if self.returncode is None:
            pid, status = os.waitpid(self.pid, os.WNOHANG)
            if pid:
                self.returncode = os.waitstatus_to_exitcode(status)
                _save(self.directory/'command-exit.json',dict(pid=self.pid,returncode=self.returncode))
        return self.returncode


def main(raw, control_fd):
    if len(raw.encode('utf-8')) > LAUNCH_BYTES:
        raise ValueError('Child launch exceeds the admitted bootstrap bound')
    declaration = json.loads(raw)
    document(declaration, LAUNCH_BYTES)
    control = socket.socket(fileno=control_fd)
    directory = Path(declaration['directory'])
    unit = inherited_unit()
    if not unit:
        raise RuntimeError('Child guardian lacks the original allocation unit')
    st = os.fstat(unit[0])
    if {'device': st.st_dev, 'inode': st.st_ino} != declaration['unit']:
        raise RuntimeError('Child guardian inherited a different unit')
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(36, 1, 0, 0, 0) or libc.prctl(1, signal.SIGTERM, 0, 0, 0):
        raise RuntimeError('Child subreaper or parent-death supervision unavailable')
    stopping = [False]
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stopping.__setitem__(0, True))
    parent = declaration['parent']

    def parent_alive():
        return os.getppid() == parent['pid'] and birth_start(parent['pid']) == parent['start']

    if not parent_alive() or stopping[0]:
        return 1
    network = None
    if declaration.get('network_policy') is not None:
        from .network_isolation import POLICY, enter_isolation, validate_inherited_files
        if declaration['network_policy'] != POLICY:
            raise RuntimeError('Unsupported original child network policy')
        validate_inherited_files((*unit, *declaration['resource_fds'], 0, 1))
        network = enter_isolation()
        # Changing credentials/user namespaces may clear parent-death signal.
        if libc.prctl(1, signal.SIGTERM, 0, 0, 0):
            raise RuntimeError('Isolated guardian lost parent-death supervision')
    gate_read, gate_write = os.pipe()
    child = None
    gate_opened = False
    try:
        pid = os.fork()
        if not pid:
            control.close()
            os.close(gate_write)
            try:
                for sig in (signal.SIGTERM, signal.SIGINT):
                    signal.signal(sig, signal.SIG_DFL)
                permitted = os.read(gate_read, 1) == b'G'
                os.close(gate_read)
                if permitted:
                    if declaration['merge_stderr']:
                        os.dup2(1,2)  # Preserve the original synchronous service log stream.
                    os.execvpe(declaration['command'][0], declaration['command'], os.environ)
            finally:
                os._exit(125)
        child = _Command(pid, directory)
        os.close(gate_read)
        gate_read = None
        # Store only identities; environment and command never enter evidence.
        physical = dict(parent=parent, guardian=process_identity(os.getpid()),
                        command=process_identity(pid), unit=declaration['unit'])
        _save(directory / 'physical.json', physical)
        if network is not None:
            _save(directory / 'network.json', dict(physical=physical, observation=network))
        send(control, dict(kind='born', **physical))
        while not stopping[0] and parent_alive() and child.poll() is None:
            if time.monotonic() >= declaration['startup_deadline'] and not gate_opened:
                break
            if select.select([control], [], [], .02)[0]:
                try:
                    command = receive(control)
                except Exception:
                    break
                if command == {'kind': 'exec'} and not gate_opened:
                    if not parent_alive() or stopping[0]:
                        break
                    os.write(gate_write, b'G')
                    os.close(gate_write)
                    gate_write = None
                    gate_opened = True
                    send(control, {'kind': 'exec_opened'})
                elif command == {'kind': 'stop'}:
                    break
                else:
                    break
            descendants(os.getpid())
            if declaration.get('max_rss_bytes') is not None:
                tree = descendants(parent['pid'], include_owner=True)
                if sum(row['rss_bytes'] for row in tree.values()) > declaration['max_rss_bytes']:
                    break
    finally:
        if gate_read is not None:
            os.close(gate_read)
        if gate_write is not None:
            os.close(gate_write)
        if child is not None:
            grace = min(1., declaration['shutdown_timeout_s'] / 2)
            # Any failed observation keeps this same supervisor and lock alive.
            while True:
                try:
                    signal_owned(os.getpid(), signal.SIGTERM)
                    if drain_owned(child, timeout_s=max(.02, grace)):
                        break
                except Exception:
                    pass
                time.sleep(.05)
            terminal = dict(physical=physical, command_returncode=child.returncode,
                            descendants_empty=True, observed_at_ms=int(time.time()*1000))
            _save(directory / 'terminal.json', terminal)
        control.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1], int(sys.argv[2])))
