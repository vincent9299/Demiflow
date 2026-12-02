"""A provider that reads its input late is waited for while it makes progress (forge.wire.Transport.send)."""
from dataclasses import dataclass
import subprocess
import sys
import time

import pytest

from demiflow.forge.schema import ForgeError
from demiflow.forge.wire import Transport


@dataclass(frozen=True)
class Limits:
    frame_bytes: int = 1024 * 1024
    output_bytes: int = 16 * 1024 * 1024
    stderr_bytes: int = 256 * 1024
    stall_seconds: float = 60.0


# Writes more than a pipe buffer of output and blocks until it is read, then works for a while before it reads
# its input: a reviewer streaming text and then busy, while the platform sends it a large tool result.
SLOW_READER = r"""
import json, sys, time
for index in range(300):
    sys.stdout.write(json.dumps({"method": "note", "params": {"index": index, "pad": "x" * 400}}) + "\n")
sys.stdout.flush()
time.sleep(float(sys.argv[1]))
line = sys.stdin.buffer.readline()
sys.stdout.write(json.dumps({"method": "received", "params": {"bytes": len(line)}}) + "\n")
sys.stdout.flush()
"""


def _start(code, *args):
    return subprocess.Popen([sys.executable, '-c', code, *args], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE)


def test_a_provider_busy_writing_then_working_still_receives_a_large_frame():
    process = _start(SLOW_READER, '6')
    transport = Transport(process, Limits())
    try:
        started = time.monotonic()
        transport.send({'method': 'result', 'params': {'blob': 'y' * 512 * 1024}})
        assert time.monotonic() - started >= 5
        events, deadline = [], time.monotonic() + 30
        while time.monotonic() < deadline and not any(event.get('method') == 'received' for event in events):
            transport.poll(0.1)
            while transport.events:
                events.append(transport.pop())
        assert [event['params']['index'] for event in events if event.get('method') == 'note'] == list(range(300))
        assert [event['params']['bytes'] > 512 * 1024 for event in events if event.get('method') == 'received'] == [True]
    finally:
        process.kill()
        process.wait()
        transport.close()


def test_a_provider_that_never_reads_fails_after_the_stall_limit():
    process = _start('import time; time.sleep(30)')
    transport = Transport(process, Limits(stall_seconds=1.0))
    try:
        started = time.monotonic()
        with pytest.raises(ForgeError, match='no progress for 1 s'):
            transport.send({'method': 'result', 'params': {'blob': 'y' * 512 * 1024}})
        assert time.monotonic() - started < 10
    finally:
        process.kill()
        process.wait()
        transport.close()
