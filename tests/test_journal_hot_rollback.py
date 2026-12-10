"""A killed real SQLite writer stays read-only until explicit reconciliation."""
import hashlib
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import time

import pytest

from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.journal.run_reader import RunReadError, open_journal, read_run
from demiflow.forge.runs import manager as runs
from demiflow.forge.schema import ForgeError
from test_forge_runs import base, root  # noqa: F401
from test_forge_run_faults import _slow, _first_committed


_CRASH_WRITER = '''
import os, sqlite3, sys
connection = sqlite3.connect(sys.argv[1])
connection.execute('PRAGMA journal_mode=PERSIST')
connection.execute('PRAGMA cache_size=4')
connection.execute('BEGIN IMMEDIATE')
connection.execute('UPDATE execution_state SET document=?', ('x' * (2 << 20),))
os._exit(73)
'''


def crash_writer(target):
    result = subprocess.run([sys.executable, '-B', '-c', _CRASH_WRITER,
                             str(target/'run.sqlite')], timeout=10, capture_output=True)
    assert result.returncode == 73, result.stderr.decode(errors='replace')


def digests(target):
    result = {}
    for name in ('run.sqlite', 'run.sqlite-journal'):
        path = target/name
        if path.exists():
            with path.open('rb') as source:
                result[name] = hashlib.file_digest(source, 'sha256').hexdigest()
    return result


@pytest.mark.parametrize('after_open', [False, True])
def test_read_only_inspection_preserves_hot_journal_and_original_committed_state(tmp_path, after_open):
    journal = RunJournal(tmp_path)
    journal.initialize({'run_id': 'r' + '1'*24}, attempts=True)
    journal.transition({None}, 'prepared')
    original = journal.execution_status()
    with pytest.raises(RunReadError, match='SQLite rollback') as refused:
        if after_open:
            with read_run(tmp_path) as reader:
                crash_writer(tmp_path)
                before = digests(tmp_path)
                reader.state()
        else:
            crash_writer(tmp_path)
            before = digests(tmp_path)
            open_journal(tmp_path)
    assert refused.value.code == 'conflict' and refused.value.requires_recovery
    assert digests(tmp_path) == before
    assert journal.execution_status() == original
    open_journal(tmp_path).close()
    with pytest.raises(sqlite3.OperationalError):
        RunJournal(tmp_path/'missing')._roll_back_dead_writer()
    assert not (tmp_path/'missing').exists()


def test_explicit_reconcile_recovers_readability_and_retains_confirmed_output(root):
    first = _slow(root)
    result = _first_committed(root, first)
    supervisor = result['state']['supervisor']
    assert runs.process_matches(supervisor)
    os.kill(supervisor['pid'], signal.SIGKILL)
    deadline = time.monotonic() + 10
    while runs.process_matches(result['state']['worker']) and time.monotonic() < deadline:
        time.sleep(.1)
    assert not runs.process_matches(result['state']['worker'])
    target = runs.directory(root, first['run_id'])
    crash_writer(target)
    before = digests(target)
    with pytest.raises(ForgeError, match='SQLite rollback') as refused:
        runs.show(root, first['run_id'])
    assert refused.value.code == 'conflict'
    assert digests(target) == before
    recovered = runs.reconcile(root, first['run_id'], expected_attempt=result['attempt'])
    assert recovered['status'] == 'interrupted'
    assert sum(output['result'] is not None for output in recovered['outputs']) == 1
    assert recovered['attempt'] == result['attempt']
