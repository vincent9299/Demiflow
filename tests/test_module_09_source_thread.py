"""Original source I/O and retryable opening cleanup stay on one work thread."""
import sqlite3
import threading
import time
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.business_thread import WorkBusinessThread
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor, source_run_view
from demiflow.execution.sources.snapshots import open_source_reader
from demiflow.execution.sources.source_readers import SqlReader
from test_runtime_v3_s import FakeStore, make_snapshot, first_split, make_assignment, make_bounds
from demiflow.data.sources import SqlSource
from demiflow.execution.contracts.dataflow import RuntimeServices, LoadedProgram


def deadline():
    return time.monotonic() + 3


@pytest.mark.parametrize('fail_close', [False, True])
def test_sql_open_read_suspend_and_retry_cleanup_use_original_thread(tmp_path, monkeypatch, fail_close):
    path = tmp_path / 'db.sqlite'
    with sqlite3.connect(path) as connection:
        connection.execute('CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)')
        connection.executemany('INSERT INTO t VALUES (?, ?)', [(i, str(i)) for i in range(5)])
    plan = SqlSource('SELECT k, v FROM t ORDER BY k', lambda: sqlite3.connect(path), {})
    store, bounds = FakeStore(), make_bounds()
    store.root = tmp_path / '.dataflow-store'
    store.root.mkdir()
    snapshot = make_snapshot(plan, store)
    split = first_split(snapshot, plan)
    services = RuntimeServices(store=store, journal=NS(), bounds=bounds,
        assignment=make_assignment('act', bounds), clock_ms=lambda: 0, check_stop=lambda: None,
        constants={}, programs={snapshot.source_id: LoadedProgram('source', plan, 'a' * 64)},
        host_source_domains=('test-source-domain',), host_store_domains=(store.store_id,))
    log, errors, rows = [], [], []
    failures = [fail_close]
    class Cursor(sqlite3.Cursor):
        def execute(self, *args, **kwargs):
            log.append(('execute', threading.get_ident()))
            return super().execute(*args, **kwargs)
        def fetchone(self):
            log.append(('fetch', threading.get_ident()))
            return super().fetchone()
        def close(self):
            log.append(('cursor-close', threading.get_ident()))
            return super().close()
    class Connection(sqlite3.Connection):
        def cursor(self, *args, **kwargs):
            return super().cursor(*args, factory=Cursor, **kwargs)
        def close(self):
            log.append(('connection-close', threading.get_ident()))
            if failures and failures.pop():
                raise OSError('original connection cleanup')
            return super().close()
    def connect(reader):
        log.append(('open', threading.get_ident()))
        return sqlite3.connect(tmp_path / 'db.sqlite', factory=Connection)
    monkeypatch.setattr(SqlReader, '_connect', connect)
    e = object.__new__(DataflowWorkerExecutor)
    work = NS(source_split_ids=(split.split_id,))
    e._work_binding = (work, 1)
    e._control_lock = threading.RLock()
    e._state = 'starting'
    e._cancel_event = threading.Event()
    e._source_openings, e._readers = {}, {}
    # The tests use the same explicit source run context as executor startup.
    e._source_run = source_run_view(services)
    def run():
        reader = open_source_reader(snapshot, split, cursor=None, services=services,
            register_opening=lambda opening: e._register_source_opening(split.split_id, opening, (work, 1)))
        e._readers[split.split_id] = e._source_openings[split.split_id].reader
        assert e._readers[split.split_id] is reader
        while True:
            poll = reader.next_record()
            if poll.status == 'eoi':
                break
            rows.append(poll.record)
        reader.suspend_storage()
    owner = e._business_owner = WorkBusinessThread(run, failed=errors.append, wake=lambda: None)
    owner.start()
    try:
        owner.wait_done(deadline=deadline())
        assert owner.thread.is_alive()  # Original source cleanup still has a thread.
        e._close_sources(deadline=deadline())
        assert not e._readers and not e._source_openings
        assert {thread for _, thread in log} == {owner.thread.ident}
        assert sum(op == 'open' for op, _ in log) == 1
        assert sum(op == 'execute' for op, _ in log) == 1
        if fail_close:
            assert len(errors) == 1 and isinstance(errors[0], OSError)
            assert sum(op == 'connection-close' for op, _ in log) == 2
        else:
            assert not errors and len(rows) == 5
    finally:
        e._close_sources(deadline=deadline())
        owner.close(deadline=deadline())
    assert not owner.thread.is_alive()


def test_cleanup_timeout_keeps_original_job_and_never_runs_a_duplicate():
    entered, release = threading.Event(), threading.Event()
    calls = []
    owner = WorkBusinessThread(lambda: None, failed=lambda error: pytest.fail(str(error)), wake=lambda: None)
    owner.start()
    def cleanup():
        calls.append(threading.get_ident())
        entered.set()
        release.wait(3)
    try:
        with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
            owner.call('source', cleanup, deadline=time.monotonic() + .03)
        assert entered.is_set() and owner.thread.is_alive()
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            owner.poll('different', lambda: pytest.fail('new cleanup'))
        release.set()
        owner.call('source', lambda: pytest.fail('duplicate cleanup'), deadline=deadline())
        assert calls == [owner.thread.ident]
    finally:
        release.set()
        owner.close(deadline=deadline())


def test_failed_cleanup_result_retains_owner_for_same_thread_retry():
    calls = []
    owner = WorkBusinessThread(lambda: None, failed=lambda error: None, wake=lambda: None)
    owner.start()
    def cleanup():
        calls.append(threading.get_ident())
        if len(calls) == 1:
            raise OSError('source still owns connection')
    try:
        with pytest.raises(OSError):
            owner.call('source', cleanup, deadline=deadline())
        assert owner.thread.is_alive()
        owner.call('source', cleanup, deadline=deadline())
        assert calls == [owner.thread.ident, owner.thread.ident]
    finally:
        owner.close(deadline=deadline())


def test_original_pause_result_is_drained_before_terminal_cleanup():
    owner = WorkBusinessThread(lambda: None, failed=lambda error: None, wake=lambda: None)
    owner.start()
    calls = []
    try:
        owner.wait_done(deadline=deadline())
        owner.poll(('source-suspend', 'pause'), lambda: calls.append('suspend'))
        owner.drain_cleanup(deadline=deadline())
        owner.call('source-close', lambda: calls.append('close'), deadline=deadline())
        assert calls == ['suspend', 'close']
    finally:
        owner.close(deadline=deadline())
